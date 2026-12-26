package agentfleet

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/go-logr/logr"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/rest"

	"github.com/7K-Inari/inari-agent/internal/addonscan"
	"github.com/7K-Inari/inari-agent/internal/capability"
	"github.com/7K-Inari/inari-agent/internal/command"
	"github.com/7K-Inari/inari-agent/internal/controller"
	"github.com/7K-Inari/inari-agent/internal/registration"
	"github.com/7K-Inari/inari-agent/internal/status"
	"github.com/7K-Inari/inari-agent/internal/stream"
	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
	"github.com/7K-Inari/inari-api/gen/go/inari/agent/v1/agentv1connect"
)

// ShapeOptions configures the one real-registration/observer canary.
type ShapeOptions struct {
	RestConfig      *rest.Config
	ControlPlane    string
	TenantID        string
	Namespace       string
	BootstrapToken  string
	AgentVersion    string
	HelmNamespaces  []string
	CaptureDuration time.Duration
}

func ValidateShapeOptions(opts ShapeOptions) error {
	if opts.ControlPlane == "" || opts.TenantID == "" || opts.Namespace == "" || opts.RestConfig == nil {
		return errors.New("agentfleet: incomplete shape options")
	}
	parsed, err := url.Parse(opts.ControlPlane)
	if err != nil || parsed.Host != ExpectedAgentIngress {
		return errors.New("agentfleet: refusing non-disposable shape target")
	}
	if !strings.HasPrefix(opts.Namespace, "e2e-") || !strings.Contains(opts.Namespace, "-load") {
		return errors.New("agentfleet: canary namespace is not run-scoped")
	}
	if opts.CaptureDuration != 15*time.Minute {
		return errors.New("agentfleet: representative capture must be exactly 15 minutes")
	}
	return nil
}

// lockingSender lets the real status/addon streamers start before the real
// stream is constructed; early sends fail and are retried by their contracts.
type lockingSender struct {
	mu     sync.RWMutex
	client stream.Client
}

func (s *lockingSender) set(client stream.Client) { s.mu.Lock(); s.client = client; s.mu.Unlock() }
func (s *lockingSender) Send(ctx context.Context, ev *agentv1.Event) error {
	s.mu.RLock()
	client := s.client
	s.mu.RUnlock()
	if client == nil {
		return errors.New("agentfleet: real stream not ready")
	}
	return client.Send(ctx, ev)
}

func RunShapeCapture(ctx context.Context, opts ShapeOptions) (CapturedShape, ShapeSummary, error) {
	if err := ValidateShapeOptions(opts); err != nil {
		return CapturedShape{}, ShapeSummary{}, err
	}
	kube, err := kubernetes.NewForConfig(opts.RestConfig)
	if err != nil {
		return CapturedShape{}, ShapeSummary{}, err
	}
	dyn, err := dynamic.NewForConfig(opts.RestConfig)
	if err != nil {
		return CapturedShape{}, ShapeSummary{}, err
	}
	meta, err := metadata.NewForConfig(opts.RestConfig)
	if err != nil {
		return CapturedShape{}, ShapeSummary{}, err
	}
	version, err := kube.Discovery().ServerVersion()
	if err != nil {
		return CapturedShape{}, ShapeSummary{}, err
	}
	agentVersion := opts.AgentVersion
	if agentVersion == "" {
		agentVersion = "agentfleet-shape-v1"
	}
	capture := NewShapeCapture()
	observation := NewObservation("real-registration-canary")
	sender := &lockingSender{}
	var streamer *status.Streamer
	var scanner *addonscan.Scanner

	reconciler := &controller.AgentReconciler{
		Log: logr.Discard(), BootstrapToken: opts.BootstrapToken, SystemNamespace: opts.Namespace,
		Kube: kube, Dynamic: dyn, Meta: meta,
		SecretReader: &registration.KubeSecretReader{Client: kube},
		Handler:      command.NewDispatcher(),
		Registrar: &registration.ConnectRegistrar{
			Client:       agentv1connect.NewRegistrationServiceClient(connect.NewClient(connecthttp.NewTransport(stream.DefaultHTTPClient(opts.ControlPlane), opts.ControlPlane, connecthttp.WithReadMaxBytes(0)))),
			AgentVersion: agentVersion, TenantID: opts.TenantID, ControlPlane: opts.ControlPlane,
			KubernetesVersion: version.GitVersion, ClusterLabels: map[string]string{"agentfleet": "shape-canary"},
		},
	}
	reconciler.NewWatchers = func(kube kubernetes.Interface, dyn dynamic.Interface, meta metadata.Interface) []capability.Watcher {
		watchers := []capability.Watcher{
			capability.NewCRDWatcher(dyn, meta), capability.NewOLMWatcher(dyn, ""),
			capability.NewCrossplaneProviderWatcher(dyn), capability.NewKROWatcher(dyn),
			&capability.MetadataWatcher{Client: kube},
		}
		watchers = append(watchers, capability.NewCrossplaneXRDWatcher(dyn)...)
		for _, namespace := range opts.HelmNamespaces {
			watchers = append(watchers, capability.NewHelmReleaseWatcher(meta, namespace))
		}
		return capability.FilterAvailable(kube.Discovery(), logr.Discard(), watchers)
	}
	reconciler.NewStreamClient = func(creds *registration.Credentials, clientSecret string, checksum func() string) stream.Client {
		token := &ObservedTokenSource{Delegate: &stream.OAuth2TokenSource{TokenURL: creds.TokenURL, ClientID: creds.ClientID, ClientSecret: clientSecret}, Observation: observation}
		realClient := stream.NewConnectClient(creds.ControlPlane, token, agentVersion, creds.TenantID, checksum)
		observed := &ObservedClient{client: realClient, observation: observation, onSend: capture.Record}
		observed.onConnected = func(connected bool) {
			if connected {
				streamer.Reset()
				scanner.Reset(ctx)
			}
		}
		sender.set(observed)
		return observed
	}
	streamer = status.NewStreamer(logr.Discard(), dyn, sender, "argocd", nil, status.DefaultWatchResources())
	scanner = addonscan.NewScanner(meta, sender, addonscan.DefaultKnownAddons, opts.HelmNamespaces)

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	errCh := make(chan error, 3)
	go func() { errCh <- reconciler.Start(runCtx) }()
	go func() { errCh <- streamer.Run(runCtx) }()
	go func() { errCh <- scanner.Run(runCtx) }()
	timer := time.NewTimer(opts.CaptureDuration)
	defer timer.Stop()
	select {
	case err := <-errCh:
		if err != nil {
			return CapturedShape{}, ShapeSummary{}, fmt.Errorf("agentfleet: real canary: %w", err)
		}
		return CapturedShape{}, ShapeSummary{}, errors.New("agentfleet: real canary stopped before capture completed")
	case <-timer.C:
	case <-ctx.Done():
		return CapturedShape{}, ShapeSummary{}, ctx.Err()
	}
	cancel()
	return capture.Freeze()
}
