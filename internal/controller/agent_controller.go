// Package controller hosts the agent lifecycle: register (one-time token →
// per-cluster OIDC client), connect (outbound EventStream), discover
// (capability watches), and dispatch (command handling) — plan §5.3.
package controller

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/metadata"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"

	"github.com/7K-Inari/inari-agent/internal/addonscan"
	"github.com/7K-Inari/inari-agent/internal/capability"
	"github.com/7K-Inari/inari-agent/internal/command"
	"github.com/7K-Inari/inari-agent/internal/health"
	"github.com/7K-Inari/inari-agent/internal/registration"
	"github.com/7K-Inari/inari-agent/internal/status"
	"github.com/7K-Inari/inari-agent/internal/stream"
	agentverification "github.com/7K-Inari/inari-agent/internal/verification"
)

// AgentReconciler is the agent lifecycle Runnable. With no Registrar or no
// bootstrap token it runs standalone (healthy, no upstream connection) so
// the agent can be deployed before a control plane is configured.
type AgentReconciler struct {
	Log logr.Logger

	// BootstrapToken is the one-time TTL'd registration token from the
	// install manifest. It is cleared after the exchange.
	BootstrapToken string

	// SystemNamespace overrides where the registration ConfigMap lives.
	// Zero value: POD_NAMESPACE env (chart downward API), else inari-system.
	SystemNamespace string

	Registrar    registration.Registrar
	SecretReader registration.SecretReader

	Kube    kubernetes.Interface
	Dynamic dynamic.Interface
	Meta    metadata.Interface

	// Readiness, when set, follows the stream's connectivity transitions for
	// the /readyz probe (plan §5.3 HA posture). It is armed disconnected
	// when the stream client is built; standalone mode never arms it.
	Readiness *health.StreamTracker

	// NewStreamClient builds the stream client for registered credentials.
	// The checksum function is the aggregator's live state checksum.
	NewStreamClient func(creds *registration.Credentials, clientSecret string, checksum func() string) stream.Client
	// NewRedeemer, when set, builds the per-command user credential redeemer
	// (agent.v1 AgentCredentialsService) from the registered cluster
	// identity. Nil disables per-user credentials: commands carrying a
	// user_credential_ref fail closed.
	NewRedeemer func(creds *registration.Credentials, clientSecret string) command.UserCredentialRedeemer
	// NewWatchers builds the capability watchers.
	NewWatchers func(kube kubernetes.Interface, dyn dynamic.Interface, meta metadata.Interface) []capability.Watcher
	// Handler defaults to command.NewDispatcher().
	Handler command.Handler
	// GitOps, when set, registers the real M2 command handlers on the
	// dispatcher and runs the status streamer (plan §5.3 phases 4-5).
	GitOps *GitOpsConfig
	// Metrics is nil only in protocol-only tests and multi-identity simulators.
	Metrics *Metrics

	tokenMu        sync.Mutex
	tokenForgotten atomic.Bool
}

// TokenForgotten reports whether the one-time bootstrap token has been
// cleared (after the registration exchange).
func (r *AgentReconciler) TokenForgotten() bool { return r.tokenForgotten.Load() }

func (r *AgentReconciler) hasBootstrapToken() bool {
	r.tokenMu.Lock()
	defer r.tokenMu.Unlock()
	return r.BootstrapToken != ""
}

// NewAgentReconciler builds the lifecycle Runnable with zero-value
// dependencies (standalone mode).
func NewAgentReconciler(_ manager.Manager) *AgentReconciler {
	return &AgentReconciler{Log: ctrl.Log.WithName("agent")}
}

// Start runs the lifecycle until ctx is cancelled.
func (r *AgentReconciler) Start(ctx context.Context) error {
	log := r.Log
	creds, err := r.loadPersistedCredentials(ctx)
	if err != nil {
		return fmt.Errorf("agent lifecycle: load persisted credentials: %w", err)
	}
	if creds == nil {
		if r.Registrar == nil || !r.hasBootstrapToken() {
			log.Info("running standalone: no registration token or registrar configured; waiting")
			<-ctx.Done()
			return nil
		}
		creds, err = r.register(ctx)
		if err != nil {
			return fmt.Errorf("agent lifecycle: %w", err)
		}
		if err := r.persistCredentials(ctx, creds); err != nil {
			return fmt.Errorf("agent lifecycle: persist credentials: %w", err)
		}
	} else {
		log.Info("using persisted registration, skipping exchange",
			"tenant", creds.TenantID, "cluster", creds.ClusterID)
	}

	clientSecret, err := r.SecretReader.ReadSecret(ctx, creds.SecretRef)
	if err != nil {
		return fmt.Errorf("agent lifecycle: read client secret: %w", err)
	}

	watchers := r.NewWatchers(r.Kube, r.Dynamic, r.Meta)
	aggregator := capability.NewAggregator(creds.TenantID, creds.ClusterID, nil, watchers)
	aggregator.Metrics = r.Metrics.capabilityMetrics()
	aggregator.SyncMetrics = r.Metrics.streamMetrics()
	client := r.NewStreamClient(creds, clientSecret, aggregator.Checksum)
	aggregator.Client = client

	handler := r.Handler
	if handler == nil {
		handler = command.NewDispatcher(r.Metrics.commandMetrics())
	}

	var streamer *status.Streamer
	var scanner *addonscan.Scanner
	var verificationWatcher *agentverification.Watcher
	if r.GitOps != nil {
		var redeemer command.UserCredentialRedeemer
		if r.NewRedeemer != nil {
			redeemer = r.NewRedeemer(creds, clientSecret)
		}
		r.GitOps.BoundStateRepo = creds.BaselineRepo
		if err := r.GitOps.configure(ctx, handler, creds.TenantID, redeemer); err != nil {
			return fmt.Errorf("agent lifecycle: gitops setup: %w", err)
		}
		streamer = r.GitOps.streamer(r.Log, r.Dynamic, client)
		streamer.Metrics = r.Metrics.statusMetrics()
		scanner = r.GitOps.addonScanner(r.Meta, client)
		verificationWatcher = r.GitOps.verificationWatcher(r.Log, r.Dynamic, client)
	}

	// Fail closed until the stream is actually up: gate command handling on
	// the connection state, feed the readiness tracker, and resend the full
	// status snapshot on every (re)connect — the control plane may have
	// restarted while the stream was down, and the content-dedupe would
	// otherwise suppress the resync forever (plan §5.3). One composed
	// callback: the client exposes a single OnConnectedChange slot.
	var onConnectedChange func(bool)
	if gate, ok := handler.(interface{ SetConnected(bool) }); ok {
		gate.SetConnected(false)
		onConnectedChange = gate.SetConnected
	}
	if r.Readiness != nil {
		// Arm disconnected: the initial connect gets the grace window
		// before /readyz flaps.
		r.Readiness.SetConnected(false)
		prev := onConnectedChange
		onConnectedChange = func(v bool) {
			r.Readiness.SetConnected(v)
			if prev != nil {
				prev(v)
			}
		}
	}
	if streamer != nil {
		prev := onConnectedChange
		onConnectedChange = func(v bool) {
			if prev != nil {
				prev(v)
			}
			if v {
				streamer.Reset()
			}
		}
	}
	if scanner != nil {
		prev := onConnectedChange
		onConnectedChange = func(v bool) {
			if prev != nil {
				prev(v)
			}
			if v {
				scanner.Reset(ctx)
			}
		}
	}
	if verificationWatcher != nil {
		prev := onConnectedChange
		onConnectedChange = func(v bool) {
			if prev != nil {
				prev(v)
			}
			if v {
				verificationWatcher.Reset()
			}
		}
	}
	if onConnectedChange != nil {
		if tracker, ok := client.(interface{ SetOnConnectedChange(func(bool)) }); ok {
			tracker.SetOnConnectedChange(onConnectedChange)
		}
	}

	log.Info("agent registered and connecting",
		"tenant", creds.TenantID, "cluster", creds.ClusterID, "controlPlane", creds.ControlPlane)

	errCh := make(chan error, 5)
	go func() { errCh <- client.Run(ctx) }()
	go func() { errCh <- aggregator.Run(ctx) }()
	if streamer != nil {
		go func() { errCh <- streamer.Run(ctx) }()
	}
	if scanner != nil {
		go func() { errCh <- scanner.Run(ctx) }()
	}
	if verificationWatcher != nil {
		go func() { errCh <- verificationWatcher.Run(ctx) }()
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-errCh:
			return err
		case ev := <-client.Events():
			r.dispatch(ctx, client, aggregator, handler, ev)
		}
	}
}

// registrationConfigMap persists the non-secret registration output (cluster
// identity, token URL, delivery reference) so the agent survives restarts
// without re-consuming the one-time bootstrap token.
const registrationConfigMap = "inari-agent-registration"

// defaultSystemNamespace keeps manifest-based installs (config/default) and
// pre-namespace-knob chart releases working: they run in inari-system.
const defaultSystemNamespace = "inari-system"

// systemNamespace is where the registration ConfigMap lives: the explicit
// SystemNamespace field, else the pod's own namespace (POD_NAMESPACE, set by
// the chart via the downward API), else the historical default. Shared-cluster
// installs (e.g. the e2e agent on the platform cluster) MUST NOT touch
// inari-system — it belongs to the platform's own agent.
func (r *AgentReconciler) systemNamespace() string {
	if r.SystemNamespace != "" {
		return r.SystemNamespace
	}
	if ns := os.Getenv("POD_NAMESPACE"); ns != "" {
		return ns
	}
	return defaultSystemNamespace
}

// loadPersistedCredentials returns previously persisted credentials, or nil
// when the agent has never completed registration.
func (r *AgentReconciler) loadPersistedCredentials(ctx context.Context) (*registration.Credentials, error) {
	if r.Kube == nil {
		return nil, nil
	}
	cm, err := r.Kube.CoreV1().ConfigMaps(r.systemNamespace()).Get(ctx, registrationConfigMap, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	d := cm.Data
	creds := &registration.Credentials{
		TenantID:     d["tenant-id"],
		ClusterID:    d["cluster-id"],
		ClientID:     d["client-id"],
		TokenURL:     d["token-url"],
		ControlPlane: d["control-plane"],
		SecretRef: registration.SecretReference{
			Store:     d["secret-store"],
			Name:      d["secret-name"],
			Namespace: d["secret-namespace"],
			Key:       d["secret-key"],
		},
		BaselineRepo: d["baseline-repo"],
	}
	if creds.ClusterID == "" || creds.ClientID == "" || creds.TokenURL == "" {
		return nil, nil
	}
	return creds, nil
}

// persistCredentials stores the registration output for future restarts.
func (r *AgentReconciler) persistCredentials(ctx context.Context, creds *registration.Credentials) error {
	if r.Kube == nil {
		return nil
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: registrationConfigMap, Namespace: r.systemNamespace()},
		Data: map[string]string{
			"tenant-id":        creds.TenantID,
			"cluster-id":       creds.ClusterID,
			"client-id":        creds.ClientID,
			"token-url":        creds.TokenURL,
			"control-plane":    creds.ControlPlane,
			"secret-store":     creds.SecretRef.Store,
			"secret-name":      creds.SecretRef.Name,
			"secret-namespace": creds.SecretRef.Namespace,
			"secret-key":       creds.SecretRef.Key,
			"baseline-repo":    creds.BaselineRepo,
		},
	}
	_, err := r.Kube.CoreV1().ConfigMaps(r.systemNamespace()).Create(ctx, cm, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

// register exchanges the bootstrap token and forgets it.
func (r *AgentReconciler) register(ctx context.Context) (*registration.Credentials, error) {
	r.tokenMu.Lock()
	token := r.BootstrapToken
	r.tokenMu.Unlock()
	creds, err := r.Registrar.Register(ctx, token)
	r.tokenMu.Lock()
	r.BootstrapToken = "" // one-time token: forget immediately (plan §5.3)
	r.tokenMu.Unlock()
	r.tokenForgotten.Store(true)
	if err != nil {
		return nil, fmt.Errorf("register: %w", err)
	}
	return creds, nil
}

// dispatch routes one inbound control-plane event.
func (r *AgentReconciler) dispatch(
	ctx context.Context,
	client stream.Client,
	aggregator *capability.Aggregator,
	handler command.Handler,
	ev *agentv1.Event,
) {
	switch agentv1.EventTypeFromString(ev.Type) {
	case agentv1.EventType_EVENT_TYPE_RESYNC_REQUEST:
		started := time.Now()
		if strings.HasPrefix(ev.EventId, "resync-required-") && ev.Time != nil {
			candidate := ev.Time.AsTime()
			if !candidate.After(started) {
				started = candidate
			}
		}
		if err := aggregator.ReplayFullStateSince(ctx, started); err != nil {
			r.Log.Error(err, "resync replay failed")
		}
	case agentv1.EventType_EVENT_TYPE_APPLY_BUNDLE,
		agentv1.EventType_EVENT_TYPE_REGISTER_ARGOCD_APP,
		agentv1.EventType_EVENT_TYPE_INVOKE_ACTION,
		agentv1.EventType_EVENT_TYPE_RENDER_RGD_INSTANCE,
		agentv1.EventType_EVENT_TYPE_GITOPS_CONFIG_UPDATE:
		r.handleCommand(ctx, client, handler, ev)
	default:
		// Feature C addon registrations arrive as structpb bridge commands
		// under types the pinned enum does not know (bridge.go).
		if command.IsBridgeCommandType(ev.Type) {
			r.handleCommand(ctx, client, handler, ev)
			return
		}
		// Compatibility contract: unknown event types are dropped-and-logged,
		// never fatal (an N−1 gateway may send newer types).
		r.Log.V(1).Info("dropping unknown event", "type", ev.Type, "eventId", ev.EventId)
	}
}

func (r *AgentReconciler) handleCommand(
	ctx context.Context,
	client stream.Client,
	handler command.Handler,
	ev *agentv1.Event,
) {
	ack, err := handler.HandleEvent(ctx, ev)
	if err != nil {
		// Correlate the NACK by command_id so the server surfaces a typed
		// error instead of an invisible timeout (issue #29). Fall back to
		// the event id only when the command id is unrecoverable.
		cmdID := ev.EventId
		var cmdErr *command.Error
		if errors.As(err, &cmdErr) && cmdErr.CommandID != "" {
			cmdID = cmdErr.CommandID
		}
		r.sendAck(ctx, client, cmdID, &agentv1.CommandAck{
			CommandId: cmdID,
			Result:    agentv1.CommandResult_COMMAND_RESULT_FAILED,
			Message:   err.Error(),
		}, agentv1.EventType_EVENT_TYPE_COMMAND_NACK)
		return
	}
	ackType := agentv1.EventType_EVENT_TYPE_COMMAND_ACK
	if ack.Result == agentv1.CommandResult_COMMAND_RESULT_FAILED {
		ackType = agentv1.EventType_EVENT_TYPE_COMMAND_NACK
	}
	r.sendAck(ctx, client, ack.CommandId, ack, ackType)
}

func (r *AgentReconciler) sendAck(
	ctx context.Context,
	client stream.Client,
	id string,
	ack *agentv1.CommandAck,
	ackType agentv1.EventType,
) {
	start := time.Now()
	var metricErr error
	defer func() { r.Metrics.commandMetrics().ObserveAck(time.Since(start), ackType, metricErr) }()
	payload, err := anypb.New(ack)
	if err != nil {
		metricErr = err
		r.Log.Error(err, "marshal command ack")
		return
	}
	if err := client.Send(ctx, &agentv1.Event{
		EventId: "ack-" + id,
		Type:    agentv1.EventTypeString(ackType),
		Payload: payload,
		Time:    timestamppb.Now(),
	}); err != nil {
		metricErr = err
		r.Log.Error(err, "send command ack", "commandId", id)
	}
}

// SetupWithManager registers the lifecycle as a manager Runnable.
func (r *AgentReconciler) SetupWithManager(mgr manager.Manager) error {
	return mgr.Add(r)
}

var _ manager.Runnable = (*AgentReconciler)(nil)
