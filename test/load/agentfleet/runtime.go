package agentfleet

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"connectrpc.com/connect/v2/connecthttp"
	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/metadata"

	"github.com/7K-Inari/inari-agent/internal/capability"
	"github.com/7K-Inari/inari-agent/internal/command"
	"github.com/7K-Inari/inari-agent/internal/controller"
	"github.com/7K-Inari/inari-agent/internal/registration"
	"github.com/7K-Inari/inari-agent/internal/stream"
	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
)

const simulatorNamespace = "inari-system"

// RuntimeOptions controls synthetic behavior while leaving protocol code real.
type RuntimeOptions struct {
	CapabilityInterval  time.Duration
	StatusInterval      time.Duration
	ApplyLatency        time.Duration
	SendTimeout         time.Duration
	Kube                kubernetes.Interface
	Ledger              *ExecutionLedger
	Observation         *Observation
	Measurement         *Measurement
	HTTPClientDecorator func(connecthttp.HTTPClient) connecthttp.HTTPClient
}

// SimulatedAgent owns one real reconciler lifecycle. The fake client is kept
// across reconnects so the real ConfigMapJournal exercises durable replay.
type SimulatedAgent struct {
	Spec        RuntimeSpec
	Observation *Observation
	Ledger      *ExecutionLedger
	measurement *Measurement

	opts       RuntimeOptions
	kube       kubernetes.Interface
	reconciler *controller.AgentReconciler
	producer   *Producer

	mu      sync.Mutex
	cancel  context.CancelFunc
	done    chan struct{}
	running bool
	stream  *ObservedClient
}

func NewSimulatedAgent(spec RuntimeSpec, opts RuntimeOptions) (*SimulatedAgent, error) {
	if spec.Agent.TenantID == "" || spec.Agent.ClusterID == "" || spec.Identity.ClusterID != spec.Agent.ClusterID {
		return nil, errors.New("agentfleet: invalid runtime identity")
	}
	if spec.Identity.ClientSecret == "" || spec.Identity.ClientID == "" || spec.Identity.TokenURL == "" || spec.Identity.ControlPlane == "" {
		return nil, errors.New("agentfleet: incomplete runtime credential")
	}
	obs := opts.Observation
	if obs == nil {
		obs = NewObservation(spec.Agent.ClusterID)
	}
	ledger := opts.Ledger
	if ledger == nil {
		ledger = NewExecutionLedger(opts.ApplyLatency)
	}
	kube := opts.Kube
	if kube == nil {
		var err error
		kube, err = newFakeAgentKube(spec.Identity)
		if err != nil {
			return nil, err
		}
	}
	watchers, err := NewSyntheticWatchers(spec.Agent.Capabilities, opts.CapabilityInterval)
	if err != nil {
		return nil, err
	}
	if opts.Measurement != nil {
		for _, watcher := range watchers {
			watcher.(*SyntheticWatcher).productionClosed = opts.Measurement.ProductionClosed()
		}
	}
	dispatcher := command.NewDispatcher()
	var journal command.Journal = command.NewConfigMapJournal(kube, simulatorNamespace, "inari-agent-command-journal")
	if opts.Measurement != nil {
		journal = &measurementCommandJournal{delegate: journal, measurement: opts.Measurement, agent: spec.Agent.ClusterID}
	}
	if err := dispatcher.AttachJournal(context.Background(), journal); err != nil {
		return nil, err
	}
	dispatcher.Register(agentv1.EventType_EVENT_TYPE_INVOKE_ACTION, ledger.Handler(spec.Agent.ClusterID))

	a := &SimulatedAgent{Spec: spec, Observation: obs, Ledger: ledger, measurement: opts.Measurement, opts: opts, kube: kube}
	a.producer = NewProducer(spec.Agent.ClusterID, nil, spec.Agent.Statuses, spec.Agent.Addons, opts.SendTimeout)
	var handler command.Handler = dispatcher
	if opts.Measurement != nil {
		handler = &measurementCommandHandler{delegate: dispatcher, measurement: opts.Measurement, agent: spec.Agent.ClusterID, effects: ledger.Summary}
	}
	a.reconciler = &controller.AgentReconciler{
		Log:             logr.Discard(),
		SystemNamespace: simulatorNamespace,
		Kube:            kube,
		SecretReader:    &registration.KubeSecretReader{Client: kube, PollInterval: time.Millisecond, PollTimeout: time.Second},
		NewWatchers: func(kubernetes.Interface, dynamic.Interface, metadata.Interface) []capability.Watcher {
			return watchers
		},
		Handler: handler,
	}
	a.reconciler.NewStreamClient = a.newStreamClient
	return a, nil
}

func newFakeAgentKube(identity Identity) (kubernetes.Interface, error) {
	registrationCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "inari-agent-registration", Namespace: simulatorNamespace},
		Data: map[string]string{
			"tenant-id": identity.TenantID, "cluster-id": identity.ClusterID,
			"client-id": identity.ClientID, "token-url": identity.TokenURL,
			"control-plane": identity.ControlPlane,
			"secret-store":  "agentfleet", "secret-name": "inari-agent-oidc-client",
			"secret-namespace": simulatorNamespace, "secret-key": "client-secret",
		},
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "inari-agent-oidc-client", Namespace: simulatorNamespace},
		Data:       map[string][]byte{"client-secret": []byte(identity.ClientSecret)},
	}
	return fake.NewSimpleClientset(registrationCM, secret), nil
}

func (a *SimulatedAgent) newStreamClient(creds *registration.Credentials, clientSecret string, checksum func() string) stream.Client {
	a.Observation.mu.Lock()
	a.Observation.stopping = false
	a.Observation.mu.Unlock()
	token := &ObservedTokenSource{
		Delegate:    &stream.OAuth2TokenSource{TokenURL: creds.TokenURL, ClientID: creds.ClientID, ClientSecret: clientSecret},
		Observation: a.Observation,
	}
	realClient := stream.NewConnectClient(creds.ControlPlane, token, "agentfleet-v1", creds.TenantID, checksum)
	if a.measurement != nil {
		realClient.HTTPClient = newWireObservingHTTPClient(realClient.HTTPClient, &measurementWireSink{measurement: a.measurement, agent: a.Spec.Agent.ClusterID})
		if a.opts.HTTPClientDecorator != nil {
			realClient.HTTPClient = a.opts.HTTPClientDecorator(realClient.HTTPClient)
		}
	}
	observed := &ObservedClient{client: realClient, observation: a.Observation, measurement: a.measurement, agent: a.Spec.Agent.ClusterID}
	observed.onConnected = func(connected bool) {
		if connected {
			go func() {
				ctx := context.Background()
				if observed.measurement != nil {
					producerCtx, finish, err := observed.measurement.beginProducer(ctx, a.Spec.Agent.ClusterID)
					if err != nil {
						return
					}
					ctx = producerCtx
					defer finish()
				}
				_ = a.producer.Snapshot(ctx)
			}()
		}
	}
	a.producer.SetClient(observed)
	a.mu.Lock()
	a.stream = observed
	a.mu.Unlock()
	return observed
}

// Run blocks in the real AgentReconciler. Stop/Run may be used to cycle this
// agent while retaining its fake Kubernetes registration and command journal.
func (a *SimulatedAgent) Run(ctx context.Context) error {
	a.mu.Lock()
	if a.running {
		a.mu.Unlock()
		return errors.New("agentfleet: agent already running")
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	a.cancel, a.done, a.running = cancel, done, true
	a.mu.Unlock()

	if a.opts.StatusInterval > 0 {
		go a.runProducer(runCtx)
	}
	err := a.reconciler.Start(runCtx)
	cancel()
	a.mu.Lock()
	a.running = false
	close(done)
	a.mu.Unlock()
	return err
}

func (a *SimulatedAgent) runProducer(ctx context.Context) {
	ticker := time.NewTicker(a.opts.StatusInterval)
	defer ticker.Stop()
	var productionClosed <-chan struct{}
	if a.measurement != nil {
		productionClosed = a.measurement.ProductionClosed()
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-productionClosed:
			return
		case <-ticker.C:
			if a.measurement != nil {
				select {
				case <-productionClosed:
					return
				default:
				}
			}
			a.mu.Lock()
			ready := a.stream != nil
			a.mu.Unlock()
			if ready {
				producerCtx := ctx
				finish := func() {}
				if a.measurement != nil {
					var err error
					producerCtx, finish, err = a.measurement.beginProducer(ctx, a.Spec.Agent.ClusterID)
					if err != nil {
						return
					}
				}
				_ = a.producer.Tick(producerCtx)
				finish()
			}
		}
	}
}

func (a *SimulatedAgent) Stop() {
	a.mu.Lock()
	cancel, done := a.cancel, a.done
	a.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
}

func (a *SimulatedAgent) Summary() AgentSummary {
	summary := a.Observation.Summary()
	summary.CommandEffects, summary.UniqueCommands, summary.DuplicateEffects = a.Ledger.Summary()
	return summary
}

func (a *SimulatedAgent) String() string {
	return fmt.Sprintf("agentfleet(%s)", a.Spec.Agent.ClusterID)
}
