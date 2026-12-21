package agentfleet

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c" //nolint:staticcheck // Connect bidi tests use the production h2c transport.
	"google.golang.org/protobuf/types/known/anypb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/7K-Inari/inari-agent/internal/command"
	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
	"github.com/7K-Inari/inari-api/gen/go/inari/agent/v1/agentv1connect"
)

// fakeStreamClient is shared with watcher tests and mirrors the production
// stream.Client surface used by the real aggregator.
type fakeStreamClient struct {
	mu     sync.Mutex
	sent   []*agentv1.Event
	events chan *agentv1.Event
}

func (f *fakeStreamClient) Run(context.Context) error { return nil }
func (f *fakeStreamClient) Send(_ context.Context, ev *agentv1.Event) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sent = append(f.sent, ev)
	return nil
}
func (f *fakeStreamClient) Events() <-chan *agentv1.Event { return f.events }
func (f *fakeStreamClient) sentEvents() []*agentv1.Event {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*agentv1.Event(nil), f.sent...)
}

func capabilityUpdates(t *testing.T, events []*agentv1.Event) []*agentv1.CapabilityUpdate {
	t.Helper()
	var out []*agentv1.CapabilityUpdate
	for _, ev := range events {
		var upd agentv1.CapabilityUpdate
		if ev.Payload == nil || !ev.Payload.MessageIs(&upd) {
			continue
		}
		if err := ev.Payload.UnmarshalTo(&upd); err != nil {
			t.Fatal(err)
		}
		out = append(out, &upd)
	}
	return out
}

func invokeEvent(t *testing.T, id string) *agentv1.Event {
	t.Helper()
	payload, err := anypb.New(&agentv1.InvokeAction{CommandId: id, Action: "load-sync"})
	if err != nil {
		t.Fatal(err)
	}
	return &agentv1.Event{EventId: "event-" + id, Type: agentv1.EventTypeString(agentv1.EventType_EVENT_TYPE_INVOKE_ACTION), Payload: payload}
}

func TestCommandDispatcherSuppressesDuplicateEffectsAcrossJournalReplay(t *testing.T) {
	ctx := context.Background()
	kube := fake.NewSimpleClientset()
	journal := command.NewConfigMapJournal(kube, "inari-system", "inari-agent-command-journal")
	ledger := NewExecutionLedger(20 * time.Millisecond)
	newDispatcher := func() *command.Dispatcher {
		d := command.NewDispatcher()
		if err := d.AttachJournal(ctx, journal); err != nil {
			t.Fatal(err)
		}
		d.Register(agentv1.EventType_EVENT_TYPE_INVOKE_ACTION, ledger.Handler("cluster-1"))
		return d
	}

	start := time.Now()
	ack, err := newDispatcher().HandleEvent(ctx, invokeEvent(t, "command-1"))
	if err != nil || ack.Result != agentv1.CommandResult_COMMAND_RESULT_APPLIED {
		t.Fatalf("first ack = %+v, err = %v", ack, err)
	}
	if time.Since(start) < 15*time.Millisecond {
		t.Fatal("configured apply latency was not used")
	}
	if got := ledger.Count("command-1"); got != 1 {
		t.Fatalf("execution count = %d, want 1", got)
	}

	if _, err := newDispatcher().HandleEvent(ctx, invokeEvent(t, "command-1")); err != nil {
		t.Fatal(err)
	}
	if got := ledger.Count("command-1"); got != 1 || ledger.Total() != 1 {
		t.Fatalf("duplicate caused effects: byID=%d total=%d", got, ledger.Total())
	}

	cm, err := kube.CoreV1().ConfigMaps("inari-system").Get(ctx, "inari-agent-command-journal", metav1.GetOptions{})
	if err != nil || len(cm.Data) != 1 {
		t.Fatalf("durable journal = %#v, err=%v", cm, err)
	}
}

type roundTripGateway struct {
	agentv1connect.UnimplementedEventStreamServiceHandler
	acks   chan *agentv1.CommandAck
	events chan *agentv1.Event
}

func (g *roundTripGateway) Connect(ctx context.Context, stream agentv1connect.EventStreamServiceConnectServerStream) error {
	info, _ := connect.CallInfoForServerContext(ctx)
	if got := info.RequestHeader().Get("Authorization"); got != "Bearer test-token" {
		return connect.Errorf(connect.CodeUnauthenticated, "unexpected bearer token")
	}
	first, err := stream.Receive()
	if err != nil {
		return err
	}
	var hs agentv1.HandshakeRequest
	if first.Event == nil || first.Event.Payload == nil || !first.Event.Payload.MessageIs(&hs) {
		return connect.Errorf(connect.CodeInvalidArgument, "missing handshake")
	}
	hsPayload, _ := anypb.New(&agentv1.HandshakeResponse{SessionId: "round-trip", ServerContractVersions: "inari.agent.v1", ResyncRequired: true})
	if err := stream.Send(&agentv1.ConnectResponse{Event: &agentv1.Event{EventId: "handshake", Type: "inari.agent.handshake.v1", Payload: hsPayload}}); err != nil {
		return err
	}
	// Two deliveries of one command must produce two real ACKs but only one
	// synthetic effect. The resync flag simultaneously exercises full replay.
	commandPayload, _ := anypb.New(&agentv1.InvokeAction{CommandId: "round-trip-command", Action: "load-sync"})
	for i := 0; i < 2; i++ {
		if err := stream.Send(&agentv1.ConnectResponse{Event: &agentv1.Event{
			EventId: "round-trip-command", Type: agentv1.EventTypeString(agentv1.EventType_EVENT_TYPE_INVOKE_ACTION), Payload: commandPayload,
		}}); err != nil {
			return err
		}
	}
	for {
		req, err := stream.Receive()
		if err != nil {
			return nil
		}
		if req.Event == nil {
			continue
		}
		g.events <- req.Event
		switch agentv1.EventTypeFromString(req.Event.Type) {
		case agentv1.EventType_EVENT_TYPE_COMMAND_ACK, agentv1.EventType_EVENT_TYPE_COMMAND_NACK:
			var ack agentv1.CommandAck
			if err := req.Event.Payload.UnmarshalTo(&ack); err != nil {
				return err
			}
			g.acks <- &ack
		}
		select {
		case <-ctx.Done():
			return nil
		default:
		}
	}
}

func TestRealOAuth2ConnectResyncAndDuplicateACKRoundTrip(t *testing.T) {
	gateway := &roundTripGateway{acks: make(chan *agentv1.CommandAck, 2), events: make(chan *agentv1.Event, 32)}
	mux := http.NewServeMux()
	mux.HandleFunc("/token", func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		clientID, secret, ok := r.BasicAuth()
		if !ok {
			clientID, secret = r.Form.Get("client_id"), r.Form.Get("client_secret")
		}
		if clientID != "cluster-cluster-1" || secret != "mounted-secret" || r.Form.Get("grant_type") != "client_credentials" {
			t.Errorf("unexpected client-credentials request")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"access_token":"test-token","token_type":"Bearer","expires_in":60}`)
	})
	rpc := connect.NewServer()
	agentv1connect.RegisterEventStreamServiceHandler(rpc, gateway)
	connecthttp.Mount(mux, rpc)
	srv := httptest.NewUnstartedServer(mux)
	//nolint:staticcheck // Keep the production h2c transport until stdlib bidi behavior is verified.
	srv.Config.Handler = h2c.NewHandler(mux, &http2.Server{})
	srv.Start()
	defer srv.Close()

	spec := RuntimeSpec{
		Agent: AgentSpec{
			TenantID: "org:e2e", ClusterID: "cluster-1",
			Capabilities: []CapabilitySpec{{Kind: "crd", Group: "example.io", Name: "widgets.example.io", Version: "v1", ManagementMode: "observe-only"}},
			Statuses:     []StatusSpec{{Resource: ResourceRefSpec{Kind: "Application", Name: "inari-one", Namespace: "argocd"}, Health: "healthy", Sync: "synced"}},
		},
		Identity: Identity{TenantID: "org:e2e", ClusterID: "cluster-1", ClientID: "cluster-cluster-1", ClientSecret: "mounted-secret", TokenURL: srv.URL + "/token", ControlPlane: srv.URL},
	}
	agent, err := NewSimulatedAgent(spec, RuntimeOptions{ApplyLatency: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer agent.Stop()
	go func() { _ = agent.Run(ctx) }()

	for i := 0; i < 2; i++ {
		select {
		case ack := <-gateway.acks:
			if ack.CommandId != "round-trip-command" || ack.Result != agentv1.CommandResult_COMMAND_RESULT_APPLIED {
				t.Fatalf("ack %d = %+v", i, ack)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for real ACK %d", i)
		}
	}
	if got := agent.Ledger.Count("round-trip-command"); got != 1 {
		t.Fatalf("duplicate wire deliveries caused %d effects, want 1", got)
	}
	if got := agent.Observation.Summary().FreshTokens; got < 1 {
		t.Fatalf("fresh token count = %d, want at least 1", got)
	}
	agent.Stop()
	cancel()
	sawTerminal := false
	sawStatusSnapshot := false
	for !sawTerminal || !sawStatusSnapshot {
		select {
		case ev := <-gateway.events:
			if agentv1.EventTypeFromString(ev.Type) == agentv1.EventType_EVENT_TYPE_STATUS_UPDATE {
				sawStatusSnapshot = true
			}
			updates := capabilityUpdates(t, []*agentv1.Event{ev})
			for _, upd := range updates {
				if upd.FullSync && len(upd.Capabilities) == 0 {
					sawTerminal = true
				}
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("round trip incomplete: terminal full sync=%t status snapshot=%t", sawTerminal, sawStatusSnapshot)
		}
	}
}
