package agentfleet

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c" //nolint:staticcheck // Match the production ConnectClient h2c transport.
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
	"github.com/7K-Inari/inari-api/gen/go/inari/agent/v1/agentv1connect"
)

type protocolWireGate struct {
	enabled     atomic.Bool
	entered     chan struct{}
	release     chan struct{}
	releaseOnce sync.Once
}

func newProtocolWireGate() *protocolWireGate {
	return &protocolWireGate{entered: make(chan struct{}, 1), release: make(chan struct{})}
}
func (g *protocolWireGate) observeWireEvent(ev *agentv1.Event) {
	if ev.Sequence > 0 && g.enabled.CompareAndSwap(true, false) {
		g.entered <- struct{}{}
		<-g.release
	}
}
func (g *protocolWireGate) observeWireError(error) {}
func (g *protocolWireGate) Open()                  { g.releaseOnce.Do(func() { close(g.release) }) }
func (g *protocolWireGate) Decorator(delegate connecthttp.HTTPClient) connecthttp.HTTPClient {
	return roundTripHTTPClientFunc(func(req *http.Request) (*http.Response, error) {
		if req.Body != nil && req.URL != nil && req.URL.Path == agentv1connect.EventStreamServiceConnectProcedure {
			clone := new(http.Request)
			*clone = *req
			clone.Body = &wireObservingBody{delegate: req.Body, sink: g}
			req = clone
		}
		return delegate.Do(req)
	})
}

type controlledMeasurementGateway struct {
	agentv1connect.UnimplementedEventStreamServiceHandler
	received chan *agentv1.Event
	commands chan *agentv1.Event
	stages   chan string
}

func (g *controlledMeasurementGateway) Connect(ctx context.Context, eventStream agentv1connect.EventStreamServiceConnectServerStream) error {
	g.stages <- "connect"
	info, _ := connect.CallInfoForServerContext(ctx)
	if got := info.RequestHeader().Get("Authorization"); got != "Bearer test-token" {
		return connect.Errorf(connect.CodeUnauthenticated, "unexpected bearer token")
	}
	first, err := eventStream.Receive()
	if err != nil {
		return err
	}
	var handshake agentv1.HandshakeRequest
	if first.Event == nil || first.Event.Payload == nil || first.Event.Payload.UnmarshalTo(&handshake) != nil {
		return connect.Errorf(connect.CodeInvalidArgument, "missing handshake")
	}
	g.stages <- "handshake"
	response, _ := anypb.New(&agentv1.HandshakeResponse{SessionId: "closed-generation"})
	if err := eventStream.Send(&agentv1.ConnectResponse{Event: &agentv1.Event{EventId: "handshake", Type: "inari.agent.handshake.v1", Payload: response}}); err != nil {
		return err
	}
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case command := <-g.commands:
				if command != nil {
					_ = eventStream.Send(&agentv1.ConnectResponse{Event: command})
				}
			}
		}
	}()
	for {
		request, err := eventStream.Receive()
		if err != nil {
			g.stages <- "receive-error:" + err.Error()
			return nil
		}
		if request.Event != nil && request.Event.Sequence > 0 {
			g.stages <- "event:" + request.Event.Type
			g.received <- proto.Clone(request.Event).(*agentv1.Event)
		}
	}
}

type protocolMeasurementHarness struct {
	agent       *SimulatedAgent
	measurement *Measurement
	clock       *measurementTestClock
	gateway     *controlledMeasurementGateway
	gate        *protocolWireGate
	pending     []*agentv1.Event
}

func newProtocolMeasurementHarness(t *testing.T) *protocolMeasurementHarness {
	t.Helper()
	gateway := &controlledMeasurementGateway{received: make(chan *agentv1.Event, 64), commands: make(chan *agentv1.Event, 4), stages: make(chan string, 16)}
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
			t.Errorf("unexpected token request")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"access_token":"test-token","token_type":"Bearer","expires_in":60}`)
	})
	rpc := connect.NewServer()
	agentv1connect.RegisterEventStreamServiceHandler(rpc, gateway)
	connecthttp.Mount(mux, rpc)
	server := httptest.NewUnstartedServer(mux)
	//nolint:staticcheck // Match the production h2c transport.
	server.Config.Handler = h2c.NewHandler(mux, &http2.Server{})
	server.Start()

	gate := newProtocolWireGate()
	now := time.Date(2026, 12, 25, 2, 0, 0, 0, time.UTC)
	clock := &measurementTestClock{now: now}
	measurement := newMeasurement(testMeasurementIdentity(), nil)
	measurement.now = clock.Now
	measurement.afterFunc = clock.AfterFunc
	spec := RuntimeSpec{
		Agent: AgentSpec{
			TenantID: "org:e2e", ClusterID: "cluster-1",
			Capabilities: []CapabilitySpec{{Kind: "crd", Group: "example.io", Name: "widgets.example.io", Version: "v1", ManagementMode: "observe-only"}},
			Statuses:     []StatusSpec{{Resource: ResourceRefSpec{Kind: "Application", Name: "one"}, Health: "healthy"}},
		},
		Identity: Identity{TenantID: "org:e2e", ClusterID: "cluster-1", ClientID: "cluster-cluster-1", ClientSecret: "mounted-secret", TokenURL: server.URL + "/token", ControlPlane: server.URL},
	}
	agent, err := NewSimulatedAgent(spec, RuntimeOptions{Measurement: measurement, SendTimeout: time.Second, HTTPClientDecorator: gate.Decorator})
	if err != nil {
		server.Close()
		t.Fatal(err)
	}
	measurement.snapshotter = func() []AgentSummary { return []AgentSummary{agent.Summary()} }
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- agent.Run(ctx) }()
	harness := &protocolMeasurementHarness{agent: agent, measurement: measurement, clock: clock, gateway: gateway, gate: gate}
	t.Cleanup(func() {
		gate.Open()
		agent.Stop()
		cancel()
		server.Close()
		select {
		case err := <-runDone:
			if err != nil && !strings.Contains(err.Error(), "context canceled") {
				t.Errorf("agent Run = %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Error("agent Run did not stop")
		}
	})

	for _, family := range []agentv1.EventType{agentv1.EventType_EVENT_TYPE_CAPABILITY_UPDATE, agentv1.EventType_EVENT_TYPE_STATUS_UPDATE} {
		harness.waitForEvent(t, func(ev *agentv1.Event) bool { return agentv1.EventTypeFromString(ev.Type) == family })
	}
	waitForMeasurementCondition(t, "warmup quiescence", func() bool { return len(measurement.Status().Pending) == 0 })
	return harness
}

func (h *protocolMeasurementHarness) armAndStart(t *testing.T) MeasurementArmRequest {
	t.Helper()
	arm := testArmRequest(h.clock.Now())
	if status, err := h.measurement.Arm(arm); err != nil || status.State != MeasurementArmed {
		t.Fatalf("Arm = %+v, %v", status, err)
	}
	h.clock.Fire(t, 0)
	return arm
}

func (h *protocolMeasurementHarness) waitForEvent(t *testing.T, match func(*agentv1.Event) bool) *agentv1.Event {
	t.Helper()
	for i, event := range h.pending {
		if match(event) {
			h.pending = append(h.pending[:i], h.pending[i+1:]...)
			return event
		}
	}
	deadline := time.After(3 * time.Second)
	for {
		select {
		case event := <-h.gateway.received:
			if match(event) {
				return event
			}
			h.pending = append(h.pending, event)
		case <-deadline:
			var stages []string
			for {
				select {
				case stage := <-h.gateway.stages:
					stages = append(stages, stage)
				default:
					t.Fatalf("timed out waiting for real gateway event; pending=%+v stages=%v measurement=%+v observation=%+v", h.pending, stages, h.measurement.Status(), h.agent.Observation.Summary())
				}
			}
		}
	}
}

func waitForMeasurementCondition(t *testing.T, description string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", description)
		}
		time.Sleep(time.Millisecond)
	}
}

func invokeActionEvent(t *testing.T, commandID, action string) *agentv1.Event {
	t.Helper()
	payload, err := anypb.New(&agentv1.InvokeAction{CommandId: commandID, Action: action})
	if err != nil {
		t.Fatal(err)
	}
	return &agentv1.Event{EventId: "event-" + commandID, Type: agentv1.EventTypeString(agentv1.EventType_EVENT_TYPE_INVOKE_ACTION), Payload: payload}
}

func TestRealProtocolAcceptedInflightSendQuiescesAfterClose(t *testing.T) {
	harness := newProtocolMeasurementHarness(t)
	arm := harness.armAndStart(t)
	harness.gate.enabled.Store(true)
	event := &agentv1.Event{EventId: "accepted-send", Type: agentv1.EventTypeString(agentv1.EventType_EVENT_TYPE_STATUS_UPDATE)}
	if err := harness.agent.stream.Send(context.Background(), event); err != nil {
		t.Fatal(err)
	}
	select {
	case <-harness.gate.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("accepted frame did not reach pre-handoff gate")
	}
	harness.clock.Advance(time.Second)
	status, err := harness.measurement.closeProduction(MeasurementStopRequest{SchemaVersion: MeasurementSchemaVersion, RunID: arm.RunID, GenerationID: arm.GenerationID})
	if err != nil {
		t.Fatal(err)
	}
	if status.State != MeasurementQuiescing || status.C1 != nil {
		t.Fatalf("real enqueue produced early C1: %+v", status)
	}
	harness.gate.Open()
	harness.waitForEvent(t, func(ev *agentv1.Event) bool { return ev.EventId == event.EventId })
	status = harness.measurement.Status()
	generationMessages := status.C1.Agents[0].Messages[protocolEventFamily(event.Type)] - status.C0.Agents[0].Messages[protocolEventFamily(event.Type)]
	if !status.Finality || generationMessages != 1 || status.ActiveSeconds != 1 {
		t.Fatalf("real accepted send finality = %+v; generationMessages=%d C1=%+v eventType=%q", status, generationMessages, status.C1.Agents, event.Type)
	}
}

func TestRealProtocolAcceptedACKAndNACKQuiesceAfterClose(t *testing.T) {
	for _, test := range []struct {
		name      string
		action    string
		eventType agentv1.EventType
		result    agentv1.CommandResult
	}{
		{name: "ACK", action: "load-sync", eventType: agentv1.EventType_EVENT_TYPE_COMMAND_ACK, result: agentv1.CommandResult_COMMAND_RESULT_APPLIED},
		{name: "NACK", action: "load-sync-nack", eventType: agentv1.EventType_EVENT_TYPE_COMMAND_NACK, result: agentv1.CommandResult_COMMAND_RESULT_FAILED},
	} {
		t.Run(test.name, func(t *testing.T) {
			harness := newProtocolMeasurementHarness(t)
			arm := harness.armAndStart(t)
			harness.gate.enabled.Store(true)
			commandID := "command-" + strings.ToLower(test.name)
			harness.gateway.commands <- invokeActionEvent(t, commandID, test.action)
			select {
			case <-harness.gate.entered:
			case <-time.After(3 * time.Second):
				t.Fatal("terminal result did not reach pre-handoff gate")
			}
			harness.clock.Advance(time.Second)
			status, err := harness.measurement.closeProduction(MeasurementStopRequest{SchemaVersion: MeasurementSchemaVersion, RunID: arm.RunID, GenerationID: arm.GenerationID})
			if err != nil {
				t.Fatal(err)
			}
			if status.State != MeasurementQuiescing || status.C1 != nil || status.Pending["command"] != 1 {
				t.Fatalf("terminal result close = %+v", status)
			}
			harness.gate.Open()
			terminal := harness.waitForEvent(t, func(ev *agentv1.Event) bool { return agentv1.EventTypeFromString(ev.Type) == test.eventType })
			var ack agentv1.CommandAck
			if err := terminal.Payload.UnmarshalTo(&ack); err != nil || ack.CommandId != commandID || ack.Result != test.result {
				t.Fatalf("terminal payload = %+v, %v", &ack, err)
			}
			status = harness.measurement.Status()
			if !status.Finality || status.C1.Agents[0].Messages[protocolEventFamily(terminal.Type)] != 1 || status.C1.Agents[0].CommandEffects != 1 {
				t.Fatalf("real terminal finality = %+v", status)
			}
			journal, err := harness.agent.kube.CoreV1().ConfigMaps(simulatorNamespace).Get(context.Background(), "inari-agent-command-journal", metav1.GetOptions{})
			if err != nil || len(journal.Data) != 1 {
				t.Fatalf("real durable journal = %+v, %v", journal.Data, err)
			}
		})
	}
}

func TestRealProtocolGenuinelyNewPostG1CommandInvalidates(t *testing.T) {
	harness := newProtocolMeasurementHarness(t)
	arm := harness.armAndStart(t)
	harness.clock.Advance(time.Second)
	if _, err := harness.measurement.closeProduction(MeasurementStopRequest{SchemaVersion: MeasurementSchemaVersion, RunID: arm.RunID, GenerationID: arm.GenerationID}); err != nil {
		t.Fatal(err)
	}
	harness.gateway.commands <- invokeActionEvent(t, "post-g1", "load-sync")
	waitForMeasurementCondition(t, "post-G1 command rejection", func() bool {
		status := harness.measurement.Status()
		return status.Rejected["command"] == 1 && status.Rejected["send"] == 1
	})
	status := harness.measurement.Status()
	if status.Finality || status.State != MeasurementIncomplete || harness.agent.Ledger.Count("post-g1") != 0 {
		t.Fatalf("post-G1 real command status = %+v, effects=%d", status, harness.agent.Ledger.Count("post-g1"))
	}
}
