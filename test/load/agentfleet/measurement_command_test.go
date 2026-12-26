package agentfleet

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/anypb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/7K-Inari/inari-agent/internal/command"
	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
)

type blockingCommandJournal struct {
	delegate command.Journal
	entered  chan struct{}
	release  chan struct{}
}

func (j *blockingCommandJournal) Load(ctx context.Context) (map[string]*agentv1.CommandAck, error) {
	return j.delegate.Load(ctx)
}
func (j *blockingCommandJournal) Record(ctx context.Context, ack *agentv1.CommandAck) error {
	j.entered <- struct{}{}
	select {
	case <-j.release:
		return j.delegate.Record(ctx, ack)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func newCommandTestMeasurement(summary *AgentSummary, ledger *ExecutionLedger) (*Measurement, *measurementTestClock) {
	now := time.Date(2026, 12, 25, 2, 0, 0, 0, time.UTC)
	clock := &measurementTestClock{now: now}
	m := newMeasurement(testMeasurementIdentity(), func() []AgentSummary {
		out := *summary
		out.CommandEffects, out.UniqueCommands, out.DuplicateEffects = ledger.Summary()
		return []AgentSummary{out}
	})
	m.now = clock.Now
	m.afterFunc = clock.AfterFunc
	return m, clock
}

func commandResultEvent(t *testing.T, ack *agentv1.CommandAck, eventType agentv1.EventType) *agentv1.Event {
	t.Helper()
	payload, err := anypb.New(ack)
	if err != nil {
		t.Fatal(err)
	}
	return &agentv1.Event{EventId: "ack-" + ack.CommandId, Type: agentv1.EventTypeString(eventType), Payload: payload}
}

func TestAcceptedCommandJournalAndTerminalResultQuiesceAfterG1(t *testing.T) {
	for _, test := range []struct {
		name      string
		result    agentv1.CommandResult
		eventType agentv1.EventType
	}{
		{name: "ACK", result: agentv1.CommandResult_COMMAND_RESULT_APPLIED, eventType: agentv1.EventType_EVENT_TYPE_COMMAND_ACK},
		{name: "NACK", result: agentv1.CommandResult_COMMAND_RESULT_FAILED, eventType: agentv1.EventType_EVENT_TYPE_COMMAND_NACK},
	} {
		t.Run(test.name, func(t *testing.T) {
			summary := AgentSummary{ClusterID: "cluster-1", Messages: map[string]int64{}, Bytes: map[string]int64{}}
			ledger := NewExecutionLedger(0)
			m, clock := newCommandTestMeasurement(&summary, ledger)
			arm := testArmRequest(clock.Now())
			if _, err := m.Arm(arm); err != nil {
				t.Fatal(err)
			}
			clock.Fire(t, 0)

			kube := fake.NewSimpleClientset()
			realJournal := command.NewConfigMapJournal(kube, simulatorNamespace, "journal")
			blocked := &blockingCommandJournal{delegate: realJournal, entered: make(chan struct{}, 1), release: make(chan struct{})}
			var releaseOnce sync.Once
			releaseJournal := func() { releaseOnce.Do(func() { close(blocked.release) }) }
			defer releaseJournal()
			dispatcher := command.NewDispatcher()
			measuredJournal := &measurementCommandJournal{delegate: blocked, measurement: m, agent: "cluster-1"}
			if err := dispatcher.AttachJournal(context.Background(), measuredJournal); err != nil {
				t.Fatal(err)
			}
			baseHandler := ledger.Handler("cluster-1")
			dispatcher.Register(agentv1.EventType_EVENT_TYPE_INVOKE_ACTION, func(ctx context.Context, ev *agentv1.Event) (agentv1.CommandResult, string, error) {
				_, message, err := baseHandler(ctx, ev)
				return test.result, message, err
			})
			handler := &measurementCommandHandler{delegate: dispatcher, measurement: m, agent: "cluster-1", effects: ledger.Summary}
			invoke := invokeEvent(t, "command-"+strings.ToLower(test.name))
			type handlerResult struct {
				ack *agentv1.CommandAck
				err error
			}
			resultCh := make(chan handlerResult, 1)
			go func() {
				ack, err := handler.HandleEvent(context.Background(), invoke)
				resultCh <- handlerResult{ack: ack, err: err}
			}()
			<-blocked.entered
			clock.Advance(time.Second)
			status, err := m.closeProduction(MeasurementStopRequest{SchemaVersion: MeasurementSchemaVersion, RunID: arm.RunID, GenerationID: arm.GenerationID})
			if err != nil {
				t.Fatal(err)
			}
			if status.State != MeasurementQuiescing || status.C1 != nil || status.Pending["command"] != 1 || status.Pending["journal"] != 1 {
				t.Fatalf("close during journal = %+v", status)
			}
			releaseJournal()
			result := <-resultCh
			if result.err != nil || result.ack.Result != test.result {
				t.Fatalf("handler result = %+v, %v", result.ack, result.err)
			}
			if status := m.Status(); status.C1 != nil || status.Pending["command"] != 1 {
				t.Fatalf("handler return completed command before terminal result: %+v", status)
			}

			resultEvent := commandResultEvent(t, result.ack, test.eventType)
			send, err := m.beginSend(context.Background(), "cluster-1", resultEvent)
			if err != nil {
				t.Fatalf("accepted terminal result was rejected: %v", err)
			}
			resultEvent.Sequence = 1
			m.finishSend(send, resultEvent, 20, nil, func() {
				summary.Messages[protocolEventFamily(resultEvent.Type)]++
				summary.Bytes[protocolEventFamily(resultEvent.Type)] += 20
			})
			if status := m.Status(); status.C1 != nil {
				t.Fatal("C1 captured before terminal transport handoff")
			}
			m.observeWireEvent("cluster-1", resultEvent)
			status = m.Status()
			if !status.Finality || status.C1 == nil {
				t.Fatalf("final command status = %+v", status)
			}
			if got := status.C1.Agents[0].Messages[protocolEventFamily(resultEvent.Type)]; got != 1 {
				t.Fatalf("terminal messages = %d, want 1", got)
			}
			if status.C1.Agents[0].CommandEffects != 1 || status.Completed["command"] != 1 || status.Completed["journal"] != 1 || status.Completed["send"] != 1 {
				t.Fatalf("command reconciliation = %+v", status)
			}
			stored, err := kube.CoreV1().ConfigMaps(simulatorNamespace).Get(context.Background(), "journal", metav1.GetOptions{})
			if err != nil || len(stored.Data) != 1 {
				t.Fatalf("durable journal = %+v, %v", stored.Data, err)
			}
		})
	}
}

func TestGenuinelyNewPostG1CommandDoesNotReachRealDispatcher(t *testing.T) {
	summary := AgentSummary{ClusterID: "cluster-1", Messages: map[string]int64{}, Bytes: map[string]int64{}}
	ledger := NewExecutionLedger(0)
	m, clock := newCommandTestMeasurement(&summary, ledger)
	arm := testArmRequest(clock.Now())
	if _, err := m.Arm(arm); err != nil {
		t.Fatal(err)
	}
	clock.Fire(t, 0)
	clock.Advance(time.Second)
	if _, err := m.closeProduction(MeasurementStopRequest{SchemaVersion: MeasurementSchemaVersion, RunID: arm.RunID, GenerationID: arm.GenerationID}); err != nil {
		t.Fatal(err)
	}
	dispatcher := command.NewDispatcher()
	dispatcher.Register(agentv1.EventType_EVENT_TYPE_INVOKE_ACTION, ledger.Handler("cluster-1"))
	handler := &measurementCommandHandler{delegate: dispatcher, measurement: m, agent: "cluster-1", effects: ledger.Summary}
	if _, err := handler.HandleEvent(context.Background(), invokeEvent(t, "post-g1")); err == nil {
		t.Fatal("post-G1 command passed")
	}
	if got := ledger.Total(); got != 0 {
		t.Fatalf("post-G1 real handler effects = %d, want 0", got)
	}
	status := m.Status()
	if status.Finality || status.Rejected["command"] != 1 {
		t.Fatalf("post-G1 command status = %+v", status)
	}
}
