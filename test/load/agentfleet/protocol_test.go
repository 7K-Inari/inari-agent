package agentfleet

import (
	"context"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/anypb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
	"github.com/7K-Inari/inari-agent/internal/command"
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
