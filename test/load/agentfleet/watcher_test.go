package agentfleet

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/7K-Inari/inari-agent/internal/capability"
	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
)

func TestCapabilitySchemasAreSharedAsImmutableObjects(t *testing.T) {
	spec := CapabilitySpec{Kind: "crd", Name: "widgets.example.io", ManagementMode: "observe-only", Schema: json.RawMessage(`{"type":"object"}`), UIHints: json.RawMessage(`{"icon":"widget"}`)}
	first, err := capabilityFromSpec(spec)
	if err != nil {
		t.Fatal(err)
	}
	second, err := capabilityFromSpec(spec)
	if err != nil {
		t.Fatal(err)
	}
	if first.Schema != second.Schema || first.UiHints != second.UiHints {
		t.Fatal("identical schema/UI hints were parsed into separate objects")
	}
	watcher := &SyntheticWatcher{source: capability.SourceCRD, period: time.Hour, items: []*agentv1.Capability{first}}
	out, err := watcher.Start(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got := <-out; got != first {
		t.Fatal("synthetic watcher deep-cloned an immutable capability")
	}
}

func TestSyntheticWatcherUsesRealAggregatorForIncrementalAndFullSync(t *testing.T) {
	specs := []CapabilitySpec{{
		Kind: "crd", Group: "example.io", Name: "widgets.example.io", Version: "v1",
		Schema: json.RawMessage(`{"type":"object"}`), ManagementMode: "observe-only",
	}}
	watchers, err := NewSyntheticWatchers(specs, 15*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if len(watchers) != 1 || watchers[0].Source() != capability.SourceCRD {
		t.Fatalf("unexpected watchers: %#v", watchers)
	}
	client := &fakeStreamClient{events: make(chan *agentv1.Event)}
	agg := capability.NewAggregator("org:e2e", "cluster-1", client, watchers)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = agg.Run(ctx) }()

	waitForEvents(t, client, 2)
	updates := capabilityUpdates(t, client.sentEvents())
	if updates[0].FullSync || updates[1].FullSync {
		t.Fatal("scheduled watcher emissions must be incremental")
	}
	if updates[0].Capabilities[0].Kind != agentv1.CapabilityKind_CAPABILITY_KIND_CRD {
		t.Fatalf("kind = %s", updates[0].Capabilities[0].Kind)
	}
	if err := agg.ReplayFullState(ctx); err != nil {
		t.Fatal(err)
	}
	updates = capabilityUpdates(t, client.sentEvents())
	last := updates[len(updates)-1]
	if !last.FullSync || len(last.Capabilities) != 0 {
		t.Fatalf("last replay chunk = full=%v items=%d, want empty terminal full sync", last.FullSync, len(last.Capabilities))
	}
}

func TestSyntheticWatcherCloseKeepsAggregatorAliveUntilRunCancellation(t *testing.T) {
	closed := make(chan struct{})
	watcher := &SyntheticWatcher{
		source: capability.SourceCRD, period: time.Hour, productionClosed: closed,
		items: []*agentv1.Capability{{Kind: agentv1.CapabilityKind_CAPABILITY_KIND_CRD, Name: "widgets.example.io"}},
	}
	ctx, cancel := context.WithCancel(context.Background())
	out, err := watcher.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-out:
	case <-time.After(time.Second):
		t.Fatal("initial watcher item was not emitted")
	}
	close(closed)
	select {
	case _, ok := <-out:
		if !ok {
			t.Fatal("production close terminated aggregator input before run cancellation")
		}
		t.Fatal("new watcher item was emitted after production close")
	default:
	}
	cancel()
	select {
	case _, ok := <-out:
		if ok {
			t.Fatal("unexpected item after run cancellation")
		}
	case <-time.After(time.Second):
		t.Fatal("watcher did not stop after run cancellation")
	}
}

func waitForEvents(t *testing.T, client *fakeStreamClient, n int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if len(client.sentEvents()) >= n {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("got %d events, want at least %d", len(client.sentEvents()), n)
}
