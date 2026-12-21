package agentfleet

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/7K-Inari/inari-agent/internal/addonscan"
	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
)

func TestProducerSerializesReconnectSnapshotsAndTicks(t *testing.T) {
	client := &fakeStreamClient{events: make(chan *agentv1.Event)}
	p := NewProducer("cluster-1", client, []StatusSpec{{
		Resource: ResourceRefSpec{Kind: "Application", Name: "inari-one"}, Health: "healthy", Sync: "synced",
	}}, nil, time.Second)
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			if err := p.Tick(context.Background()); err != nil {
				t.Error(err)
			}
		}()
		go func() {
			defer wg.Done()
			p.SetClient(client)
			if err := p.Snapshot(context.Background()); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if got := len(client.sentEvents()); got != 40 {
		t.Fatalf("concurrent emissions = %d, want 40", got)
	}
}

func TestProducerReplaysOneCompleteFiftyResourceBurstPerCycle(t *testing.T) {
	client := &fakeStreamClient{events: make(chan *agentv1.Event)}
	statuses := make([]StatusSpec, 50)
	for i := range statuses {
		statuses[i] = StatusSpec{Resource: ResourceRefSpec{Kind: "Application", Name: fmt.Sprintf("app-%d", i)}, Health: "healthy", Sync: "synced"}
	}
	producer := NewProducer("cluster-1", client, statuses, nil, time.Second)
	if err := producer.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := producer.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	events := client.sentEvents()
	if len(events) != 100 {
		t.Fatalf("two replay cycles emitted %d statuses, want 100", len(events))
	}
	ids := map[string]bool{}
	for _, event := range events {
		if ids[event.EventId] {
			t.Fatalf("duplicate replay event ID %q", event.EventId)
		}
		ids[event.EventId] = true
	}
}

func TestProducerEmitsUnchangedSnapshotsTransitionsAndAddonReports(t *testing.T) {
	client := &fakeStreamClient{events: make(chan *agentv1.Event)}
	p := NewProducer("cluster-1", client, []StatusSpec{{
		Resource: ResourceRefSpec{Kind: "Application", Name: "inari-one", Namespace: "argocd"}, Health: "healthy", Sync: "synced",
	}}, []AddonSpec{{CatalogItem: "platform:cert-manager", ReleaseName: "cert-manager", Namespace: "cert-manager", Chart: "cert-manager"}}, time.Second)
	ctx := context.Background()
	if err := p.Snapshot(ctx); err != nil {
		t.Fatal(err)
	}
	if err := p.Snapshot(ctx); err != nil {
		t.Fatal(err)
	}
	if err := p.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if err := p.Tick(ctx); err != nil {
		t.Fatal(err)
	}

	events := client.sentEvents()
	if len(events) != 8 { // one status + one addon per emission
		t.Fatalf("sent %d events, want 8", len(events))
	}
	var statuses []*agentv1.StatusUpdate
	var addons int
	for _, ev := range events {
		if ev.Type == addonscan.ReportAddonsEventType {
			addons++
			continue
		}
		var upd agentv1.StatusUpdate
		if err := ev.Payload.UnmarshalTo(&upd); err != nil {
			t.Fatal(err)
		}
		statuses = append(statuses, &upd)
	}
	if addons != 4 {
		t.Fatalf("addon reports = %d, want 4", addons)
	}
	if len(statuses) != 4 {
		t.Fatalf("status events = %d, want 4", len(statuses))
	}
	if statuses[0].Health != statuses[1].Health || statuses[0].Sync != statuses[1].Sync {
		t.Fatal("reconnect snapshots did not preserve current state")
	}
	if statuses[1].Health != statuses[2].Health || statuses[1].Sync != statuses[2].Sync {
		t.Fatal("odd tick should leave state unchanged")
	}
	if statuses[3].Health != agentv1.HealthStatus_HEALTH_STATUS_DEGRADED || statuses[3].Sync != agentv1.SyncState_SYNC_STATE_OUT_OF_SYNC {
		t.Fatalf("even tick did not produce a genuine transition: %s/%s", statuses[3].Health, statuses[3].Sync)
	}
}
