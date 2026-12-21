package agentfleet

import (
	"context"
	"fmt"
	"sync"
	"time"

	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/7K-Inari/inari-agent/internal/addonscan"
	"github.com/7K-Inari/inari-agent/internal/stream"
	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
)

// Producer emits deterministic unchanged snapshots and alternating genuine
// status transitions through the real stream.Client.
type Producer struct {
	mu         sync.Mutex
	clusterID  string
	client     stream.Client
	statuses   []StatusSpec
	addons     []AddonSpec
	timeout    time.Duration
	generation uint64
	eventSeq   uint64
}

func NewProducer(clusterID string, client stream.Client, statuses []StatusSpec, addons []AddonSpec, timeout time.Duration) *Producer {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	return &Producer{clusterID: clusterID, client: client, statuses: append([]StatusSpec(nil), statuses...), addons: append([]AddonSpec(nil), addons...), timeout: timeout}
}

// Snapshot replays the current status/addon state, as the real producers do
// after reconnect when their content-dedupe caches reset.
func (p *Producer) Snapshot(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.emit(ctx, false)
}

// Tick alternates an unchanged report and a genuine health/sync transition.
func (p *Producer) Tick(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.generation++
	return p.emit(ctx, p.generation%2 == 0)
}

func (p *Producer) emit(ctx context.Context, changed bool) error {
	next := append([]StatusSpec(nil), p.statuses...)
	if changed {
		for i := range next {
			if next[i].Health == "degraded" {
				next[i].Health = "healthy"
				next[i].Sync = "synced"
			} else {
				next[i].Health = "degraded"
				next[i].Sync = "out_of_sync"
			}
		}
	}
	for _, status := range next {
		payload, err := anypb.New(&agentv1.StatusUpdate{
			Resource:   status.Resource.ProtoResource(),
			Health:     healthFromString(status.Health),
			Sync:       syncFromString(status.Sync),
			Message:    status.Message,
			ObservedAt: timestamppb.Now(),
		})
		if err != nil {
			return err
		}
		if err := p.send(ctx, &agentv1.Event{
			EventId: p.nextEventID("status"),
			Type:    agentv1.EventTypeString(agentv1.EventType_EVENT_TYPE_STATUS_UPDATE),
			Payload: payload,
		}); err != nil {
			return err
		}
	}
	if len(p.addons) > 0 {
		items := make([]any, 0, len(p.addons))
		for _, addon := range p.addons {
			items = append(items, map[string]any{
				"catalogItem": addon.CatalogItem, "releaseName": addon.ReleaseName,
				"namespace": addon.Namespace, "detectedVersion": addon.DetectedVersion,
				"chart": addon.Chart, "repoUrl": addon.RepoURL,
			})
		}
		doc, err := structpb.NewStruct(map[string]any{"addons": items})
		if err != nil {
			return err
		}
		payload, err := anypb.New(doc)
		if err != nil {
			return err
		}
		if err := p.send(ctx, &agentv1.Event{
			EventId: p.nextEventID("addons"), Type: addonscan.ReportAddonsEventType,
			Payload: payload, Time: timestamppb.Now(),
		}); err != nil {
			return err
		}
	}
	p.statuses = next
	return nil
}

func (p *Producer) SetClient(client stream.Client) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.client = client
}

func (p *Producer) nextEventID(kind string) string {
	p.eventSeq++
	return fmt.Sprintf("agentfleet-%s-%s-%d", kind, p.clusterID, p.eventSeq)
}

func (p *Producer) send(ctx context.Context, event *agentv1.Event) error {
	sendCtx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	return p.client.Send(sendCtx, event)
}

func healthFromString(value string) agentv1.HealthStatus {
	switch value {
	case "healthy":
		return agentv1.HealthStatus_HEALTH_STATUS_HEALTHY
	case "degraded":
		return agentv1.HealthStatus_HEALTH_STATUS_DEGRADED
	case "progressing":
		return agentv1.HealthStatus_HEALTH_STATUS_PROGRESSING
	case "suspended":
		return agentv1.HealthStatus_HEALTH_STATUS_SUSPENDED
	case "missing":
		return agentv1.HealthStatus_HEALTH_STATUS_MISSING
	default:
		return agentv1.HealthStatus_HEALTH_STATUS_UNKNOWN
	}
}

func syncFromString(value string) agentv1.SyncState {
	switch value {
	case "synced":
		return agentv1.SyncState_SYNC_STATE_SYNCED
	case "out_of_sync":
		return agentv1.SyncState_SYNC_STATE_OUT_OF_SYNC
	case "error":
		return agentv1.SyncState_SYNC_STATE_ERROR
	default:
		return agentv1.SyncState_SYNC_STATE_UNSPECIFIED
	}
}
