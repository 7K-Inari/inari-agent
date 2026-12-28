package capability

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"

	"github.com/7K-Inari/inari-agent/internal/stream"
)

// DefaultMaxBatchBytes bounds one CapabilityUpdate's summed proto size.
// 2MiB stays comfortably under connect's stock 4MiB per-message read limit
// (with envelope/Any headroom), so capability traffic no longer depends on
// the gateway's raised read limit to be admitted.
const DefaultMaxBatchBytes = 2 << 20

// splitByByteBudget splits caps into chunks whose summed proto size stays
// within maxBytes. A capability larger than maxBytes gets its own chunk — it
// cannot be split further, and the gateway limit leaves headroom for one
// oversize member.
func splitByByteBudget(caps []*agentv1.Capability, maxBytes int) [][]*agentv1.Capability {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxBatchBytes
	}
	var chunks [][]*agentv1.Capability
	var cur []*agentv1.Capability
	curBytes := 0
	for _, c := range caps {
		sz := proto.Size(c)
		if len(cur) > 0 && curBytes+sz > maxBytes {
			chunks = append(chunks, cur)
			cur = nil
			curBytes = 0
		}
		cur = append(cur, c)
		curBytes += sz
	}
	if len(cur) > 0 {
		chunks = append(chunks, cur)
	}
	return chunks
}

// Aggregator fans watcher events in, maintains the full capability snapshot
// (the source of truth for the state checksum and resync replays), and
// streams capability-update events upstream (plan §5.3 step "Discover",
// §5.2 checksum resync).
type Aggregator struct {
	TenantID    string
	ClusterID   string
	Client      stream.Client
	Watchers    []Watcher
	Metrics     *Metrics
	SyncMetrics *stream.Metrics

	// BatchWindow coalesces watcher bursts into one CapabilityUpdate
	// (default 100ms); MaxBatch caps batch size (default 64). On CRD-heavy
	// clusters per-event sends keep the send path saturated (issue #28).
	BatchWindow time.Duration
	MaxBatch    int
	// MaxBatchBytes caps the summed proto size of one CapabilityUpdate
	// (default DefaultMaxBatchBytes). Full-sync replays and coalesced bursts
	// are split into byte-bounded chunks so no stream message can exceed the
	// gateway's per-message read limit on CRD-rich clusters (capability
	// stream payload sizing fix — the 64MiB read-limit stopgap was not the
	// end-state).
	MaxBatchBytes int

	mu       sync.Mutex
	snapshot map[string]*agentv1.Capability
	digests  map[string][]byte // per-capability digest cache (incremental checksum)
}

// NewAggregator builds an Aggregator over the given watchers.
func NewAggregator(tenantID, clusterID string, client stream.Client, watchers []Watcher) *Aggregator {
	return &Aggregator{
		TenantID:    tenantID,
		ClusterID:   clusterID,
		Client:      client,
		Watchers:    watchers,
		BatchWindow: 100 * time.Millisecond,
		MaxBatch:    64,
		snapshot:    map[string]*agentv1.Capability{},
		digests:     map[string][]byte{},
	}
}

// Checksum returns the current full-state checksum (handshake input). It is
// incremental: per-capability digests are cached in apply, so this is O(N)
// hashing without re-marshalling the snapshot.
func (a *Aggregator) Checksum() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return ChecksumDigests(a.digests)
}

// Run starts all watchers and pumps capability updates to the stream until
// ctx is cancelled. Resync handling is driven externally via
// ReplayFullState (the lifecycle owns the stream event channel).
func (a *Aggregator) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	merged := make(chan *agentv1.Capability, 128)
	var wg sync.WaitGroup
	for _, w := range a.Watchers {
		ch, err := w.Start(ctx)
		if err != nil {
			return fmt.Errorf("aggregator: start %s watcher: %w", w.Source(), err)
		}
		wg.Add(1)
		go func(ch <-chan *agentv1.Capability) {
			defer wg.Done()
			for cap := range ch {
				select {
				case merged <- cap:
				case <-ctx.Done():
					return
				}
			}
		}(ch)
	}
	go func() {
		wg.Wait()
		close(merged)
	}()

	batchWindow := a.BatchWindow
	if batchWindow <= 0 {
		batchWindow = 100 * time.Millisecond
	}
	maxBatch := a.MaxBatch
	if maxBatch <= 0 {
		maxBatch = 64
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case cap, ok := <-merged:
			if !ok {
				return nil
			}
			// Coalesce the burst: keep draining for a short window so one
			// CapabilityUpdate (one proto marshal + one checksum) covers many
			// watcher events instead of one per event (issue #28).
			// Coalesce the burst: batching/coalescing remains inside the
			// agent-observed incremental sync boundary.
			syncStarted := time.Now()
			batch := []*agentv1.Capability{cap}
			a.apply(cap)
			timer := time.NewTimer(batchWindow)
		drain:
			for len(batch) < maxBatch {
				select {
				case next, ok := <-merged:
					if !ok {
						break drain
					}
					a.apply(next)
					batch = append(batch, next)
				case <-timer.C:
					break drain
				case <-ctx.Done():
					timer.Stop()
					a.SyncMetrics.ObserveSync("incremental", syncStarted, ctx.Err())
					return nil
				}
			}
			timer.Stop()
			if err := a.send(ctx, batch, false, syncStarted); err != nil {
				return err
			}
		}
	}
}

// apply updates the snapshot (upsert or delete). A DELETE with an empty
// Group (metadata-only delete event, where the spec is already gone)
// matches by kind+name.
func (a *Aggregator) apply(cap *agentv1.Capability) {
	a.mu.Lock()
	defer a.mu.Unlock()
	key := capabilityKey(cap)
	if cap.Action == agentv1.CapabilityAction_CAPABILITY_ACTION_DELETE {
		delete(a.snapshot, key)
		delete(a.digests, key)
		if cap.Group == "" {
			prefix := cap.Kind.String() + "/"
			suffix := "/" + cap.Name + "/"
			for k := range a.snapshot {
				if strings.HasPrefix(k, prefix) && strings.Contains(k, suffix) {
					delete(a.snapshot, k)
					delete(a.digests, k)
				}
			}
		}
		return
	}
	a.snapshot[key] = cap
	if sum, ok := DigestCapability(cap); ok {
		a.digests[key] = sum
	}
}

// ReplayFullState re-sends the entire snapshot as a full sync. Called by
// the lifecycle when the gateway requests resync (checksum mismatch or
// sequence gap, plan §5.2); the gateway dedupes by checksum, so replays
// produce no duplicates in the catalog projection.
//
// The replay is chunked to MaxBatchBytes (a CRD-rich snapshot exceeds any
// per-message read limit when sent whole) and ends with an EMPTY full-sync
// terminal chunk: the gateway finalizes the sync (delete-missing, checksum)
// only on the terminal chunk, so an abandoned replay never deletes live
// capabilities.
func (a *Aggregator) ReplayFullState(ctx context.Context) error {
	return a.ReplayFullStateSince(ctx, time.Now())
}

// ReplayFullStateSince measures one resync through its terminal empty chunk.
func (a *Aggregator) ReplayFullStateSince(ctx context.Context, started time.Time) (err error) {
	defer func() { a.SyncMetrics.ObserveSync("resync", started, err) }()
	a.mu.Lock()
	caps := make([]*agentv1.Capability, 0, len(a.snapshot))
	for _, c := range a.snapshot {
		caps = append(caps, c)
	}
	a.mu.Unlock()
	checksum := a.Checksum()
	for _, chunk := range splitByByteBudget(caps, a.MaxBatchBytes) {
		if err := a.sendChunk(ctx, chunk, true, checksum); err != nil {
			return err
		}
	}
	return a.sendChunk(ctx, nil, true, checksum)
}

func (a *Aggregator) send(ctx context.Context, caps []*agentv1.Capability, fullSync bool, starts ...time.Time) (err error) {
	if a.Client == nil || len(caps) == 0 && !fullSync {
		return nil
	}
	started := time.Now()
	if len(starts) > 0 {
		started = starts[0]
	}
	kind := "incremental"
	if fullSync {
		kind = "full"
	}
	defer func() { a.SyncMetrics.ObserveSync(kind, started, err) }()
	checksum := a.Checksum()
	for _, chunk := range splitByByteBudget(caps, a.MaxBatchBytes) {
		if err := a.sendChunk(ctx, chunk, fullSync, checksum); err != nil {
			return err
		}
	}
	return nil
}

func (a *Aggregator) sendChunk(ctx context.Context, caps []*agentv1.Capability, fullSync bool, checksum string) error {
	payload, err := anypb.New(&agentv1.CapabilityUpdate{
		FullSync:      fullSync,
		Capabilities:  caps,
		StateChecksum: checksum,
	})
	if err != nil {
		return fmt.Errorf("aggregator: marshal capability update: %w", err)
	}
	syncKind := "incremental"
	if fullSync {
		syncKind = "full"
	}
	chunkBytes := 0
	for _, c := range caps {
		chunkBytes += proto.Size(c)
	}
	if err := a.Client.Send(ctx, &agentv1.Event{
		EventId:    fmt.Sprintf("cap-%s-%d", a.ClusterID, timestamppb.Now().AsTime().UnixNano()),
		ResourceId: a.ClusterID,
		Type:       agentv1.EventTypeString(agentv1.EventType_EVENT_TYPE_CAPABILITY_UPDATE),
		Payload:    payload,
	}); err != nil {
		return err
	}
	a.Metrics.observeChunk(syncKind, len(caps), chunkBytes)
	return nil
}
