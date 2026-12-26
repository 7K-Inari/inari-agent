package agentfleet

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/7K-Inari/inari-agent/internal/capability"
	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/structpb"
)

// SyntheticWatcher replays deterministic items through the production
// capability.Aggregator. It keeps running after the initial snapshot so the
// reconciler lifecycle remains alive.
type SyntheticWatcher struct {
	source           capability.Source
	items            []*agentv1.Capability
	period           time.Duration
	productionClosed <-chan struct{}
}

var immutableStructCache sync.Map // map[string]*structpb.Struct, keyed by exact JSON

func rawStruct(raw json.RawMessage) (*structpb.Struct, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	key := string(raw)
	if cached, ok := immutableStructCache.Load(key); ok {
		return cached.(*structpb.Struct), nil
	}
	var out structpb.Struct
	if err := protojson.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	actual, _ := immutableStructCache.LoadOrStore(key, &out)
	return actual.(*structpb.Struct), nil
}

func capabilityFromSpec(spec CapabilitySpec) (*agentv1.Capability, error) {
	kind, ok := map[string]agentv1.CapabilityKind{
		"crd":                 agentv1.CapabilityKind_CAPABILITY_KIND_CRD,
		"olm-csv":             agentv1.CapabilityKind_CAPABILITY_KIND_OLM_CSV,
		"crossplane-xrd":      agentv1.CapabilityKind_CAPABILITY_KIND_CROSSPLANE_XRD,
		"crossplane-provider": agentv1.CapabilityKind_CAPABILITY_KIND_CROSSPLANE_PROVIDER,
		"kro-rgd":             agentv1.CapabilityKind_CAPABILITY_KIND_KRO_RGD,
		"helm-release":        agentv1.CapabilityKind_CAPABILITY_KIND_HELM_RELEASE,
		"cluster-addon":       agentv1.CapabilityKind_CAPABILITY_KIND_CLUSTER_ADDON,
		"cluster-metadata":    agentv1.CapabilityKind_CAPABILITY_KIND_CLUSTER_METADATA,
	}[spec.Kind]
	if !ok {
		return nil, fmt.Errorf("agentfleet: unsupported capability kind %q", spec.Kind)
	}
	mode, ok := map[string]agentv1.ManagementMode{
		"adopt":        agentv1.ManagementMode_MANAGEMENT_MODE_ADOPT,
		"observe-only": agentv1.ManagementMode_MANAGEMENT_MODE_OBSERVE_ONLY,
		"ignore":       agentv1.ManagementMode_MANAGEMENT_MODE_IGNORE,
	}[spec.ManagementMode]
	if !ok {
		return nil, fmt.Errorf("agentfleet: unsupported management mode %q", spec.ManagementMode)
	}
	if len(spec.Schema) > 0 && !json.Valid(spec.Schema) {
		return nil, fmt.Errorf("agentfleet: capability %q has invalid schema JSON", spec.Name)
	}
	if len(spec.UIHints) > 0 && !json.Valid(spec.UIHints) {
		return nil, fmt.Errorf("agentfleet: capability %q has invalid UI hints JSON", spec.Name)
	}
	action := agentv1.CapabilityAction_CAPABILITY_ACTION_UPSERT
	if spec.Action != "" && spec.Action != "upsert" {
		if spec.Action != "delete" {
			return nil, fmt.Errorf("agentfleet: unsupported capability action %q", spec.Action)
		}
		action = agentv1.CapabilityAction_CAPABILITY_ACTION_DELETE
	}
	schema, err := rawStruct(spec.Schema)
	if err != nil {
		return nil, fmt.Errorf("agentfleet: decode capability schema: %w", err)
	}
	hints, err := rawStruct(spec.UIHints)
	if err != nil {
		return nil, fmt.Errorf("agentfleet: decode capability UI hints: %w", err)
	}
	return &agentv1.Capability{
		Kind: kind, Group: spec.Group, Name: spec.Name, Version: spec.Version,
		Schema: schema, UiHints: hints, ManagementMode: mode, Action: action,
	}, nil
}

func sourceForKind(kind agentv1.CapabilityKind) capability.Source {
	switch kind {
	case agentv1.CapabilityKind_CAPABILITY_KIND_OLM_CSV:
		return capability.SourceOLM
	case agentv1.CapabilityKind_CAPABILITY_KIND_CROSSPLANE_XRD:
		return capability.SourceCrossplaneXRD
	case agentv1.CapabilityKind_CAPABILITY_KIND_CROSSPLANE_PROVIDER:
		return capability.SourceCrossplaneProv
	case agentv1.CapabilityKind_CAPABILITY_KIND_KRO_RGD:
		return capability.SourceKRORGD
	case agentv1.CapabilityKind_CAPABILITY_KIND_HELM_RELEASE:
		return capability.SourceHelmRelease
	case agentv1.CapabilityKind_CAPABILITY_KIND_CLUSTER_METADATA:
		return capability.SourceClusterMetadata
	default:
		return capability.SourceCRD
	}
}

// NewSyntheticWatchers converts each spec once and groups watchers by their
// real discovery source while preserving first-source ordering.
func NewSyntheticWatchers(specs []CapabilitySpec, period time.Duration) ([]capability.Watcher, error) {
	var watchers []capability.Watcher
	indices := map[capability.Source]int{}
	for _, spec := range specs {
		item, err := capabilityFromSpec(spec)
		if err != nil {
			return nil, err
		}
		source := sourceForKind(item.Kind)
		idx, ok := indices[source]
		if !ok {
			idx = len(watchers)
			indices[source] = idx
			watchers = append(watchers, &SyntheticWatcher{source: source, period: period})
		}
		watchers[idx].(*SyntheticWatcher).items = append(watchers[idx].(*SyntheticWatcher).items, item)
	}
	return watchers, nil
}

func (w *SyntheticWatcher) Source() capability.Source { return w.source }

func (w *SyntheticWatcher) Start(ctx context.Context) (<-chan *agentv1.Capability, error) {
	out := make(chan *agentv1.Capability)
	go func() {
		defer close(out)
		waitForRunCancellation := func() {
			<-ctx.Done()
		}
		// Synthetic items and cached schemas are immutable after construction.
		// The aggregator only reads/marshals them, so sharing avoids a full CRD
		// schema deep clone per agent and per emission without changing the wire.
		send := func(item *agentv1.Capability) bool {
			if w.productionClosed != nil {
				select {
				case <-w.productionClosed:
					waitForRunCancellation()
					return false
				default:
				}
			}
			select {
			case out <- item:
				return true
			case <-ctx.Done():
				return false
			case <-w.productionClosed:
				waitForRunCancellation()
				return false
			}
		}
		for _, item := range w.items {
			if !send(item) {
				return
			}
		}
		if w.period <= 0 {
			<-ctx.Done()
			return
		}
		ticker := time.NewTicker(w.period)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-w.productionClosed:
				waitForRunCancellation()
				return
			case <-ticker.C:
				for _, item := range w.items {
					if !send(item) {
						return
					}
				}
			}
		}
	}()
	return out, nil
}
