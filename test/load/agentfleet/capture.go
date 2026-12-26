package agentfleet

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/7K-Inari/inari-agent/internal/addonscan"
	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
)

// EventSample records protocol shape without retaining credentials.
type EventSample struct {
	Type        string    `json:"type"`
	At          time.Time `json:"at"`
	Bytes       int       `json:"bytes"`
	Items       int       `json:"items,omitempty"`
	FullSync    bool      `json:"fullSync,omitempty"`
	SchemaBytes int       `json:"schemaBytes,omitempty"`
}

// CapturedShape is the raw, externally retained replay input.
type CapturedShape struct {
	Source       string           `json:"source"`
	StartedAt    time.Time        `json:"startedAt"`
	EndedAt      time.Time        `json:"endedAt"`
	CapturedAt   time.Time        `json:"capturedAt"`
	SHA256       string           `json:"sha256"`
	Capabilities []CapabilitySpec `json:"capabilities"`
	Statuses     []StatusSpec     `json:"statuses"`
	Addons       []AddonSpec      `json:"addons"`
	Samples      []EventSample    `json:"samples"`
}

// ShapeSummary is safe for the small run manifest.
type ShapeSummary struct {
	Source              string  `json:"source"`
	SHA256              string  `json:"sha256"`
	Messages            int     `json:"messages"`
	Bytes               int     `json:"bytes"`
	CapabilityCount     int     `json:"capabilityCount"`
	StatusCount         int     `json:"statusCount"`
	AddonReports        int     `json:"addonReports"`
	FullSyncChunks      int     `json:"fullSyncChunks"`
	EmptyFullSyncChunks int     `json:"emptyFullSyncChunks"`
	DurationSeconds     float64 `json:"durationSeconds"`
	MessagesPerSecond   float64 `json:"messagesPerSecond"`
	BytesPerSecond      float64 `json:"bytesPerSecond"`
}

// ShapeCapture observes real outbound events.
type ShapeCapture struct {
	mu    sync.Mutex
	shape CapturedShape
	seen  map[string]bool
}

func NewShapeCapture() *ShapeCapture {
	return &ShapeCapture{seen: map[string]bool{}, shape: CapturedShape{Source: "real-agent", StartedAt: time.Now().UTC()}}
}

func (c *ShapeCapture) Record(ev *agentv1.Event) {
	if ev == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now().UTC()
	if ev.Time != nil {
		now = ev.Time.AsTime().UTC()
	}
	sample := EventSample{Type: protocolEventFamily(ev.Type), At: now, Bytes: proto.Size(ev)}
	switch agentv1.EventTypeFromString(ev.Type) {
	case agentv1.EventType_EVENT_TYPE_CAPABILITY_UPDATE:
		var update agentv1.CapabilityUpdate
		if ev.Payload.UnmarshalTo(&update) == nil {
			sample.Items = len(update.Capabilities)
			sample.FullSync = update.FullSync
			for _, item := range update.Capabilities {
				sample.SchemaBytes += proto.Size(item.Schema) + proto.Size(item.UiHints)
				spec, err := capabilitySpecFromProto(item)
				if err == nil {
					key := fmt.Sprintf("cap:%s/%s/%s/%s/%s", spec.Kind, spec.Group, spec.Name, spec.Version, spec.Action)
					if !c.seen[key] {
						c.seen[key] = true
						c.shape.Capabilities = append(c.shape.Capabilities, spec)
					}
				}
			}
		}
	case agentv1.EventType_EVENT_TYPE_STATUS_UPDATE:
		var update agentv1.StatusUpdate
		if ev.Payload.UnmarshalTo(&update) == nil && update.Resource != nil {
			sample.Items = 1
			spec := StatusSpec{
				Resource: ResourceRefSpec{Kind: update.Resource.Kind, Name: update.Resource.Name, Namespace: update.Resource.Namespace, UID: update.Resource.Uid},
				Health:   healthName(update.Health), Sync: syncName(update.Sync), Message: update.Message,
			}
			key := "status:" + spec.Resource.Kind + "/" + spec.Resource.Namespace + "/" + spec.Resource.Name
			if !c.seen[key] {
				c.seen[key] = true
				c.shape.Statuses = append(c.shape.Statuses, spec)
			}
		}
	default:
		if ev.Type == addonscan.ReportAddonsEventType {
			var doc structpb.Struct
			if ev.Payload.UnmarshalTo(&doc) == nil {
				for _, value := range doc.GetFields()["addons"].GetListValue().GetValues() {
					fields := value.GetStructValue().GetFields()
					spec := AddonSpec{
						CatalogItem: fields["catalogItem"].GetStringValue(), ReleaseName: fields["releaseName"].GetStringValue(),
						Namespace: fields["namespace"].GetStringValue(), DetectedVersion: fields["detectedVersion"].GetStringValue(),
						Chart: fields["chart"].GetStringValue(), RepoURL: fields["repoUrl"].GetStringValue(),
					}
					sample.Items++
					key := "addon:" + spec.CatalogItem + "/" + spec.Namespace + "/" + spec.ReleaseName
					if !c.seen[key] {
						c.seen[key] = true
						c.shape.Addons = append(c.shape.Addons, spec)
					}
				}
			}
		}
	}
	c.shape.Samples = append(c.shape.Samples, sample)
}

func (c *ShapeCapture) Freeze() (CapturedShape, ShapeSummary, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.shape.Samples) == 0 {
		return CapturedShape{}, ShapeSummary{}, errors.New("agentfleet: cannot freeze an empty real-agent shape")
	}
	now := time.Now().UTC()
	if c.shape.CapturedAt.IsZero() {
		c.shape.CapturedAt = now
	}
	c.shape.EndedAt = now
	if c.shape.StartedAt.IsZero() || !c.shape.EndedAt.After(c.shape.StartedAt) {
		return CapturedShape{}, ShapeSummary{}, errors.New("agentfleet: invalid capture window")
	}
	raw := c.shape
	raw.SHA256 = ""
	digestInput, err := json.Marshal(raw)
	if err != nil {
		return CapturedShape{}, ShapeSummary{}, err
	}
	digest := sha256.Sum256(digestInput)
	raw.SHA256 = hex.EncodeToString(digest[:])
	c.shape.SHA256 = raw.SHA256

	summary := ShapeSummary{Source: raw.Source, SHA256: raw.SHA256, CapabilityCount: len(raw.Capabilities), StatusCount: len(raw.Statuses)}
	for _, sample := range raw.Samples {
		summary.Messages++
		summary.Bytes += sample.Bytes
		if sample.Type == protocolEventFamily(addonscan.ReportAddonsEventType) {
			summary.AddonReports++
		}
		if sample.FullSync {
			summary.FullSyncChunks++
			if sample.Items == 0 {
				summary.EmptyFullSyncChunks++
			}
		}
	}
	summary.DurationSeconds = raw.EndedAt.Sub(raw.StartedAt).Seconds()
	if summary.DurationSeconds <= 0 {
		summary.DurationSeconds = 0.000001
	}
	summary.MessagesPerSecond = float64(summary.Messages) / summary.DurationSeconds
	summary.BytesPerSecond = float64(summary.Bytes) / summary.DurationSeconds
	return raw, summary, nil
}

func capabilitySpecFromProto(item *agentv1.Capability) (CapabilitySpec, error) {
	spec := CapabilitySpec{Kind: kindName(item.Kind), Group: item.Group, Name: item.Name, Version: item.Version, ManagementMode: managementName(item.ManagementMode), Action: "upsert"}
	if item.Action == agentv1.CapabilityAction_CAPABILITY_ACTION_DELETE {
		spec.Action = "delete"
	}
	var err error
	if item.Schema != nil {
		spec.Schema, err = protojson.Marshal(item.Schema)
		if err != nil {
			return CapabilitySpec{}, err
		}
	}
	if item.UiHints != nil {
		spec.UIHints, err = protojson.Marshal(item.UiHints)
		if err != nil {
			return CapabilitySpec{}, err
		}
	}
	return spec, nil
}

func kindName(kind agentv1.CapabilityKind) string {
	switch kind {
	case agentv1.CapabilityKind_CAPABILITY_KIND_OLM_CSV:
		return "olm-csv"
	case agentv1.CapabilityKind_CAPABILITY_KIND_CROSSPLANE_XRD:
		return "crossplane-xrd"
	case agentv1.CapabilityKind_CAPABILITY_KIND_CROSSPLANE_PROVIDER:
		return "crossplane-provider"
	case agentv1.CapabilityKind_CAPABILITY_KIND_KRO_RGD:
		return "kro-rgd"
	case agentv1.CapabilityKind_CAPABILITY_KIND_HELM_RELEASE:
		return "helm-release"
	case agentv1.CapabilityKind_CAPABILITY_KIND_CLUSTER_ADDON:
		return "cluster-addon"
	case agentv1.CapabilityKind_CAPABILITY_KIND_CLUSTER_METADATA:
		return "cluster-metadata"
	default:
		return "crd"
	}
}

func managementName(mode agentv1.ManagementMode) string {
	switch mode {
	case agentv1.ManagementMode_MANAGEMENT_MODE_ADOPT:
		return "adopt"
	case agentv1.ManagementMode_MANAGEMENT_MODE_IGNORE:
		return "ignore"
	default:
		return "observe-only"
	}
}

func healthName(health agentv1.HealthStatus) string {
	switch health {
	case agentv1.HealthStatus_HEALTH_STATUS_HEALTHY:
		return "healthy"
	case agentv1.HealthStatus_HEALTH_STATUS_DEGRADED:
		return "degraded"
	case agentv1.HealthStatus_HEALTH_STATUS_PROGRESSING:
		return "progressing"
	case agentv1.HealthStatus_HEALTH_STATUS_SUSPENDED:
		return "suspended"
	case agentv1.HealthStatus_HEALTH_STATUS_MISSING:
		return "missing"
	default:
		return "unknown"
	}
}

func syncName(sync agentv1.SyncState) string {
	switch sync {
	case agentv1.SyncState_SYNC_STATE_SYNCED:
		return "synced"
	case agentv1.SyncState_SYNC_STATE_OUT_OF_SYNC:
		return "out_of_sync"
	case agentv1.SyncState_SYNC_STATE_ERROR:
		return "error"
	default:
		return "unspecified"
	}
}
