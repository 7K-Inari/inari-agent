package agentfleet

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
)

const (
	ExpectedNamespace    = "inari-e2e"
	ExpectedIngress      = "inari-e2e.7kgroup.org"
	ExpectedAgentIngress = "inari-e2e-gw.7kgroup.org"
	ExpectedAgentStream  = "http://inari-server.inari-e2e.svc.cluster.local:8080"
	LiveAgentCount       = 100
	LiveInstanceCount    = 5000
	LiveSyncCount        = 50

	DiagnosticAgentCount    = 200
	DiagnosticInstanceCount = 10000
)

type DatasetProfile string

const (
	DatasetProfileRelease       DatasetProfile = "release"
	DatasetProfileDiagnostic200 DatasetProfile = "diagnostic-200"
)

// CapabilitySpec is the serializable form of a synthetic watcher item. The
// watcher converts it to the pinned protobuf before using the real aggregator.
type CapabilitySpec struct {
	Kind           string          `json:"kind,omitempty"`
	Group          string          `json:"group,omitempty"`
	Name           string          `json:"name"`
	Version        string          `json:"version,omitempty"`
	Schema         json.RawMessage `json:"schema,omitempty"`
	UIHints        json.RawMessage `json:"uiHints,omitempty"`
	ManagementMode string          `json:"managementMode,omitempty"`
	Action         string          `json:"action,omitempty"`
	TemplateIndex  *int            `json:"templateIndex,omitempty"`
}

// ResourceRefSpec identifies a server-seeded resource instance.
type ResourceRefSpec struct {
	Kind      string `json:"kind"`
	Name      string `json:"name"`
	Namespace string `json:"namespace,omitempty"`
	UID       string `json:"uid,omitempty"`
}

// StatusSpec is one deterministic status producer target.
type StatusSpec struct {
	Resource ResourceRefSpec `json:"resource"`
	Health   string          `json:"health"`
	Sync     string          `json:"sync,omitempty"`
	Message  string          `json:"message,omitempty"`
}

// AddonSpec is one item in a synthetic addon report.
type AddonSpec struct {
	CatalogItem     string `json:"catalogItem"`
	ReleaseName     string `json:"releaseName,omitempty"`
	Namespace       string `json:"namespace,omitempty"`
	DetectedVersion string `json:"detectedVersion,omitempty"`
	Chart           string `json:"chart,omitempty"`
	RepoURL         string `json:"repoUrl,omitempty"`
}

// AgentSpec contains only non-secret protocol fixtures.
type AgentSpec struct {
	TenantID     string           `json:"tenantId"`
	ClusterID    string           `json:"clusterId"`
	Capabilities []CapabilitySpec `json:"capabilities"`
	Statuses     []StatusSpec     `json:"statuses"`
	Addons       []AddonSpec      `json:"addons,omitempty"`
}

// Dataset is shared by the server generator and agent simulator.
type Dataset struct {
	SchemaVersion             string           `json:"schemaVersion"`
	Profile                   DatasetProfile   `json:"profile,omitempty"`
	RunID                     string           `json:"runId"`
	ShapeSHA256               string           `json:"shapeSha256"`
	ShapeSource               string           `json:"shapeSource"`
	CapturedAt                time.Time        `json:"capturedAt"`
	CommandTimeout            string           `json:"commandTimeout,omitempty"`
	CapabilityIntervalSeconds float64          `json:"capabilityIntervalSeconds,omitempty"`
	StatusIntervalSeconds     float64          `json:"statusIntervalSeconds,omitempty"`
	CapabilityTemplates       []CapabilitySpec `json:"capabilityTemplates,omitempty"`
	Agents                    []AgentSpec      `json:"agents"`
	rawSHA256                 string
}

// Identity is mounted separately from Dataset because ClientSecret is sensitive.
type Identity struct {
	TenantID     string `json:"tenantId"`
	ClusterID    string `json:"clusterId"`
	ClientID     string `json:"clientId"`
	ClientSecret string `json:"clientSecret"`
	TokenURL     string `json:"tokenUrl"`
	ControlPlane string `json:"controlPlane"`
}

// RuntimeSpec joins one public agent fixture with its mounted identity.
type RuntimeSpec struct {
	Agent    AgentSpec
	Identity Identity
}

// Shard is a disjoint subset of a fleet.
type Shard struct {
	Index         int
	Count         int
	RunID         string
	DatasetSHA256 string
	ShapeSHA256   string
	Agents        []RuntimeSpec
}

// ProtoResource converts a serializable ref to the pinned wire type.
func (r ResourceRefSpec) ProtoResource() *agentv1.ResourceRef {
	return &agentv1.ResourceRef{Kind: r.Kind, Name: r.Name, Namespace: r.Namespace, Uid: r.UID}
}

func validRunID(runID string) bool {
	if len(runID) == 0 || len(runID) > 128 || !strings.HasPrefix(runID, "e2e-") || !strings.Contains(runID, "-load") {
		return false
	}
	for _, r := range runID {
		if r != '-' && (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') {
			return false
		}
	}
	return true
}

// resolveCapabilityTemplates expands references only after the raw digest has
// been computed. Legacy inline capabilities remain unchanged. Reference-bearing
// entries carry only their generated name and template index; every schema,
// UI hint, and protocol attribute comes from the single shared template.
func resolveCapabilityTemplates(d *Dataset) error {
	for i := range d.Agents {
		for j := range d.Agents[i].Capabilities {
			capability := &d.Agents[i].Capabilities[j]
			if capability.TemplateIndex == nil {
				continue
			}
			index := *capability.TemplateIndex
			if index < 0 || index >= len(d.CapabilityTemplates) {
				return fmt.Errorf("agentfleet: agent %d capability %d has invalid template index %d", i, j, index)
			}
			if capability.Kind != "" || capability.Group != "" || capability.Version != "" || capability.ManagementMode != "" || capability.Action != "" || len(capability.Schema) != 0 || len(capability.UIHints) != 0 {
				return fmt.Errorf("agentfleet: agent %d capability %d mixes a template reference with inline fields", i, j)
			}
			template := d.CapabilityTemplates[index]
			if template.TemplateIndex != nil {
				return fmt.Errorf("agentfleet: capability template %d is recursively referenced", index)
			}
			template.Name = capability.Name
			*capability = template
		}
	}
	return nil
}

// ValidateDataset checks the public fixture contract. Live runs deliberately
// require the exact approved envelope and an empirical real-agent shape;
// offline protocol tests may use a smaller dataset.
func ValidateDataset(d *Dataset, live bool) error {
	if d == nil {
		return errors.New("agentfleet: dataset is required")
	}
	if d.SchemaVersion != "v1" {
		return fmt.Errorf("agentfleet: unsupported dataset schema %q", d.SchemaVersion)
	}
	if !validRunID(d.RunID) {
		return fmt.Errorf("agentfleet: run ID %q is not run-scoped e2e load naming", d.RunID)
	}
	if len(d.Agents) == 0 {
		return errors.New("agentfleet: dataset has no agents")
	}
	expectedAgents, expectedInstances := LiveAgentCount, LiveInstanceCount
	if live {
		switch d.Profile {
		case "", DatasetProfileRelease:
		case DatasetProfileDiagnostic200:
			expectedAgents, expectedInstances = DiagnosticAgentCount, DiagnosticInstanceCount
		default:
			return fmt.Errorf("agentfleet: unsupported live dataset profile %q", d.Profile)
		}
		if d.ShapeSource != "real-agent" {
			return fmt.Errorf("agentfleet: live shape source must be real-agent, got %q", d.ShapeSource)
		}
		raw, err := hex.DecodeString(d.ShapeSHA256)
		if err != nil || len(raw) != 32 {
			return errors.New("agentfleet: live shape SHA-256 is required")
		}
		if d.CapturedAt.IsZero() {
			return errors.New("agentfleet: live shape capture timestamp is required")
		}
		if len(d.Agents) != expectedAgents {
			return fmt.Errorf("agentfleet: live dataset has %d agents, want %d", len(d.Agents), expectedAgents)
		}
		if d.CapabilityIntervalSeconds <= 0 || d.StatusIntervalSeconds <= 0 {
			return errors.New("agentfleet: measured capability/status intervals are required")
		}
	}

	clusters := make(map[string]struct{}, len(d.Agents))
	instances := 0
	for i, a := range d.Agents {
		if a.TenantID == "" || a.ClusterID == "" {
			return fmt.Errorf("agentfleet: agent %d has incomplete tenant/cluster identity", i)
		}
		if _, ok := clusters[a.ClusterID]; ok {
			return fmt.Errorf("agentfleet: duplicate cluster fixture %q", a.ClusterID)
		}
		clusters[a.ClusterID] = struct{}{}
		if len(a.Capabilities) == 0 {
			return fmt.Errorf("agentfleet: agent %d has no capabilities", i)
		}
		for _, c := range a.Capabilities {
			if c.Kind == "" || c.Name == "" || c.ManagementMode == "" {
				return fmt.Errorf("agentfleet: agent %d has an invalid capability", i)
			}
		}
		for _, s := range a.Statuses {
			if s.Resource.Kind == "" || s.Resource.Name == "" {
				return fmt.Errorf("agentfleet: agent %d has an invalid status resource ref", i)
			}
		}
		instances += len(a.Statuses)
	}
	if live && instances != expectedInstances {
		return fmt.Errorf("agentfleet: live dataset has %d instances, want %d", instances, expectedInstances)
	}
	return nil
}

// SelectShard binds a deterministic, disjoint dataset slice to mounted
// identities. Identity lookup is by cluster ID, never by slice position.
func SelectShard(d *Dataset, identities []Identity, index, count int) (*Shard, error) {
	if err := ValidateDataset(d, false); err != nil {
		return nil, err
	}
	if count <= 0 || index < 0 || index >= count || count > len(d.Agents) {
		return nil, fmt.Errorf("agentfleet: invalid shard %d of %d", index, count)
	}
	start := index * len(d.Agents) / count
	end := (index + 1) * len(d.Agents) / count
	if len(identities) != end-start {
		return nil, fmt.Errorf("agentfleet: shard identity count %d does not match shard agent count %d", len(identities), end-start)
	}
	byCluster := make(map[string]Identity, len(identities))
	for _, id := range identities {
		if id.ClusterID == "" || id.ClientSecret == "" || id.ClientID == "" || id.TokenURL == "" || id.ControlPlane == "" {
			return nil, errors.New("agentfleet: incomplete mounted identity")
		}
		if id.ControlPlane != "https://"+ExpectedAgentIngress && id.ControlPlane != ExpectedAgentStream {
			return nil, errors.New("agentfleet: mounted identity targets a non-disposable control plane")
		}
		if _, exists := byCluster[id.ClusterID]; exists {
			return nil, fmt.Errorf("agentfleet: duplicate identity for cluster %q", id.ClusterID)
		}
		byCluster[id.ClusterID] = id
	}

	shard := &Shard{
		Index: index, Count: count, RunID: d.RunID, DatasetSHA256: d.rawSHA256, ShapeSHA256: d.ShapeSHA256,
		Agents: make([]RuntimeSpec, 0, end-start),
	}
	for _, a := range d.Agents[start:end] {
		id, ok := byCluster[a.ClusterID]
		if !ok {
			return nil, fmt.Errorf("agentfleet: missing identity for cluster %q", a.ClusterID)
		}
		if id.TenantID != a.TenantID {
			return nil, fmt.Errorf("agentfleet: identity tenant mismatch for cluster %q", a.ClusterID)
		}
		shard.Agents = append(shard.Agents, RuntimeSpec{Agent: a, Identity: id})
	}
	return shard, nil
}
