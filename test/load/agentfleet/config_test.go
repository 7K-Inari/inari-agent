package agentfleet

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func validDataset() *Dataset {
	return validDatasetFor(LiveAgentCount, LiveInstanceCount)
}

func validDatasetFor(agents, instances int) *Dataset {
	d := &Dataset{
		SchemaVersion:             "v1",
		RunID:                     "e2e-run-load",
		ShapeSHA256:               strings.Repeat("a", 64),
		ShapeSource:               "real-agent",
		CapturedAt:                time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC),
		CapabilityIntervalSeconds: 300,
		StatusIntervalSeconds:     60,
	}
	for i := 0; i < agents; i++ {
		a := AgentSpec{
			TenantID:  "org:e2e",
			ClusterID: fmt.Sprintf("e2e-run-load-c%03d", i),
			Capabilities: []CapabilitySpec{{
				Kind: "crd", Group: "example.io", Name: fmt.Sprintf("widgets%d.example.io", i), Version: "v1", ManagementMode: "observe-only",
			}},
		}
		for j := 0; j < instances/agents; j++ {
			a.Statuses = append(a.Statuses, StatusSpec{Resource: ResourceRefSpec{
				Kind: "Application", Name: fmt.Sprintf("inari-instance-%d-%d", i, j), Namespace: "argocd",
			}, Health: "healthy", Sync: "synced"})
		}
		d.Agents = append(d.Agents, a)
	}
	return d
}

func identitiesFor(d *Dataset) []Identity {
	out := make([]Identity, 0, len(d.Agents))
	for _, a := range d.Agents {
		out = append(out, Identity{
			TenantID: a.TenantID, ClusterID: a.ClusterID, ClientID: "cluster-" + a.ClusterID,
			ClientSecret: "mounted-secret", TokenURL: "https://auth.example/token", ControlPlane: "https://" + ExpectedAgentIngress,
		})
	}
	return out
}

func TestValidateDatasetLiveShapeAndEnvelope(t *testing.T) {
	d := validDataset()
	if err := ValidateDataset(d, true); err != nil {
		t.Fatalf("valid live dataset rejected: %v", err)
	}

	missingShape := *d
	missingShape.ShapeSHA256 = ""
	if err := ValidateDataset(&missingShape, true); err == nil || !strings.Contains(err.Error(), "shape") {
		t.Fatalf("missing live shape error = %v, want shape validation", err)
	}

	unsafeRunID := validDataset()
	unsafeRunID.RunID = "e2e-../outside-load"
	if err := ValidateDataset(unsafeRunID, true); err == nil {
		t.Fatal("run ID with path traversal passed")
	}

	wrongCount := *d
	wrongCount.Agents = wrongCount.Agents[:99]
	if err := ValidateDataset(&wrongCount, true); err == nil || !strings.Contains(err.Error(), "100") {
		t.Fatalf("99-agent error = %v, want exact 100-agent gate", err)
	}

	wrongInstances := validDataset()
	wrongInstances.Agents[0].Statuses = wrongInstances.Agents[0].Statuses[:49]
	if err := ValidateDataset(wrongInstances, true); err == nil || !strings.Contains(err.Error(), "5000") {
		t.Fatalf("4,999-instance error = %v, want exact 5,000-instance gate", err)
	}
}

func TestLoadDatasetAcceptsExplicitDiagnostic200Profile(t *testing.T) {
	dataset := validDatasetFor(200, 10000)
	raw, err := json.Marshal(dataset)
	if err != nil {
		t.Fatal(err)
	}
	var fixture map[string]any
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	fixture["profile"] = "diagnostic-200"
	raw, err = json.Marshal(fixture)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "dataset.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadDataset(path, true)
	if err != nil {
		t.Fatalf("valid diagnostic-200 dataset rejected: %v", err)
	}
	if len(loaded.Agents) != 200 {
		t.Fatalf("diagnostic agents = %d, want 200", len(loaded.Agents))
	}
}

func TestSelectShardAcceptsDisposableInClusterStream(t *testing.T) {
	dataset := validDataset()
	identities := identitiesFor(dataset)
	for i := range identities {
		identities[i].ControlPlane = ExpectedAgentStream
	}
	shard, err := SelectShard(dataset, identities[:25], 0, 4)
	if err != nil {
		t.Fatal(err)
	}
	if len(shard.Agents) != 25 || shard.Agents[0].Identity.ControlPlane != ExpectedAgentStream {
		t.Fatalf("in-cluster stream identity was not preserved: %+v", shard.Agents[0].Identity)
	}
}

func TestSelectShardIsDisjointAndSecretBound(t *testing.T) {
	d := validDataset()
	ids := identitiesFor(d)
	var seen = map[string]bool{}
	for shardIndex := 0; shardIndex < 4; shardIndex++ {
		start, end := shardIndex*len(ids)/4, (shardIndex+1)*len(ids)/4
		shard, err := SelectShard(d, ids[start:end], shardIndex, 4)
		if err != nil {
			t.Fatalf("SelectShard(%d): %v", shardIndex, err)
		}
		if len(shard.Agents) != 25 {
			t.Fatalf("shard %d has %d agents, want 25", shardIndex, len(shard.Agents))
		}
		for _, a := range shard.Agents {
			if seen[a.Agent.ClusterID] {
				t.Fatalf("cluster %s assigned twice", a.Agent.ClusterID)
			}
			seen[a.Agent.ClusterID] = true
			if a.Identity.ClientSecret != "mounted-secret" || a.Identity.ClusterID != a.Agent.ClusterID {
				t.Fatalf("identity not bound to %s", a.Agent.ClusterID)
			}
		}
	}
	if len(seen) != LiveAgentCount {
		t.Fatalf("assigned %d agents, want %d", len(seen), LiveAgentCount)
	}
	if _, err := SelectShard(d, ids, 0, 4); err == nil {
		t.Fatal("full fleet identities were accepted for one shard")
	}
	ids[0].ControlPlane = "https://production.example.com"
	if _, err := SelectShard(d, ids[:25], 0, 4); err == nil || !strings.Contains(err.Error(), "disposable") {
		t.Fatalf("non-disposable mounted control plane error = %v", err)
	}
	ids[0].ControlPlane = "https://" + ExpectedAgentIngress

	ids[0].ClusterID = "wrong"
	if _, err := SelectShard(d, ids, 0, 4); err == nil || !strings.Contains(err.Error(), "identity") {
		t.Fatalf("mismatched identity error = %v", err)
	}
}
