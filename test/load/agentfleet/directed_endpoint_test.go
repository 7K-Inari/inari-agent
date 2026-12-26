package agentfleet

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func validDirectedFixture() (*Dataset, []Identity, *DirectedEndpoint) {
	dataset := validDataset()
	dataset.rawSHA256 = strings.Repeat("a", 64)
	identities := identitiesFor(dataset)
	endpoint := &DirectedEndpoint{
		SchemaVersion: DirectedEndpointSchemaVersion, Purpose: DirectedEndpointPurpose,
		RunID: dataset.RunID, DatasetSHA256: dataset.rawSHA256, ShapeSHA256: dataset.ShapeSHA256,
		TargetSHA: strings.Repeat("c", 40), TargetImageDigest: "sha256:" + strings.Repeat("d", 64),
		Namespace: ExpectedNamespace, PublicControlPlane: "https://" + ExpectedAgentIngress,
		EndpointID: "server-a", ClusterID: dataset.Agents[0].ClusterID,
		ShardIndex: 0, ShardCount: LiveAgentCount,
		Address: "http://127.0.0.1:18301", ControlAddress: "127.0.0.1:18401",
		TargetRefSHA256: strings.Repeat("e", 64), ExpiresAt: time.Now().UTC().Add(5 * time.Minute),
	}
	return dataset, identities, endpoint
}

func writeDirectedEndpoint(t *testing.T, endpoint *DirectedEndpoint) string {
	t.Helper()
	raw, err := json.Marshal(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "endpoint.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestSelectDirectedShardCopiesOnlyControlPlane(t *testing.T) {
	dataset, identities, endpoint := validDirectedFixture()
	path := writeDirectedEndpoint(t, endpoint)
	loaded, err := LoadDirectedEndpoint(path)
	if err != nil {
		t.Fatalf("valid mapping rejected: %v", err)
	}
	if len(loaded.RawSHA256) != 64 {
		t.Fatalf("raw mapping digest = %q", loaded.RawSHA256)
	}
	shard, err := SelectDirectedShard(dataset, identities[:1], loaded)
	if err != nil {
		t.Fatalf("valid directed selection rejected: %v", err)
	}
	if len(shard.Agents) != 1 || shard.Agents[0].Identity.ControlPlane != endpoint.Address {
		t.Fatalf("directed shard = %+v", shard)
	}
	if identities[0].ControlPlane != "https://"+ExpectedAgentIngress || dataset.Agents[0].ClusterID != endpoint.ClusterID {
		t.Fatal("original identity or dataset was mutated")
	}
	if shard.Agents[0].Identity.ClientSecret != identities[0].ClientSecret || shard.Agents[0].Identity.TokenURL != identities[0].TokenURL {
		t.Fatal("selected identity fields other than ControlPlane changed")
	}
}

func TestDirectedEndpointRejectsInvalidMaps(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*DirectedEndpoint)
	}{
		{name: "schema", mutate: func(e *DirectedEndpoint) { e.SchemaVersion = "other" }},
		{name: "purpose", mutate: func(e *DirectedEndpoint) { e.Purpose = "other" }},
		{name: "run", mutate: func(e *DirectedEndpoint) { e.RunID = "prod" }},
		{name: "namespace", mutate: func(e *DirectedEndpoint) { e.Namespace = "default" }},
		{name: "public control plane", mutate: func(e *DirectedEndpoint) { e.PublicControlPlane = "https://production.example" }},
		{name: "dataset hash", mutate: func(e *DirectedEndpoint) { e.DatasetSHA256 = strings.Repeat("A", 64) }},
		{name: "shape hash", mutate: func(e *DirectedEndpoint) { e.ShapeSHA256 = "" }},
		{name: "target sha", mutate: func(e *DirectedEndpoint) { e.TargetSHA = "short" }},
		{name: "target digest", mutate: func(e *DirectedEndpoint) { e.TargetImageDigest = "latest" }},
		{name: "target ref", mutate: func(e *DirectedEndpoint) { e.TargetRefSHA256 = "" }},
		{name: "cluster", mutate: func(e *DirectedEndpoint) { e.ClusterID = "" }},
		{name: "shard count", mutate: func(e *DirectedEndpoint) { e.ShardCount = 4 }},
		{name: "shard index", mutate: func(e *DirectedEndpoint) { e.ShardIndex = 100 }},
		{name: "endpoint id", mutate: func(e *DirectedEndpoint) { e.EndpointID = "server-c" }},
		{name: "public address", mutate: func(e *DirectedEndpoint) { e.Address = "https://inari-e2e.7kgroup.org" }},
		{name: "wrong port", mutate: func(e *DirectedEndpoint) { e.Address = "http://127.0.0.1:8080" }},
		{name: "path", mutate: func(e *DirectedEndpoint) { e.Address = "http://127.0.0.1:18301/path" }},
		{name: "control listener", mutate: func(e *DirectedEndpoint) { e.ControlAddress = "0.0.0.0:18401" }},
		{name: "expired", mutate: func(e *DirectedEndpoint) { e.ExpiresAt = time.Now().UTC().Add(-time.Minute) }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, _, endpoint := validDirectedFixture()
			test.mutate(endpoint)
			if _, err := LoadDirectedEndpoint(writeDirectedEndpoint(t, endpoint)); err == nil {
				t.Fatal("invalid mapping passed")
			}
		})
	}
}

func TestDirectedEndpointRejectsUnsafeFiles(t *testing.T) {
	_, _, endpoint := validDirectedFixture()
	path := writeDirectedEndpoint(t, endpoint)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, append(raw, []byte(`{"clientSecret":"x"}`)...), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadDirectedEndpoint(path); err == nil {
		t.Fatal("trailing/secret-shaped JSON passed")
	}
	if err := os.Chmod(path, 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadDirectedEndpoint(path); err == nil {
		t.Fatal("group-readable mapping passed")
	}
	link := filepath.Join(t.TempDir(), "link.json")
	if err := os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadDirectedEndpoint(link); err == nil {
		t.Fatal("symlink mapping passed")
	}
}

func TestSelectDirectedShardRejectsMismatches(t *testing.T) {
	dataset, identities, endpoint := validDirectedFixture()
	endpoint.DatasetSHA256 = strings.Repeat("f", 64)
	if _, err := SelectDirectedShard(dataset, identities, endpoint); err == nil {
		t.Fatal("dataset digest mismatch passed")
	}
	dataset, identities, endpoint = validDirectedFixture()
	dataset.Profile = DatasetProfileDiagnostic200
	if _, err := SelectDirectedShard(dataset, identities, endpoint); err == nil {
		t.Fatal("diagnostic profile passed")
	}
	dataset, identities, endpoint = validDirectedFixture()
	identities[0].ControlPlane = endpoint.Address
	if _, err := SelectDirectedShard(dataset, identities[:1], endpoint); err == nil {
		t.Fatal("pre-rewritten identity passed ordinary SelectShard guard")
	}
}
