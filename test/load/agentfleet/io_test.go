package agentfleet

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadFixturesStrictlyWithoutSecretDataset(t *testing.T) {
	dir := t.TempDir()
	dataset := validDataset()
	raw, _ := json.Marshal(dataset)
	datasetPath := filepath.Join(dir, "dataset.json")
	if err := os.WriteFile(datasetPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadDataset(datasetPath, true)
	if err != nil || len(loaded.Agents) != LiveAgentCount {
		t.Fatalf("LoadDataset agents=%d err=%v", len(loaded.Agents), err)
	}
	digest := sha256.Sum256(raw)
	if loaded.rawSHA256 != hex.EncodeToString(digest[:]) {
		t.Fatalf("raw dataset SHA-256 = %q, want %x", loaded.rawSHA256, digest)
	}
	shard, err := SelectShard(loaded, identitiesFor(loaded), 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	if shard.RunID != loaded.RunID || shard.DatasetSHA256 != loaded.rawSHA256 || shard.ShapeSHA256 != loaded.ShapeSHA256 {
		t.Fatalf("shard provenance = %+v", shard)
	}

	secretPath := filepath.Join(dir, "identities.json")
	identitiesRaw, _ := json.Marshal(identitiesFor(dataset))
	if err := os.WriteFile(secretPath, identitiesRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	ids, err := LoadIdentities(secretPath)
	if err != nil || len(ids) != LiveAgentCount || ids[0].ClientSecret != "mounted-secret" {
		t.Fatalf("LoadIdentities count=%d err=%v", len(ids), err)
	}

	withSecret := strings.Replace(string(raw), `"schemaVersion"`, `"clientSecret":"do-not-load","schemaVersion"`, 1)
	if err := os.WriteFile(datasetPath, []byte(withSecret), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadDataset(datasetPath, true); err == nil || strings.Contains(err.Error(), "do-not-load") {
		t.Fatalf("secret-bearing/unknown dataset error = %v", err)
	}
}

func TestLoadDatasetResolvesTemplatesWithoutChangingRawDigest(t *testing.T) {
	dataset := validDataset()
	template := dataset.Agents[0].Capabilities[0]
	template.Name = "shared-template.example.io"
	template.Schema = json.RawMessage(`{"type":"object"}`)
	template.UIHints = json.RawMessage(`{"icon":"widget"}`)
	wantNames := make([]string, len(dataset.Agents))
	zero := 0
	for i := range dataset.Agents {
		wantNames[i] = dataset.Agents[i].Capabilities[0].Name
		dataset.Agents[i].Capabilities = []CapabilitySpec{{Name: wantNames[i], TemplateIndex: &zero}}
	}
	dataset.CapabilityTemplates = []CapabilitySpec{template}
	raw, err := json.Marshal(dataset)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "dataset.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadDataset(path, true)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(raw)
	if loaded.rawSHA256 != hex.EncodeToString(digest[:]) {
		t.Fatalf("raw dataset SHA-256 = %q, want %x", loaded.rawSHA256, digest)
	}
	for i, agent := range loaded.Agents {
		capability := agent.Capabilities[0]
		if capability.Name != wantNames[i] || capability.Kind != template.Kind || capability.ManagementMode != template.ManagementMode || string(capability.Schema) != string(template.Schema) || string(capability.UIHints) != string(template.UIHints) || capability.TemplateIndex != nil {
			t.Fatalf("agent %d template resolution = %+v", i, capability)
		}
	}
	mixed := loaded.Agents[0].Capabilities[0]
	mixed.TemplateIndex = &zero
	loaded.Agents[0].Capabilities[0] = mixed
	if err := resolveCapabilityTemplates(loaded); err == nil {
		t.Fatal("mixed inline/template capability was accepted")
	}
}

func TestParseRunOptionsRequiresDisposableTarget(t *testing.T) {
	args := []string{
		"--dataset=/fixtures/dataset.json", "--identities=/run/secrets/identities.json", "--control-token-file=/run/secrets/token",
		"--scenario=S1", "--shard-index=1", "--shard-count=4",
	}
	opts, err := ParseRunOptions(args)
	if err != nil {
		t.Fatal(err)
	}
	if opts.ShardIndex != 1 || opts.ShardCount != 4 || opts.Ingress != ExpectedIngress || opts.Namespace != ExpectedNamespace {
		t.Fatalf("unexpected options: %+v", opts)
	}
	if opts.SendTimeout <= 0 {
		t.Fatalf("producer defaults not set: %+v", opts)
	}
	if _, err := ParseRunOptions(append(args, "--ingress=example.com")); err == nil {
		t.Fatal("non-disposable ingress passed")
	}
	if _, err := ParseRunOptions([]string{"--dataset=/fixtures/dataset.json"}); err == nil {
		t.Fatal("incomplete live options passed")
	}
}
