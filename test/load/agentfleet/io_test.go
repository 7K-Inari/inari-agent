package agentfleet

import (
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
	if opts.CapabilityInterval <= 0 || opts.StatusInterval <= 0 || opts.SendTimeout <= 0 {
		t.Fatalf("producer defaults not set: %+v", opts)
	}
	if _, err := ParseRunOptions(append(args, "--ingress=example.com")); err == nil {
		t.Fatal("non-disposable ingress passed")
	}
	if _, err := ParseRunOptions([]string{"--dataset=/fixtures/dataset.json"}); err == nil {
		t.Fatal("incomplete live options passed")
	}
}
