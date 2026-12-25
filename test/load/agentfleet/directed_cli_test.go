package agentfleet

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDirectedRunRequiresExplicitInputs(t *testing.T) {
	err := RunCLI(context.Background(), []string{"directed-run"})
	if err == nil || !strings.Contains(err.Error(), "dataset") {
		t.Fatalf("directed-run without inputs error = %v", err)
	}
}

func writeDirectedRunInputs(t *testing.T, endpoint *DirectedEndpoint) (datasetPath, identitiesPath, endpointPath string) {
	t.Helper()
	dataset := validDataset()
	rawDataset, err := json.Marshal(dataset)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(rawDataset)
	endpoint.DatasetSHA256 = hex.EncodeToString(digest[:])
	datasetPath = filepath.Join(t.TempDir(), "dataset.json")
	if err := os.WriteFile(datasetPath, rawDataset, 0o600); err != nil {
		t.Fatal(err)
	}
	identitiesPath = filepath.Join(t.TempDir(), "identities.json")
	rawIdentities, err := json.Marshal(identitiesFor(dataset)[:1])
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(identitiesPath, rawIdentities, 0o600); err != nil {
		t.Fatal(err)
	}
	return datasetPath, identitiesPath, writeDirectedEndpoint(t, endpoint)
}

func validDirectedArgs(datasetPath, identitiesPath, endpointPath string) []string {
	return []string{
		"--dataset", datasetPath,
		"--identities", identitiesPath,
		"--control-token-file", filepath.Join("missing", "token"),
		"--endpoint-map", endpointPath,
	}
}

func TestDirectedRunRejectsArbitraryRuntimeFlags(t *testing.T) {
	_, _, endpoint := validDirectedFixture()
	datasetPath, identitiesPath, endpointPath := writeDirectedRunInputs(t, endpoint)
	args := append(validDirectedArgs(datasetPath, identitiesPath, endpointPath), "--scenario", "S2")
	err := runDirectedCLI(context.Background(), args)
	if err == nil || !strings.Contains(err.Error(), "flag provided but not defined") {
		t.Fatalf("arbitrary scenario flag error = %v", err)
	}
}

func TestDirectedRunRejectsNonDisposableTarget(t *testing.T) {
	_, err := ParseDirectedRunOptions([]string{
		"--dataset", "dataset", "--identities", "ids", "--control-token-file", "token",
		"--endpoint-map", "map", "--namespace", "default",
	})
	if err == nil || !strings.Contains(err.Error(), "non-disposable") {
		t.Fatalf("non-disposable directed target error = %v", err)
	}
}

func TestDirectedRunRejectsShardMismatchBeforeTokenOrProtocol(t *testing.T) {
	_, _, endpoint := validDirectedFixture()
	endpoint.ShardIndex = 1
	endpoint.ClusterID = "e2e-run-load-c001"
	datasetPath, identitiesPath, endpointPath := writeDirectedRunInputs(t, endpoint)
	err := runDirectedCLI(context.Background(), validDirectedArgs(datasetPath, identitiesPath, endpointPath))
	if err == nil || !strings.Contains(err.Error(), "differ") {
		t.Fatalf("shard mismatch error = %v", err)
	}
}

func TestDirectedRunRejectsExpiredMapBeforeTokenOrProtocol(t *testing.T) {
	_, _, endpoint := validDirectedFixture()
	endpoint.ExpiresAt = endpoint.ExpiresAt.AddDate(-1, 0, 0)
	datasetPath, identitiesPath, endpointPath := writeDirectedRunInputs(t, endpoint)
	err := runDirectedCLI(context.Background(), validDirectedArgs(datasetPath, identitiesPath, endpointPath))
	if err == nil || !strings.Contains(err.Error(), "expired") {
		t.Fatalf("expired map error = %v", err)
	}
}

func TestOrdinaryRunRejectsEndpointMap(t *testing.T) {
	_, err := ParseRunOptions([]string{
		"--dataset", "dataset", "--identities", "ids", "--control-token-file", "token",
		"--endpoint-map", "map",
	})
	if err == nil || !strings.Contains(err.Error(), "flag provided but not defined") {
		t.Fatalf("ordinary run accepted endpoint-map: %v", err)
	}
}
