package agentfleet

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"
	"time"
)

const (
	DirectedEndpointSchemaVersion = "inari.agentfleet.directed-endpoint/v1"
	DirectedEndpointPurpose       = "ownership-transport"
	directedEndpointMaxBytes      = 64 << 10
)

type DirectedEndpoint struct {
	SchemaVersion      string    `json:"schemaVersion"`
	Purpose            string    `json:"purpose"`
	RunID              string    `json:"runId"`
	DatasetSHA256      string    `json:"datasetSha256"`
	ShapeSHA256        string    `json:"shapeSha256"`
	TargetSHA          string    `json:"targetSha"`
	TargetImageDigest  string    `json:"targetImageDigest"`
	Namespace          string    `json:"namespace"`
	PublicControlPlane string    `json:"publicControlPlane"`
	EndpointID         string    `json:"endpointId"`
	ClusterID          string    `json:"clusterId"`
	ShardIndex         int       `json:"shardIndex"`
	ShardCount         int       `json:"shardCount"`
	Address            string    `json:"address"`
	ControlAddress     string    `json:"controlAddress"`
	TargetRefSHA256    string    `json:"targetRefSha256"`
	ExpiresAt          time.Time `json:"expiresAt"`
	RawSHA256          string    `json:"-"`
}

func directedEndpointPorts(endpointID string) (address, controlAddress string, ok bool) {
	switch endpointID {
	case "server-a":
		return "http://127.0.0.1:18301", "127.0.0.1:18401", true
	case "server-b":
		return "http://127.0.0.1:18302", "127.0.0.1:18402", true
	default:
		return "", "", false
	}
}

func exactLowerHex(value string, bytes int) bool {
	if len(value) != bytes*2 {
		return false
	}
	for _, r := range value {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

func LoadDirectedEndpoint(path string) (*DirectedEndpoint, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 || info.Size() <= 0 || info.Size() > directedEndpointMaxBytes {
		return nil, errors.New("agentfleet: directed endpoint map must be a regular 0600 file of at most 64 KiB")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var endpoint DirectedEndpoint
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&endpoint); err != nil {
		return nil, fmt.Errorf("agentfleet: decode directed endpoint map: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return nil, errors.New("agentfleet: directed endpoint map contains trailing JSON")
	}
	if endpoint.SchemaVersion != DirectedEndpointSchemaVersion || endpoint.Purpose != DirectedEndpointPurpose {
		return nil, errors.New("agentfleet: invalid directed endpoint schema or purpose")
	}
	if !validRunID(endpoint.RunID) || endpoint.Namespace != ExpectedNamespace || endpoint.PublicControlPlane != "https://"+ExpectedAgentIngress {
		return nil, errors.New("agentfleet: directed endpoint has invalid run or disposable target")
	}
	if !exactLowerHex(endpoint.DatasetSHA256, 32) || !exactLowerHex(endpoint.ShapeSHA256, 32) || !exactLowerHex(endpoint.TargetRefSHA256, 32) {
		return nil, errors.New("agentfleet: directed endpoint dataset/shape/target reference hashes are invalid")
	}
	if !exactLowerHex(endpoint.TargetSHA, 20) || !strings.HasPrefix(endpoint.TargetImageDigest, "sha256:") || !exactLowerHex(strings.TrimPrefix(endpoint.TargetImageDigest, "sha256:"), 32) {
		return nil, errors.New("agentfleet: directed endpoint target identity is invalid")
	}
	if endpoint.ClusterID == "" || endpoint.ShardCount != LiveAgentCount || endpoint.ShardIndex < 0 || endpoint.ShardIndex >= endpoint.ShardCount {
		return nil, errors.New("agentfleet: directed endpoint requires one release-profile cluster shard")
	}
	address, controlAddress, ok := directedEndpointPorts(endpoint.EndpointID)
	if !ok || endpoint.Address != address || endpoint.ControlAddress != controlAddress {
		return nil, errors.New("agentfleet: directed endpoint has a non-allowlisted address or control listener")
	}
	parsed, err := url.ParseRequestURI(endpoint.Address)
	if err != nil || parsed.Scheme != "http" || parsed.Host != "127.0.0.1:18301" && parsed.Host != "127.0.0.1:18302" {
		return nil, errors.New("agentfleet: directed endpoint requires canonical loopback h2c")
	}
	if endpoint.ExpiresAt.IsZero() || !endpoint.ExpiresAt.After(time.Now().UTC()) {
		return nil, errors.New("agentfleet: directed endpoint map is expired")
	}
	digest := sha256.Sum256(raw)
	endpoint.RawSHA256 = hex.EncodeToString(digest[:])
	return &endpoint, nil
}

func SelectDirectedShard(dataset *Dataset, identities []Identity, endpoint *DirectedEndpoint) (*Shard, error) {
	if dataset == nil || endpoint == nil {
		return nil, errors.New("agentfleet: directed dataset and endpoint map are required")
	}
	if dataset.Profile != "" && dataset.Profile != DatasetProfileRelease {
		return nil, errors.New("agentfleet: directed endpoint supports only the release profile")
	}
	if err := ValidateDataset(dataset, true); err != nil {
		return nil, err
	}
	if dataset.RunID != endpoint.RunID || dataset.ShapeSHA256 != endpoint.ShapeSHA256 {
		return nil, errors.New("agentfleet: directed endpoint run or shape does not match the dataset")
	}
	shard, err := SelectShard(dataset, identities, endpoint.ShardIndex, endpoint.ShardCount)
	if err != nil {
		return nil, err
	}
	if len(shard.Agents) != 1 || shard.Agents[0].Agent.ClusterID != endpoint.ClusterID || shard.DatasetSHA256 != endpoint.DatasetSHA256 {
		return nil, errors.New("agentfleet: directed endpoint does not match the selected identity/dataset")
	}
	selected := shard.Agents[0]
	selected.Identity.ControlPlane = endpoint.Address
	return &Shard{
		Index: shard.Index, Count: shard.Count, RunID: shard.RunID,
		DatasetSHA256: shard.DatasetSHA256, ShapeSHA256: shard.ShapeSHA256,
		Agents: []RuntimeSpec{selected},
	}, nil
}
