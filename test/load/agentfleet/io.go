package agentfleet

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"
)

// RunOptions is the explicit live simulator command contract.
type RunOptions struct {
	DatasetPath      string
	IdentitiesPath   string
	ControlTokenPath string
	Scenario         string
	ShardIndex       int
	ShardCount       int
	Ingress          string
	Namespace        string
	ListenAddress    string
	ApplyLatency     time.Duration
	SendTimeout      time.Duration
}

func decodeFixture(path string, out any) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = file.Close() }()
	decoder := json.NewDecoder(io.LimitReader(file, 256<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(out); err != nil {
		return err
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("agentfleet: fixture contains trailing JSON")
	}
	return nil
}

func LoadDataset(path string, live bool) (*Dataset, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("agentfleet: read dataset: %w", err)
	}
	raw, err := io.ReadAll(io.LimitReader(file, (256<<20)+1))
	closeErr := file.Close()
	if err != nil {
		return nil, fmt.Errorf("agentfleet: read dataset: %w", err)
	}
	if closeErr != nil {
		return nil, fmt.Errorf("agentfleet: read dataset: %w", closeErr)
	}
	if len(raw) > 256<<20 {
		return nil, fmt.Errorf("agentfleet: dataset exceeds fixture size bound")
	}
	var dataset Dataset
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&dataset); err != nil {
		return nil, fmt.Errorf("agentfleet: read dataset: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("agentfleet: fixture contains trailing JSON")
	}
	digest := sha256.Sum256(raw)
	dataset.rawSHA256 = hex.EncodeToString(digest[:])
	if err := resolveCapabilityTemplates(&dataset); err != nil {
		return nil, err
	}
	if err := ValidateDataset(&dataset, live); err != nil {
		return nil, err
	}
	return &dataset, nil
}

func LoadIdentities(path string) ([]Identity, error) {
	var identities []Identity
	if err := decodeFixture(path, &identities); err != nil {
		return nil, fmt.Errorf("agentfleet: read mounted identities: %w", err)
	}
	seen := map[string]bool{}
	for _, id := range identities {
		if id.ClusterID == "" || id.TenantID == "" || id.ClientID == "" || id.ClientSecret == "" || id.TokenURL == "" || id.ControlPlane == "" {
			return nil, errors.New("agentfleet: mounted identity is incomplete")
		}
		if seen[id.ClusterID] {
			return nil, fmt.Errorf("agentfleet: duplicate identity for cluster %q", id.ClusterID)
		}
		seen[id.ClusterID] = true
	}
	return identities, nil
}

func ParseRunOptions(args []string) (RunOptions, error) {
	var opts RunOptions
	flags := flag.NewFlagSet("agentfleet-run", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.StringVar(&opts.DatasetPath, "dataset", "", "dataset JSON")
	flags.StringVar(&opts.IdentitiesPath, "identities", "", "mounted identities JSON")
	flags.StringVar(&opts.ControlTokenPath, "control-token-file", "", "mounted control token")
	flags.StringVar(&opts.Scenario, "scenario", "S1", "scenario ID")
	flags.IntVar(&opts.ShardIndex, "shard-index", 0, "zero-based shard index")
	flags.IntVar(&opts.ShardCount, "shard-count", 4, "shard count")
	flags.StringVar(&opts.Ingress, "ingress", ExpectedIngress, "expected disposable ingress")
	flags.StringVar(&opts.Namespace, "namespace", ExpectedNamespace, "expected disposable namespace")
	flags.StringVar(&opts.ListenAddress, "listen-address", ":8080", "control listener")
	flags.DurationVar(&opts.ApplyLatency, "apply-latency", 50*time.Millisecond, "synthetic command apply latency")
	flags.DurationVar(&opts.SendTimeout, "send-timeout", 5*time.Second, "non-pong send timeout")
	if err := flags.Parse(args); err != nil {
		return RunOptions{}, err
	}
	if opts.DatasetPath == "" || opts.IdentitiesPath == "" || opts.ControlTokenPath == "" {
		return RunOptions{}, errors.New("agentfleet: dataset, identities and control-token-file are required")
	}
	if opts.Ingress != ExpectedIngress || opts.Namespace != ExpectedNamespace {
		return RunOptions{}, errors.New("agentfleet: refusing non-disposable target")
	}
	switch opts.Scenario {
	case "S1", "S2", "S3", "S4", "S5":
	default:
		return RunOptions{}, fmt.Errorf("agentfleet: unsupported scenario %q", opts.Scenario)
	}
	if opts.ShardCount <= 0 || opts.ShardIndex < 0 || opts.ShardIndex >= opts.ShardCount {
		return RunOptions{}, errors.New("agentfleet: invalid shard selection")
	}
	if opts.SendTimeout <= 0 || opts.ApplyLatency < 0 {
		return RunOptions{}, errors.New("agentfleet: invalid producer timing")
	}
	return opts, nil
}
