package agentfleet

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"time"
)

type DirectedRunOptions struct {
	DatasetPath      string
	IdentitiesPath   string
	ControlTokenPath string
	EndpointMapPath  string
	ShardIndex       int
	ShardCount       int
	Ingress          string
	Namespace        string
}

func ParseDirectedRunOptions(args []string) (DirectedRunOptions, error) {
	var opts DirectedRunOptions
	flags := flag.NewFlagSet("agentfleet-directed-run", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.StringVar(&opts.DatasetPath, "dataset", "", "release dataset JSON")
	flags.StringVar(&opts.IdentitiesPath, "identities", "", "mounted identities JSON")
	flags.StringVar(&opts.ControlTokenPath, "control-token-file", "", "mounted control token")
	flags.StringVar(&opts.EndpointMapPath, "endpoint-map", "", "directed endpoint map JSON")
	flags.IntVar(&opts.ShardIndex, "shard-index", 0, "zero-based directed shard index")
	flags.IntVar(&opts.ShardCount, "shard-count", LiveAgentCount, "directed shard count")
	flags.StringVar(&opts.Ingress, "ingress", ExpectedIngress, "expected disposable ingress")
	flags.StringVar(&opts.Namespace, "namespace", ExpectedNamespace, "expected disposable namespace")
	if err := flags.Parse(args); err != nil {
		return DirectedRunOptions{}, err
	}
	if opts.DatasetPath == "" || opts.IdentitiesPath == "" || opts.ControlTokenPath == "" || opts.EndpointMapPath == "" {
		return DirectedRunOptions{}, errors.New("agentfleet: directed-run requires dataset, identities, control-token-file and endpoint-map")
	}
	if opts.Ingress != ExpectedIngress || opts.Namespace != ExpectedNamespace {
		return DirectedRunOptions{}, errors.New("agentfleet: refusing non-disposable directed target")
	}
	if opts.ShardCount != LiveAgentCount || opts.ShardIndex < 0 || opts.ShardIndex >= opts.ShardCount {
		return DirectedRunOptions{}, fmt.Errorf("agentfleet: directed-run requires one release shard of %d", LiveAgentCount)
	}
	return opts, nil
}

func runDirectedCLI(ctx context.Context, args []string) error {
	opts, err := ParseDirectedRunOptions(args)
	if err != nil {
		return err
	}
	dataset, err := LoadDataset(opts.DatasetPath, true)
	if err != nil {
		return err
	}
	identities, err := LoadIdentities(opts.IdentitiesPath)
	if err != nil {
		return err
	}
	endpoint, err := LoadDirectedEndpoint(opts.EndpointMapPath)
	if err != nil {
		return err
	}
	if endpoint.ShardIndex != opts.ShardIndex || endpoint.ShardCount != opts.ShardCount {
		return errors.New("agentfleet: directed endpoint and CLI shard selection differ")
	}
	shard, err := SelectDirectedShard(dataset, identities, endpoint)
	if err != nil {
		return err
	}
	token, err := readMountedToken(opts.ControlTokenPath)
	if err != nil {
		return err
	}
	runCtx, cancel := context.WithDeadline(ctx, endpoint.ExpiresAt)
	defer cancel()
	fleet, err := NewFleet(shard, RuntimeOptions{
		CapabilityInterval: time.Duration(dataset.CapabilityIntervalSeconds * float64(time.Second)),
		StatusInterval:     time.Duration(dataset.StatusIntervalSeconds * float64(time.Second)),
		ApplyLatency:       50 * time.Millisecond,
		SendTimeout:        5 * time.Second,
	})
	if err != nil {
		return err
	}
	if err := fleet.Start(runCtx); err != nil {
		return err
	}
	defer fleet.Stop()
	server := &http.Server{Addr: endpoint.ControlAddress, Handler: ControlHandler(token, fleet), ReadHeaderTimeout: 5 * time.Second}
	return serveUntilContext(runCtx, server)
}
