package agentfleet

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/7K-Inari/inari-agent/internal/capability"
	"github.com/7K-Inari/inari-agent/internal/stream"
	"github.com/7K-Inari/inari-agent/internal/telemetry"
)

type benchmarkCanonicalClient struct{ sends atomic.Int64 }

func (c *benchmarkCanonicalClient) Run(context.Context) error { return nil }
func (c *benchmarkCanonicalClient) Send(context.Context, *agentv1.Event) error {
	c.sends.Add(1)
	return nil
}
func (c *benchmarkCanonicalClient) Events() <-chan *agentv1.Event { return nil }

func BenchmarkCRDHeavyCanonicalSyncAndScrape(b *testing.B) {
	const capabilityCount = 256
	schema := json.RawMessage(`{"type":"object","properties":{"spec":{"type":"object","properties":{"replicas":{"type":"integer"},"image":{"type":"string"}}}}}`)
	specs := make([]CapabilitySpec, 0, capabilityCount)
	for i := 0; i < capabilityCount; i++ {
		specs = append(specs, CapabilitySpec{
			Kind: "crd", Group: "example.io", Name: fmt.Sprintf("widgets-%d.example.io", i), Version: "v1",
			ManagementMode: "observe-only", Schema: schema,
		})
	}
	watchers, err := NewSyntheticWatchers(specs, time.Hour)
	if err != nil {
		b.Fatal(err)
	}
	resource := telemetry.Resource{ServiceName: "inari-agent", ServiceVersion: "bench", ServiceInstanceID: "bench-pod", DeploymentEnvironment: "ci"}
	registry := prometheus.NewRegistry()
	custom := resource.Wrap(registry)
	client := &benchmarkCanonicalClient{}
	aggregator := capability.NewAggregator("benchmark-tenant", "benchmark-cluster", client, watchers)
	aggregator.Metrics = capability.NewMetrics(custom)
	aggregator.SyncMetrics = stream.NewMetrics(custom)
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- aggregator.Run(ctx) }()
	deadline := time.Now().Add(5 * time.Second)
	for client.sends.Load() < capabilityCount/64 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if client.sends.Load() < capabilityCount/64 {
		b.Fatal("synthetic CRD snapshot did not finish initial handoff")
	}
	cancel()
	if err := <-runDone; err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := aggregator.ReplayFullState(context.Background()); err != nil {
			b.Fatal(err)
		}
		if _, err := registry.Gather(); err != nil {
			b.Fatal(err)
		}
	}
}
