package capability

import (
	"context"
	"errors"
	"testing"
	"time"

	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/7K-Inari/inari-agent/internal/stream"
	"github.com/7K-Inari/inari-agent/internal/telemetry"
)

func TestCanonicalMetricContract(t *testing.T) {
	registry := prometheus.NewRegistry()
	resource := telemetry.Resource{ServiceName: "inari-agent", ServiceVersion: "test", ServiceInstanceID: "pod-1", DeploymentEnvironment: "ci"}
	custom := resource.Wrap(registry)
	syncMetrics := stream.NewMetrics(custom)
	metrics := NewMetrics(custom)
	client := &fakeStreamClient{events: make(chan *agentv1.Event)}
	aggregator := NewAggregator("raw-tenant", "raw-cluster", client, nil)
	aggregator.Metrics = metrics
	aggregator.SyncMetrics = syncMetrics
	capability := &agentv1.Capability{Kind: agentv1.CapabilityKind_CAPABILITY_KIND_CRD, Name: "raw-resource-name"}
	if err := aggregator.send(context.Background(), []*agentv1.Capability{capability}, false); err != nil {
		t.Fatal(err)
	}
	if err := aggregator.ReplayFullStateSince(context.Background(), time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	beforeFailure := gatheredCapabilityFamilies(t, registry)
	lastSuccess := beforeFailure["inari_agent_sync_last_success_timestamp_seconds"].Metric[0].Gauge.GetValue()
	if lastSuccess <= 0 {
		t.Fatalf("last success = %v, want Unix timestamp", lastSuccess)
	}

	failed := NewAggregator("raw-tenant", "raw-cluster", &fakeStreamClient{err: errors.New("raw payload https://example.invalid")}, nil)
	failed.Metrics = metrics
	failed.SyncMetrics = syncMetrics
	if err := failed.send(context.Background(), []*agentv1.Capability{capability}, false); err == nil {
		t.Fatal("expected handoff failure")
	}
	families := gatheredCapabilityFamilies(t, registry)
	for name, wantType := range map[string]dto.MetricType{
		"inari_agent_capability_updates_sent_total": dto.MetricType_COUNTER,
		"inari_agent_capability_update_batch_size":  dto.MetricType_HISTOGRAM,
		"inari_agent_capability_update_chunk_bytes": dto.MetricType_HISTOGRAM,
		"inari_agent_sync_duration_seconds":         dto.MetricType_HISTOGRAM,
	} {
		family := families[name]
		if family == nil || family.GetType() != wantType {
			t.Errorf("%s missing or wrong type: %v", name, family)
		}
	}
	batch := families["inari_agent_capability_update_batch_size"].Metric[0].Histogram
	chunk := families["inari_agent_capability_update_chunk_bytes"].Metric[0].Histogram
	if len(batch.Bucket) != 8 || len(chunk.Bucket) != 6 || chunk.Bucket[5].GetUpperBound() != 1048576 {
		t.Fatalf("capability buckets changed: batch=%v chunk=%v", batch.Bucket, chunk.Bucket)
	}
	if got := families["inari_agent_sync_last_success_timestamp_seconds"].Metric[0].Gauge.GetValue(); got != lastSuccess {
		t.Fatalf("failed sync advanced last success: before=%v after=%v", lastSuccess, got)
	}
	syncFamily := families["inari_agent_sync_duration_seconds"]
	if got := capabilityMetricWithLabels(syncFamily, map[string]string{"sync_kind": "incremental", "result": "error", "scope": "agent"}); got == nil || got.Histogram.GetSampleCount() != 1 {
		t.Fatalf("failed incremental sync = %v, want one scoped error", got)
	}
	for _, family := range families {
		for _, metric := range family.Metric {
			for _, label := range metric.Label {
				value := label.GetValue()
				if value == "raw-tenant" || value == "raw-cluster" || value == "raw-resource-name" || value == "raw payload https://example.invalid" {
					t.Errorf("%s leaked raw input: %v", family.GetName(), metric.Label)
				}
			}
		}
	}
}

func TestProducerPathSeriesMaximum(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics := NewMetrics(prometheus.Registerer(registry))
	metrics.observeChunk("incremental", 1, 1024)
	metrics.observeChunk("full", 64, 65536)
	metrics.observeChunk("raw-sync", 1, 1)
	families := gatheredCapabilityFamilies(t, registry)
	total := 0
	for _, family := range families {
		for _, metric := range family.Metric {
			series := 1
			if metric.Histogram != nil {
				series = len(metric.Histogram.Bucket) + 3
			}
			total += series
		}
	}
	if total != 22 {
		t.Fatalf("capability producer-path series = %d, want exactly 22", total)
	}
}

func TestIncrementalSyncObservedWhenCoalescingIsCanceled(t *testing.T) {
	registry := prometheus.NewRegistry()
	watcher := &fakeWatcher{source: SourceCRD, ch: make(chan *agentv1.Capability, 1)}
	aggregator := NewAggregator("tenant-1", "cluster-1", &fakeStreamClient{}, []Watcher{watcher})
	aggregator.BatchWindow = time.Hour
	aggregator.SyncMetrics = stream.NewMetrics(prometheus.Registerer(registry))

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- aggregator.Run(ctx) }()
	capability := &agentv1.Capability{Kind: agentv1.CapabilityKind_CAPABILITY_KIND_CRD, Name: "widgets.example.io"}
	watcher.ch <- capability
	deadline := time.Now().Add(2 * time.Second)
	for aggregator.Checksum() == StateChecksum(nil) && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if aggregator.Checksum() == StateChecksum(nil) {
		t.Fatal("aggregator did not accept the incremental capability")
	}
	cancel()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("aggregator did not stop after cancellation")
	}

	families := gatheredCapabilityFamilies(t, registry)
	syncFamily := families["inari_agent_sync_duration_seconds"]
	metric := capabilityMetricWithLabels(syncFamily, map[string]string{"sync_kind": "incremental", "result": "error", "scope": "agent"})
	if metric == nil || metric.Histogram.GetSampleCount() != 1 || len(syncFamily.Metric) != 1 {
		t.Fatalf("canceled incremental sync = %v, want exactly one error observation", syncFamily)
	}
}

func gatheredCapabilityFamilies(t *testing.T, registry *prometheus.Registry) map[string]*dto.MetricFamily {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]*dto.MetricFamily{}
	for _, family := range families {
		byName[family.GetName()] = family
	}
	return byName
}

func capabilityMetricWithLabels(family *dto.MetricFamily, want map[string]string) *dto.Metric {
	if family == nil {
		return nil
	}
	for _, metric := range family.Metric {
		labels := map[string]string{}
		for _, label := range metric.Label {
			labels[label.GetName()] = label.GetValue()
		}
		match := true
		for key, value := range want {
			if labels[key] != value {
				match = false
			}
		}
		if match {
			return metric
		}
	}
	return nil
}
