package tunnelagent

import (
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	tunnelv2 "github.com/7K-Inari/inari-api/gen/go/inari/tunnel/v2"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/7K-Inari/inari-agent/internal/telemetry"
)

func TestCanonicalMetricContract(t *testing.T) {
	registry := prometheus.NewRegistry()
	resource := telemetry.Resource{ServiceName: "inari-tunnel-agent", ServiceVersion: "test", ServiceInstanceID: "pod-1", DeploymentEnvironment: "ci"}
	metrics := NewMetrics(resource.Wrap(registry))
	metrics.setSessionConnected(true)
	metrics.setActiveConnections(2)
	metrics.observeOpen(time.Second, "none", nil)
	metrics.observeOpen(2*time.Second, "other", errors.New("raw URL https://example.invalid/raw-connection"))
	metrics.observeClose(3*time.Second, "other")
	metrics.observeClose(4*time.Second, "byte_cap_exceeded")
	metrics.observeBytes("upstream", 10)
	metrics.observeBytes("downstream", 20)
	metrics.observeError("no_tunnel")

	families := gatheredTunnelFamilies(t, registry)
	for name, wantType := range map[string]dto.MetricType{
		"inari_tunnel_sessions_active":                  dto.MetricType_GAUGE,
		"inari_tunnel_connections_active":               dto.MetricType_GAUGE,
		"inari_tunnel_connection_open_duration_seconds": dto.MetricType_HISTOGRAM,
		"inari_tunnel_connection_duration_seconds":      dto.MetricType_HISTOGRAM,
		"inari_tunnel_relayed_bytes_total":              dto.MetricType_COUNTER,
		"inari_tunnel_connection_events_total":          dto.MetricType_COUNTER,
	} {
		family := families[name]
		if family == nil || family.GetType() != wantType {
			t.Errorf("%s missing or wrong type: %v", name, family)
		}
	}
	open := families["inari_tunnel_connection_open_duration_seconds"].Metric[0].Histogram
	lifetime := families["inari_tunnel_connection_duration_seconds"].Metric[0].Histogram
	if len(open.Bucket) != 10 || open.Bucket[0].GetUpperBound() != 0.01 || len(lifetime.Bucket) != 9 {
		t.Fatalf("wrong tunnel buckets: open=%v lifetime=%v", open.Bucket, lifetime.Bucket)
	}
	for name, family := range families {
		for _, metric := range family.Metric {
			labels := map[string]string{}
			for _, label := range metric.Label {
				labels[label.GetName()] = label.GetValue()
				if label.GetValue() == "raw-connection" || strings.Contains(label.GetValue(), "https://") {
					t.Errorf("%s leaked raw input: %v", name, metric.Label)
				}
			}
			if labels["service_name"] != "inari-tunnel-agent" || labels["service_version"] != "test" || labels["service_instance_id"] != "pod-1" || labels["deployment_environment_name"] != "ci" {
				t.Errorf("%s has wrong resource labels: %v", name, labels)
			}
		}
	}
}

func TestHandlerMetricsSuccessFailureAndConcurrentReset(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics := NewMetrics(prometheus.Registerer(registry))
	messages := &capture{}
	handler := NewHandler(&stubDoer{t: t}, metrics)
	handler.SetSend(messages.send)
	handler.Handle(openMsg("raw-connection-id"))
	messages.waitFor(t, func(message *tunnelv2.TunnelMessage) bool { return message.GetClose() != nil }, "normal close")
	waitForNoConnections(t, handler)

	failedCapture := &capture{}
	failed := NewHandler(&stubDoer{t: t, respond: func(*tunnelv2.TunnelOpen, io.Reader) (*Result, error) {
		return nil, errors.New("raw open failure")
	}}, metrics)
	failed.SetSend(failedCapture.send)
	failed.Handle(openMsg("raw-failed-connection"))
	failedCapture.waitFor(t, func(message *tunnelv2.TunnelMessage) bool { return message.GetClose() != nil }, "failed-open close")
	waitForNoConnections(t, failed)

	blockingCapture := &capture{}
	blocking := NewHandler(&stubDoer{t: t, respond: func(*tunnelv2.TunnelOpen, io.Reader) (*Result, error) {
		reader, writer := io.Pipe()
		t.Cleanup(func() { _ = writer.Close() })
		return &Result{Status: 200, Body: reader}, nil
	}}, metrics)
	blocking.SetSend(blockingCapture.send)
	blocking.Handle(openMsg("raw-reset-connection"))
	blockingCapture.waitFor(t, func(message *tunnelv2.TunnelMessage) bool { return message.GetOpenResult() != nil }, "blocking OpenResult")
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); blocking.ResetAll("stream-ended") }()
	}
	wg.Wait()

	families := gatheredTunnelFamilies(t, registry)
	if got := families["inari_tunnel_connections_active"].Metric[0].Gauge.GetValue(); got != 0 {
		t.Fatalf("active connections = %v, want 0", got)
	}
	openEvents := families["inari_tunnel_connection_events_total"]
	if metric := tunnelMetricWithLabels(openEvents, map[string]string{"event": "open", "result": "success", "reason": "none"}); metric == nil || metric.Counter.GetValue() != 2 {
		t.Fatalf("successful opens = %v, want normal and reset connections exactly once", metric)
	}
	if metric := tunnelMetricWithLabels(openEvents, map[string]string{"event": "open", "result": "error", "reason": "other"}); metric == nil || metric.Counter.GetValue() != 1 {
		t.Fatalf("failed open = %v, want one", metric)
	}
	lifetimes := families["inari_tunnel_connection_duration_seconds"]
	if metric := tunnelMetricWithLabels(lifetimes, map[string]string{"close_reason": "other"}); metric == nil || metric.Histogram.GetSampleCount() != 1 {
		t.Fatalf("normal lifetime = %v, want one and none for failed open", metric)
	}
	if metric := tunnelMetricWithLabels(lifetimes, map[string]string{"close_reason": "shutdown"}); metric == nil || metric.Histogram.GetSampleCount() != 1 {
		t.Fatalf("reset lifetime = %v, want exactly one under concurrent ResetAll", metric)
	}
}

func TestProducerPathSeriesMaximum(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics := NewMetrics(prometheus.Registerer(registry))
	metrics.setSessionConnected(true)
	metrics.setSessionConnected(false)
	metrics.setActiveConnections(0)
	reasons := []string{"none", "byte_cap_exceeded", "no_tunnel", "max_lifetime", "shutdown", "recv_error", "send_error", "other"}
	metrics.observeOpen(time.Second, "none", nil)
	for _, reason := range reasons {
		metrics.observeOpen(time.Second, reason, errors.New("raw open failure"))
	}
	for _, reason := range []string{"max_lifetime", "byte_cap_exceeded", "shutdown", "recv_error", "send_error", "other"} {
		metrics.observeClose(time.Second, reason)
	}
	metrics.observeBytes("upstream", 1)
	metrics.observeBytes("downstream", 1)
	for _, reason := range reasons {
		metrics.observeError(reason)
	}
	// Invalid values must not create identity-bearing or additional series.
	metrics.observeOpen(time.Second, "raw-connection-identity", errors.New("raw open failure"))
	metrics.observeClose(time.Second, "raw-connection-identity")
	metrics.observeError("raw-connection-identity")
	metrics.observeBytes("raw-direction", 1)
	metrics.observeBytes("upstream", -1)

	families := gatheredTunnelFamilies(t, registry)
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
	if total != 215 {
		t.Fatalf("tunnel producer-path series = %d, want exactly 215", total)
	}
}

func TestConnectionLifetimeStartsAfterSuccessfulOpen(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics := NewMetrics(prometheus.Registerer(registry))
	openEntered := make(chan struct{})
	releaseOpen := make(chan struct{})
	messages := &capture{}
	handler := NewHandler(&stubDoer{t: t, respond: func(*tunnelv2.TunnelOpen, io.Reader) (*Result, error) {
		close(openEntered)
		<-releaseOpen
		return &Result{Status: 200, Body: io.NopCloser(strings.NewReader(""))}, nil
	}}, metrics)
	handler.SetSend(messages.send)
	handler.Handle(openMsg("timed-connection"))
	<-openEntered

	handler.mu.Lock()
	connection := handler.conns["timed-connection"]
	connection.created = connection.created.Add(-time.Hour)
	handler.mu.Unlock()
	close(releaseOpen)
	messages.waitFor(t, func(message *tunnelv2.TunnelMessage) bool { return message.GetClose() != nil }, "normal close")
	waitForNoConnections(t, handler)

	deadline := time.Now().Add(2 * time.Second)
	for {
		families := gatheredTunnelFamilies(t, registry)
		open := tunnelMetricWithLabels(families["inari_tunnel_connection_open_duration_seconds"], map[string]string{"result": "success", "reason": "none"})
		lifetime := tunnelMetricWithLabels(families["inari_tunnel_connection_duration_seconds"], map[string]string{"close_reason": "other"})
		if open != nil && lifetime != nil {
			if open.Histogram.GetSampleSum() < 3500 {
				t.Fatalf("open duration = %v, want the injected one-hour open delay", open.Histogram.GetSampleSum())
			}
			if lifetime.Histogram.GetSampleSum() >= open.Histogram.GetSampleSum()/2 {
				t.Fatalf("lifetime = %v includes open duration %v", lifetime.Histogram.GetSampleSum(), open.Histogram.GetSampleSum())
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for open and lifetime observations")
		}
		time.Sleep(time.Millisecond)
	}
}

func waitForNoConnections(t *testing.T, handler *Handler) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for handler.ActiveConns() != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if handler.ActiveConns() != 0 {
		t.Fatal("connections did not drain")
	}
}

func gatheredTunnelFamilies(t *testing.T, registry *prometheus.Registry) map[string]*dto.MetricFamily {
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

func tunnelMetricWithLabels(family *dto.MetricFamily, want map[string]string) *dto.Metric {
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
