package status

import (
	"context"
	"errors"
	"testing"

	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/7K-Inari/inari-agent/internal/telemetry"
	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
)

type statusErrorSender struct{ err error }

func (s statusErrorSender) Send(context.Context, *agentv1.Event) error { return s.err }

func TestCanonicalMetricContract(t *testing.T) {
	registry := prometheus.NewRegistry()
	resource := telemetry.Resource{ServiceName: "inari-agent", ServiceVersion: "test", ServiceInstanceID: "pod-1", DeploymentEnvironment: "ci"}
	metrics := NewMetrics(resource.Wrap(registry))
	sender := &captureSender{signal: make(chan struct{}, 1)}
	streamer := NewStreamer(logr.Discard(), nil, sender, "argocd", nil, nil)
	streamer.Metrics = metrics
	object := app("raw-object-name", "Healthy", "Synced")
	streamer.emit(context.Background(), object, false)
	streamer.emit(context.Background(), object, false)
	streamer.Reset()
	streamer.emit(context.Background(), object, false)
	streamer.emit(context.Background(), struct{}{}, false)

	failed := NewStreamer(logr.Discard(), nil, statusErrorSender{errors.New("raw error message")}, "argocd", nil, nil)
	failed.Metrics = metrics
	failed.emit(context.Background(), app("raw-object-2", "Healthy", "Synced"), false)

	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	if len(families) != 1 || families[0].GetName() != "inari_agent_status_reports_total" || families[0].GetType() != dto.MetricType_COUNTER {
		t.Fatalf("unexpected status families: %v", families)
	}
	for result, want := range map[string]float64{"changed": 2, "unchanged": 1, "unmatched": 1, "error": 1} {
		metric := statusMetricWithLabels(families[0], map[string]string{"kind": "status", "result": result})
		if metric == nil || metric.Counter.GetValue() != want {
			t.Errorf("status result %s = %v, want %v", result, metric, want)
		}
	}
	for _, metric := range families[0].Metric {
		for _, label := range metric.Label {
			if label.GetValue() == "raw-object-name" || label.GetValue() == "raw error message" {
				t.Errorf("raw status input leaked: %v", metric.Label)
			}
		}
	}
}

func TestProducerPathSeriesMaximum(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics := NewMetrics(prometheus.Registerer(registry))
	for _, kind := range []string{"capability", "status", "addon", "metadata", "other"} {
		for _, result := range []string{"changed", "unchanged", "unmatched", "error"} {
			metrics.Observe(kind, result)
		}
	}
	metrics.Observe("raw-kind", "raw-result")
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, family := range families {
		total += len(family.Metric)
	}
	if total != 20 {
		t.Fatalf("status producer-path series = %d, want exactly 20", total)
	}
}

func statusMetricWithLabels(family *dto.MetricFamily, want map[string]string) *dto.Metric {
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
