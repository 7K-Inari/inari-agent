package command

import (
	"context"
	"errors"
	"testing"
	"time"

	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/7K-Inari/inari-agent/internal/telemetry"
)

func TestCanonicalMetricContract(t *testing.T) {
	registry := prometheus.NewRegistry()
	resource := telemetry.Resource{ServiceName: "inari-agent", ServiceVersion: "test", ServiceInstanceID: "pod-1", DeploymentEnvironment: "ci"}
	metrics := NewMetrics(resource.Wrap(registry))
	dispatcher := NewDispatcher(metrics)
	dispatcher.Register(agentv1.EventType_EVENT_TYPE_INVOKE_ACTION, func(context.Context, *agentv1.Event) (agentv1.CommandResult, string, error) {
		return agentv1.CommandResult_COMMAND_RESULT_APPLIED, "ok", nil
	})
	payload, _ := anypb.New(&agentv1.InvokeAction{CommandId: "raw-command-id"})
	event := commandEvent(t, "raw-event", payload, agentv1.EventTypeString(agentv1.EventType_EVENT_TYPE_INVOKE_ACTION))
	if _, err := dispatcher.HandleEvent(context.Background(), event); err != nil {
		t.Fatal(err)
	}
	if _, err := dispatcher.HandleEvent(context.Background(), event); err != nil {
		t.Fatal(err)
	}
	dispatcher.Register(agentv1.EventType_EVENT_TYPE_APPLY_BUNDLE, func(context.Context, *agentv1.Event) (agentv1.CommandResult, string, error) {
		return agentv1.CommandResult_COMMAND_RESULT_UNSPECIFIED, "", errors.New("raw error https://example.invalid")
	})
	failedPayload, _ := anypb.New(&agentv1.ApplyBundle{CommandId: "raw-command-2"})
	_, _ = dispatcher.HandleEvent(context.Background(), commandEvent(t, "failed", failedPayload, agentv1.EventTypeString(agentv1.EventType_EVENT_TYPE_APPLY_BUNDLE)))
	metrics.ObserveAck(time.Millisecond, agentv1.EventType_EVENT_TYPE_COMMAND_NACK, nil)

	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]*dto.MetricFamily{}
	for _, family := range families {
		byName[family.GetName()] = family
	}
	events := byName["inari_agent_command_events_total"]
	duration := byName["inari_agent_command_duration_seconds"]
	if events == nil || events.GetType() != dto.MetricType_COUNTER || duration == nil || duration.GetType() != dto.MetricType_HISTOGRAM {
		t.Fatalf("canonical command families missing: events=%v duration=%v", events, duration)
	}
	for _, test := range []struct {
		labels map[string]string
		value  float64
	}{
		{map[string]string{"operation": "execute", "result": "success"}, 1},
		{map[string]string{"operation": "execute", "result": "error"}, 1},
		{map[string]string{"operation": "redelivery", "result": "acked"}, 1},
		{map[string]string{"operation": "ack", "result": "nacked"}, 1},
	} {
		metric := commandMetricWithLabels(events, test.labels)
		if metric == nil || metric.Counter.GetValue() != test.value {
			t.Errorf("event labels %v = %v, want %v", test.labels, metric, test.value)
		}
	}
	for _, family := range []*dto.MetricFamily{events, duration} {
		for _, metric := range family.Metric {
			for _, label := range metric.Label {
				if label.GetValue() == "raw-command-id" || label.GetValue() == "raw error https://example.invalid" {
					t.Errorf("raw command/error leaked: %v", metric.Label)
				}
			}
		}
	}
	if metric := commandMetricWithLabels(duration, map[string]string{"operation": "execute", "result": "success"}); metric == nil || metric.Histogram.GetSampleCount() != 1 || len(metric.Histogram.Bucket) != 10 {
		t.Fatalf("execute duration missing or wrong buckets: %v", metric)
	}
}

func commandMetricWithLabels(family *dto.MetricFamily, want map[string]string) *dto.Metric {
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
