package registration

import (
	"context"
	"strings"
	"testing"

	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/7K-Inari/inari-agent/internal/telemetry"
)

func TestCanonicalMetricContract(t *testing.T) {
	registry := prometheus.NewRegistry()
	resource := telemetry.Resource{ServiceName: "inari-agent", ServiceVersion: "test", ServiceInstanceID: "pod-1", DeploymentEnvironment: "ci"}
	metrics := NewMetrics(resource.Wrap(registry))
	registrar := newTestRegistrar(t, &fakeRegistrationHandler{resp: &agentv1.RegisterClusterResponse{
		ClusterId: "raw-cluster-id", ClientId: "raw-client-id", OidcIssuerUrl: "https://issuer.example/raw",
	}})
	registrar.Metrics = metrics
	if _, err := registrar.Register(context.Background(), "raw-bootstrap-token"); err != nil {
		t.Fatal(err)
	}
	if _, err := registrar.Register(context.Background(), ""); err == nil {
		t.Fatal("expected empty-token failure")
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]*dto.MetricFamily{}
	for _, family := range families {
		byName[family.GetName()] = family
	}
	duration := byName["inari_agent_registration_duration_seconds"]
	events := byName["inari_agent_registration_events_total"]
	if duration == nil || duration.GetType() != dto.MetricType_HISTOGRAM {
		t.Fatalf("registration duration missing or wrong type: %v", duration)
	}
	if events == nil || events.GetType() != dto.MetricType_COUNTER {
		t.Fatalf("registration events missing or wrong type: %v", events)
	}
	if len(duration.Metric) != 2 || len(events.Metric) != 2 {
		t.Fatalf("want one success and one invalid observation, got duration=%d events=%d", len(duration.Metric), len(events.Metric))
	}
	for _, family := range []*dto.MetricFamily{duration, events} {
		for _, metric := range family.Metric {
			labels := map[string]string{}
			for _, label := range metric.Label {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["service_name"] != "inari-agent" || labels["service_version"] != "test" || labels["service_instance_id"] != "pod-1" || labels["deployment_environment_name"] != "ci" {
				t.Errorf("wrong resource labels: %v", labels)
			}
			if labels["operation"] != "register" {
				t.Errorf("operation = %q, want register", labels["operation"])
			}
			for _, value := range labels {
				if strings.Contains(value, "raw-") || strings.Contains(value, "https://") {
					t.Errorf("identity/URL leaked in labels: %v", labels)
				}
			}
		}
	}
	buckets := duration.Metric[0].Histogram.Bucket
	if len(buckets) != 10 || buckets[0].GetUpperBound() != 0.5 || buckets[len(buckets)-1].GetUpperBound() != 600 {
		t.Fatalf("wrong sync buckets: %v", buckets)
	}
}
