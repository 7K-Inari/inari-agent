package telemetry

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

func TestResourceFromEnvAndCustomLabels(t *testing.T) {
	t.Setenv("INARI_AGENT_INSTANCE_ID", "pod-uid-123")
	t.Setenv("INARI_DEPLOYMENT_ENVIRONMENT", "e2e")
	resource, err := ResourceFromEnv("inari-agent", "v1.2.3")
	if err != nil {
		t.Fatal(err)
	}
	if resource.ServiceName != "inari-agent" || resource.ServiceVersion != "v1.2.3" || resource.ServiceInstanceID != "pod-uid-123" || resource.DeploymentEnvironment != "e2e" {
		t.Fatalf("unexpected resource: %+v", resource)
	}

	registry := prometheus.NewRegistry()
	counter := promauto.With(resource.Wrap(registry)).NewCounter(prometheus.CounterOpts{Name: "inari_test_operations_total", Help: "Test."})
	counter.Inc()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	if len(families) != 1 || len(families[0].Metric) != 1 {
		t.Fatalf("unexpected gathered families: %v", families)
	}
	got := map[string]string{}
	for _, label := range families[0].Metric[0].Label {
		got[label.GetName()] = label.GetValue()
	}
	want := map[string]string{
		"service_name":                "inari-agent",
		"service_version":             "v1.2.3",
		"service_instance_id":         "pod-uid-123",
		"deployment_environment_name": "e2e",
	}
	if len(got) != len(want) {
		t.Fatalf("labels = %v, want exactly %v", got, want)
	}
	for key, value := range want {
		if got[key] != value {
			t.Errorf("label %s = %q, want %q", key, got[key], value)
		}
	}
}

func TestResourceRejectsInvalidEnvironment(t *testing.T) {
	t.Setenv("INARI_AGENT_INSTANCE_ID", "pod-uid-123")
	t.Setenv("INARI_DEPLOYMENT_ENVIRONMENT", "tenant-raw-name")
	if _, err := ResourceFromEnv("inari-agent", "dev"); err == nil {
		t.Fatal("expected invalid deployment environment to fail")
	}
}

func TestResourceDefaultsDevelopmentAndHostname(t *testing.T) {
	t.Setenv("INARI_AGENT_INSTANCE_ID", "")
	t.Setenv("INARI_DEPLOYMENT_ENVIRONMENT", "")
	resource, err := ResourceFromEnv("inari-agent", "dev")
	if err != nil {
		t.Fatal(err)
	}
	if resource.DeploymentEnvironment != "development" || resource.ServiceInstanceID == "" {
		t.Fatalf("defaults not resolved: %+v", resource)
	}
}
