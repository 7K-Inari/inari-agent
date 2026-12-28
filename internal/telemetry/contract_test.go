package telemetry_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/7K-Inari/inari-agent/internal/controller"
	"github.com/7K-Inari/inari-agent/internal/telemetry"
	"github.com/7K-Inari/inari-agent/internal/tunnelagent"
)

func TestCanonicalDeclaredAndActualSeriesBudgets(t *testing.T) {
	agentDeclared := []int{78, 6, 78, 6, 12, 156, 156, 6, 12, 1, 1, 1, 52, 4, 2, 56, 52, 4, 1, 6, 2, 11, 9}
	if got := sumSeries(agentDeclared); got != 712 || got+512 != 1224 || got+512 > 2000 {
		t.Fatalf("agent declared budget = %d custom / %d reserved, want 712 / 1224 within 2000", got, got+512)
	}
	tunnelDeclared := []int{1, 1, 52, 48, 2, 6}
	if got := sumSeries(tunnelDeclared); got != 110 || got+512 != 622 || got+512 > 2000 {
		t.Fatalf("tunnel declared budget = %d custom / %d reserved, want 110 / 622 within 2000", got, got+512)
	}
	// Hard maxima for the implemented observation methods, not a raw
	// result/reason Cartesian product: success has reason=none, and command
	// methods emit only their declared execute/redelivery/ACK combinations.
	agentMaximum := sumSeries([]int{429, 33, 143, 11, 72, 156, 21, 196, 86, 140, 1, 20, 22})
	if agentMaximum != 1330 || agentMaximum+512 != 1842 || agentMaximum+512 > 2000 {
		t.Fatalf("agent producer-path maximum = %d custom / %d reserved, want 1330 / 1842", agentMaximum, agentMaximum+512)
	}
	tunnelMaximum := sumSeries([]int{2, 117, 72, 2, 22})
	if tunnelMaximum != 215 || tunnelMaximum+512 != 727 || tunnelMaximum+512 > 2000 {
		t.Fatalf("tunnel producer-path maximum = %d custom / %d reserved, want 215 / 727", tunnelMaximum, tunnelMaximum+512)
	}

	resource := telemetry.Resource{ServiceName: "inari-agent", ServiceVersion: "test", ServiceInstanceID: "pod-uid", DeploymentEnvironment: "ci"}
	agentRegistry := prometheus.NewRegistry()
	agent := controller.NewMetrics(resource.Wrap(agentRegistry))
	agent.Registration.Observe("register", time.Millisecond, nil)
	agent.Registration.Observe("redeem", 2*time.Millisecond, errors.New("raw registration https://example.invalid"))
	agent.Stream.ObserveSync("resync", time.Now().Add(-time.Second), nil)
	agent.Stream.ObserveSync("incremental", time.Now().Add(-time.Second), errors.New("raw sync error"))
	ack := &agentv1.CommandAck{CommandId: "raw-command", Result: agentv1.CommandResult_COMMAND_RESULT_APPLIED}
	agent.Command.ObserveExecute(time.Millisecond, ack, nil)
	agent.Command.ObserveRedelivery(ack)
	agent.Command.ObserveAck(time.Millisecond, agentv1.EventType_EVENT_TYPE_COMMAND_ACK, nil)
	agent.Status.Observe("status", "changed")
	agent.Status.Observe("status", "error")
	assertContractRegistry(t, agentRegistry, "inari-agent", 2000)

	tunnelResource := telemetry.Resource{ServiceName: "inari-tunnel-agent", ServiceVersion: "test", ServiceInstanceID: "pod-uid", DeploymentEnvironment: "ci"}
	tunnelRegistry, custom := telemetry.NewRegistry(tunnelResource)
	tunnelagent.NewMetrics(custom)
	assertContractRegistry(t, tunnelRegistry, "inari-tunnel-agent", 2000)
}

func sumSeries(values []int) int {
	total := 0
	for _, value := range values {
		total += value
	}
	return total
}

func assertContractRegistry(t *testing.T, gatherer prometheus.Gatherer, serviceName string, limit int) {
	t.Helper()
	families, err := gatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	total := 0
	custom := 0
	for _, family := range families {
		for _, metric := range family.Metric {
			series := 1
			if metric.Histogram != nil {
				series = len(metric.Histogram.Bucket) + 3
			}
			total += series
			if !strings.HasPrefix(family.GetName(), "inari_") {
				continue
			}
			custom += series
			labels := map[string]string{}
			for _, label := range metric.Label {
				name, value := label.GetName(), label.GetValue()
				labels[name] = value
				for _, forbidden := range []string{"raw-cluster", "raw-command", "raw registration", "raw sync error", "https://example.invalid"} {
					if strings.Contains(value, forbidden) {
						t.Errorf("%s leaked %q in label %s", family.GetName(), forbidden, name)
					}
				}
				for _, fragment := range []string{"tenant", "cluster", "command_id", "request_id", "resource_id", "payload", "token", "error_message", "pod_name", "url"} {
					if strings.Contains(name, fragment) {
						t.Errorf("%s has forbidden label %s", family.GetName(), name)
					}
				}
			}
			if labels["service_name"] != serviceName || labels["service_version"] != "test" || labels["service_instance_id"] != "pod-uid" || labels["deployment_environment_name"] != "ci" {
				t.Errorf("%s has wrong resource identity: %v", family.GetName(), labels)
			}
			if strings.HasPrefix(family.GetName(), "inari_agent_sync_duration") && labels["scope"] != "agent" {
				t.Errorf("sync scope = %q, want agent", labels["scope"])
			}
		}
	}
	if total > limit || custom > limit {
		t.Fatalf("series budget exceeded for %s: custom=%d total=%d limit=%d", serviceName, custom, total, limit)
	}
	if custom == 0 {
		t.Fatalf("no custom samples exercised for %s", serviceName)
	}
}
