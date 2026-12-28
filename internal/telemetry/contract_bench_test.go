package telemetry_test

import (
	"testing"
	"time"

	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/7K-Inari/inari-agent/internal/controller"
	"github.com/7K-Inari/inari-agent/internal/telemetry"
	"github.com/7K-Inari/inari-agent/internal/tunnelagent"
)

func BenchmarkAgentCanonicalObservationAndScrape(b *testing.B) {
	resource := telemetry.Resource{ServiceName: "inari-agent", ServiceVersion: "bench", ServiceInstanceID: "bench-pod", DeploymentEnvironment: "ci"}
	registry := prometheus.NewRegistry()
	metrics := controller.NewMetrics(resource.Wrap(registry))
	ack := &agentv1.CommandAck{Result: agentv1.CommandResult_COMMAND_RESULT_APPLIED}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		metrics.Registration.Observe("register", time.Millisecond, nil)
		metrics.Stream.ObserveSync("incremental", time.Now().Add(-time.Millisecond), nil)
		metrics.Command.ObserveExecute(time.Millisecond, ack, nil)
		metrics.Command.ObserveAck(time.Millisecond, agentv1.EventType_EVENT_TYPE_COMMAND_ACK, nil)
		metrics.Status.Observe("status", "changed")
		if _, err := registry.Gather(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkTunnelCanonicalScrape(b *testing.B) {
	resource := telemetry.Resource{ServiceName: "inari-tunnel-agent", ServiceVersion: "bench", ServiceInstanceID: "bench-pod", DeploymentEnvironment: "ci"}
	registry, custom := telemetry.NewRegistry(resource)
	tunnelagent.NewMetrics(custom)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := registry.Gather(); err != nil {
			b.Fatal(err)
		}
	}
}
