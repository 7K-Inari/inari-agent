package stream

import (
	"context"
	"errors"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/7K-Inari/inari-agent/internal/telemetry"
)

func TestCanonicalMetricContract(t *testing.T) {
	registry := prometheus.NewRegistry()
	resource := telemetry.Resource{ServiceName: "inari-agent", ServiceVersion: "test", ServiceInstanceID: "pod-1", DeploymentEnvironment: "ci"}
	metrics := NewMetrics(resource.Wrap(registry))
	metrics.observeEstablish(time.Second, nil)
	metrics.observeEstablish(2*time.Second, errors.New("raw URL https://example.invalid/raw-cluster"))
	metrics.observeReconnect(3*time.Second, "success", "token_rotation")
	metrics.observeSession("deadman", 4*time.Second)
	metrics.observeQueueBlocked("send", "completed", 5*time.Second)
	metrics.observeToken(time.Second, "success", "expiry")
	metrics.ObserveSync("resync", time.Now().Add(-time.Second), nil)

	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]*dto.MetricFamily{}
	for _, family := range families {
		byName[family.GetName()] = family
	}
	wantTypes := map[string]dto.MetricType{
		"inari_agent_stream_establish_duration_seconds":     dto.MetricType_HISTOGRAM,
		"inari_agent_stream_establish_events_total":         dto.MetricType_COUNTER,
		"inari_agent_stream_reconnect_duration_seconds":     dto.MetricType_HISTOGRAM,
		"inari_agent_stream_reconnect_events_total":         dto.MetricType_COUNTER,
		"inari_agent_stream_sessions_total":                 dto.MetricType_COUNTER,
		"inari_agent_stream_session_duration_seconds":       dto.MetricType_HISTOGRAM,
		"inari_agent_stream_send_queue_depth":               dto.MetricType_GAUGE,
		"inari_agent_stream_events_queue_depth":             dto.MetricType_GAUGE,
		"inari_agent_stream_connected":                      dto.MetricType_GAUGE,
		"inari_agent_stream_queue_capacity":                 dto.MetricType_GAUGE,
		"inari_agent_stream_queue_blocked_duration_seconds": dto.MetricType_HISTOGRAM,
		"inari_agent_token_refresh_duration_seconds":        dto.MetricType_HISTOGRAM,
		"inari_agent_token_refresh_events_total":            dto.MetricType_COUNTER,
		"inari_agent_sync_duration_seconds":                 dto.MetricType_HISTOGRAM,
		"inari_agent_sync_last_success_timestamp_seconds":   dto.MetricType_GAUGE,
	}
	for name, wantType := range wantTypes {
		family := byName[name]
		if family == nil || family.GetType() != wantType {
			t.Errorf("%s missing or wrong type: %v", name, family)
		}
	}
	for name, family := range byName {
		for _, metric := range family.Metric {
			labels := map[string]string{}
			for _, label := range metric.Label {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["service_name"] != "inari-agent" || labels["service_version"] != "test" || labels["service_instance_id"] != "pod-1" || labels["deployment_environment_name"] != "ci" {
				t.Errorf("%s has wrong resource labels: %v", name, labels)
			}
			if name == "inari_agent_sync_duration_seconds" && labels["scope"] != "agent" {
				t.Errorf("sync scope = %q, want agent", labels["scope"])
			}
			for _, value := range labels {
				if value == "raw-cluster" || value == "https://example.invalid/raw-cluster" || value == "raw URL https://example.invalid/raw-cluster" {
					t.Errorf("%s leaked raw input: %v", name, labels)
				}
			}
		}
	}
	if got := byName["inari_agent_stream_queue_capacity"].Metric; len(got) != 2 {
		t.Fatalf("queue capacity series = %d, want send/events", len(got))
	}
}

func gatheredFamilies(t *testing.T, registry *prometheus.Registry) map[string]*dto.MetricFamily {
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

func metricWithLabels(family *dto.MetricFamily, want map[string]string) *dto.Metric {
	if family == nil {
		return nil
	}
	for _, metric := range family.Metric {
		labels := map[string]string{}
		for _, label := range metric.Label {
			labels[label.GetName()] = label.GetValue()
		}
		matches := true
		for key, value := range want {
			if labels[key] != value {
				matches = false
				break
			}
		}
		if matches {
			return metric
		}
	}
	return nil
}

func TestProducerPathSeriesMaximum(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics := NewMetrics(prometheus.Registerer(registry))
	reasonErrors := []error{
		nil,
		connect.NewError(connect.CodeInvalidArgument, "raw invalid"),
		connect.NewError(connect.CodeUnauthenticated, "raw unauthenticated"),
		connect.NewError(connect.CodePermissionDenied, "raw permission"),
		connect.NewError(connect.CodeNotFound, "raw not found"),
		connect.NewError(connect.CodeAlreadyExists, "raw conflict"),
		context.DeadlineExceeded,
		connect.NewError(connect.CodeUnavailable, "raw unavailable"),
		connect.NewError(connect.CodeInternal, "raw internal"),
		context.Canceled,
		errors.New("raw other"),
	}
	for _, err := range reasonErrors {
		metrics.observeEstablish(time.Second, err)
	}
	for _, result := range []string{"success", "error"} {
		for _, reason := range []string{"token_rotation", "recv_error", "send_error", "deadman", "handshake_error", "shutdown", "other"} {
			metrics.observeReconnect(time.Second, result, reason)
		}
	}
	for _, cause := range []string{"deadman", "recv_error", "send_error", "token_rotation", "handshake_error", "shutdown"} {
		metrics.observeSession(cause, time.Second)
	}
	for _, queue := range []string{"send", "events"} {
		for _, result := range []string{"completed", "timeout", "shutdown"} {
			metrics.observeQueueBlocked(queue, result, time.Second)
		}
	}
	for _, result := range []string{"success", "error"} {
		for _, reason := range []string{"expiry", "rotation", "revoked", "unavailable", "other"} {
			metrics.observeToken(time.Second, result, reason)
		}
	}
	for _, kind := range []string{"incremental", "full", "resync", "status", "capability", "other"} {
		metrics.ObserveSync(kind, time.Now().Add(-time.Second), nil)
		metrics.ObserveSync(kind, time.Now().Add(-time.Second), errors.New("raw sync failure"))
	}
	// Unknown and oversized inputs must collapse into existing bounded series.
	metrics.observeReconnect(time.Second, "unexpected", "raw-connection-identity")
	metrics.observeSession("raw-session-identity", time.Second)
	metrics.observeQueueBlocked("raw-queue", "unexpected", time.Second)
	metrics.observeToken(time.Second, "unexpected", "raw-token")
	metrics.ObserveSync("raw-sync-kind", time.Now().Add(-time.Second), nil)

	families := gatheredFamilies(t, registry)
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
	if total != 754 {
		t.Fatalf("stream producer-path series = %d, want exactly 754", total)
	}
}

func TestCurrentStateReflectsChannelsAndConnection(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics := NewMetrics(prometheus.Registerer(registry))
	client := NewConnectClient("http://127.0.0.1:1", staticToken("token"), "test", "raw-tenant", nil, metrics)
	if err := client.Send(context.Background(), &agentv1.Event{}); err != nil {
		t.Fatal(err)
	}
	client.emit(context.Background(), &agentv1.Event{})
	client.setConnected(true)
	families := gatheredFamilies(t, registry)
	for name, want := range map[string]float64{
		"inari_agent_stream_send_queue_depth":   1,
		"inari_agent_stream_events_queue_depth": 1,
		"inari_agent_stream_connected":          1,
	} {
		family := families[name]
		if family == nil || len(family.Metric) != 1 || family.Metric[0].Gauge.GetValue() != want {
			t.Errorf("%s = %v, want %v", name, family, want)
		}
	}
	<-client.sendCh
	<-client.events
	client.setConnected(false)
	families = gatheredFamilies(t, registry)
	for _, name := range []string{"inari_agent_stream_send_queue_depth", "inari_agent_stream_events_queue_depth", "inari_agent_stream_connected"} {
		if got := families[name].Metric[0].Gauge.GetValue(); got != 0 {
			t.Errorf("%s after drain/disconnect = %v, want 0", name, got)
		}
	}
}

func TestQueueBlockedCompletionTimeoutAndShutdown(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics := NewMetrics(prometheus.Registerer(registry))
	client := NewConnectClient("http://127.0.0.1:1", staticToken("token"), "test", "raw-tenant", nil, metrics)
	for i := 0; i < sendQueueCapacity; i++ {
		client.sendCh <- &agentv1.Event{}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := client.Send(ctx, &agentv1.Event{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("blocked Send error = %v, want deadline", err)
	}
	<-client.sendCh
	client.sendCh <- &agentv1.Event{}
	done := make(chan error, 1)
	go func() { done <- client.Send(context.Background(), &agentv1.Event{}) }()
	time.Sleep(10 * time.Millisecond)
	<-client.sendCh
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for i := 0; i < eventsQueueCapacity; i++ {
		client.events <- &agentv1.Event{}
	}
	emitCtx, emitCancel := context.WithCancel(context.Background())
	emitCancel()
	client.emit(emitCtx, &agentv1.Event{})
	families := gatheredFamilies(t, registry)
	blocked := families["inari_agent_stream_queue_blocked_duration_seconds"]
	for _, test := range []struct{ queue, result string }{{"send", "timeout"}, {"send", "completed"}, {"events", "shutdown"}} {
		metric := metricWithLabels(blocked, map[string]string{"queue": test.queue, "result": test.result})
		if metric == nil || metric.Histogram.GetSampleCount() != 1 {
			t.Errorf("blocked queue=%s result=%s count missing or not one: %v", test.queue, test.result, metric)
		}
	}
}

func TestReconnectEpisodeObservedExactlyOnce(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics := NewMetrics(prometheus.Registerer(registry))
	gateway := &fakeGateway{closeFirstAfter: 50 * time.Millisecond}
	client := newTestClient(t, gateway, func(client *ConnectClient) { client.Metrics = metrics })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- client.Run(ctx) }()
	waitFor(t, "reconnected stream", func() bool { return gateway.connectCount() >= 2 && client.Connected() })
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	families := gatheredFamilies(t, registry)
	events := families["inari_agent_stream_reconnect_events_total"]
	if events == nil || len(events.Metric) != 1 {
		t.Fatalf("reconnect events = %v, want one completed episode", events)
	}
	metric := metricWithLabels(events, map[string]string{"result": "success", "reason": "recv_error"})
	if metric == nil || metric.Counter.GetValue() != 1 {
		t.Fatalf("successful reconnect = %v, want one recv_error episode", metric)
	}
	if got := families["inari_agent_stream_connected"].Metric[0].Gauge.GetValue(); got != 0 {
		t.Fatalf("connected after Run shutdown = %v, want 0", got)
	}
}
