package agentfleet

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c" //nolint:staticcheck // Keep parity with the production h2c test transport.
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/metadata"

	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
	"github.com/7K-Inari/inari-api/gen/go/inari/agent/v1/agentv1connect"

	"github.com/7K-Inari/inari-agent/internal/capability"
	"github.com/7K-Inari/inari-agent/internal/command"
	"github.com/7K-Inari/inari-agent/internal/controller"
	"github.com/7K-Inari/inari-agent/internal/registration"
	"github.com/7K-Inari/inari-agent/internal/stream"
	"github.com/7K-Inari/inari-agent/internal/telemetry"
)

func TestCanonicalMetricsRealProtocolConsumption(t *testing.T) {
	gateway := &roundTripGateway{acks: make(chan *agentv1.CommandAck, 2), events: make(chan *agentv1.Event, 64)}
	mux := http.NewServeMux()
	mux.HandleFunc("/token", func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"access_token":"test-token","token_type":"Bearer","expires_in":60}`)
	})
	rpc := connect.NewServer()
	agentv1connect.RegisterEventStreamServiceHandler(rpc, gateway)
	connecthttp.Mount(mux, rpc)
	server := httptest.NewUnstartedServer(mux)
	//nolint:staticcheck // Keep parity with the production h2c transport.
	server.Config.Handler = h2c.NewHandler(mux, &http2.Server{})
	server.Start()
	defer server.Close()

	identity := Identity{TenantID: "org:e2e", ClusterID: "cluster-1", ClientID: "cluster-cluster-1", ClientSecret: "mounted-secret", TokenURL: server.URL + "/token", ControlPlane: server.URL}
	kube, err := newFakeAgentKube(identity)
	if err != nil {
		t.Fatal(err)
	}
	capabilities := []CapabilitySpec{{Kind: "crd", Group: "example.io", Name: "widgets.example.io", Version: "v1", ManagementMode: "observe-only"}}
	watchers, err := NewSyntheticWatchers(capabilities, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	resource := telemetry.Resource{ServiceName: "inari-agent", ServiceVersion: "agentfleet-test", ServiceInstanceID: "fleet-pod", DeploymentEnvironment: "e2e"}
	registry := prometheus.NewRegistry()
	metrics := controller.NewMetrics(resource.Wrap(registry))
	ledger := NewExecutionLedger(time.Millisecond)
	dispatcher := command.NewDispatcher(metrics.Command)
	dispatcher.Register(agentv1.EventType_EVENT_TYPE_INVOKE_ACTION, ledger.Handler(identity.ClusterID))
	reconciler := &controller.AgentReconciler{
		Log: logr.Discard(), SystemNamespace: simulatorNamespace, Kube: kube,
		SecretReader: &registration.KubeSecretReader{Client: kube, PollInterval: time.Millisecond, PollTimeout: time.Second},
		NewWatchers: func(kubernetes.Interface, dynamic.Interface, metadata.Interface) []capability.Watcher {
			return watchers
		},
		Handler: dispatcher, Metrics: metrics,
	}
	reconciler.NewStreamClient = func(credentials *registration.Credentials, clientSecret string, checksum func() string) stream.Client {
		token := &stream.OAuth2TokenSource{TokenURL: credentials.TokenURL, ClientID: credentials.ClientID, ClientSecret: clientSecret, Metrics: metrics.Stream}
		return stream.NewConnectClient(credentials.ControlPlane, token, "agentfleet-metrics-v1", credentials.TenantID, checksum, metrics.Stream)
	}
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- reconciler.Start(ctx) }()
	for i := 0; i < 2; i++ {
		select {
		case ack := <-gateway.acks:
			if ack.CommandId != "round-trip-command" || ack.Result != agentv1.CommandResult_COMMAND_RESULT_APPLIED {
				t.Fatalf("ACK %d = %+v", i, ack)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for canonical ACK %d", i)
		}
	}

	deadline := time.Now().Add(3 * time.Second)
	for {
		families := gatherAgentfleetFamilies(t, registry)
		resync := agentfleetMetricWithLabels(families["inari_agent_sync_duration_seconds"], map[string]string{"sync_kind": "resync", "result": "success", "scope": "agent"})
		if resync != nil && resync.Histogram.GetSampleCount() == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for one successful scoped resync observation")
		}
		time.Sleep(20 * time.Millisecond)
	}
	families := gatherAgentfleetFamilies(t, registry)
	for _, test := range []struct {
		name   string
		labels map[string]string
		value  float64
	}{
		{"inari_agent_token_refresh_events_total", map[string]string{"result": "success", "reason": "expiry"}, 1},
		{"inari_agent_stream_establish_events_total", map[string]string{"result": "success", "reason": "none"}, 1},
		{"inari_agent_command_events_total", map[string]string{"operation": "execute", "result": "success"}, 1},
		{"inari_agent_command_events_total", map[string]string{"operation": "redelivery", "result": "acked"}, 1},
		{"inari_agent_command_events_total", map[string]string{"operation": "ack", "result": "acked"}, 2},
	} {
		metric := agentfleetMetricWithLabels(families[test.name], test.labels)
		if metric == nil || metric.Counter.GetValue() != test.value {
			t.Errorf("%s labels=%v value=%v, want %v", test.name, test.labels, metric, test.value)
		}
	}
	if got := families["inari_agent_sync_last_success_timestamp_seconds"].Metric[0].Gauge.GetValue(); got <= 0 {
		t.Errorf("last successful sync = %v, want timestamp", got)
	}
	assertAgentfleetSeriesAndPrivacy(t, families, 2000)
	cancel()
	if err := <-runDone; err != nil {
		t.Fatal(err)
	}
	families = gatherAgentfleetFamilies(t, registry)
	if got := families["inari_agent_stream_connected"].Metric[0].Gauge.GetValue(); got != 0 {
		t.Errorf("connected after shutdown = %v, want 0", got)
	}
}

func gatherAgentfleetFamilies(t *testing.T, registry *prometheus.Registry) map[string]*dto.MetricFamily {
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

func agentfleetMetricWithLabels(family *dto.MetricFamily, want map[string]string) *dto.Metric {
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

func assertAgentfleetSeriesAndPrivacy(t *testing.T, families map[string]*dto.MetricFamily, limit int) {
	t.Helper()
	total := 0
	for name, family := range families {
		for _, metric := range family.Metric {
			series := 1
			if metric.Histogram != nil {
				series = len(metric.Histogram.Bucket) + 3
			}
			total += series
			for _, label := range metric.Label {
				if strings.Contains(label.GetValue(), "cluster-1") || strings.Contains(label.GetValue(), "org:e2e") || strings.Contains(label.GetValue(), "round-trip-command") || strings.Contains(label.GetValue(), "test-token") || strings.Contains(label.GetValue(), "mounted-secret") {
					t.Errorf("%s leaked logical identity or credential: %v", name, metric.Label)
				}
			}
		}
	}
	if total > limit {
		t.Fatalf("active series = %d, exceed %d", total, limit)
	}
}
