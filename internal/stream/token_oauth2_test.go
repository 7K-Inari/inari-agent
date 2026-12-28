package stream

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/oauth2"

	"github.com/7K-Inari/inari-agent/internal/telemetry"
)

func TestOAuth2TokenSourceRefreshesInsidePlannedRotationWindow(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":"tok-%d","token_type":"Bearer","expires_in":44}`, n)
	}))
	t.Cleanup(srv.Close)
	ts := &OAuth2TokenSource{TokenURL: srv.URL, ClientID: "id", ClientSecret: "secret"}
	first, _, err := ts.TokenWithExpiry(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	second, _, err := ts.TokenWithExpiry(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if first != "tok-1" || second != "tok-2" || hits.Load() != 2 {
		t.Fatalf("tokens/hits = %q/%q/%d, want fresh tok-1/tok-2/2", first, second, hits.Load())
	}
}

func TestOAuth2TokenSourceCachesOutsidePlannedRotationWindow(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"cached","token_type":"Bearer","expires_in":46}`))
	}))
	t.Cleanup(srv.Close)
	ts := &OAuth2TokenSource{TokenURL: srv.URL, ClientID: "id", ClientSecret: "secret"}
	for i := 0; i < 2; i++ {
		if _, err := ts.Token(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if hits.Load() != 1 {
		t.Fatalf("token endpoint hits = %d, want one cached fetch", hits.Load())
	}
}

func TestOAuth2TokenMetricsCountOneConcurrentNetworkFetch(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		time.Sleep(20 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"cached","token_type":"Bearer","expires_in":46}`))
	}))
	t.Cleanup(srv.Close)
	registry := prometheus.NewRegistry()
	resource := telemetry.Resource{ServiceName: "inari-agent", ServiceVersion: "test", ServiceInstanceID: "pod-1", DeploymentEnvironment: "ci"}
	metrics := NewMetrics(resource.Wrap(registry))
	ts := &OAuth2TokenSource{TokenURL: srv.URL, ClientID: "raw-client", ClientSecret: "raw-secret", Metrics: metrics}
	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := ts.Token(context.Background()); err != nil {
				t.Errorf("Token: %v", err)
			}
		}()
	}
	wg.Wait()
	if _, err := ts.Token(context.Background()); err != nil {
		t.Fatal(err)
	}
	if hits.Load() != 1 {
		t.Fatalf("network fetches = %d, want one", hits.Load())
	}
	families := gatheredFamilies(t, registry)
	events := families["inari_agent_token_refresh_events_total"]
	metric := metricWithLabels(events, map[string]string{"result": "success", "reason": "expiry"})
	if metric == nil || metric.Counter.GetValue() != 1 || len(events.Metric) != 1 {
		t.Fatalf("token events = %v, want exactly one expiry fetch and no cache-hit samples", events)
	}
}

func TestOAuth2TokenMetricsConsumePlannedRotationReason(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics := NewMetrics(prometheus.Registerer(registry))
	owner := &OAuth2TokenSource{Metrics: metrics}
	source := &observedOAuthTokenSource{
		delegate: oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "token", Expiry: time.Now().Add(time.Hour)}),
		owner:    owner,
	}
	owner.SetRefreshReason("rotation")
	if _, err := source.Token(); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Token(); err != nil {
		t.Fatal(err)
	}

	families := gatheredFamilies(t, registry)
	events := families["inari_agent_token_refresh_events_total"]
	for reason, want := range map[string]float64{"rotation": 1, "expiry": 1} {
		metric := metricWithLabels(events, map[string]string{"result": "success", "reason": reason})
		if metric == nil || metric.Counter.GetValue() != want {
			t.Errorf("%s refresh events = %v, want %v", reason, metric, want)
		}
	}
}

func TestOAuth2TokenMetricsClassifyRevokedWithoutLeakingSecrets(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"invalid_grant","error_description":"raw-client raw-secret https://issuer.invalid"}`))
	}))
	t.Cleanup(srv.Close)
	registry := prometheus.NewRegistry()
	metrics := NewMetrics(prometheus.Registerer(registry))
	ts := &OAuth2TokenSource{TokenURL: srv.URL, ClientID: "raw-client", ClientSecret: "raw-secret", Metrics: metrics}
	if _, err := ts.Token(context.Background()); err == nil {
		t.Fatal("expected token failure")
	}
	families := gatheredFamilies(t, registry)
	events := families["inari_agent_token_refresh_events_total"]
	metric := metricWithLabels(events, map[string]string{"result": "error", "reason": "revoked"})
	if metric == nil || metric.Counter.GetValue() != 1 {
		t.Fatalf("revoked token event = %v, want one", events)
	}
	for _, label := range metric.Label {
		if label.GetValue() == "raw-client" || label.GetValue() == "raw-secret" {
			t.Fatalf("secret leaked into labels: %v", metric.Label)
		}
	}
}
