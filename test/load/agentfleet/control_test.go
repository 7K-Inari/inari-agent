package agentfleet

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type fakeControl struct {
	clusters []string
}

func (f *fakeControl) Reconnect(ids []string) error {
	f.clusters = append([]string(nil), ids...)
	return nil
}
func (f *fakeControl) Summaries() []AgentSummary {
	return []AgentSummary{{ClusterID: "cluster-1", Messages: map[string]int64{"status": 2}}}
}

func TestShapeEndpointRequiresAuthAndReturnsProvenance(t *testing.T) {
	handler := ControlHandlerWithShape("run-control-token", &fakeControl{}, func() (CapturedShape, ShapeSummary, error) {
		return CapturedShape{Source: "real-agent", SHA256: "abc"}, ShapeSummary{Source: "real-agent", Messages: 1}, nil
	})
	unauthorized := httptest.NewRecorder()
	handler.ServeHTTP(unauthorized, httptest.NewRequest(http.MethodGet, "/shape", nil))
	if unauthorized.Code != http.StatusUnauthorized {
		t.Fatalf("unauthorized shape status = %d", unauthorized.Code)
	}
	req := httptest.NewRequest(http.MethodGet, "/shape", nil)
	req.Header.Set("Authorization", "Bearer run-control-token")
	resp := httptest.NewRecorder()
	handler.ServeHTTP(resp, req)
	if resp.Code != http.StatusOK || !strings.Contains(resp.Body.String(), "real-agent") {
		t.Fatalf("shape response = %d %s", resp.Code, resp.Body.String())
	}
}

func TestControlRejectsWrongMethods(t *testing.T) {
	handler := ControlHandler("run-control-token", &fakeControl{})
	req := httptest.NewRequest(http.MethodPost, "/summary", nil)
	req.Header.Set("Authorization", "Bearer run-control-token")
	resp := httptest.NewRecorder()
	handler.ServeHTTP(resp, req)
	if resp.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /summary status = %d, want 405", resp.Code)
	}
}

func TestControlRejectsTrailingJSONAndEmptyToken(t *testing.T) {
	controller := &fakeControl{}
	handler := ControlHandler("run-control-token", controller)
	req := httptest.NewRequest(http.MethodPost, "/reconnect", strings.NewReader(`{"clusterIds":["cluster-1"]}{"clusterIds":["cluster-2"]}`))
	req.Header.Set("Authorization", "Bearer run-control-token")
	resp := httptest.NewRecorder()
	handler.ServeHTTP(resp, req)
	if resp.Code != http.StatusBadRequest {
		t.Fatalf("trailing JSON status = %d, want 400", resp.Code)
	}

	emptyToken := ControlHandler("", controller)
	req = httptest.NewRequest(http.MethodGet, "/summary", nil)
	req.Header.Set("Authorization", "Bearer ")
	resp = httptest.NewRecorder()
	emptyToken.ServeHTTP(resp, req)
	if resp.Code != http.StatusUnauthorized {
		t.Fatalf("empty token status = %d, want 401", resp.Code)
	}
}

func TestControlAuthAndBoundedReconnect(t *testing.T) {
	controller := &fakeControl{}
	handler := ControlHandler("run-control-token", controller)

	unauthorized := httptest.NewRecorder()
	handler.ServeHTTP(unauthorized, httptest.NewRequest(http.MethodGet, "/summary", nil))
	if unauthorized.Code != http.StatusUnauthorized {
		t.Fatalf("unauthorized summary status = %d", unauthorized.Code)
	}

	health := httptest.NewRecorder()
	handler.ServeHTTP(health, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if health.Code != http.StatusOK {
		t.Fatalf("health status = %d", health.Code)
	}

	req := httptest.NewRequest(http.MethodPost, "/reconnect", strings.NewReader(`{"clusterIds":["cluster-1"]}`))
	req.Header.Set("Authorization", "Bearer run-control-token")
	resp := httptest.NewRecorder()
	handler.ServeHTTP(resp, req)
	if resp.Code != http.StatusOK || len(controller.clusters) != 1 || controller.clusters[0] != "cluster-1" {
		t.Fatalf("reconnect response=%d clusters=%v", resp.Code, controller.clusters)
	}
}
