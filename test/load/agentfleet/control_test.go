package agentfleet

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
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

type fakeMeasurementControl struct {
	measurement *Measurement
	observation *Observation
}

func (f *fakeMeasurementControl) Reconnect([]string) error { return nil }
func (f *fakeMeasurementControl) Summaries() []AgentSummary {
	return []AgentSummary{f.observation.Summary()}
}
func (f *fakeMeasurementControl) ArmMeasurement(req MeasurementArmRequest) (MeasurementStatus, error) {
	return f.measurement.Arm(req)
}
func (f *fakeMeasurementControl) StopProduction(ctx context.Context, req MeasurementStopRequest) (MeasurementStatus, error) {
	return f.measurement.StopProduction(ctx, req)
}
func (f *fakeMeasurementControl) MeasurementStatus() MeasurementStatus {
	return f.measurement.Status()
}

func newFakeMeasurementControl() (*fakeMeasurementControl, *measurementTestClock) {
	observation := NewObservation("cluster-1")
	m, clock := newObservationTestMeasurement(observation)
	return &fakeMeasurementControl{measurement: m, observation: observation}, clock
}

func measurementHTTPRequest(t *testing.T, handler http.Handler, method, path, token string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var raw []byte
	if body != nil {
		var err error
		raw, err = json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
	}
	req := httptest.NewRequest(method, path, bytes.NewReader(raw))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, req)
	return response
}

func TestMeasurementControlAuthenticatesOwnsAndPreservesSummary(t *testing.T) {
	controller, clock := newFakeMeasurementControl()
	handler := ControlHandler("run-control-token", controller)
	arm := testArmRequest(clock.Now())
	if response := measurementHTTPRequest(t, handler, http.MethodPost, "/measurement/arm", "", arm); response.Code != http.StatusUnauthorized {
		t.Fatalf("unauthorized Arm = %d", response.Code)
	}
	req := httptest.NewRequest(http.MethodPost, "/measurement/arm", strings.NewReader(`{"unknown":true}`))
	req.Header.Set("Authorization", "Bearer run-control-token")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, req)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("unknown Arm field = %d", response.Code)
	}
	response = measurementHTTPRequest(t, handler, http.MethodPost, "/measurement/arm", "run-control-token", arm)
	if response.Code != http.StatusOK {
		t.Fatalf("Arm response = %d %s", response.Code, response.Body.String())
	}
	wrongOwner := arm
	wrongOwner.RunID = "e2e-other-load"
	if response := measurementHTTPRequest(t, handler, http.MethodPost, "/measurement/arm", "run-control-token", wrongOwner); response.Code != http.StatusConflict {
		t.Fatalf("wrong-owner Arm = %d", response.Code)
	}
	clock.Fire(t, 0)
	clock.Advance(time.Second)
	stop := MeasurementStopRequest{SchemaVersion: MeasurementSchemaVersion, RunID: arm.RunID, GenerationID: arm.GenerationID}
	response = measurementHTTPRequest(t, handler, http.MethodPost, "/measurement/stop-production", "run-control-token", stop)
	if response.Code != http.StatusOK {
		t.Fatalf("Stop response = %d %s", response.Code, response.Body.String())
	}
	var first MeasurementStatus
	if err := json.Unmarshal(response.Body.Bytes(), &first); err != nil || !first.Finality {
		t.Fatalf("Stop body = %+v, %v", first, err)
	}
	for i := 0; i < 2; i++ {
		response = measurementHTTPRequest(t, handler, http.MethodGet, "/summary", "run-control-token", nil)
		if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), "cluster-1") {
			t.Fatalf("summary after Stop = %d %s", response.Code, response.Body.String())
		}
		response = measurementHTTPRequest(t, handler, http.MethodPost, "/measurement/stop-production", "run-control-token", stop)
		if response.Code != http.StatusOK {
			t.Fatalf("Stop replay = %d", response.Code)
		}
	}
	shapeHandler := ControlHandler("run-control-token", &fakeControl{})
	if response := measurementHTTPRequest(t, shapeHandler, http.MethodPost, "/measurement/arm", "run-control-token", arm); response.Code != http.StatusNotFound {
		t.Fatalf("shape measurement control = %d", response.Code)
	}
}

func TestMeasurementControlTimeoutReturns504WithSummary(t *testing.T) {
	controller, clock := newFakeMeasurementControl()
	handler := ControlHandler("run-control-token", controller)
	arm := testArmRequest(clock.Now())
	if _, err := controller.measurement.Arm(arm); err != nil {
		t.Fatal(err)
	}
	clock.Fire(t, 0)
	event := &agentv1.Event{EventId: "pending", Type: "status"}
	op, err := controller.measurement.beginSend(context.Background(), "cluster-1", event)
	if err != nil {
		t.Fatal(err)
	}
	event.Sequence = 1
	controller.measurement.finishSend(op, event, 10, nil, func() { controller.observation.recordSend(event, 10, nil) })
	clock.Advance(time.Second)
	if _, err := controller.measurement.closeProduction(MeasurementStopRequest{SchemaVersion: MeasurementSchemaVersion, RunID: arm.RunID, GenerationID: arm.GenerationID}); err != nil {
		t.Fatal(err)
	}
	clock.Fire(t, 1)
	stop := MeasurementStopRequest{SchemaVersion: MeasurementSchemaVersion, RunID: arm.RunID, GenerationID: arm.GenerationID}
	response := measurementHTTPRequest(t, handler, http.MethodPost, "/measurement/stop-production", "run-control-token", stop)
	if response.Code != http.StatusGatewayTimeout {
		t.Fatalf("timeout response = %d %s", response.Code, response.Body.String())
	}
	var status MeasurementStatus
	if err := json.Unmarshal(response.Body.Bytes(), &status); err != nil || !status.TimedOut || status.C1 != nil {
		t.Fatalf("timeout body = %+v, %v", status, err)
	}
	if response := measurementHTTPRequest(t, handler, http.MethodGet, "/summary", "run-control-token", nil); response.Code != http.StatusOK {
		t.Fatalf("summary after timeout = %d", response.Code)
	}
}
