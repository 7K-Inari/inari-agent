package agentfleet

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// FleetControl is the bounded control surface used by the server orchestrator.
type FleetControl interface {
	Reconnect(clusterIDs []string) error
	Summaries() []AgentSummary
}

type ShapeProvider func() (CapturedShape, ShapeSummary, error)

// ControlHandler exposes health without auth and all data/actions with a
// run-scoped bearer token.
func ControlHandler(token string, fleet FleetControl) http.Handler {
	return ControlHandlerWithShape(token, fleet, nil)
}

func ControlHandlerWithShape(token string, fleet FleetControl, shape ShapeProvider) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if checked, ok := fleet.(interface{ Readiness() error }); ok {
			if err := checked.Readiness(); err != nil {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
	})
	authorized := func(w http.ResponseWriter, r *http.Request) bool {
		const prefix = "Bearer "
		got := r.Header.Get("Authorization")
		if token == "" || !strings.HasPrefix(got, prefix) || subtle.ConstantTimeCompare([]byte(strings.TrimPrefix(got, prefix)), []byte(token)) != 1 {
			w.WriteHeader(http.StatusUnauthorized)
			return false
		}
		return true
	}
	mux.HandleFunc("/summary", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if !authorized(w, r) {
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"agents": fleet.Summaries()})
	})
	mux.HandleFunc("/shape", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if !authorized(w, r) {
			return
		}
		if shape == nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		raw, summary, err := shape()
		if err != nil {
			w.WriteHeader(http.StatusConflict)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"shape": raw, "summary": summary})
	})
	measurementController, hasMeasurement := fleet.(interface {
		ArmMeasurement(MeasurementArmRequest) (MeasurementStatus, error)
		StopProduction(context.Context, MeasurementStopRequest) (MeasurementStatus, error)
		MeasurementStatus() MeasurementStatus
	})
	mux.HandleFunc("/measurement", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if !authorized(w, r) {
			return
		}
		if !hasMeasurement {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		writeMeasurementStatus(w, http.StatusOK, measurementController.MeasurementStatus())
	})
	mux.HandleFunc("/measurement/arm", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if !authorized(w, r) {
			return
		}
		if !hasMeasurement {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var request MeasurementArmRequest
		if err := decodeMeasurementRequest(w, r, &request); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		status, err := measurementController.ArmMeasurement(request)
		if err != nil {
			w.WriteHeader(measurementHTTPStatus(err))
			return
		}
		writeMeasurementStatus(w, http.StatusOK, status)
	})
	mux.HandleFunc("/measurement/stop-production", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if !authorized(w, r) {
			return
		}
		if !hasMeasurement {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var request MeasurementStopRequest
		if err := decodeMeasurementRequest(w, r, &request); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		status, err := measurementController.StopProduction(r.Context(), request)
		if err != nil {
			w.WriteHeader(measurementHTTPStatus(err))
			return
		}
		code := http.StatusOK
		if status.TimedOut && status.C1 == nil {
			code = http.StatusGatewayTimeout
		}
		writeMeasurementStatus(w, code, status)
	})
	mux.HandleFunc("/reconnect", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if !authorized(w, r) {
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 4096)
		defer func() { _ = r.Body.Close() }()
		var request struct {
			ClusterIDs []string `json:"clusterIds"`
		}
		decoder := json.NewDecoder(r.Body)
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&request); err != nil || len(request.ClusterIDs) == 0 || len(request.ClusterIDs) > LiveAgentCount {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var extra any
		if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		seen := map[string]bool{}
		for _, id := range request.ClusterIDs {
			if id == "" || seen[id] {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			seen[id] = true
		}
		if err := fleet.Reconnect(request.ClusterIDs); err != nil {
			if errors.Is(err, context.Canceled) {
				w.WriteHeader(http.StatusConflict)
				return
			}
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "accepted"})
	})
	return mux
}

func decodeMeasurementRequest(w http.ResponseWriter, r *http.Request, out any) error {
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	defer func() { _ = r.Body.Close() }()
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(out); err != nil {
		return err
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return fmt.Errorf("agentfleet: measurement request contains trailing JSON")
	}
	return nil
}

func writeMeasurementStatus(w http.ResponseWriter, code int, status MeasurementStatus) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(status)
}
