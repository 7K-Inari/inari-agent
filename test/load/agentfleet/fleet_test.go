package agentfleet

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
)

type fakeFleetAgent struct {
	runs    int
	stops   int
	runCh   chan struct{}
	runErr  error
	summary AgentSummary
}

func (f *fakeFleetAgent) Run(context.Context) error {
	f.runs++
	f.runCh <- struct{}{}
	return f.runErr
}
func (f *fakeFleetAgent) Stop()                 { f.stops++ }
func (f *fakeFleetAgent) Summary() AgentSummary { return f.summary }

func TestFleetTerminalRunErrorFailsReadiness(t *testing.T) {
	shard := &Shard{Agents: []RuntimeSpec{{
		Agent:    AgentSpec{ClusterID: "cluster-1", TenantID: "org:e2e"},
		Identity: Identity{ClusterID: "cluster-1", TenantID: "org:e2e", ClientSecret: "mounted-secret"},
	}}}
	fleet, err := newFleetWithFactory(shard, RuntimeOptions{}, func(RuntimeSpec, RuntimeOptions) (fleetAgent, error) {
		return &fakeFleetAgent{runCh: make(chan struct{}, 1), runErr: errors.New("fatal initialization")}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := fleet.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	<-fleet.agents["cluster-1"].(*fakeFleetAgent).runCh
	handler := ControlHandler("run-control-token", fleet)
	deadline := time.Now().Add(time.Second)
	for {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if response.Code == http.StatusServiceUnavailable {
			if got := fleet.Summaries()[0].RunError; got != "fatal initialization" {
				t.Fatalf("preserved Run error = %q", got)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("terminal Run error left readiness at %d", response.Code)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestFleetSharesOneRunOwnedMeasurement(t *testing.T) {
	identity := testMeasurementIdentity()
	shard := &Shard{
		Index: identity.ShardIndex, Count: identity.ShardCount, RunID: identity.RunID, DatasetSHA256: identity.DatasetSHA256, ShapeSHA256: identity.ShapeSHA256,
		Agents: []RuntimeSpec{
			{Agent: AgentSpec{ClusterID: "cluster-1", TenantID: "org:e2e"}, Identity: Identity{ClusterID: "cluster-1", TenantID: "org:e2e", ClientSecret: "one"}},
			{Agent: AgentSpec{ClusterID: "cluster-2", TenantID: "org:e2e"}, Identity: Identity{ClusterID: "cluster-2", TenantID: "org:e2e", ClientSecret: "two"}},
		},
	}
	var measurements []*Measurement
	fleet, err := newFleetWithFactory(shard, RuntimeOptions{}, func(spec RuntimeSpec, opts RuntimeOptions) (fleetAgent, error) {
		measurements = append(measurements, opts.Measurement)
		return &fakeFleetAgent{runCh: make(chan struct{}, 1), summary: AgentSummary{ClusterID: spec.Agent.ClusterID, Messages: map[string]int64{}, Bytes: map[string]int64{}}}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(measurements) != 2 || measurements[0] == nil || measurements[0] != measurements[1] || measurements[0] != fleet.measurement {
		t.Fatalf("agent measurements = %p, %p; fleet = %p", measurements[0], measurements[1], fleet.measurement)
	}
	clock := &measurementTestClock{now: time.Date(2026, 12, 25, 2, 0, 0, 0, time.UTC)}
	fleet.measurement.now = clock.Now
	fleet.measurement.afterFunc = clock.AfterFunc
	arm := testArmRequest(clock.Now())
	if status, err := fleet.ArmMeasurement(arm); err != nil || status.State != MeasurementArmed {
		t.Fatalf("ArmMeasurement = %+v, %v", status, err)
	}
	if err := fleet.Reconnect([]string{"cluster-1"}); err == nil || !strings.Contains(err.Error(), "measurement") {
		t.Fatalf("armed reconnect error = %v", err)
	}
	fleet.Stop()
	if status := fleet.MeasurementStatus(); status.State != MeasurementIncomplete || !slices.Contains(status.InvalidReasons, "FLEET_STOPPED_BEFORE_FINAL") {
		t.Fatalf("fleet stop during Arm = %+v", status)
	}
}

func TestFleetReconnectsOnlySelectedAgents(t *testing.T) {
	shard := &Shard{Agents: []RuntimeSpec{
		{Agent: AgentSpec{ClusterID: "cluster-1", TenantID: "org:e2e"}, Identity: Identity{ClusterID: "cluster-1", TenantID: "org:e2e"}},
		{Agent: AgentSpec{ClusterID: "cluster-2", TenantID: "org:e2e"}, Identity: Identity{ClusterID: "cluster-2", TenantID: "org:e2e"}},
	}}
	made := map[string]*fakeFleetAgent{}
	fleet, err := newFleetWithFactory(shard, RuntimeOptions{}, func(spec RuntimeSpec, _ RuntimeOptions) (fleetAgent, error) {
		a := &fakeFleetAgent{runCh: make(chan struct{}, 3), summary: AgentSummary{ClusterID: spec.Agent.ClusterID}}
		made[spec.Agent.ClusterID] = a
		return a, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := fleet.Start(ctx); err != nil {
		t.Fatal(err)
	}
	<-made["cluster-1"].runCh
	<-made["cluster-2"].runCh
	if err := fleet.Reconnect([]string{"cluster-1"}); err != nil {
		t.Fatal(err)
	}
	<-made["cluster-1"].runCh
	if made["cluster-1"].stops != 1 || made["cluster-1"].runs != 2 {
		t.Fatalf("selected agent stops/runs = %d/%d, want 1/2", made["cluster-1"].stops, made["cluster-1"].runs)
	}
	if made["cluster-2"].stops != 0 || made["cluster-2"].runs != 1 {
		t.Fatalf("idle agent was cycled: stops/runs = %d/%d", made["cluster-2"].stops, made["cluster-2"].runs)
	}
	if err := fleet.Reconnect([]string{"unknown"}); err == nil {
		t.Fatal("unknown cluster reconnect passed")
	}
	fleet.Stop()
}
