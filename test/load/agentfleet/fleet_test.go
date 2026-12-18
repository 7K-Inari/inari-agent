package agentfleet

import (
	"context"
	"testing"
)

type fakeFleetAgent struct {
	runs    int
	stops   int
	runCh   chan struct{}
	summary AgentSummary
}

func (f *fakeFleetAgent) Run(context.Context) error {
	f.runs++
	f.runCh <- struct{}{}
	return nil
}
func (f *fakeFleetAgent) Stop()                 { f.stops++ }
func (f *fakeFleetAgent) Summary() AgentSummary { return f.summary }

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
