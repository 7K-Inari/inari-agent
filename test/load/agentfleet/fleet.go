package agentfleet

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
)

type fleetAgent interface {
	Run(context.Context) error
	Stop()
	Summary() AgentSummary
}

type agentFactory func(RuntimeSpec, RuntimeOptions) (fleetAgent, error)

// Fleet supervises one disjoint shard.
type Fleet struct {
	mu      sync.Mutex
	agents  map[string]fleetAgent
	ctx     context.Context
	cancel  context.CancelFunc
	started bool
}

func NewFleet(shard *Shard, opts RuntimeOptions) (*Fleet, error) {
	return newFleetWithFactory(shard, opts, func(spec RuntimeSpec, opts RuntimeOptions) (fleetAgent, error) {
		return NewSimulatedAgent(spec, opts)
	})
}

func newFleetWithFactory(shard *Shard, opts RuntimeOptions, factory agentFactory) (*Fleet, error) {
	if shard == nil || len(shard.Agents) == 0 {
		return nil, errors.New("agentfleet: empty shard")
	}
	fleet := &Fleet{agents: map[string]fleetAgent{}}
	for _, spec := range shard.Agents {
		if _, exists := fleet.agents[spec.Agent.ClusterID]; exists {
			return nil, fmt.Errorf("agentfleet: duplicate shard cluster %q", spec.Agent.ClusterID)
		}
		agent, err := factory(spec, opts)
		if err != nil {
			return nil, err
		}
		fleet.agents[spec.Agent.ClusterID] = agent
	}
	return fleet, nil
}

func (f *Fleet) Start(ctx context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.started {
		return errors.New("agentfleet: fleet already started")
	}
	f.ctx, f.cancel = context.WithCancel(ctx)
	f.started = true
	for _, agent := range f.agents {
		go func(a fleetAgent) { _ = a.Run(f.ctx) }(agent)
	}
	return nil
}

func (f *Fleet) Run(ctx context.Context) error {
	if err := f.Start(ctx); err != nil {
		return err
	}
	<-ctx.Done()
	f.Stop()
	return nil
}

func (f *Fleet) Stop() {
	f.mu.Lock()
	if !f.started {
		f.mu.Unlock()
		return
	}
	f.cancel()
	agents := make([]fleetAgent, 0, len(f.agents))
	for _, agent := range f.agents {
		agents = append(agents, agent)
	}
	f.started = false
	f.mu.Unlock()
	for _, agent := range agents {
		agent.Stop()
	}
}

func (f *Fleet) Reconnect(clusterIDs []string) error {
	f.mu.Lock()
	if !f.started {
		f.mu.Unlock()
		return errors.New("agentfleet: fleet is not running")
	}
	selected := make([]fleetAgent, 0, len(clusterIDs))
	for _, id := range clusterIDs {
		agent, ok := f.agents[id]
		if !ok {
			f.mu.Unlock()
			return fmt.Errorf("agentfleet: cluster %q is not assigned to this shard", id)
		}
		selected = append(selected, agent)
	}
	ctx := f.ctx
	f.mu.Unlock()
	for _, agent := range selected {
		agent.Stop()
		go func(a fleetAgent) { _ = a.Run(ctx) }(agent)
	}
	return nil
}

func (f *Fleet) Summaries() []AgentSummary {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]AgentSummary, 0, len(f.agents))
	for _, agent := range f.agents {
		out = append(out, agent.Summary())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ClusterID < out[j].ClusterID })
	return out
}
