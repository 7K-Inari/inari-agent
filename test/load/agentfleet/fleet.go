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
	mu          sync.Mutex
	agents      map[string]fleetAgent
	runErrors   map[string]string
	secrets     []string
	ctx         context.Context
	cancel      context.CancelFunc
	started     bool
	measurement *Measurement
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
	fleet := &Fleet{agents: map[string]fleetAgent{}, runErrors: map[string]string{}}
	fleet.measurement = newMeasurement(measurementIdentity{
		RunID: shard.RunID, DatasetSHA256: shard.DatasetSHA256, ShapeSHA256: shard.ShapeSHA256, ShardIndex: shard.Index, ShardCount: shard.Count,
	}, nil)
	opts.Measurement = fleet.measurement
	defer func() { fleet.measurement.snapshotter = fleet.Summaries }()
	for _, spec := range shard.Agents {
		fleet.secrets = append(fleet.secrets, spec.Identity.ClientSecret)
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
	for id, agent := range f.agents {
		go f.runAgent(f.ctx, id, agent)
	}
	return nil
}

func (f *Fleet) runAgent(ctx context.Context, clusterID string, agent fleetAgent) {
	err := agent.Run(ctx)
	if err == nil || ctx.Err() != nil {
		return
	}
	f.mu.Lock()
	f.runErrors[clusterID] = Redact(err.Error(), f.secrets)
	f.mu.Unlock()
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
	f.measurement.fleetStopping()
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
	reconnect, err := f.measurement.beginReconnect()
	if err != nil {
		return err
	}
	defer f.measurement.finishInvocation(reconnect)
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
	for i, agent := range selected {
		agent.Stop()
		f.mu.Lock()
		delete(f.runErrors, clusterIDs[i])
		f.mu.Unlock()
		go f.runAgent(ctx, clusterIDs[i], agent)
	}
	return nil
}

func (f *Fleet) Readiness() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.started {
		return errors.New("agentfleet: fleet is not running")
	}
	if len(f.runErrors) > 0 {
		return fmt.Errorf("agentfleet: %d agents have terminal Run errors", len(f.runErrors))
	}
	return nil
}

func (f *Fleet) ArmMeasurement(req MeasurementArmRequest) (MeasurementStatus, error) {
	return f.measurement.Arm(req)
}

func (f *Fleet) StopProduction(ctx context.Context, req MeasurementStopRequest) (MeasurementStatus, error) {
	return f.measurement.StopProduction(ctx, req)
}

func (f *Fleet) MeasurementStatus() MeasurementStatus {
	return f.measurement.Status()
}

func (f *Fleet) Summaries() []AgentSummary {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]AgentSummary, 0, len(f.agents))
	for id, agent := range f.agents {
		summary := agent.Summary()
		summary.RunError = f.runErrors[id]
		out = append(out, summary)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ClusterID < out[j].ClusterID })
	return out
}
