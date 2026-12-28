package controller

import (
	"github.com/prometheus/client_golang/prometheus"

	"github.com/7K-Inari/inari-agent/internal/capability"
	"github.com/7K-Inari/inari-agent/internal/command"
	"github.com/7K-Inari/inari-agent/internal/registration"
	"github.com/7K-Inari/inari-agent/internal/status"
	"github.com/7K-Inari/inari-agent/internal/stream"
)

// Metrics aggregates the production recorders without introducing global state.
type Metrics struct {
	Registration *registration.Metrics
	Stream       *stream.Metrics
	Command      *command.Metrics
	Capability   *capability.Metrics
	Status       *status.Metrics
}

func NewMetrics(reg prometheus.Registerer) *Metrics {
	if reg == nil {
		return nil
	}
	return &Metrics{
		Registration: registration.NewMetrics(reg),
		Stream:       stream.NewMetrics(reg),
		Command:      command.NewMetrics(reg),
		Capability:   capability.NewMetrics(reg),
		Status:       status.NewMetrics(reg),
	}
}

func (m *Metrics) streamMetrics() *stream.Metrics {
	if m == nil {
		return nil
	}
	return m.Stream
}

func (m *Metrics) commandMetrics() *command.Metrics {
	if m == nil {
		return nil
	}
	return m.Command
}

func (m *Metrics) capabilityMetrics() *capability.Metrics {
	if m == nil {
		return nil
	}
	return m.Capability
}

func (m *Metrics) statusMetrics() *status.Metrics {
	if m == nil {
		return nil
	}
	return m.Status
}
