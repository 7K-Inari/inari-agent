package command

import (
	"time"

	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Metrics owns agent-observed command execution and ACK handoff outcomes.
type Metrics struct {
	events   *prometheus.CounterVec
	duration *prometheus.HistogramVec
}

func NewMetrics(reg prometheus.Registerer) *Metrics {
	if reg == nil {
		return nil
	}
	factory := promauto.With(reg)
	return &Metrics{
		events: factory.NewCounterVec(prometheus.CounterOpts{
			Namespace: "inari_agent", Subsystem: "command", Name: "events_total",
			Help: "Agent-observed command lifecycle events.",
		}, []string{"operation", "result"}),
		duration: factory.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "inari_agent", Subsystem: "command", Name: "duration_seconds",
			Help:    "Agent-observed command stage duration in seconds.",
			Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60},
		}, []string{"operation", "result"}),
	}
}

func (m *Metrics) ObserveExecute(elapsed time.Duration, ack *agentv1.CommandAck, err error) {
	if m == nil {
		return
	}
	result := "success"
	if err != nil || ack == nil || ack.Result == agentv1.CommandResult_COMMAND_RESULT_FAILED {
		result = "error"
	}
	m.events.WithLabelValues("execute", result).Inc()
	m.duration.WithLabelValues("execute", result).Observe(elapsed.Seconds())
}

func (m *Metrics) ObserveRedelivery(ack *agentv1.CommandAck) {
	if m == nil {
		return
	}
	result := "acked"
	if ack == nil || ack.Result == agentv1.CommandResult_COMMAND_RESULT_FAILED {
		result = "nacked"
	}
	m.events.WithLabelValues("redelivery", result).Inc()
}

func (m *Metrics) ObserveAck(elapsed time.Duration, ackType agentv1.EventType, err error) {
	if m == nil {
		return
	}
	result := "error"
	if err == nil {
		switch ackType {
		case agentv1.EventType_EVENT_TYPE_COMMAND_ACK:
			result = "acked"
		case agentv1.EventType_EVENT_TYPE_COMMAND_NACK:
			result = "nacked"
		default:
			result = "other"
		}
	}
	m.events.WithLabelValues("ack", result).Inc()
	m.duration.WithLabelValues("ack", result).Observe(elapsed.Seconds())
}
