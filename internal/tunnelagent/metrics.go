package tunnelagent

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Metrics owns the six canonical tenant-local tunnel instruments.
type Metrics struct {
	sessionsActive     prometheus.Gauge
	connectionsActive  prometheus.Gauge
	openDuration       *prometheus.HistogramVec
	connectionDuration *prometheus.HistogramVec
	relayedBytes       *prometheus.CounterVec
	connectionEvents   *prometheus.CounterVec
}

func NewMetrics(reg prometheus.Registerer) *Metrics {
	if reg == nil {
		return nil
	}
	factory := promauto.With(reg)
	return &Metrics{
		sessionsActive: factory.NewGauge(prometheus.GaugeOpts{
			Namespace: "inari_tunnel", Subsystem: "sessions", Name: "active",
			Help: "Current tenant-local tunnel sessions.",
		}),
		connectionsActive: factory.NewGauge(prometheus.GaugeOpts{
			Namespace: "inari_tunnel", Subsystem: "connections", Name: "active",
			Help: "Current tenant-local relayed connections.",
		}),
		openDuration: factory.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "inari_tunnel", Subsystem: "connection_open", Name: "duration_seconds",
			Help:    "Tenant-local tunnel connection open duration in seconds.",
			Buckets: []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30},
		}, []string{"result", "reason"}),
		connectionDuration: factory.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "inari_tunnel", Subsystem: "connection", Name: "duration_seconds",
			Help:    "Tenant-local relayed connection lifetime in seconds.",
			Buckets: []float64{1, 5, 30, 60, 120, 300, 600, 1800, 3600},
		}, []string{"close_reason"}),
		relayedBytes: factory.NewCounterVec(prometheus.CounterOpts{
			Namespace: "inari_tunnel", Subsystem: "relayed", Name: "bytes_total",
			Help: "Cumulative successfully relayed tenant-local bytes by direction.",
		}, []string{"direction"}),
		connectionEvents: factory.NewCounterVec(prometheus.CounterOpts{
			Namespace: "inari_tunnel", Subsystem: "connection", Name: "events_total",
			Help: "Tenant-local connection lifecycle and error events.",
		}, []string{"event", "result", "reason"}),
	}
}

func (m *Metrics) setSessionConnected(connected bool) {
	if m == nil {
		return
	}
	value := float64(0)
	if connected {
		value = 1
	}
	m.sessionsActive.Set(value)
}

func (m *Metrics) setActiveConnections(count int) {
	if m == nil {
		return
	}
	m.connectionsActive.Set(float64(count))
}

func normalizeTunnelReason(reason string) string {
	switch reason {
	case "none", "byte_cap_exceeded", "no_tunnel", "max_lifetime", "shutdown", "recv_error", "send_error", "other":
		return reason
	default:
		return "other"
	}
}

func closeResult(reason string) string {
	switch reason {
	case "other", "shutdown":
		return "success"
	default:
		return "error"
	}
}

func (m *Metrics) observeOpen(elapsed time.Duration, reason string, err error) {
	if m == nil {
		return
	}
	result := "success"
	if err != nil {
		result = "error"
	} else {
		reason = "none"
	}
	reason = normalizeTunnelReason(reason)
	m.openDuration.WithLabelValues(result, reason).Observe(elapsed.Seconds())
	m.connectionEvents.WithLabelValues("open", result, reason).Inc()
}

func (m *Metrics) observeClose(elapsed time.Duration, reason string) {
	if m == nil {
		return
	}
	switch reason {
	case "max_lifetime", "byte_cap_exceeded", "shutdown", "recv_error", "send_error", "other":
	default:
		reason = "other"
	}
	m.connectionDuration.WithLabelValues(reason).Observe(elapsed.Seconds())
	m.connectionEvents.WithLabelValues("close", closeResult(reason), reason).Inc()
}

func (m *Metrics) observeError(reason string) {
	if m == nil {
		return
	}
	reason = normalizeTunnelReason(reason)
	if reason == "none" {
		reason = "other"
	}
	m.connectionEvents.WithLabelValues("error", "error", reason).Inc()
}

func (m *Metrics) observeBytes(direction string, count int) {
	if m == nil || count <= 0 {
		return
	}
	if direction != "upstream" && direction != "downstream" {
		return
	}
	m.relayedBytes.WithLabelValues(direction).Add(float64(count))
}
