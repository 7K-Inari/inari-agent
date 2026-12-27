package registration

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/7K-Inari/inari-agent/internal/telemetry"
)

// Metrics owns agent-observed registration and credential-redemption outcomes.
type Metrics struct {
	duration *prometheus.HistogramVec
	events   *prometheus.CounterVec
}

func NewMetrics(reg prometheus.Registerer) *Metrics {
	if reg == nil {
		return nil
	}
	return &Metrics{
		duration: promauto.With(reg).NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "inari_agent", Subsystem: "registration", Name: "duration_seconds",
			Help:    "Agent-observed registration operation duration in seconds.",
			Buckets: []float64{0.5, 1, 5, 10, 30, 60, 120, 180, 300, 600},
		}, []string{"operation", "result", "reason"}),
		events: promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
			Namespace: "inari_agent", Subsystem: "registration", Name: "events_total",
			Help: "Agent-observed registration operation outcomes.",
		}, []string{"operation", "result", "reason"}),
	}
}

func (m *Metrics) Observe(operation string, elapsed time.Duration, err error) {
	if m == nil {
		return
	}
	switch operation {
	case "register", "redeem":
	default:
		operation = "other"
	}
	result := "success"
	if err != nil {
		result = "error"
	}
	reason := telemetry.Reason(err)
	m.duration.WithLabelValues(operation, result, reason).Observe(elapsed.Seconds())
	m.events.WithLabelValues(operation, result, reason).Inc()
}
