package status

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Metrics owns bounded agent status report outcomes.
type Metrics struct {
	reports *prometheus.CounterVec
}

func NewMetrics(reg prometheus.Registerer) *Metrics {
	if reg == nil {
		return nil
	}
	return &Metrics{reports: promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
		Namespace: "inari_agent", Subsystem: "status", Name: "reports_total",
		Help: "Agent status report outcomes by bounded kind and result.",
	}, []string{"kind", "result"})}
}

func (m *Metrics) Observe(kind, result string) {
	if m == nil {
		return
	}
	switch kind {
	case "capability", "status", "addon", "metadata":
	default:
		kind = "other"
	}
	switch result {
	case "changed", "unchanged", "unmatched", "error":
	default:
		result = "error"
	}
	m.reports.WithLabelValues(kind, result).Inc()
}
