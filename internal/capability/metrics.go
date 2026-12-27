package capability

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Metrics owns per-successful-handoff capability chunk measurements.
type Metrics struct {
	updates    *prometheus.CounterVec
	batchSize  prometheus.Histogram
	chunkBytes prometheus.Histogram
}

func NewMetrics(reg prometheus.Registerer) *Metrics {
	if reg == nil {
		return nil
	}
	factory := promauto.With(reg)
	return &Metrics{
		updates: factory.NewCounterVec(prometheus.CounterOpts{
			Namespace: "inari_agent", Subsystem: "capability", Name: "updates_sent_total",
			Help: "CapabilityUpdate events successfully handed off upstream, by sync kind.",
		}, []string{"sync"}),
		batchSize: factory.NewHistogram(prometheus.HistogramOpts{
			Namespace: "inari_agent", Subsystem: "capability", Name: "update_batch_size",
			Help: "Number of capabilities per CapabilityUpdate event.", Buckets: []float64{1, 2, 5, 10, 25, 64, 128, 256},
		}),
		chunkBytes: factory.NewHistogram(prometheus.HistogramOpts{
			Namespace: "inari_agent", Subsystem: "capability", Name: "update_chunk_bytes",
			Help:    "Summed proto size of capabilities per CapabilityUpdate event.",
			Buckets: []float64{1024, 4096, 16384, 65536, 262144, 1048576},
		}),
	}
}

func (m *Metrics) observeChunk(syncKind string, count, bytes int) {
	if m == nil {
		return
	}
	if syncKind != "incremental" && syncKind != "full" {
		return
	}
	m.updates.WithLabelValues(syncKind).Inc()
	m.batchSize.Observe(float64(count))
	m.chunkBytes.Observe(float64(bytes))
}
