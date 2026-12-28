package stream

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/7K-Inari/inari-agent/internal/telemetry"
)

const (
	sendQueueCapacity   = 256
	eventsQueueCapacity = 64
)

// Metrics owns one production agent client's stream, token, sync, and queue telemetry.
// A recorder must not be shared by logical agents in the bulk simulator.
type Metrics struct {
	mu     sync.RWMutex
	client *ConnectClient

	sessions          *prometheus.CounterVec
	sessionDuration   prometheus.Histogram
	sendQueueDepth    prometheus.GaugeFunc
	eventsQueueDepth  prometheus.GaugeFunc
	connected         prometheus.GaugeFunc
	establishDuration *prometheus.HistogramVec
	establishEvents   *prometheus.CounterVec
	reconnectDuration *prometheus.HistogramVec
	reconnectEvents   *prometheus.CounterVec
	queueCapacity     *prometheus.GaugeVec
	queueBlocked      *prometheus.HistogramVec
	tokenDuration     *prometheus.HistogramVec
	tokenEvents       *prometheus.CounterVec
	syncDuration      *prometheus.HistogramVec
	syncLastSuccess   prometheus.Gauge
}

func NewMetrics(reg prometheus.Registerer) *Metrics {
	if reg == nil {
		return nil
	}
	m := &Metrics{}
	factory := promauto.With(reg)
	m.sessions = factory.NewCounterVec(prometheus.CounterOpts{
		Namespace: "inari_agent", Subsystem: "stream", Name: "sessions_total",
		Help: "Ended agent stream sessions by bounded termination cause.",
	}, []string{"cause"})
	m.sessionDuration = factory.NewHistogram(prometheus.HistogramOpts{
		Namespace: "inari_agent", Subsystem: "stream", Name: "session_duration_seconds",
		Help: "Agent stream session lifetime in seconds.", Buckets: []float64{1, 5, 30, 60, 120, 300, 600, 1800, 3600},
	})
	m.sendQueueDepth = factory.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: "inari_agent", Subsystem: "stream", Name: "send_queue_depth",
		Help: "Current outbound agent send queue depth.",
	}, func() float64 { _, send, _ := m.currentState(); return send })
	m.eventsQueueDepth = factory.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: "inari_agent", Subsystem: "stream", Name: "events_queue_depth",
		Help: "Current inbound agent events queue depth.",
	}, func() float64 { _, _, events := m.currentState(); return events })
	m.connected = factory.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: "inari_agent", Subsystem: "stream", Name: "connected",
		Help: "Current agent stream connectivity state.",
	}, func() float64 { connected, _, _ := m.currentState(); return connected })
	m.establishDuration = factory.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "inari_agent", Subsystem: "stream", Name: "establish_duration_seconds",
		Help: "Agent stream establishment duration in seconds.", Buckets: []float64{0.5, 1, 5, 10, 30, 60, 120, 180, 300, 600},
	}, []string{"result", "reason"})
	m.establishEvents = factory.NewCounterVec(prometheus.CounterOpts{
		Namespace: "inari_agent", Subsystem: "stream", Name: "establish_events_total",
		Help: "Agent stream establishment outcomes.",
	}, []string{"result", "reason"})
	m.reconnectDuration = factory.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "inari_agent", Subsystem: "stream", Name: "reconnect_duration_seconds",
		Help: "Disconnected-to-terminal reconnect duration in seconds.", Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60},
	}, []string{"result", "reason"})
	m.reconnectEvents = factory.NewCounterVec(prometheus.CounterOpts{
		Namespace: "inari_agent", Subsystem: "stream", Name: "reconnect_events_total",
		Help: "Agent reconnect episode outcomes.",
	}, []string{"result", "reason"})
	m.queueCapacity = factory.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "inari_agent", Subsystem: "stream", Name: "queue_capacity",
		Help: "Fixed agent queue capacity.",
	}, []string{"queue"})
	m.queueCapacity.WithLabelValues("send").Set(sendQueueCapacity)
	m.queueCapacity.WithLabelValues("events").Set(eventsQueueCapacity)
	m.queueBlocked = factory.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "inari_agent", Subsystem: "stream", Name: "queue_blocked_duration_seconds",
		Help: "Agent queue blocked episode duration in seconds.", Buckets: []float64{0.01, 0.05, 0.1, 0.5, 1, 2, 5, 10, 30, 60, 300},
	}, []string{"queue", "result"})
	m.tokenDuration = factory.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "inari_agent", Subsystem: "token", Name: "refresh_duration_seconds",
		Help: "Agent OAuth token network refresh duration in seconds.", Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60},
	}, []string{"result", "reason"})
	m.tokenEvents = factory.NewCounterVec(prometheus.CounterOpts{
		Namespace: "inari_agent", Subsystem: "token", Name: "refresh_events_total",
		Help: "Agent OAuth token network refresh outcomes.",
	}, []string{"result", "reason"})
	m.syncDuration = factory.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "inari_agent", Subsystem: "sync", Name: "duration_seconds",
		Help: "Agent-observed end-to-end sync duration in seconds.", Buckets: []float64{0.5, 1, 5, 10, 30, 60, 120, 180, 300, 600},
	}, []string{"sync_kind", "result", "scope"})
	m.syncLastSuccess = factory.NewGauge(prometheus.GaugeOpts{
		Namespace: "inari_agent", Subsystem: "sync", Name: "last_success_timestamp_seconds",
		Help: "Unix timestamp of the last successful agent sync.",
	})
	return m
}

func (m *Metrics) bindClient(client *ConnectClient) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.client = client
	m.mu.Unlock()
}

func (m *Metrics) currentState() (connected, send, events float64) {
	if m == nil {
		return 0, 0, 0
	}
	m.mu.RLock()
	client := m.client
	m.mu.RUnlock()
	if client == nil {
		return 0, 0, 0
	}
	client.mu.Lock()
	defer client.mu.Unlock()
	if client.connected {
		connected = 1
	}
	return connected, float64(len(client.sendCh)), float64(len(client.events))
}

func resultForError(err error) string {
	if err != nil {
		return "error"
	}
	return "success"
}

func (m *Metrics) observeEstablish(elapsed time.Duration, err error) {
	if m == nil {
		return
	}
	result := resultForError(err)
	reason := telemetry.Reason(err)
	m.establishDuration.WithLabelValues(result, reason).Observe(elapsed.Seconds())
	m.establishEvents.WithLabelValues(result, reason).Inc()
}

func (m *Metrics) observeReconnect(elapsed time.Duration, result, reason string) {
	if m == nil {
		return
	}
	if result != "success" && result != "error" {
		result = "error"
	}
	switch reason {
	case "token_rotation", "recv_error", "send_error", "deadman", "handshake_error", "shutdown", "other":
	default:
		reason = "other"
	}
	m.reconnectDuration.WithLabelValues(result, reason).Observe(elapsed.Seconds())
	m.reconnectEvents.WithLabelValues(result, reason).Inc()
}

func (m *Metrics) observeSession(cause string, elapsed time.Duration) {
	if m == nil {
		return
	}
	switch cause {
	case "deadman", "recv_error", "send_error", "token_rotation", "handshake_error", "shutdown":
	default:
		cause = "recv_error"
	}
	m.sessions.WithLabelValues(cause).Inc()
	m.sessionDuration.Observe(elapsed.Seconds())
}

func (m *Metrics) observeQueueBlocked(queue, result string, elapsed time.Duration) {
	if m == nil {
		return
	}
	if queue != "send" && queue != "events" {
		return
	}
	switch result {
	case "completed", "timeout", "shutdown":
	default:
		result = "shutdown"
	}
	m.queueBlocked.WithLabelValues(queue, result).Observe(elapsed.Seconds())
}

func (m *Metrics) observeToken(elapsed time.Duration, result, reason string) {
	if m == nil {
		return
	}
	if result != "success" && result != "error" {
		result = "error"
	}
	switch reason {
	case "expiry", "rotation", "revoked", "unavailable", "other":
	default:
		reason = "other"
	}
	m.tokenDuration.WithLabelValues(result, reason).Observe(elapsed.Seconds())
	m.tokenEvents.WithLabelValues(result, reason).Inc()
}

// ObserveSync records one agent-observed end-to-end sync outcome.
func (m *Metrics) ObserveSync(kind string, started time.Time, err error) {
	if m == nil {
		return
	}
	switch kind {
	case "incremental", "full", "resync", "status", "capability":
	default:
		kind = "other"
	}
	elapsed := time.Duration(0)
	if !started.IsZero() {
		elapsed = time.Since(started)
		if elapsed < 0 {
			elapsed = 0
		}
	}
	result := resultForError(err)
	m.syncDuration.WithLabelValues(kind, result, "agent").Observe(elapsed.Seconds())
	if err == nil {
		m.syncLastSuccess.Set(float64(time.Now().Unix()))
	}
}
