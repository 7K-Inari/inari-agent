package agentfleet

import (
	"context"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/7K-Inari/inari-agent/internal/stream"
	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
)

// AgentSummary contains per-agent measurements only; credential material is
// never included. Prometheus aggregation remains low-cardinality.
type AgentSummary struct {
	ClusterID          string           `json:"clusterId"`
	Messages           map[string]int64 `json:"messages"`
	Bytes              map[string]int64 `json:"bytes"`
	Connections        int              `json:"connections"`
	PlannedRotations   int              `json:"plannedRotations"`
	UnexpectedDrops    int              `json:"unexpectedDrops"`
	ReconnectMillis    []float64        `json:"reconnectMillis,omitempty"`
	FreshTokens        int              `json:"freshTokens"`
	TokenFailures      int              `json:"tokenFailures"`
	TokenLatencyMillis []float64        `json:"tokenLatencyMillis,omitempty"`
	SendErrors         int              `json:"sendErrors"`
	CommandEffects     int              `json:"commandEffects"`
	UniqueCommands     int              `json:"uniqueCommands"`
	DuplicateEffects   int              `json:"duplicateEffects"`
	RunError           string           `json:"runError,omitempty"`
}

// Observation is safe for concurrent stream/token/producer callbacks.
type Observation struct {
	mu             sync.Mutex
	clusterID      string
	summary        AgentSummary
	lastExpiry     time.Time
	lastDisconnect time.Time
	connected      bool
	stopping       bool
}

func NewObservation(clusterID string) *Observation {
	return &Observation{clusterID: clusterID, summary: AgentSummary{ClusterID: clusterID, Messages: map[string]int64{}, Bytes: map[string]int64{}}}
}

func (o *Observation) Summary() AgentSummary {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := o.summary
	out.Messages = cloneCounts(o.summary.Messages)
	out.Bytes = cloneCounts(o.summary.Bytes)
	out.ReconnectMillis = append([]float64(nil), o.summary.ReconnectMillis...)
	out.TokenLatencyMillis = append([]float64(nil), o.summary.TokenLatencyMillis...)
	return out
}

func cloneCounts(in map[string]int64) map[string]int64 {
	out := make(map[string]int64, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func (o *Observation) recordSend(ev *agentv1.Event, size int, err error) {
	if ev == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	family := protocolEventFamily(ev.Type)
	if err == nil {
		o.summary.Messages[family]++
		o.summary.Bytes[family] += int64(size)
	} else {
		o.summary.Messages[family+":send_error"]++
		o.summary.SendErrors++
	}
}

func (o *Observation) recordConnection(connected bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if connected {
		o.summary.Connections++
		if !o.lastDisconnect.IsZero() {
			o.summary.ReconnectMillis = append(o.summary.ReconnectMillis, float64(time.Since(o.lastDisconnect))/float64(time.Millisecond))
			o.lastDisconnect = time.Time{}
		}
		o.connected = true
		return
	}
	if !o.connected {
		return
	}
	o.connected = false
	o.lastDisconnect = time.Now()
	if o.stopping {
		return
	}
	// ConnectClient rotates at min(30s, ttl/4). A small allowance covers
	// very short test TTLs without masking ordinary mid-stream failures.
	if !o.lastExpiry.IsZero() {
		remaining := time.Until(o.lastExpiry)
		if remaining <= 45*time.Second && remaining >= -time.Second {
			o.summary.PlannedRotations++
			return
		}
	}
	o.summary.UnexpectedDrops++
}

func (o *Observation) recordToken(expiry time.Time, elapsed time.Duration, err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if err != nil {
		o.summary.TokenFailures++
		return
	}
	if expiry.Equal(o.lastExpiry) {
		return // ReuseTokenSource cache hit; no Keycloak request was measured.
	}
	o.lastExpiry = expiry
	o.summary.FreshTokens++
	o.summary.TokenLatencyMillis = append(o.summary.TokenLatencyMillis, float64(elapsed)/float64(time.Millisecond))
}

// ObservedClient wraps the real stream without changing events.
type ObservedClient struct {
	client      stream.Client
	observation *Observation
	measurement *Measurement
	agent       string
	onConnected func(bool)
	onSend      func(*agentv1.Event)
}

func (c *ObservedClient) Run(ctx context.Context) error {
	go func() {
		<-ctx.Done()
		c.observation.mu.Lock()
		c.observation.stopping = true
		c.observation.mu.Unlock()
	}()
	err := c.client.Run(ctx)
	return err
}
func (c *ObservedClient) Events() <-chan *agentv1.Event { return c.client.Events() }
func (c *ObservedClient) Send(ctx context.Context, ev *agentv1.Event) error {
	if c.measurement == nil {
		err := c.client.Send(ctx, ev)
		c.observation.recordSend(ev, proto.Size(ev), err)
		if err == nil && c.onSend != nil {
			c.onSend(ev)
		}
		return err
	}
	op, err := c.measurement.beginSend(ctx, c.agent, ev)
	if err != nil {
		return err
	}
	err = c.client.Send(ctx, ev)
	c.measurement.finishSend(op, ev, proto.Size(ev), err, func() {
		c.observation.recordSend(ev, proto.Size(ev), err)
	})
	if err == nil && c.onSend != nil {
		c.onSend(ev)
	}
	return err
}
func (c *ObservedClient) SetOnConnectedChange(cb func(bool)) {
	previous := c.onConnected
	c.onConnected = func(connected bool) {
		if previous != nil {
			previous(connected)
		}
		if cb != nil {
			cb(connected)
		}
	}
	tracked, ok := c.client.(interface{ SetOnConnectedChange(func(bool)) })
	if !ok {
		return
	}
	tracked.SetOnConnectedChange(func(connected bool) {
		c.observation.recordConnection(connected)
		if c.onConnected != nil {
			c.onConnected(connected)
		}
	})
}

// ObservedTokenSource delegates to the real OAuth2 source.
type ObservedTokenSource struct {
	Delegate    *stream.OAuth2TokenSource
	Observation *Observation
}

func (s *ObservedTokenSource) Token(ctx context.Context) (string, error) {
	token, _, err := s.TokenWithExpiry(ctx)
	return token, err
}
func (s *ObservedTokenSource) TokenWithExpiry(ctx context.Context) (string, time.Time, error) {
	start := time.Now()
	token, expiry, err := s.Delegate.TokenWithExpiry(ctx)
	s.Observation.recordToken(expiry, time.Since(start), err)
	return token, expiry, err
}

var _ stream.Client = (*ObservedClient)(nil)
var _ stream.ExpiringTokenSource = (*ObservedTokenSource)(nil)
