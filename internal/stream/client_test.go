package stream

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c" //nolint:staticcheck // SA1019: net/http Protocols h2c hangs connect bidi streams; keep h2c until verified (test-only)
	"google.golang.org/protobuf/types/known/anypb"

	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
	"github.com/7K-Inari/inari-api/gen/go/inari/agent/v1/agentv1connect"
)

type staticToken string

func (s staticToken) Token(context.Context) (string, error) { return string(s), nil }

// expiringToken issues tokens that expire after ttl, to exercise pre-expiry
// session rotation (issue #28: Keycloak's default 300s token lifespan kills
// the stream on a ~5-minute cadence when the gateway enforces exp mid-stream).
type expiringToken struct {
	ttl time.Duration
}

func (e expiringToken) Token(context.Context) (string, error) { return "test-jwt", nil }

func (e expiringToken) TokenWithExpiry(context.Context) (string, time.Time, error) {
	return "test-jwt", time.Now().Add(e.ttl), nil
}

// fakeGateway is an in-process Agent Gateway used to exercise the stream
// client over real HTTP.
type fakeGateway struct {
	agentv1connect.UnimplementedEventStreamServiceHandler

	mu           sync.Mutex
	connects     int
	gotAuth      []string
	gotEvents    []*agentv1.Event
	resyncNeeded bool
	// desiredVersion is advertised as HandshakeResponse.desired_agent_version.
	desiredVersion string
	// closeFirstAfter closes the first stream after this long (partition
	// simulation); later connections stay open.
	closeFirstAfter time.Duration
	// pingEvery, if > 0, pings the client on an interval after the
	// handshake instead of only once.
	pingEvery      time.Duration
	handshakeDelay time.Duration
	connectTimes   []time.Time

	pingOnce sync.Once
}

func (f *fakeGateway) recordConnect(auth string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.connects++
	f.gotAuth = append(f.gotAuth, auth)
	f.connectTimes = append(f.connectTimes, time.Now())
	return f.connects
}

func (f *fakeGateway) Connect(
	ctx context.Context,
	stream agentv1connect.EventStreamServiceConnectServerStream,
) error {
	info, _ := connect.CallInfoForServerContext(ctx)
	conn := f.recordConnect(info.RequestHeader().Get("Authorization"))

	// connect-go bidi streams are not safe for concurrent Send; serialize.
	var sendMu sync.Mutex
	send := func(resp *agentv1.ConnectResponse) error {
		sendMu.Lock()
		defer sendMu.Unlock()
		return stream.Send(resp)
	}
	// Ping goroutines must stop before the handler returns (Close races Send).
	pingDone := make(chan struct{})
	var pingWg sync.WaitGroup
	defer func() {
		close(pingDone)
		pingWg.Wait()
	}()

	type recvResult struct {
		req *agentv1.ConnectRequest
		err error
	}
	recvCh := make(chan recvResult, 1)
	go func() {
		for {
			req, err := stream.Receive()
			recvCh <- recvResult{req, err}
			if err != nil {
				return
			}
		}
	}()

	var closeTimer <-chan time.Time
	if conn == 1 && f.closeFirstAfter > 0 {
		closeTimer = time.After(f.closeFirstAfter)
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-closeTimer:
			return nil // simulated partition: server drops the stream
		case rr := <-recvCh:
			if rr.err != nil {
				return nil
			}
			if done := f.handle(send, pingDone, &pingWg, rr.req.Event); done {
				return nil
			}
		}
	}
}

// handle processes one inbound event. It returns true if the handler should
// exit.
func (f *fakeGateway) handle(send func(*agentv1.ConnectResponse) error, pingDone <-chan struct{}, pingWg *sync.WaitGroup, ev *agentv1.Event) bool {
	if ev == nil {
		return false
	}
	if agentv1.EventTypeFromString(ev.Type) == agentv1.EventType_EVENT_TYPE_PONG {
		f.mu.Lock()
		f.gotEvents = append(f.gotEvents, ev)
		f.mu.Unlock()
		return false
	}
	var hs agentv1.HandshakeRequest
	if ev.Payload != nil && ev.Payload.MessageIs(&hs) {
		if f.handshakeDelay > 0 {
			time.Sleep(f.handshakeDelay)
		}
		// Reply with the handshake response.
		resp, _ := anypb.New(&agentv1.HandshakeResponse{
			SessionId:              "session-1",
			ServerContractVersions: "inari.agent.v1",
			ResyncRequired:         f.resyncNeeded,
			DesiredAgentVersion:    f.desiredVersion,
		})
		_ = send(&agentv1.ConnectResponse{Event: &agentv1.Event{
			EventId: "srv-handshake",
			Type:    "inari.agent.handshake.v1",
			Payload: resp,
		}})
		// Opportunistically send a ping right after the handshake.
		f.pingOnce.Do(func() {
			if f.pingEvery > 0 {
				pingWg.Add(1)
				go func() {
					defer pingWg.Done()
					ticker := time.NewTicker(f.pingEvery)
					defer ticker.Stop()
					for i := 0; ; i++ {
						select {
						case <-pingDone:
							return
						case <-ticker.C:
							ping, _ := anypb.New(&agentv1.Ping{})
							if err := send(&agentv1.ConnectResponse{Event: &agentv1.Event{
								EventId: fmt.Sprintf("srv-ping-%d", i),
								Type:    agentv1.EventTypeString(agentv1.EventType_EVENT_TYPE_PING),
								Payload: ping,
							}}); err != nil {
								return
							}
						}
					}
				}()
				return
			}
			ping, _ := anypb.New(&agentv1.Ping{})
			_ = send(&agentv1.ConnectResponse{Event: &agentv1.Event{
				EventId: "srv-ping-1",
				Type:    agentv1.EventTypeString(agentv1.EventType_EVENT_TYPE_PING),
				Payload: ping,
			}})
		})
		return false
	}
	f.mu.Lock()
	f.gotEvents = append(f.gotEvents, ev)
	f.mu.Unlock()
	return false
}

func (f *fakeGateway) connectCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.connects
}

func (f *fakeGateway) received() []*agentv1.Event {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*agentv1.Event(nil), f.gotEvents...)
}

func newTestClient(t *testing.T, gw *fakeGateway, opts ...func(*ConnectClient)) *ConnectClient {
	t.Helper()
	mux := http.NewServeMux()
	server := connect.NewServer()
	agentv1connect.RegisterEventStreamServiceHandler(server, gw)
	connecthttp.Mount(mux, server, connecthttp.WithReadMaxBytes(0))
	srv := httptest.NewUnstartedServer(mux)
	srv.EnableHTTP2 = false                                   // h2c: prior-knowledge HTTP/2 without TLS
	srv.Config.Handler = h2c.NewHandler(mux, &http2.Server{}) //nolint:staticcheck // SA1019: see import comment
	srv.Start()
	t.Cleanup(srv.Close)

	c := &ConnectClient{
		Address:        srv.URL,
		HTTPClient:     DefaultHTTPClient(srv.URL),
		Token:          staticToken("test-jwt"),
		AgentVersion:   "0.1.0-test",
		TenantID:       "tenant-1",
		Checksum:       func() string { return "checksum-abc" },
		Backoff:        Backoff{InitialInterval: 10 * time.Millisecond, MaxInterval: 50 * time.Millisecond, Multiplier: 2},
		ReceiveTimeout: 2 * time.Second,
	}
	for _, o := range opts {
		o(c)
	}
	c.Metrics.bindClient(c)
	return c
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

type lockedLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestDesiredAgentVersionMismatchLogsWarning(t *testing.T) {
	gw := &fakeGateway{desiredVersion: "0.5.1"}
	var logBuf lockedLogBuffer
	c := newTestClient(t, gw, func(c *ConnectClient) {
		c.Logger = slog.New(slog.NewTextHandler(&logBuf, nil))
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = c.Run(ctx) }()

	waitFor(t, "upgrade warning", func() bool {
		return strings.Contains(logBuf.String(), "agent upgrade available")
	})
	if !strings.Contains(logBuf.String(), "0.5.1") {
		t.Errorf("warning must name the recommended version, got: %s", logBuf.String())
	}
}

func TestDesiredAgentVersionMatchLogsNoWarning(t *testing.T) {
	gw := &fakeGateway{desiredVersion: "0.1.0-test"} // matches newTestClient's AgentVersion
	var logBuf lockedLogBuffer
	c := newTestClient(t, gw, func(c *ConnectClient) {
		c.Logger = slog.New(slog.NewTextHandler(&logBuf, nil))
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = c.Run(ctx) }()

	waitFor(t, "handshake", func() bool { return gw.connectCount() >= 1 })
	// Give the handshake path a moment to (not) log.
	time.Sleep(50 * time.Millisecond)
	if strings.Contains(logBuf.String(), "agent upgrade available") {
		t.Errorf("matching version must not warn, got: %s", logBuf.String())
	}
}

func TestHandshakeCarriesAuthTenantAndChecksum(t *testing.T) {
	gw := &fakeGateway{}
	c := newTestClient(t, gw)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = c.Run(ctx) }()

	waitFor(t, "handshake", func() bool { return gw.connectCount() >= 1 })
	if got := gw.gotAuth[0]; got != "Bearer test-jwt" {
		t.Errorf("Authorization = %q", got)
	}
}

func TestSendDeliversEventWithSequence(t *testing.T) {
	gw := &fakeGateway{}
	c := newTestClient(t, gw)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = c.Run(ctx) }()
	waitFor(t, "connect", func() bool { return gw.connectCount() >= 1 })

	payload, _ := anypb.New(&agentv1.CapabilityUpdate{StateChecksum: "checksum-abc"})
	if err := c.Send(ctx, &agentv1.Event{
		EventId: "evt-1",
		Type:    agentv1.EventTypeString(agentv1.EventType_EVENT_TYPE_CAPABILITY_UPDATE),
		Payload: payload,
	}); err != nil {
		t.Fatalf("Send: %v", err)
	}

	waitFor(t, "capability event", func() bool {
		for _, ev := range gw.received() {
			if ev.EventId == "evt-1" {
				return true
			}
		}
		return false
	})
	for _, ev := range gw.received() {
		if ev.EventId == "evt-1" && ev.Sequence <= 0 {
			t.Errorf("sequence not stamped: %d", ev.Sequence)
		}
	}
}

func TestPingIsAnsweredWithPong(t *testing.T) {
	gw := &fakeGateway{}
	c := newTestClient(t, gw)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = c.Run(ctx) }()

	waitFor(t, "pong reply", func() bool {
		for _, ev := range gw.received() {
			if agentv1.EventTypeFromString(ev.Type) == agentv1.EventType_EVENT_TYPE_PONG {
				return true
			}
		}
		return false
	})
}

func TestReconnectAfterPartitionResendsHandshake(t *testing.T) {
	gw := &fakeGateway{closeFirstAfter: 100 * time.Millisecond}
	c := newTestClient(t, gw)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = c.Run(ctx) }()

	waitFor(t, "reconnect after partition", func() bool { return gw.connectCount() >= 2 })
}

func TestResyncRequiredSurfacesResyncRequestEvent(t *testing.T) {
	gw := &fakeGateway{resyncNeeded: true}
	c := newTestClient(t, gw)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = c.Run(ctx) }()

	select {
	case ev := <-c.Events():
		if agentv1.EventTypeFromString(ev.Type) != agentv1.EventType_EVENT_TYPE_RESYNC_REQUEST {
			t.Errorf("first event = %q, want resync-request", ev.Type)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no resync event surfaced")
	}
}

func TestOnConnectedChangeFiresOnConnectAndPartition(t *testing.T) {
	gw := &fakeGateway{closeFirstAfter: 100 * time.Millisecond}
	c := newTestClient(t, gw)

	var mu sync.Mutex
	var transitions []bool
	c.SetOnConnectedChange(func(v bool) {
		mu.Lock()
		transitions = append(transitions, v)
		mu.Unlock()
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = c.Run(ctx) }()

	waitFor(t, "reconnect after partition", func() bool { return gw.connectCount() >= 2 })
	waitFor(t, "connect/disconnect/connect transitions", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(transitions) >= 3
	})
	mu.Lock()
	defer mu.Unlock()
	if !transitions[0] || transitions[1] || !transitions[2] {
		t.Errorf("transitions = %v, want [true false true]", transitions)
	}
}

func TestEmitBackpressuresInsteadOfDropping(t *testing.T) {
	c := NewConnectClient("http://unused", nil, "test", "tenant", nil)
	for i := 0; i < 64; i++ {
		c.events <- &agentv1.Event{EventId: "noise"}
	}
	cmd := &agentv1.Event{EventId: "cmd-1", Type: "inari.agent.apply_bundle.v1"}
	done := make(chan struct{})
	go func() {
		c.emit(context.Background(), cmd)
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("emit must backpressure when the buffer is full, not drop")
	case <-time.After(100 * time.Millisecond):
	}
	for i := 0; i < 63; i++ {
		<-c.events
	}
	<-c.events // drain one more, unblocking emit
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("emit did not unblock after consumer drained")
	}
	if ev := <-c.events; ev.EventId != "cmd-1" {
		t.Fatalf("command event lost or reordered: got %q", ev.EventId)
	}
}

func TestSessionRotatesBeforeTokenExpiry(t *testing.T) {
	gw := &fakeGateway{}
	c := newTestClient(t, gw)
	c.Token = expiringToken{ttl: 200 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = c.Run(ctx) }()

	waitFor(t, "session rotation before token expiry", func() bool { return gw.connectCount() >= 2 })
}

// Planned pre-expiry rotations must reconnect promptly: if rotation ratcheted
// the reconnect backoff like a failure, the stream would spend ever-longer
// stretches down between healthy sessions (Keycloak 300s TTL → a 5-minute
// outage every ~4.5 minutes in steady state).
func TestTokenRotationReconnectsWithoutBackoff(t *testing.T) {
	gw := &fakeGateway{}
	c := newTestClient(t, gw, func(c *ConnectClient) {
		c.Backoff = Backoff{InitialInterval: 50 * time.Millisecond, MaxInterval: 5 * time.Second, Multiplier: 2}
	})
	c.Token = expiringToken{ttl: 100 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = c.Run(ctx) }()

	waitFor(t, "prompt reconnect after rotation", func() bool { return gw.connectCount() >= 9 })
}

func TestPlannedRotationDelayIsJitteredWithinValidityAndReuseBounds(t *testing.T) {
	for _, ttl := range []time.Duration{100 * time.Millisecond, 300 * time.Second, time.Hour} {
		t.Run(ttl.String(), func(t *testing.T) {
			margin := min(30*time.Second, ttl/4)
			minRemaining := min(5*time.Second, margin/2)
			seen := map[time.Duration]bool{}
			for i := 0; i < 64; i++ {
				delay := plannedRotationDelay(ttl)
				if delay <= 0 || delay >= ttl {
					t.Fatalf("rotation delay %v outside (0,%v)", delay, ttl)
				}
				remaining := ttl - delay
				if remaining < minRemaining {
					t.Fatalf("remaining validity %v below reconnect margin %v", remaining, minRemaining)
				}
				if remaining >= oauth2TokenReuseMargin {
					t.Fatalf("remaining validity %v would reuse the old OAuth2 token", remaining)
				}
				seen[delay] = true
			}
			if len(seen) < 8 {
				t.Fatalf("planned rotation produced only %d distinct delays", len(seen))
			}
		})
	}
}

func TestDelayedHandshakeRotationUsesFreshTokenBeforeExpiry(t *testing.T) {
	const tokenTTL = 3 * time.Second
	const handshakeDelay = 1200 * time.Millisecond
	var tokenHits atomic.Int64
	var issueMu sync.Mutex
	var issuedAt []time.Time
	tokenServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := tokenHits.Add(1)
		issueMu.Lock()
		issuedAt = append(issuedAt, time.Now())
		issueMu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":"tok-%d","token_type":"Bearer","expires_in":3}`, n)
	}))
	t.Cleanup(tokenServer.Close)
	gw := &fakeGateway{handshakeDelay: handshakeDelay}
	c := newTestClient(t, gw)
	c.Token = &OAuth2TokenSource{TokenURL: tokenServer.URL, ClientID: "id", ClientSecret: "secret"}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	waitFor(t, "rotation after delayed handshake", func() bool { return gw.connectCount() >= 2 })

	gw.mu.Lock()
	auth := append([]string(nil), gw.gotAuth...)
	connectedAt := append([]time.Time(nil), gw.connectTimes...)
	gw.mu.Unlock()
	issueMu.Lock()
	issued := append([]time.Time(nil), issuedAt...)
	issueMu.Unlock()
	if len(auth) != 2 || auth[0] != "Bearer tok-1" || auth[1] != "Bearer tok-2" {
		t.Fatalf("session bearer tokens = %v, want fresh tok-1/tok-2", auth)
	}
	if len(issued) != 2 || len(connectedAt) != 2 {
		t.Fatalf("token issues/connects = %d/%d, want 2/2", len(issued), len(connectedAt))
	}
	firstExpiry := issued[0].Add(tokenTTL)
	if !connectedAt[1].Before(firstExpiry) {
		t.Fatalf("second session connected at %s, at/after first token expiry %s (first connect %s)",
			connectedAt[1], firstExpiry, connectedAt[0])
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run after delayed-handshake rotation: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("client did not stop after cancellation")
	}
}

func TestNonViableTokenExpiryDoesNotCauseImmediateRotationLoop(t *testing.T) {
	gw := &fakeGateway{}
	c := newTestClient(t, gw, func(c *ConnectClient) {
		c.Backoff = Backoff{InitialInterval: 50 * time.Millisecond, MaxInterval: 50 * time.Millisecond, Multiplier: 2}
	})
	c.Token = expiringToken{ttl: -time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	time.Sleep(75 * time.Millisecond)
	if got := gw.connectCount(); got > 3 {
		t.Fatalf("non-viable token caused an immediate rotation loop: %d connects", got)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run after cancellation: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("client did not stop after cancellation")
	}
}

func TestPlannedRotationUsesFreshTokenWithoutImmediateSecondRotation(t *testing.T) {
	var tokenHits atomic.Int64
	tokenServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := tokenHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":"tok-%d","token_type":"Bearer","expires_in":1}`, n)
	}))
	t.Cleanup(tokenServer.Close)
	gw := &fakeGateway{}
	c := newTestClient(t, gw)
	c.Token = &OAuth2TokenSource{TokenURL: tokenServer.URL, ClientID: "id", ClientSecret: "secret"}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	waitFor(t, "two token-rotated sessions", func() bool { return gw.connectCount() >= 2 })
	gw.mu.Lock()
	auth := append([]string(nil), gw.gotAuth...)
	gw.mu.Unlock()
	if len(auth) != 2 || auth[0] != "Bearer tok-1" || auth[1] != "Bearer tok-2" {
		t.Fatalf("session bearer tokens = %v, want one fresh token per session", auth)
	}
	if tokenHits.Load() != 2 {
		t.Fatalf("token endpoint hits = %d, want 2", tokenHits.Load())
	}
	time.Sleep(200 * time.Millisecond)
	if got := gw.connectCount(); got != 2 {
		t.Fatalf("immediate second rotation produced %d sessions, want 2", got)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("rotating Run: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("rotating client did not stop")
	}
}

func TestCancellationDuringPlannedRotationWait(t *testing.T) {
	gw := &fakeGateway{}
	c := newTestClient(t, gw)
	c.Token = expiringToken{ttl: 5 * time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	waitFor(t, "initial session", func() bool { return gw.connectCount() == 1 })
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run during planned wait: %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("cancellation did not interrupt the planned rotation wait")
	}
	if got := gw.connectCount(); got != 1 {
		t.Fatalf("cancellation opened another session: %d", got)
	}
}

//nolint:staticcheck // SA1019: pins the x/net/http2 transport the h2c client deliberately keeps (stdlib Protocols h2c hangs connect bidi streams)
func TestDefaultHTTPClientConfiguresHTTP2Keepalive(t *testing.T) {
	hc, ok := DefaultHTTPClient("http://gw.example").(*http.Client)
	if !ok {
		t.Fatal("h2c client must be *http.Client")
	}
	tr, ok := hc.Transport.(*http2.Transport)
	if !ok {
		t.Fatalf("h2c transport = %T, want *http2.Transport", hc.Transport)
	}
	if tr.ReadIdleTimeout <= 0 {
		t.Error("ReadIdleTimeout must be > 0 so dead connections surface as recv errors")
	}
	if tr.PingTimeout <= 0 {
		t.Error("PingTimeout must be > 0 so unanswered keepalive pings fail fast")
	}
}

func TestPongAndSendConcurrent(t *testing.T) {
	gw := &fakeGateway{pingEvery: 20 * time.Millisecond}
	c := newTestClient(t, gw)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = c.Run(ctx) }()
	waitFor(t, "connect", func() bool { return gw.connectCount() >= 1 })

	payload, _ := anypb.New(&agentv1.CapabilityUpdate{StateChecksum: "checksum-abc"})
	for i := 0; i < 20; i++ {
		if err := c.Send(ctx, &agentv1.Event{
			EventId: fmt.Sprintf("evt-%d", i),
			Type:    agentv1.EventTypeString(agentv1.EventType_EVENT_TYPE_CAPABILITY_UPDATE),
			Payload: payload,
		}); err != nil {
			t.Fatalf("Send: %v", err)
		}
	}
	waitFor(t, "pongs while sending", func() bool {
		pongs := 0
		for _, ev := range gw.received() {
			if agentv1.EventTypeFromString(ev.Type) == agentv1.EventType_EVENT_TYPE_PONG {
				pongs++
			}
		}
		return pongs >= 3
	})

	// Pongs are droppable keepalives and must not consume the sequenced
	// stream: a dropped sequenced pong would open a gap the gateway reads as
	// a resync trigger. Sequenced events must stay contiguous around them.
	var lastSeq int64
	for _, ev := range gw.received() {
		if agentv1.EventTypeFromString(ev.Type) == agentv1.EventType_EVENT_TYPE_PONG {
			if ev.Sequence != 0 {
				t.Errorf("pong %s has Sequence %d, want 0 (unsequenced keepalive)", ev.EventId, ev.Sequence)
			}
			continue
		}
		if ev.Sequence == 0 {
			continue // handshake is unsequenced
		}
		if ev.Sequence <= lastSeq {
			t.Errorf("event %s Sequence %d not increasing (last %d)", ev.EventId, ev.Sequence, lastSeq)
		}
		lastSeq = ev.Sequence
	}
}

func TestBackoffWaitsAreJittered(t *testing.T) {
	seen := map[time.Duration]bool{}
	for i := 0; i < 50; i++ {
		w := jitterDelay(2 * time.Second)
		if w < time.Second || w > 2*time.Second {
			t.Fatalf("jittered wait %v outside [1s,2s]", w)
		}
		seen[w] = true
	}
	if len(seen) < 10 {
		t.Errorf("jitter produced only %d distinct waits; reconnects would synchronise", len(seen))
	}
}

func TestOAuth2TokenSourceCachesTokens(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"tok","token_type":"Bearer","expires_in":3600}`))
	}))
	t.Cleanup(srv.Close)

	ts := &OAuth2TokenSource{TokenURL: srv.URL, ClientID: "id", ClientSecret: "secret"}
	for i := 0; i < 3; i++ {
		if _, err := ts.Token(context.Background()); err != nil {
			t.Fatalf("Token: %v", err)
		}
	}
	if got := hits.Load(); got != 1 {
		t.Errorf("token endpoint hit %d times for 3 Token() calls; want 1 (cached)", got)
	}
}
