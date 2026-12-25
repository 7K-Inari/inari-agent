package agentfleet

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c" //nolint:staticcheck // Match the production ConnectClient h2c transport.
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/7K-Inari/inari-agent/internal/stream"
	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
	"github.com/7K-Inari/inari-api/gen/go/inari/agent/v1/agentv1connect"
)

type roundTripHTTPClientFunc func(*http.Request) (*http.Response, error)

func (f roundTripHTTPClientFunc) Do(req *http.Request) (*http.Response, error) {
	return f(req)
}

type recordingWireSink struct {
	mu     sync.Mutex
	events []*agentv1.Event
	errs   []error
	notify chan *agentv1.Event
}

func (s *recordingWireSink) observeWireEvent(ev *agentv1.Event) {
	clone := proto.Clone(ev).(*agentv1.Event)
	s.mu.Lock()
	s.events = append(s.events, clone)
	s.mu.Unlock()
	if clone.Sequence > 0 && s.notify != nil {
		s.notify <- clone
	}
}

func (s *recordingWireSink) observeWireError(err error) {
	s.mu.Lock()
	s.errs = append(s.errs, err)
	s.mu.Unlock()
}

func (s *recordingWireSink) snapshot() ([]*agentv1.Event, []error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*agentv1.Event(nil), s.events...), append([]error(nil), s.errs...)
}

type maxChunkReadCloser struct {
	reader io.Reader
	max    int
}

func (r *maxChunkReadCloser) Read(p []byte) (int, error) {
	if len(p) > r.max {
		p = p[:r.max]
	}
	return r.reader.Read(p)
}
func (r *maxChunkReadCloser) Close() error { return nil }

func connectFrame(t *testing.T, ev *agentv1.Event, flags byte) []byte {
	t.Helper()
	payload, err := proto.Marshal(&agentv1.ConnectRequest{Event: ev})
	if err != nil {
		t.Fatal(err)
	}
	frame := make([]byte, 5+len(payload))
	frame[0] = flags
	binary.BigEndian.PutUint32(frame[1:5], uint32(len(payload)))
	copy(frame[5:], payload)
	return frame
}

func TestWireObserverReadsFragmentedAndCoalescedFramesWithoutChangingBytes(t *testing.T) {
	handshake := &agentv1.Event{EventId: "handshake", Type: "inari.agent.handshake.v1"}
	application := &agentv1.Event{EventId: "application-1", Type: "status", Sequence: 7}
	pong := &agentv1.Event{EventId: "pong-1", Type: "pong"}
	first := connectFrame(t, handshake, 0)
	second := connectFrame(t, application, 0)
	third := connectFrame(t, pong, 0)
	raw := append(append(append([]byte(nil), first...), second...), third...)

	for _, test := range []struct {
		name string
		body io.ReadCloser
	}{
		{name: "fragmented", body: &maxChunkReadCloser{reader: bytes.NewReader(raw), max: 3}},
		{name: "coalesced", body: io.NopCloser(bytes.NewReader(raw))},
	} {
		t.Run(test.name, func(t *testing.T) {
			sink := &recordingWireSink{}
			var transported []byte
			client := newWireObservingHTTPClient(roundTripHTTPClientFunc(func(req *http.Request) (*http.Response, error) {
				var err error
				transported, err = io.ReadAll(req.Body)
				if err != nil {
					return nil, err
				}
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(bytes.NewReader(nil))}, nil
			}), sink)
			req := httptest.NewRequest(http.MethodPost, "http://gateway"+agentv1connect.EventStreamServiceConnectProcedure, nil)
			req.Body = test.body
			if _, err := client.Do(req); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(transported, raw) {
				t.Fatalf("transport bytes changed: got %x want %x", transported, raw)
			}
			events, errs := sink.snapshot()
			if len(errs) != 0 {
				t.Fatalf("wire errors = %v", errs)
			}
			if len(events) != 3 || events[0].EventId != "handshake" || events[1].EventId != "application-1" || events[1].Sequence != 7 || events[2].EventId != "pong-1" {
				t.Fatalf("observed events = %+v", events)
			}
		})
	}
}

func TestWireObserverFailsClosedOnMalformedFramesWithoutChangingBytes(t *testing.T) {
	valid := connectFrame(t, &agentv1.Event{EventId: "application", Sequence: 1}, 0)
	for _, test := range []struct {
		name string
		raw  []byte
	}{
		{name: "compressed", raw: connectFrame(t, &agentv1.Event{EventId: "compressed", Sequence: 1}, 1)},
		{name: "malformed protobuf", raw: []byte{0, 0, 0, 0, 1, 0xff}},
		{name: "truncated", raw: valid[:len(valid)-1]},
	} {
		t.Run(test.name, func(t *testing.T) {
			sink := &recordingWireSink{}
			var transported []byte
			client := newWireObservingHTTPClient(roundTripHTTPClientFunc(func(req *http.Request) (*http.Response, error) {
				var err error
				transported, err = io.ReadAll(req.Body)
				if err != nil {
					return nil, err
				}
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(bytes.NewReader(nil))}, nil
			}), sink)
			req := httptest.NewRequest(http.MethodPost, "http://gateway"+agentv1connect.EventStreamServiceConnectProcedure, nil)
			req.Body = io.NopCloser(bytes.NewReader(test.raw))
			if _, err := client.Do(req); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(transported, test.raw) {
				t.Fatalf("transport bytes changed: got %x want %x", transported, test.raw)
			}
			_, errs := sink.snapshot()
			if len(errs) == 0 {
				t.Fatal("malformed frame was not reported")
			}
		})
	}
}

type observerStaticToken string

func (t observerStaticToken) Token(context.Context) (string, error) { return string(t), nil }

type observerGateway struct {
	agentv1connect.UnimplementedEventStreamServiceHandler
	received chan *agentv1.Event
}

func (g *observerGateway) Connect(_ context.Context, eventStream agentv1connect.EventStreamServiceConnectServerStream) error {
	first, err := eventStream.Receive()
	if err != nil {
		return err
	}
	if first.Event == nil || first.Event.Payload == nil {
		return fmt.Errorf("missing handshake")
	}
	response, err := anypb.New(&agentv1.HandshakeResponse{SessionId: "wire-observer"})
	if err != nil {
		return err
	}
	if err := eventStream.Send(&agentv1.ConnectResponse{Event: &agentv1.Event{
		EventId: "handshake-response", Type: "inari.agent.handshake.v1", Payload: response,
	}}); err != nil {
		return err
	}
	for {
		request, err := eventStream.Receive()
		if err != nil {
			return nil
		}
		if request.Event != nil && request.Event.Sequence > 0 {
			g.received <- proto.Clone(request.Event).(*agentv1.Event)
		}
	}
}

func TestWireObserverSeesRealConnectClientRequestBodyHandoff(t *testing.T) {
	gateway := &observerGateway{received: make(chan *agentv1.Event, 1)}
	mux := http.NewServeMux()
	rpc := connect.NewServer()
	agentv1connect.RegisterEventStreamServiceHandler(rpc, gateway)
	connecthttp.Mount(mux, rpc)
	server := httptest.NewUnstartedServer(mux)
	//nolint:staticcheck // Match the production h2c transport.
	server.Config.Handler = h2c.NewHandler(mux, &http2.Server{})
	server.Start()
	defer server.Close()

	client := stream.NewConnectClient(server.URL, observerStaticToken("test-token"), "wire-test", "org:e2e", nil)
	sink := &recordingWireSink{notify: make(chan *agentv1.Event, 1)}
	client.HTTPClient = newWireObservingHTTPClient(client.HTTPClient, sink)
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- client.Run(ctx) }()
	defer func() {
		cancel()
		select {
		case err := <-runDone:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Errorf("real client Run = %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Error("real client did not stop")
		}
	}()

	event := &agentv1.Event{EventId: "real-application", Type: "status"}
	if err := client.Send(ctx, event); err != nil {
		t.Fatal(err)
	}
	select {
	case observed := <-sink.notify:
		if observed.EventId != event.EventId || observed.Sequence != event.Sequence {
			t.Fatalf("observed real event = %+v, sent = %+v", observed, event)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("real Connect request-body handoff was not observed")
	}
	select {
	case received := <-gateway.received:
		if received.EventId != event.EventId {
			t.Fatalf("gateway received %+v", received)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("real gateway did not receive event")
	}
}
