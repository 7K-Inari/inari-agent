package agentfleet

import (
	"encoding/binary"
	"fmt"
	"io"
	"net/http"

	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/proto"

	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
	"github.com/7K-Inari/inari-api/gen/go/inari/agent/v1/agentv1connect"
)

type wireEventSink interface {
	observeWireEvent(*agentv1.Event)
	observeWireError(error)
}

type measurementWireSink struct {
	measurement *Measurement
	agent       string
}

func (s *measurementWireSink) observeWireEvent(ev *agentv1.Event) {
	s.measurement.observeWireEvent(s.agent, ev)
}
func (s *measurementWireSink) observeWireError(err error) {
	s.measurement.observeWireError(s.agent, err)
}

type wireObservingHTTPClient struct {
	delegate connecthttp.HTTPClient
	sink     wireEventSink
}

func newWireObservingHTTPClient(delegate connecthttp.HTTPClient, sink wireEventSink) *wireObservingHTTPClient {
	if delegate == nil {
		panic("agentfleet: nil wire observer HTTP client")
	}
	if sink == nil {
		panic("agentfleet: nil wire observer sink")
	}
	return &wireObservingHTTPClient{delegate: delegate, sink: sink}
}

func (c *wireObservingHTTPClient) Do(req *http.Request) (*http.Response, error) {
	if req == nil {
		return nil, fmt.Errorf("agentfleet: nil wire observer request")
	}
	if req.Body == nil || req.URL == nil || req.URL.Path != agentv1connect.EventStreamServiceConnectProcedure {
		return c.delegate.Do(req)
	}
	observed := &wireObservingBody{delegate: req.Body, sink: c.sink}
	clone := new(http.Request)
	*clone = *req
	clone.Body = observed
	return c.delegate.Do(clone)
}

type wireObservingBody struct {
	delegate io.ReadCloser
	sink     wireEventSink
	buffer   []byte
	failed   bool
}

func (b *wireObservingBody) Read(p []byte) (int, error) {
	n, err := b.delegate.Read(p)
	if n > 0 {
		b.buffer = append(b.buffer, p[:n]...)
		b.consume()
	}
	if err == io.EOF && len(b.buffer) != 0 && !b.failed {
		b.fail(fmt.Errorf("agentfleet: truncated Connect request envelope: %w", io.ErrUnexpectedEOF))
	}
	return n, err
}

func (b *wireObservingBody) Close() error { return b.delegate.Close() }

func (b *wireObservingBody) consume() {
	if b.failed {
		b.buffer = nil
		return
	}
	for {
		if len(b.buffer) < 5 {
			return
		}
		flags := b.buffer[0]
		length := binary.BigEndian.Uint32(b.buffer[1:5])
		if flags != 0 {
			b.fail(fmt.Errorf("agentfleet: unsupported Connect request envelope flags %#x", flags))
			return
		}
		if uint64(len(b.buffer)) < uint64(length)+5 {
			return
		}
		payload := b.buffer[5 : 5+length]
		var request agentv1.ConnectRequest
		if err := proto.Unmarshal(payload, &request); err != nil {
			b.fail(fmt.Errorf("agentfleet: decode Connect request envelope: %w", err))
			return
		}
		if request.Event == nil {
			b.fail(fmt.Errorf("agentfleet: Connect request envelope has no event"))
			return
		}
		b.sink.observeWireEvent(request.Event)
		b.buffer = b.buffer[5+length:]
	}
}

func (b *wireObservingBody) fail(err error) {
	if b.failed {
		return
	}
	b.failed = true
	b.buffer = nil
	b.sink.observeWireError(err)
}

var _ connecthttp.HTTPClient = (*wireObservingHTTPClient)(nil)
var _ io.ReadCloser = (*wireObservingBody)(nil)
