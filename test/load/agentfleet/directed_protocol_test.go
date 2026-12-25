package agentfleet

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c" //nolint:staticcheck // Directed protocol coverage uses the production h2c transport.

	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
	"github.com/7K-Inari/inari-api/gen/go/inari/agent/v1/agentv1connect"
)

func startDirectedGateway(t *testing.T, address string) (*roundTripGateway, *httptest.Server) {
	t.Helper()
	expectedClientID := "cluster-" + validDataset().Agents[0].ClusterID
	gateway := &roundTripGateway{acks: make(chan *agentv1.CommandAck, 2), events: make(chan *agentv1.Event, 256)}
	mux := http.NewServeMux()
	mux.HandleFunc("/token", func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		clientID, secret, ok := r.BasicAuth()
		if !ok {
			clientID, secret = r.Form.Get("client_id"), r.Form.Get("client_secret")
		}
		if clientID != expectedClientID || secret != "mounted-secret" || r.Form.Get("grant_type") != "client_credentials" {
			t.Errorf("unexpected client-credentials request")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"access_token":"test-token","token_type":"Bearer","expires_in":60}`)
	})
	rpc := connect.NewServer()
	agentv1connect.RegisterEventStreamServiceHandler(rpc, gateway)
	connecthttp.Mount(mux, rpc)
	listener, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatalf("listen on directed test address %s: %v", address, err)
	}
	server := httptest.NewUnstartedServer(mux)
	server.Listener = listener
	//nolint:staticcheck // Preserve the real h2c path used by the directed composition.
	server.Config.Handler = h2c.NewHandler(mux, &http2.Server{})
	server.Start()
	t.Cleanup(server.Close)
	return gateway, server
}

func runDirectedProtocolLeg(t *testing.T, endpoint *DirectedEndpoint, gateway *roundTripGateway) {
	t.Helper()
	dataset, identities, _ := validDirectedFixture()
	identities[0].TokenURL = endpoint.Address + "/token"
	endpoint.DatasetSHA256 = dataset.rawSHA256
	path := writeDirectedEndpoint(t, endpoint)
	loaded, err := LoadDirectedEndpoint(path)
	if err != nil {
		t.Fatal(err)
	}
	shard, err := SelectDirectedShard(dataset, identities[:1], loaded)
	if err != nil {
		t.Fatal(err)
	}
	agent, err := NewSimulatedAgent(shard.Agents[0], RuntimeOptions{ApplyLatency: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer agent.Stop()
	go func() { _ = agent.Run(ctx) }()
	for i := 0; i < 2; i++ {
		select {
		case ack := <-gateway.acks:
			if ack.CommandId != "round-trip-command" || ack.Result != agentv1.CommandResult_COMMAND_RESULT_APPLIED {
				t.Fatalf("ack %d = %+v", i, ack)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("timed out waiting for real ACK %d on %s: summary=%+v", i, endpoint.EndpointID, agent.Observation.Summary())
		}
	}
	if got := agent.Ledger.Count("round-trip-command"); got != 1 {
		t.Fatalf("duplicate wire deliveries caused %d effects on %s, want 1", got, endpoint.EndpointID)
	}
	if got := agent.Observation.Summary().FreshTokens; got < 1 {
		t.Fatalf("fresh token count on %s = %d, want at least 1", endpoint.EndpointID, got)
	}
	agent.Stop()
	cancel()
	sawTerminal, sawStatus := false, false
	for !sawTerminal || !sawStatus {
		select {
		case event := <-gateway.events:
			if agentv1.EventTypeFromString(event.Type) == agentv1.EventType_EVENT_TYPE_STATUS_UPDATE {
				sawStatus = true
			}
			for _, update := range capabilityUpdates(t, []*agentv1.Event{event}) {
				if update.FullSync && len(update.Capabilities) == 0 {
					sawTerminal = true
				}
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("round trip on %s incomplete: terminal=%t status=%t", endpoint.EndpointID, sawTerminal, sawStatus)
		}
	}
}

func TestDirectedEndpointsUseRealProtocolAndDistinctGateways(t *testing.T) {
	gatewayA, serverA := startDirectedGateway(t, "127.0.0.1:18301")
	defer serverA.Close()
	_, _, endpointA := validDirectedFixture()
	runDirectedProtocolLeg(t, endpointA, gatewayA)

	gatewayB, serverB := startDirectedGateway(t, "127.0.0.1:18302")
	defer serverB.Close()
	_, _, endpointB := validDirectedFixture()
	endpointB.EndpointID = "server-b"
	endpointB.Address = "http://127.0.0.1:18302"
	endpointB.ControlAddress = "127.0.0.1:18402"
	runDirectedProtocolLeg(t, endpointB, gatewayB)
	// This is real OAuth2/ConnectRPC evidence only. It is not a Kubernetes
	// ownership assertion and does not satisfy the full ownership gate.
}
