package agentfleet

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
)

func newObservationTestMeasurement(observation *Observation) (*Measurement, *measurementTestClock) {
	now := time.Date(2026, 12, 25, 2, 0, 0, 0, time.UTC)
	clock := &measurementTestClock{now: now}
	m := newMeasurement(testMeasurementIdentity(), func() []AgentSummary { return []AgentSummary{observation.Summary()} })
	m.now = clock.Now
	m.afterFunc = clock.AfterFunc
	return m, clock
}

func TestObservedClientSendRequiresWireAndRejectsPostFinal(t *testing.T) {
	observation := NewObservation("cluster-1")
	m, clock := newObservationTestMeasurement(observation)
	arm := testArmRequest(clock.Now())
	if _, err := m.Arm(arm); err != nil {
		t.Fatal(err)
	}
	clock.Fire(t, 0)
	delegate := &fakeStreamClient{events: make(chan *agentv1.Event)}
	client := &ObservedClient{client: delegate, observation: observation, measurement: m, agent: "cluster-1"}
	event := &agentv1.Event{EventId: "status-1", Type: "status"}
	if err := client.Send(context.Background(), event); err != nil {
		t.Fatal(err)
	}
	event.Sequence = 1
	clock.Advance(time.Second)
	status, err := m.closeProduction(MeasurementStopRequest{SchemaVersion: MeasurementSchemaVersion, RunID: arm.RunID, GenerationID: arm.GenerationID})
	if err != nil {
		t.Fatal(err)
	}
	if status.State != MeasurementQuiescing || status.C1 != nil {
		t.Fatalf("enqueue was treated as quiescence: %+v", status)
	}
	m.observeWireEvent("cluster-1", event)
	status = m.Status()
	if !status.Finality || status.C1.Agents[0].Messages["status"] != 1 {
		t.Fatalf("observed send finality = %+v", status)
	}
	if err := client.Send(context.Background(), &agentv1.Event{EventId: "post-final", Type: "status"}); err == nil {
		t.Fatal("post-final send reached delegate")
	}
	if got := len(delegate.sentEvents()); got != 1 {
		t.Fatalf("delegate sends = %d, want only accepted send", got)
	}
	if status := m.Status(); status.Finality || status.State != MeasurementIncomplete {
		t.Fatalf("post-final send status = %+v", status)
	}
}

func TestObservedClientProducerAndCapabilityFamiliesReconcile(t *testing.T) {
	observation := NewObservation("cluster-1")
	m, clock := newObservationTestMeasurement(observation)
	arm := testArmRequest(clock.Now())
	if _, err := m.Arm(arm); err != nil {
		t.Fatal(err)
	}
	clock.Fire(t, 0)
	delegate := &fakeStreamClient{events: make(chan *agentv1.Event)}
	client := &ObservedClient{client: delegate, observation: observation, measurement: m, agent: "cluster-1"}
	producer := NewProducer("cluster-1", client, []StatusSpec{{Resource: ResourceRefSpec{Kind: "Application", Name: "one"}, Health: "healthy"}}, []AddonSpec{{CatalogItem: "catalog", ReleaseName: "release"}}, time.Second)
	producerCtx, finish, err := m.beginProducer(context.Background(), "cluster-1")
	if err != nil {
		t.Fatal(err)
	}
	if err := producer.Tick(producerCtx); err != nil {
		t.Fatal(err)
	}
	finish()
	capability := &agentv1.Event{EventId: "capability-1", Type: "capability"}
	if err := client.Send(context.Background(), capability); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Second)
	if _, err := m.closeProduction(MeasurementStopRequest{SchemaVersion: MeasurementSchemaVersion, RunID: arm.RunID, GenerationID: arm.GenerationID}); err != nil {
		t.Fatal(err)
	}
	sent := delegate.sentEvents()
	wantBytes := map[string]int64{}
	for _, event := range sent {
		wantBytes[event.Type] += int64(proto.Size(event))
	}
	for i, event := range sent {
		event.Sequence = int64(i + 1)
		if status := m.Status(); status.C1 != nil {
			t.Fatalf("C1 captured before frame %d", i)
		}
		m.observeWireEvent("cluster-1", event)
	}
	status := m.Status()
	if !status.Finality || status.C1 == nil {
		t.Fatalf("family finality = %+v", status)
	}
	for _, event := range sent {
		if got := status.C1.Agents[0].Messages[event.Type]; got != 1 {
			t.Fatalf("family %s messages = %d, want 1", event.Type, got)
		}
		if got := status.C1.Agents[0].Bytes[event.Type]; got != wantBytes[event.Type] {
			t.Fatalf("family %s bytes = %d, want %d", event.Type, got, wantBytes[event.Type])
		}
	}
	if status.Completed["producer"] != 1 || status.Completed["send"] != 3 {
		t.Fatalf("completed operations = %+v", status.Completed)
	}
}
