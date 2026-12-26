package agentfleet

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/7K-Inari/inari-agent/internal/addonscan"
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
		wantBytes[protocolEventFamily(event.Type)] += int64(proto.Size(event))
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
		family := protocolEventFamily(event.Type)
		if got := status.C1.Agents[0].Messages[family]; got != 1 {
			t.Fatalf("family %s messages = %d, want 1", event.Type, got)
		}
		if got := status.C1.Agents[0].Bytes[family]; got != wantBytes[family] {
			t.Fatalf("family %s bytes = %d, want %d", event.Type, got, wantBytes[family])
		}
	}
	if status.Completed["producer"] != 1 || status.Completed["send"] != 3 {
		t.Fatalf("completed operations = %+v", status.Completed)
	}
}

type blockingProducerClient struct {
	fakeStreamClient
	calls   atomic.Int32
	entered chan struct{}
	release chan struct{}
}

func (c *blockingProducerClient) Send(ctx context.Context, ev *agentv1.Event) error {
	if c.calls.Add(1) == 2 {
		c.entered <- struct{}{}
		select {
		case <-c.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return c.fakeStreamClient.Send(ctx, ev)
}

func TestProducerInvocationAcceptedBeforeG1IncludesLaterChildren(t *testing.T) {
	observation := NewObservation("cluster-1")
	m, clock := newObservationTestMeasurement(observation)
	arm := testArmRequest(clock.Now())
	if _, err := m.Arm(arm); err != nil {
		t.Fatal(err)
	}
	clock.Fire(t, 0)
	delegate := &blockingProducerClient{fakeStreamClient: fakeStreamClient{events: make(chan *agentv1.Event)}, entered: make(chan struct{}, 1), release: make(chan struct{})}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(delegate.release) }) }
	defer release()
	client := &ObservedClient{client: delegate, observation: observation, measurement: m, agent: "cluster-1"}
	producer := NewProducer("cluster-1", client, []StatusSpec{
		{Resource: ResourceRefSpec{Kind: "Application", Name: "one"}, Health: "healthy"},
		{Resource: ResourceRefSpec{Kind: "Application", Name: "two"}, Health: "healthy"},
	}, []AddonSpec{{CatalogItem: "catalog", ReleaseName: "release"}}, time.Second)
	producerCtx, finish, err := m.beginProducer(context.Background(), "cluster-1")
	if err != nil {
		t.Fatal(err)
	}
	tickDone := make(chan error, 1)
	go func() { tickDone <- producer.Tick(producerCtx) }()
	<-delegate.entered
	clock.Advance(time.Second)
	status, err := m.closeProduction(MeasurementStopRequest{SchemaVersion: MeasurementSchemaVersion, RunID: arm.RunID, GenerationID: arm.GenerationID})
	if err != nil {
		t.Fatal(err)
	}
	if status.State != MeasurementQuiescing || status.Pending["producer"] != 1 {
		t.Fatalf("producer close = %+v", status)
	}
	release()
	if err := <-tickDone; err != nil {
		t.Fatal(err)
	}
	finish()
	for i, event := range delegate.sentEvents() {
		event.Sequence = int64(i + 1)
		m.observeWireEvent("cluster-1", event)
	}
	status = m.Status()
	if !status.Finality || slices.Contains(status.InvalidReasons, "POST_G1_ADMISSION") {
		t.Fatalf("accepted producer children invalidated: %+v", status)
	}
	statusFamily := protocolEventFamily(agentv1.EventTypeString(agentv1.EventType_EVENT_TYPE_STATUS_UPDATE))
	addonFamily := protocolEventFamily(addonscan.ReportAddonsEventType)
	if got := status.C1.Agents[0].Messages[statusFamily]; got != 2 {
		t.Fatalf("status children = %d, want 2", got)
	}
	if got := status.C1.Agents[0].Messages[addonFamily]; got != 1 {
		t.Fatalf("addon child = %d, want 1", got)
	}
}

func TestMeasurementConcurrentSendAndCloseLinearizes(t *testing.T) {
	observation := NewObservation("cluster-1")
	m, clock := newObservationTestMeasurement(observation)
	arm := testArmRequest(clock.Now())
	if _, err := m.Arm(arm); err != nil {
		t.Fatal(err)
	}
	clock.Fire(t, 0)
	clock.Advance(time.Second)
	delegate := &fakeStreamClient{events: make(chan *agentv1.Event)}
	client := &ObservedClient{client: delegate, observation: observation, measurement: m, agent: "cluster-1"}
	const senders = 32
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < senders; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			<-start
			_ = client.Send(context.Background(), &agentv1.Event{EventId: fmt.Sprintf("event-%d", index), Type: "status"})
		}(i)
	}
	closeResult := make(chan error, 1)
	close(start)
	go func() {
		_, err := m.closeProduction(MeasurementStopRequest{SchemaVersion: MeasurementSchemaVersion, RunID: arm.RunID, GenerationID: arm.GenerationID})
		closeResult <- err
	}()
	wg.Wait()
	if err := <-closeResult; err != nil {
		t.Fatal(err)
	}
	for i, event := range delegate.sentEvents() {
		event.Sequence = int64(i + 1)
		m.observeWireEvent("cluster-1", event)
	}
	status := m.Status()
	if status.Accepted["send"] != len(delegate.sentEvents()) || status.Accepted["send"]+status.Rejected["send"] != senders {
		t.Fatalf("admission accounting = accepted %d rejected %d delegate %d", status.Accepted["send"], status.Rejected["send"], len(delegate.sentEvents()))
	}
	if status.C1 == nil || status.C1.Agents[0].Messages["status"] != int64(status.Accepted["send"]) {
		t.Fatalf("closed-epoch counters = %+v", status)
	}
	if status.Rejected["send"] == 0 && !status.Finality {
		t.Fatalf("all-accepted race was not FINAL: %+v", status)
	}
	if status.Rejected["send"] > 0 && status.Finality {
		t.Fatalf("post-G1 admissions retained finality: %+v", status)
	}
}
