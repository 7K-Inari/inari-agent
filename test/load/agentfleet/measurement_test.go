package agentfleet

import (
	"context"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
)

type fakeMeasurementTimer struct{ stopped bool }

func (t *fakeMeasurementTimer) Stop() bool { t.stopped = true; return true }

type measurementTestClock struct {
	mu        sync.Mutex
	now       time.Time
	timers    []func()
	timerRefs []*fakeMeasurementTimer
}

func (c *measurementTestClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}
func (c *measurementTestClock) AfterFunc(_ time.Duration, f func()) measurementTimer {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.timers = append(c.timers, f)
	timer := &fakeMeasurementTimer{}
	c.timerRefs = append(c.timerRefs, timer)
	return timer
}
func (c *measurementTestClock) Fire(t *testing.T, index int) {
	t.Helper()
	c.mu.Lock()
	if index >= len(c.timers) {
		c.mu.Unlock()
		t.Fatalf("timer %d not scheduled; have %d", index, len(c.timers))
	}
	f := c.timers[index]
	c.mu.Unlock()
	f()
}
func (c *measurementTestClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func testMeasurementIdentity() measurementIdentity {
	return measurementIdentity{RunID: "e2e-test-load", DatasetSHA256: strings.Repeat("a", 64), ShapeSHA256: strings.Repeat("b", 64), ShardIndex: 0, ShardCount: 4}
}

func testArmRequest(now time.Time) MeasurementArmRequest {
	return MeasurementArmRequest{
		SchemaVersion: MeasurementSchemaVersion, RunID: "e2e-test-load", GenerationID: "generation-1",
		DatasetSHA256: strings.Repeat("a", 64), ShapeSHA256: strings.Repeat("b", 64), ShardIndex: 0, ShardCount: 4,
		RequestedG0: now.Add(time.Minute), RequestedG1: now.Add(time.Hour), QuiescenceTimeoutMillis: 5000,
	}
}

func newCoreTestMeasurement(summary *AgentSummary) (*Measurement, *measurementTestClock) {
	now := time.Date(2026, 12, 25, 2, 0, 0, 0, time.UTC)
	clock := &measurementTestClock{now: now}
	m := newMeasurement(testMeasurementIdentity(), func() []AgentSummary { return []AgentSummary{*summary} })
	m.now = clock.Now
	m.afterFunc = clock.AfterFunc
	return m, clock
}

func TestStopProductionDefersC1UntilAcceptedTransportHandoff(t *testing.T) {
	summary := AgentSummary{ClusterID: "cluster-1", Messages: map[string]int64{}, Bytes: map[string]int64{}}
	m, clock := newCoreTestMeasurement(&summary)
	arm := testArmRequest(clock.Now())
	if status, err := m.Arm(arm); err != nil || status.State != MeasurementArmed {
		t.Fatalf("Arm = %+v, %v; want ARMED", status, err)
	}
	clock.Fire(t, 0) // requested G0
	event := &agentv1.Event{EventId: "status-1", Type: "status"}
	op, err := m.beginSend(context.Background(), "cluster-1", event)
	if err != nil {
		t.Fatal(err)
	}
	event.Sequence = 1
	m.finishSend(op, event, 25, nil, func() {
		summary.Messages[event.Type]++
		summary.Bytes[event.Type] += 25
	})
	clock.Advance(5 * time.Second)
	status, err := m.closeProduction(MeasurementStopRequest{SchemaVersion: MeasurementSchemaVersion, RunID: arm.RunID, GenerationID: arm.GenerationID})
	if err != nil {
		t.Fatal(err)
	}
	if status.State != MeasurementQuiescing || status.C1 != nil || status.ActualG1 == nil {
		t.Fatalf("close before handoff = %+v; want QUIESCING without C1", status)
	}
	m.observeWireEvent("cluster-1", event)
	status = m.Status()
	if !status.Finality || status.State != MeasurementFinal || status.C1 == nil {
		t.Fatalf("status after handoff = %+v; want FINAL C1", status)
	}
	if got := status.C1.Agents[0].Messages[event.Type]; got != 1 {
		t.Fatalf("C1 message count = %d, want 1", got)
	}
	if got := status.C1.Agents[0].Bytes[event.Type]; got != 25 {
		t.Fatalf("C1 bytes = %d, want 25", got)
	}
	if status.ActiveSeconds != 5 {
		t.Fatalf("activeSeconds = %v, want 5", status.ActiveSeconds)
	}
	if len(clock.timerRefs) != 2 || !clock.timerRefs[1].stopped {
		t.Fatal("quiescence timer was not stopped after final C1")
	}
}

func TestStopProductionTimeoutNeverPromotesLateQuiescence(t *testing.T) {
	summary := AgentSummary{ClusterID: "cluster-1", Messages: map[string]int64{}, Bytes: map[string]int64{}}
	m, clock := newCoreTestMeasurement(&summary)
	arm := testArmRequest(clock.Now())
	if _, err := m.Arm(arm); err != nil {
		t.Fatal(err)
	}
	clock.Fire(t, 0)
	event := &agentv1.Event{EventId: "blocked", Type: "status"}
	op, err := m.beginSend(context.Background(), "cluster-1", event)
	if err != nil {
		t.Fatal(err)
	}
	event.Sequence = 1
	m.finishSend(op, event, 10, nil, func() {
		summary.Messages[event.Type]++
		summary.Bytes[event.Type] += 10
	})
	if _, err := m.closeProduction(MeasurementStopRequest{SchemaVersion: MeasurementSchemaVersion, RunID: arm.RunID, GenerationID: arm.GenerationID}); err != nil {
		t.Fatal(err)
	}
	clock.Fire(t, 1)
	status := m.Status()
	if !status.TimedOut || status.State != MeasurementIncomplete || status.C1 != nil {
		t.Fatalf("timeout status = %+v", status)
	}
	m.observeWireEvent("cluster-1", event)
	status = m.Status()
	if status.Finality || status.C1 != nil || status.State != MeasurementIncomplete {
		t.Fatalf("late handoff promoted timeout: %+v", status)
	}
}

func TestPostG1AndPostFinalAdmissionInvalidateFinality(t *testing.T) {
	summary := AgentSummary{ClusterID: "cluster-1", Messages: map[string]int64{}, Bytes: map[string]int64{}}
	m, clock := newCoreTestMeasurement(&summary)
	arm := testArmRequest(clock.Now())
	if _, err := m.Arm(arm); err != nil {
		t.Fatal(err)
	}
	clock.Fire(t, 0)
	clock.Advance(time.Second)
	stop := MeasurementStopRequest{SchemaVersion: MeasurementSchemaVersion, RunID: arm.RunID, GenerationID: arm.GenerationID}
	if status, err := m.closeProduction(stop); err != nil || !status.Finality {
		t.Fatalf("empty close = %+v, %v", status, err)
	}
	before := m.Status().C1.Agents[0]
	if _, err := m.beginSend(context.Background(), "cluster-1", &agentv1.Event{EventId: "new", Type: "status"}); err == nil {
		t.Fatal("post-final send was admitted")
	}
	status := m.Status()
	if status.Finality || status.State != MeasurementIncomplete || status.Rejected["send"] != 1 {
		t.Fatalf("post-final status = %+v", status)
	}
	after := m.Status().C1.Agents[0]
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("rejected send changed counters: before=%+v after=%+v", before, after)
	}
}

func TestMeasurementRejectsPreG0CrossingAndUntrackedSummaryDelta(t *testing.T) {
	t.Run("pre-G0 work", func(t *testing.T) {
		summary := AgentSummary{ClusterID: "cluster-1", Messages: map[string]int64{}, Bytes: map[string]int64{}}
		m, clock := newCoreTestMeasurement(&summary)
		arm := testArmRequest(clock.Now())
		if _, err := m.Arm(arm); err != nil {
			t.Fatal(err)
		}
		event := &agentv1.Event{EventId: "warmup", Type: "status"}
		op, err := m.beginSend(context.Background(), "cluster-1", event)
		if err != nil {
			t.Fatal(err)
		}
		event.Sequence = 1
		m.finishSend(op, event, 10, nil, func() { summary.Messages[event.Type]++ })
		clock.Fire(t, 0)
		m.observeWireEvent("cluster-1", event)
		if _, err := m.closeProduction(MeasurementStopRequest{SchemaVersion: MeasurementSchemaVersion, RunID: arm.RunID, GenerationID: arm.GenerationID}); err != nil {
			t.Fatal(err)
		}
		status := m.Status()
		if status.Finality || !slices.Contains(status.InvalidReasons, "PRE_G0_WORK_CROSSED_G0") {
			t.Fatalf("pre-G0 crossing status = %+v", status)
		}
	})
	t.Run("post-C1 summary delta", func(t *testing.T) {
		summary := AgentSummary{ClusterID: "cluster-1", Messages: map[string]int64{}, Bytes: map[string]int64{}}
		m, clock := newCoreTestMeasurement(&summary)
		arm := testArmRequest(clock.Now())
		if _, err := m.Arm(arm); err != nil {
			t.Fatal(err)
		}
		clock.Fire(t, 0)
		clock.Advance(time.Second)
		if _, err := m.closeProduction(MeasurementStopRequest{SchemaVersion: MeasurementSchemaVersion, RunID: arm.RunID, GenerationID: arm.GenerationID}); err != nil {
			t.Fatal(err)
		}
		summary.Messages["untracked"] = 1
		status := m.Status()
		if status.Finality || !slices.Contains(status.InvalidReasons, "POST_FINAL_COUNTER_DELTA") {
			t.Fatalf("untracked summary delta status = %+v", status)
		}
	})
}

func TestMeasurementArmAndStopOwnershipAreIdempotent(t *testing.T) {
	summary := AgentSummary{ClusterID: "cluster-1", Messages: map[string]int64{}, Bytes: map[string]int64{}}
	m, clock := newCoreTestMeasurement(&summary)
	arm := testArmRequest(clock.Now())
	first, err := m.Arm(arm)
	if err != nil {
		t.Fatal(err)
	}
	second, err := m.Arm(arm)
	if err != nil || first.ProcessID != second.ProcessID || len(clock.timers) != 1 {
		t.Fatalf("duplicate Arm = %+v, %v, timers=%d", second, err, len(clock.timers))
	}
	conflict := arm
	conflict.GenerationID = "other"
	if _, err := m.Arm(conflict); err == nil {
		t.Fatal("conflicting Arm passed")
	}
	clock.Fire(t, 0)
	clock.Advance(time.Second)
	wrong := MeasurementStopRequest{SchemaVersion: MeasurementSchemaVersion, RunID: arm.RunID, GenerationID: "wrong"}
	if _, err := m.closeProduction(wrong); err == nil || m.Status().State != MeasurementActive {
		t.Fatal("wrong-owner Stop mutated active generation")
	}
	stop := MeasurementStopRequest{SchemaVersion: MeasurementSchemaVersion, RunID: arm.RunID, GenerationID: arm.GenerationID}
	firstStop, err := m.closeProduction(stop)
	if err != nil {
		t.Fatal(err)
	}
	secondStop, err := m.closeProduction(stop)
	if err != nil || !firstStop.ActualG1.Equal(*secondStop.ActualG1) || firstStop.C1.SHA256 != secondStop.C1.SHA256 {
		t.Fatalf("Stop replay moved finality: first=%+v second=%+v err=%v", firstStop, secondStop, err)
	}
	if secondStop.DatasetSHA256 != arm.DatasetSHA256 || secondStop.ShapeSHA256 != arm.ShapeSHA256 || secondStop.ShardIndex != arm.ShardIndex || secondStop.ShardCount != arm.ShardCount {
		t.Fatalf("measurement provenance missing: %+v", secondStop)
	}
}

func TestUnattributableWireFrameInvalidatesFinality(t *testing.T) {
	summary := AgentSummary{ClusterID: "cluster-1", Messages: map[string]int64{}, Bytes: map[string]int64{}}
	m, clock := newCoreTestMeasurement(&summary)
	arm := testArmRequest(clock.Now())
	if _, err := m.Arm(arm); err != nil {
		t.Fatal(err)
	}
	clock.Fire(t, 0)
	clock.Advance(time.Second)
	if _, err := m.closeProduction(MeasurementStopRequest{SchemaVersion: MeasurementSchemaVersion, RunID: arm.RunID, GenerationID: arm.GenerationID}); err != nil {
		t.Fatal(err)
	}
	m.observeWireEvent("cluster-1", &agentv1.Event{EventId: "unknown", Type: "status", Sequence: 99})
	status := m.Status()
	if status.Finality || !slices.Contains(status.InvalidReasons, "UNATTRIBUTABLE_WIRE_FRAME") {
		t.Fatalf("unknown wire frame status = %+v", status)
	}
}
