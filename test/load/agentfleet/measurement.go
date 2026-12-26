package agentfleet

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"sort"
	"sync"
	"time"

	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
	"github.com/google/uuid"
)

const MeasurementSchemaVersion = "inari.agentfleet.closed-generation/v1"

type MeasurementState string

const (
	MeasurementIdle       MeasurementState = "IDLE"
	MeasurementArmed      MeasurementState = "ARMED"
	MeasurementActive     MeasurementState = "ACTIVE"
	MeasurementQuiescing  MeasurementState = "QUIESCING"
	MeasurementFinal      MeasurementState = "FINAL"
	MeasurementIncomplete MeasurementState = "INCOMPLETE"
)

type MeasurementArmRequest struct {
	SchemaVersion           string    `json:"schemaVersion"`
	RunID                   string    `json:"runId"`
	GenerationID            string    `json:"generationId"`
	DatasetSHA256           string    `json:"datasetSha256"`
	ShapeSHA256             string    `json:"shapeSha256"`
	ShardIndex              int       `json:"shardIndex"`
	ShardCount              int       `json:"shardCount"`
	RequestedG0             time.Time `json:"requestedG0"`
	RequestedG1             time.Time `json:"requestedG1"`
	QuiescenceTimeoutMillis int64     `json:"quiescenceTimeoutMillis"`
}

type MeasurementStopRequest struct {
	SchemaVersion string `json:"schemaVersion"`
	RunID         string `json:"runId"`
	GenerationID  string `json:"generationId"`
}

type MeasurementAgentCounters struct {
	ClusterID        string           `json:"clusterId"`
	Messages         map[string]int64 `json:"messages"`
	Bytes            map[string]int64 `json:"bytes"`
	SendErrors       int              `json:"sendErrors"`
	CommandEffects   int              `json:"commandEffects"`
	UniqueCommands   int              `json:"uniqueCommands"`
	DuplicateEffects int              `json:"duplicateEffects"`
}

type MeasurementSnapshot struct {
	CapturedAt time.Time                  `json:"capturedAt"`
	Agents     []MeasurementAgentCounters `json:"agents"`
	SHA256     string                     `json:"sha256"`
}

type MeasurementStatus struct {
	SchemaVersion           string               `json:"schemaVersion"`
	RunID                   string               `json:"runId"`
	GenerationID            string               `json:"generationId"`
	ProcessID               string               `json:"processId"`
	DatasetSHA256           string               `json:"datasetSha256"`
	ShapeSHA256             string               `json:"shapeSha256"`
	ShardIndex              int                  `json:"shardIndex"`
	ShardCount              int                  `json:"shardCount"`
	State                   MeasurementState     `json:"state"`
	EvidenceStatus          MeasurementState     `json:"evidenceStatus"`
	Finality                bool                 `json:"finality"`
	RequestedG0             time.Time            `json:"requestedG0"`
	RequestedG1             time.Time            `json:"requestedG1"`
	ActualG0                *time.Time           `json:"actualG0,omitempty"`
	ActualG1                *time.Time           `json:"actualG1,omitempty"`
	ActiveSeconds           float64              `json:"activeSeconds,omitempty"`
	QuiescenceTimeoutMillis int64                `json:"quiescenceTimeoutMillis,omitempty"`
	TimedOut                bool                 `json:"timedOut,omitempty"`
	C0                      *MeasurementSnapshot `json:"c0,omitempty"`
	C1                      *MeasurementSnapshot `json:"c1,omitempty"`
	Accepted                map[string]int       `json:"accepted"`
	Completed               map[string]int       `json:"completed"`
	Rejected                map[string]int       `json:"rejected"`
	Pending                 map[string]int       `json:"pending"`
	InvalidReasons          []string             `json:"invalidReasons,omitempty"`
}

type measurementIdentity struct {
	RunID         string
	DatasetSHA256 string
	ShapeSHA256   string
	ShardIndex    int
	ShardCount    int
}

type measurementError struct {
	status int
	err    error
}

func (e *measurementError) Error() string { return e.err.Error() }
func (e *measurementError) Unwrap() error { return e.err }

func newMeasurementError(status int, format string, args ...any) error {
	return &measurementError{status: status, err: fmt.Errorf(format, args...)}
}

type measurementTimer interface{ Stop() bool }

type measurementOperation struct {
	id             uint64
	agent          string
	kind           string
	generation     uint64
	parent         *measurementOperation
	children       int
	invocationDone bool
	awaitingACK    bool
	awaitingWire   bool
	wireSeen       bool
	sendDone       bool
	eventID        string
	eventType      string
	commandID      string
	sequence       int64
	effectBaseline [3]int
}

type measurementExpected struct {
	messages map[string]int64
	bytes    map[string]int64
	errors   int
	effects  [3]int
}

type Measurement struct {
	mu               sync.Mutex
	identity         measurementIdentity
	processID        string
	snapshotter      func() []AgentSummary
	now              func() time.Time
	afterFunc        func(time.Duration, func()) measurementTimer
	state            MeasurementState
	arm              MeasurementArmRequest
	actualG0         time.Time
	actualG1         time.Time
	c0               *MeasurementSnapshot
	c1               *MeasurementSnapshot
	invalid          map[string]bool
	accepted         map[string]int
	completed        map[string]int
	rejected         map[string]int
	operations       map[uint64]*measurementOperation
	wirePending      map[string][]*measurementOperation
	commands         map[string][]*measurementOperation
	nextOperation    uint64
	productionClosed chan struct{}
	productionOnce   sync.Once
	startTimer       measurementTimer
	stopTimer        measurementTimer
	stopDone         chan struct{}
	stopDoneClosed   bool
	timedOut         bool
	expected         map[string]*measurementExpected
}

func newMeasurement(identity measurementIdentity, snapshotter func() []AgentSummary) *Measurement {
	return &Measurement{
		identity: identity, processID: uuid.NewString(), snapshotter: snapshotter,
		now: time.Now, afterFunc: func(d time.Duration, f func()) measurementTimer { return time.AfterFunc(d, f) },
		state: MeasurementIdle, invalid: map[string]bool{}, accepted: map[string]int{}, completed: map[string]int{}, rejected: map[string]int{},
		operations: map[uint64]*measurementOperation{}, wirePending: map[string][]*measurementOperation{}, commands: map[string][]*measurementOperation{},
		productionClosed: make(chan struct{}), expected: map[string]*measurementExpected{},
	}
}

func (m *Measurement) ProductionClosed() <-chan struct{} { return m.productionClosed }

func (m *Measurement) beginReconnect() (*measurementOperation, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.state != MeasurementIdle {
		return nil, fmt.Errorf("agentfleet: reconnect is closed for an armed measurement generation")
	}
	op := m.newOperationLocked("fleet", "reconnect", nil)
	op.invocationDone = false
	return op, nil
}

func (m *Measurement) fleetStopping() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.startTimer != nil {
		m.startTimer.Stop()
		m.startTimer = nil
	}
	if m.state == MeasurementIdle || m.state == MeasurementFinal || m.state == MeasurementIncomplete {
		return
	}
	m.invalidateLocked("FLEET_STOPPED_BEFORE_FINAL")
	m.state = MeasurementIncomplete
	m.productionOnce.Do(func() { close(m.productionClosed) })
	m.closeStopDoneLocked()
}

func (m *Measurement) Arm(req MeasurementArmRequest) (MeasurementStatus, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.state != MeasurementIdle {
		if sameArmRequest(m.arm, req) {
			return m.statusLocked(), nil
		}
		return m.statusLocked(), newMeasurementError(http.StatusConflict, "agentfleet: measurement generation is already armed")
	}
	if err := m.validateArmLocked(req); err != nil {
		return m.statusLocked(), err
	}
	for _, op := range m.operations {
		if op.kind == "reconnect" {
			return m.statusLocked(), newMeasurementError(http.StatusConflict, "agentfleet: reconnect is in progress")
		}
	}
	m.arm = req
	m.state = MeasurementArmed
	m.startTimer = m.afterFunc(req.RequestedG0.Sub(m.now()), m.startGeneration)
	return m.statusLocked(), nil
}

func (m *Measurement) validateArmLocked(req MeasurementArmRequest) error {
	if req.SchemaVersion != MeasurementSchemaVersion {
		return newMeasurementError(http.StatusBadRequest, "agentfleet: unsupported measurement schema %q", req.SchemaVersion)
	}
	if req.RunID != m.identity.RunID || req.DatasetSHA256 != m.identity.DatasetSHA256 || req.ShapeSHA256 != m.identity.ShapeSHA256 || req.ShardIndex != m.identity.ShardIndex || req.ShardCount != m.identity.ShardCount {
		return newMeasurementError(http.StatusConflict, "agentfleet: measurement run or shard ownership mismatch")
	}
	if !validRunID(req.RunID) || !validGenerationID(req.GenerationID) || !validMeasurementDigest(req.DatasetSHA256) || !validMeasurementDigest(req.ShapeSHA256) {
		return newMeasurementError(http.StatusBadRequest, "agentfleet: invalid measurement identity")
	}
	if req.QuiescenceTimeoutMillis <= 0 || req.QuiescenceTimeoutMillis > int64((1<<63-1)/time.Millisecond) {
		return newMeasurementError(http.StatusBadRequest, "agentfleet: invalid quiescence timeout")
	}
	if req.RequestedG0.IsZero() || req.RequestedG1.IsZero() || !req.RequestedG1.After(req.RequestedG0) || !req.RequestedG0.After(m.now()) {
		return newMeasurementError(http.StatusBadRequest, "agentfleet: invalid requested generation boundaries")
	}
	return nil
}

func sameArmRequest(a, b MeasurementArmRequest) bool {
	return a.SchemaVersion == b.SchemaVersion && a.RunID == b.RunID && a.GenerationID == b.GenerationID &&
		a.DatasetSHA256 == b.DatasetSHA256 && a.ShapeSHA256 == b.ShapeSHA256 && a.ShardIndex == b.ShardIndex && a.ShardCount == b.ShardCount &&
		a.RequestedG0.Equal(b.RequestedG0) && a.RequestedG1.Equal(b.RequestedG1) && a.QuiescenceTimeoutMillis == b.QuiescenceTimeoutMillis
}

func validGenerationID(value string) bool {
	if value == "" || len(value) > 128 {
		return false
	}
	for _, r := range value {
		if (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '-' && r != '_' && r != '.' {
			return false
		}
	}
	return true
}

func validMeasurementDigest(value string) bool {
	raw, err := hex.DecodeString(value)
	return err == nil && len(raw) == sha256.Size && hex.EncodeToString(raw) == value
}

func (m *Measurement) startGeneration() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.state != MeasurementArmed {
		return
	}
	m.actualG0 = m.now()
	snapshot, err := m.captureSnapshotLocked()
	if err != nil {
		m.invalidateLocked("C0_CAPTURE_FAILED")
		return
	}
	m.c0 = snapshot
	m.state = MeasurementActive
	for _, op := range m.operations {
		if op.generation == 0 {
			m.invalidateLocked("PRE_G0_WORK_CROSSED_G0")
			break
		}
	}
}

func (m *Measurement) closeProduction(req MeasurementStopRequest) (MeasurementStatus, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if req.SchemaVersion != MeasurementSchemaVersion {
		return m.statusLocked(), newMeasurementError(http.StatusBadRequest, "agentfleet: unsupported measurement schema %q", req.SchemaVersion)
	}
	if req.RunID != m.arm.RunID || req.GenerationID != m.arm.GenerationID || req.GenerationID == "" {
		return m.statusLocked(), newMeasurementError(http.StatusConflict, "agentfleet: measurement generation ownership mismatch")
	}
	if m.state == MeasurementQuiescing || m.state == MeasurementFinal || (m.state == MeasurementIncomplete && !m.actualG1.IsZero()) {
		return m.statusLocked(), nil
	}
	if m.state != MeasurementActive || m.actualG0.IsZero() {
		return m.statusLocked(), newMeasurementError(http.StatusConflict, "agentfleet: measurement generation is not active")
	}
	m.state = MeasurementQuiescing
	m.actualG1 = m.now()
	m.stopDone = make(chan struct{})
	m.productionOnce.Do(func() { close(m.productionClosed) })
	if !m.actualG1.After(m.actualG0) {
		m.invalidateLocked("INVALID_GENERATION_DURATION")
	}
	if len(m.operations) == 0 {
		m.finalizeLocked()
		return m.statusLocked(), nil
	}
	m.stopTimer = m.afterFunc(time.Duration(m.arm.QuiescenceTimeoutMillis)*time.Millisecond, m.quiescenceTimeout)
	return m.statusLocked(), nil
}

func (m *Measurement) quiescenceTimeout() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.state != MeasurementQuiescing {
		return
	}
	m.timedOut = true
	m.invalidateLocked("QUIESCENCE_TIMEOUT")
	m.state = MeasurementIncomplete
	m.closeStopDoneLocked()
}

func (m *Measurement) StopProduction(ctx context.Context, req MeasurementStopRequest) (MeasurementStatus, error) {
	status, err := m.closeProduction(req)
	if err != nil {
		return status, err
	}
	m.mu.Lock()
	done := m.stopDone
	m.mu.Unlock()
	if done == nil {
		return status, nil
	}
	select {
	case <-done:
		return m.Status(), nil
	case <-ctx.Done():
		return m.Status(), ctx.Err()
	}
}

func (m *Measurement) Status() MeasurementStatus {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.c1 != nil && m.snapshotter != nil {
		current, err := m.captureSnapshotLocked()
		if err != nil || !sameMeasurementAgents(m.c1.Agents, current.Agents) {
			m.invalidateLocked("POST_FINAL_COUNTER_DELTA")
		}
	}
	return m.statusLocked()
}

func (m *Measurement) statusLocked() MeasurementStatus {
	evidence := m.state
	if len(m.invalid) > 0 {
		evidence = MeasurementIncomplete
	}
	status := MeasurementStatus{
		SchemaVersion: MeasurementSchemaVersion, RunID: m.identity.RunID, GenerationID: m.arm.GenerationID, ProcessID: m.processID,
		DatasetSHA256: m.identity.DatasetSHA256, ShapeSHA256: m.identity.ShapeSHA256, ShardIndex: m.identity.ShardIndex, ShardCount: m.identity.ShardCount,
		State: m.state, EvidenceStatus: evidence, Finality: m.state == MeasurementFinal && m.c1 != nil && len(m.invalid) == 0,
		RequestedG0: m.arm.RequestedG0, RequestedG1: m.arm.RequestedG1, QuiescenceTimeoutMillis: m.arm.QuiescenceTimeoutMillis,
		TimedOut: m.timedOut, C0: cloneMeasurementSnapshot(m.c0), C1: cloneMeasurementSnapshot(m.c1),
		Accepted: clonePhaseCounts(m.accepted), Completed: clonePhaseCounts(m.completed), Rejected: clonePhaseCounts(m.rejected), Pending: map[string]int{},
		InvalidReasons: make([]string, 0, len(m.invalid)),
	}
	if !m.actualG0.IsZero() {
		value := m.actualG0
		status.ActualG0 = &value
	}
	if !m.actualG1.IsZero() {
		value := m.actualG1
		status.ActualG1 = &value
		status.ActiveSeconds = m.actualG1.Sub(m.actualG0).Seconds()
	}
	for _, op := range m.operations {
		status.Pending[op.kind]++
	}
	for reason := range m.invalid {
		status.InvalidReasons = append(status.InvalidReasons, reason)
	}
	sort.Strings(status.InvalidReasons)
	return status
}

func (m *Measurement) beginSend(ctx context.Context, agent string, ev *agentv1.Event) (*measurementOperation, error) {
	if ev == nil {
		return nil, fmt.Errorf("agentfleet: nil measured event")
	}
	if isMeasurementCommandResult(ev) {
		return m.beginCommandResultSend(agent, ev)
	}
	if parent, ok := ctx.Value(measurementContextKey{}).(*measurementOperation); ok {
		return m.beginAttributedSend(parent, ev)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.state != MeasurementIdle && m.state != MeasurementArmed && m.state != MeasurementActive {
		m.rejected["send"]++
		m.invalidateLocked("POST_G1_ADMISSION")
		return nil, fmt.Errorf("agentfleet: production admission is closed")
	}
	return m.newSendOperationLocked(agent, ev, nil), nil
}

func (m *Measurement) newOperationLocked(agent, kind string, parent *measurementOperation) *measurementOperation {
	m.nextOperation++
	generation := uint64(0)
	if m.state == MeasurementActive {
		generation = 1
	}
	if parent != nil {
		generation = parent.generation
		parent.children++
	}
	op := &measurementOperation{id: m.nextOperation, agent: agent, kind: kind, generation: generation, parent: parent}
	m.operations[op.id] = op
	m.accepted[kind]++
	return op
}

func (m *Measurement) finishSend(op *measurementOperation, ev *agentv1.Event, size int, sendErr error, record func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if op == nil || m.operations[op.id] != op {
		m.invalidateLocked("UNATTRIBUTABLE_SEND_RESULT")
		if record != nil {
			record()
		}
		return
	}
	if record != nil {
		record()
	}
	op.sequence = ev.Sequence
	op.sendDone = true
	if sendErr == nil {
		if op.generation == 1 {
			expected := m.expectedForAgentLocked(op.agent)
			family := protocolEventFamily(ev.Type)
			expected.messages[family]++
			expected.bytes[family] += int64(size)
		}
		if !op.wireSeen {
			op.awaitingWire = true
		}
	} else {
		if op.generation == 1 {
			expected := m.expectedForAgentLocked(op.agent)
			expected.messages[protocolEventFamily(ev.Type)+":send_error"]++
			expected.errors++
		}
		m.removeWirePendingLocked(op)
	}
	m.tryCompleteOperationLocked(op)
	m.finalizeIfQuiescentLocked()
}

func (m *Measurement) observeWireEvent(agent string, ev *agentv1.Event) {
	if ev == nil || ev.Sequence <= 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := measurementWireKey(agent, ev)
	pending := m.wirePending[key]
	if len(pending) == 0 {
		m.invalidateLocked("UNATTRIBUTABLE_WIRE_FRAME")
		return
	}
	op := pending[0]
	m.wirePending[key] = pending[1:]
	if op.sequence != 0 && op.sequence != ev.Sequence {
		m.invalidateLocked("WIRE_SEQUENCE_MISMATCH")
	}
	op.sequence = ev.Sequence
	op.wireSeen = true
	op.awaitingWire = false
	m.tryCompleteOperationLocked(op)
	m.finalizeIfQuiescentLocked()
}

func (m *Measurement) observeWireError(_ string, _ error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.invalidateLocked("WIRE_OBSERVATION_ERROR")
}

func (m *Measurement) expectedForAgentLocked(agent string) *measurementExpected {
	expected := m.expected[agent]
	if expected == nil {
		expected = &measurementExpected{messages: map[string]int64{}, bytes: map[string]int64{}}
		m.expected[agent] = expected
	}
	return expected
}

func (m *Measurement) tryCompleteOperationLocked(op *measurementOperation) {
	if op == nil || m.operations[op.id] != op {
		return
	}
	complete := false
	switch op.kind {
	case "send":
		complete = op.sendDone && !op.awaitingWire
	case "journal", "reconnect":
		complete = op.invocationDone
	case "producer":
		complete = op.invocationDone && op.children == 0
	case "command":
		complete = op.invocationDone && !op.awaitingACK && op.children == 0
	}
	if !complete {
		return
	}
	delete(m.operations, op.id)
	m.completed[op.kind]++
	if op.kind == "command" {
		m.removeCommandLocked(op)
	}
	parent := op.parent
	if parent != nil {
		parent.children--
	}
	m.tryCompleteOperationLocked(parent)
}

func (m *Measurement) removeWirePendingLocked(op *measurementOperation) {
	key := measurementWireKey(op.agent, &agentv1.Event{EventId: op.eventID, Type: op.eventType})
	pending := m.wirePending[key]
	for i, candidate := range pending {
		if candidate == op {
			m.wirePending[key] = append(pending[:i], pending[i+1:]...)
			break
		}
	}
}

func measurementWireKey(agent string, ev *agentv1.Event) string {
	return agent + "\x00" + ev.EventId + "\x00" + ev.Type
}

func (m *Measurement) captureSnapshotLocked() (*MeasurementSnapshot, error) {
	if m.snapshotter == nil {
		return nil, fmt.Errorf("agentfleet: measurement snapshotter is not configured")
	}
	return measurementSnapshot(m.now(), m.snapshotter())
}

func (m *Measurement) finalizeIfQuiescentLocked() {
	if m.state == MeasurementQuiescing && len(m.operations) == 0 {
		m.finalizeLocked()
	}
}

func (m *Measurement) finalizeLocked() {
	if m.c1 != nil || m.timedOut || m.state != MeasurementQuiescing {
		return
	}
	if m.stopTimer != nil {
		m.stopTimer.Stop()
		m.stopTimer = nil
	}
	snapshot, err := m.captureSnapshotLocked()
	if err != nil {
		m.invalidateLocked("C1_CAPTURE_FAILED")
		m.state = MeasurementIncomplete
		m.closeStopDoneLocked()
		return
	}
	m.c1 = snapshot
	if !m.reconcileGenerationLocked() {
		m.invalidateLocked("COUNTER_RECONCILIATION")
	}
	if len(m.invalid) == 0 {
		m.state = MeasurementFinal
	} else {
		m.state = MeasurementIncomplete
	}
	m.closeStopDoneLocked()
}

func (m *Measurement) reconcileGenerationLocked() bool {
	if m.c0 == nil || m.c1 == nil || len(m.c0.Agents) != len(m.c1.Agents) {
		return false
	}
	valid := true
	for i := range m.c1.Agents {
		before, after := m.c0.Agents[i], m.c1.Agents[i]
		if before.ClusterID != after.ClusterID {
			valid = false
			continue
		}
		expected := m.expected[after.ClusterID]
		if expected == nil {
			expected = &measurementExpected{messages: map[string]int64{}, bytes: map[string]int64{}}
		}
		for _, family := range measurementMapKeys(before.Messages, after.Messages, expected.messages) {
			if after.Messages[family]-before.Messages[family] != expected.messages[family] {
				valid = false
			}
		}
		for _, family := range measurementMapKeys(before.Bytes, after.Bytes, expected.bytes) {
			if after.Bytes[family]-before.Bytes[family] != expected.bytes[family] {
				valid = false
			}
		}
		if after.SendErrors-before.SendErrors != expected.errors || after.CommandEffects-before.CommandEffects != expected.effects[0] ||
			after.UniqueCommands-before.UniqueCommands != expected.effects[1] || after.DuplicateEffects-before.DuplicateEffects != expected.effects[2] {
			valid = false
		}
	}
	return valid
}

func measurementMapKeys(maps ...map[string]int64) []string {
	seen := map[string]bool{}
	for _, values := range maps {
		for key := range values {
			seen[key] = true
		}
	}
	keys := make([]string, 0, len(seen))
	for key := range seen {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func (m *Measurement) invalidateLocked(reason string) {
	m.invalid[reason] = true
	if m.state == MeasurementFinal {
		m.state = MeasurementIncomplete
	}
}

func (m *Measurement) closeStopDoneLocked() {
	if m.stopDone != nil && !m.stopDoneClosed {
		close(m.stopDone)
		m.stopDoneClosed = true
	}
}

func clonePhaseCounts(in map[string]int) map[string]int {
	out := make(map[string]int, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func cloneMeasurementSnapshot(in *MeasurementSnapshot) *MeasurementSnapshot {
	if in == nil {
		return nil
	}
	out := &MeasurementSnapshot{CapturedAt: in.CapturedAt, SHA256: in.SHA256, Agents: make([]MeasurementAgentCounters, len(in.Agents))}
	for i, agent := range in.Agents {
		out.Agents[i] = agent
		out.Agents[i].Messages = cloneCounts(agent.Messages)
		out.Agents[i].Bytes = cloneCounts(agent.Bytes)
	}
	return out
}

func measurementSnapshot(now time.Time, summaries []AgentSummary) (*MeasurementSnapshot, error) {
	out := &MeasurementSnapshot{CapturedAt: now.UTC(), Agents: make([]MeasurementAgentCounters, 0, len(summaries))}
	for _, summary := range summaries {
		out.Agents = append(out.Agents, MeasurementAgentCounters{
			ClusterID: summary.ClusterID, Messages: cloneCounts(summary.Messages), Bytes: cloneCounts(summary.Bytes), SendErrors: summary.SendErrors,
			CommandEffects: summary.CommandEffects, UniqueCommands: summary.UniqueCommands, DuplicateEffects: summary.DuplicateEffects,
		})
	}
	sort.Slice(out.Agents, func(i, j int) bool { return out.Agents[i].ClusterID < out.Agents[j].ClusterID })
	raw, err := json.Marshal(out.Agents)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(raw)
	out.SHA256 = hex.EncodeToString(digest[:])
	return out, nil
}

func sameMeasurementAgents(a, b []MeasurementAgentCounters) bool {
	return reflect.DeepEqual(a, b)
}

func measurementHTTPStatus(err error) int {
	var measurementErr *measurementError
	if errors.As(err, &measurementErr) {
		return measurementErr.status
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return http.StatusGatewayTimeout
	}
	return http.StatusInternalServerError
}
