package agentfleet

import (
	"context"
	"errors"
	"fmt"

	"github.com/7K-Inari/inari-agent/internal/command"
	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
)

type measurementContextKey struct{}

type measurementCommandHandler struct {
	delegate    command.Handler
	measurement *Measurement
	agent       string
	effects     func() (int, int, int)
}

func (h *measurementCommandHandler) SetConnected(connected bool) {
	if gate, ok := h.delegate.(interface{ SetConnected(bool) }); ok {
		gate.SetConnected(connected)
	}
}

func (h *measurementCommandHandler) HandleEvent(ctx context.Context, ev *agentv1.Event) (*agentv1.CommandAck, error) {
	baseline := [3]int{}
	if h.effects != nil {
		baseline[0], baseline[1], baseline[2] = h.effects()
	}
	op, err := h.measurement.beginCommand(h.agent, ev, baseline)
	if err != nil {
		commandID := ""
		if ev != nil {
			commandID = ev.EventId
		}
		return nil, &command.Error{CommandID: commandID, Err: err}
	}
	ack, handleErr := h.delegate.HandleEvent(context.WithValue(ctx, measurementContextKey{}, op), ev)
	after := baseline
	if h.effects != nil {
		after[0], after[1], after[2] = h.effects()
	}
	h.measurement.commandReturned(op, ev, ack, handleErr, after)
	return ack, handleErr
}

type measurementCommandJournal struct {
	delegate    command.Journal
	measurement *Measurement
	agent       string
}

func (j *measurementCommandJournal) Load(ctx context.Context) (map[string]*agentv1.CommandAck, error) {
	return j.delegate.Load(ctx)
}

func (j *measurementCommandJournal) Record(ctx context.Context, ack *agentv1.CommandAck) error {
	parent, ok := ctx.Value(measurementContextKey{}).(*measurementOperation)
	if !ok || parent.kind != "command" || parent.agent != j.agent {
		j.measurement.observeWireError(j.agent, fmt.Errorf("agentfleet: unattributable journal record"))
		return fmt.Errorf("agentfleet: journal record has no accepted command parent")
	}
	op := j.measurement.beginChildOperation(parent, "journal")
	err := j.delegate.Record(ctx, ack)
	j.measurement.finishInvocation(op)
	return err
}

func (m *Measurement) beginCommand(agent string, ev *agentv1.Event, baseline [3]int) (*measurementOperation, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ev == nil {
		return nil, fmt.Errorf("agentfleet: nil command event")
	}
	if m.state != MeasurementIdle && m.state != MeasurementArmed && m.state != MeasurementActive {
		m.rejected["command"]++
		m.invalidateLocked("POST_G1_ADMISSION")
		return nil, fmt.Errorf("agentfleet: command admission is closed")
	}
	op := m.newOperationLocked(agent, "command", nil)
	op.awaitingACK = true
	op.eventID = ev.EventId
	op.effectBaseline = baseline
	m.commands[agent] = append(m.commands[agent], op)
	return op, nil
}

func (m *Measurement) commandReturned(op *measurementOperation, ev *agentv1.Event, ack *agentv1.CommandAck, handleErr error, after [3]int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if op == nil || m.operations[op.id] != op {
		m.invalidateLocked("UNATTRIBUTABLE_COMMAND_RESULT")
		return
	}
	op.commandID = ev.EventId
	if ack != nil && ack.CommandId != "" {
		op.commandID = ack.CommandId
	} else {
		var commandErr *command.Error
		if errors.As(handleErr, &commandErr) && commandErr.CommandID != "" {
			op.commandID = commandErr.CommandID
		}
	}
	if op.generation == 1 {
		expected := m.expectedForAgentLocked(op.agent)
		for i := range expected.effects {
			expected.effects[i] += after[i] - op.effectBaseline[i]
		}
	}
	op.invocationDone = true
	m.tryCompleteOperationLocked(op)
}

func (m *Measurement) beginChildOperation(parent *measurementOperation, kind string) *measurementOperation {
	m.mu.Lock()
	defer m.mu.Unlock()
	if parent == nil || m.operations[parent.id] != parent {
		m.invalidateLocked("UNATTRIBUTABLE_CHILD_OPERATION")
		return nil
	}
	return m.newOperationLocked(parent.agent, kind, parent)
}

func (m *Measurement) finishInvocation(op *measurementOperation) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if op == nil || m.operations[op.id] != op {
		m.invalidateLocked("UNATTRIBUTABLE_CHILD_OPERATION")
		return
	}
	op.invocationDone = true
	m.tryCompleteOperationLocked(op)
	m.finalizeIfQuiescentLocked()
}

func (m *Measurement) beginProducer(ctx context.Context, agent string) (context.Context, func(), error) {
	m.mu.Lock()
	if m.state != MeasurementIdle && m.state != MeasurementArmed && m.state != MeasurementActive {
		m.rejected["producer"]++
		m.invalidateLocked("POST_G1_ADMISSION")
		m.mu.Unlock()
		return ctx, nil, fmt.Errorf("agentfleet: producer admission is closed")
	}
	op := m.newOperationLocked(agent, "producer", nil)
	m.mu.Unlock()
	return context.WithValue(ctx, measurementContextKey{}, op), func() { m.finishInvocation(op) }, nil
}

func (m *Measurement) beginAttributedSend(parent *measurementOperation, ev *agentv1.Event) (*measurementOperation, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if parent == nil || parent.kind != "producer" || m.operations[parent.id] != parent {
		m.invalidateLocked("UNATTRIBUTABLE_SEND_ADMISSION")
		return nil, fmt.Errorf("agentfleet: send has no accepted producer parent")
	}
	return m.newSendOperationLocked(parent.agent, ev, parent), nil
}

func (m *Measurement) beginCommandResultSend(agent string, ev *agentv1.Event) (*measurementOperation, error) {
	var ack agentv1.CommandAck
	if ev.Payload == nil || ev.Payload.UnmarshalTo(&ack) != nil {
		m.mu.Lock()
		m.rejected["send"]++
		m.invalidateLocked("UNATTRIBUTABLE_COMMAND_RESULT")
		m.mu.Unlock()
		return nil, fmt.Errorf("agentfleet: invalid terminal command result")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var parent *measurementOperation
	for _, candidate := range m.commands[agent] {
		if candidate.awaitingACK && candidate.invocationDone && candidate.commandID == ack.CommandId {
			parent = candidate
			break
		}
	}
	if parent == nil {
		m.rejected["send"]++
		m.invalidateLocked("UNATTRIBUTABLE_COMMAND_RESULT")
		return nil, fmt.Errorf("agentfleet: terminal command result has no accepted parent")
	}
	parent.awaitingACK = false
	return m.newSendOperationLocked(agent, ev, parent), nil
}

func (m *Measurement) newSendOperationLocked(agent string, ev *agentv1.Event, parent *measurementOperation) *measurementOperation {
	op := m.newOperationLocked(agent, "send", parent)
	op.eventID, op.eventType = ev.EventId, ev.Type
	key := measurementWireKey(agent, ev)
	m.wirePending[key] = append(m.wirePending[key], op)
	return op
}

func isMeasurementCommandResult(ev *agentv1.Event) bool {
	if ev == nil {
		return false
	}
	return ev.Type == agentv1.EventTypeString(agentv1.EventType_EVENT_TYPE_COMMAND_ACK) || ev.Type == agentv1.EventTypeString(agentv1.EventType_EVENT_TYPE_COMMAND_NACK)
}

func (m *Measurement) removeCommandLocked(op *measurementOperation) {
	pending := m.commands[op.agent]
	for i, candidate := range pending {
		if candidate == op {
			m.commands[op.agent] = append(pending[:i], pending[i+1:]...)
			return
		}
	}
}

var _ command.Handler = (*measurementCommandHandler)(nil)
var _ command.Journal = (*measurementCommandJournal)(nil)
