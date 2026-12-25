package agentfleet

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/7K-Inari/inari-agent/internal/command"
	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
)

// ExecutionLedger records visible synthetic effects independently of the
// dispatcher's own idempotency cache.
type ExecutionLedger struct {
	mu      sync.Mutex
	byID    map[string]int
	latency time.Duration
}

func NewExecutionLedger(latency time.Duration) *ExecutionLedger {
	return &ExecutionLedger{byID: map[string]int{}, latency: latency}
}

// Handler deliberately counts every actual handler invocation. Suppression is
// left to the real dispatcher/journal, so a duplicate effect cannot be hidden
// by the load fixture itself.
func (l *ExecutionLedger) Handler(clusterID string) command.KindHandler {
	return func(ctx context.Context, ev *agentv1.Event) (agentv1.CommandResult, string, error) {
		var req agentv1.InvokeAction
		if err := ev.Payload.UnmarshalTo(&req); err != nil {
			return agentv1.CommandResult_COMMAND_RESULT_FAILED, "", fmt.Errorf("agentfleet: decode invoke action: %w", err)
		}
		if req.CommandId == "" {
			return agentv1.CommandResult_COMMAND_RESULT_FAILED, "", fmt.Errorf("agentfleet: invoke action has empty command ID")
		}
		if l.latency > 0 {
			timer := time.NewTimer(l.latency)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return agentv1.CommandResult_COMMAND_RESULT_FAILED, "", ctx.Err()
			case <-timer.C:
			}
		}
		l.mu.Lock()
		l.byID[req.CommandId]++
		l.mu.Unlock()
		result := agentv1.CommandResult_COMMAND_RESULT_APPLIED
		if req.Action == "load-sync-nack" {
			result = agentv1.CommandResult_COMMAND_RESULT_FAILED
		}
		return result, "applied by agentfleet for " + clusterID, nil
	}
}

func (l *ExecutionLedger) Count(commandID string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.byID[commandID]
}

func (l *ExecutionLedger) Summary() (total, unique, duplicates int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	unique = len(l.byID)
	for _, count := range l.byID {
		total += count
		if count > 1 {
			duplicates += count - 1
		}
	}
	return total, unique, duplicates
}

func (l *ExecutionLedger) Total() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	total := 0
	for _, count := range l.byID {
		total += count
	}
	return total
}
