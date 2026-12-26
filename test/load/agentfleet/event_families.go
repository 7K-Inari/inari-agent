package agentfleet

import agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"

// protocolEventFamily converts the versioned wire type to the enum-family
// label used by sanitized measurements. Unknown extension types retain their
// original names; actual protocol events are never rewritten.
func protocolEventFamily(value string) string {
	eventType := agentv1.EventTypeFromString(value)
	if eventType == agentv1.EventType_EVENT_TYPE_UNSPECIFIED {
		return value
	}
	return eventType.String()
}
