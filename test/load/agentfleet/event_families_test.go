package agentfleet

import (
	"testing"

	"github.com/7K-Inari/inari-agent/internal/addonscan"
	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
)

func TestProtocolEventFamilyUsesEnumLabelsForKnownWireTypes(t *testing.T) {
	for _, test := range []struct {
		wire string
		want string
	}{
		{wire: "inari.agent.capability-update.v1", want: "EVENT_TYPE_CAPABILITY_UPDATE"},
		{wire: "inari.agent.status-update.v1", want: "EVENT_TYPE_STATUS_UPDATE"},
		{wire: addonscan.ReportAddonsEventType, want: "EVENT_TYPE_REPORT_ADDONS"},
		{wire: agentv1.EventTypeString(agentv1.EventType_EVENT_TYPE_COMMAND_ACK), want: "EVENT_TYPE_COMMAND_ACK"},
		{wire: "extension.unknown.v1", want: "extension.unknown.v1"},
	} {
		if got := protocolEventFamily(test.wire); got != test.want {
			t.Fatalf("protocolEventFamily(%q) = %q, want %q", test.wire, got, test.want)
		}
	}
}
