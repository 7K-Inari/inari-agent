package agentfleet

import (
	"testing"

	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/7K-Inari/inari-agent/internal/addonscan"
	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
)

func TestShapeCaptureFreezesProtocolDistributions(t *testing.T) {
	capture := NewShapeCapture()
	capPayload, err := anypb.New(&agentv1.CapabilityUpdate{
		FullSync: true,
		Capabilities: []*agentv1.Capability{{
			Kind: agentv1.CapabilityKind_CAPABILITY_KIND_CRD, Group: "example.io", Name: "widgets.example.io", Version: "v1",
			ManagementMode: agentv1.ManagementMode_MANAGEMENT_MODE_OBSERVE_ONLY,
			Schema:         &structpb.Struct{Fields: map[string]*structpb.Value{"type": structpb.NewStringValue("object")}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	capture.Record(&agentv1.Event{Type: agentv1.EventTypeString(agentv1.EventType_EVENT_TYPE_CAPABILITY_UPDATE), Payload: capPayload, Time: timestamppb.Now()})
	// Empty full-sync chunks finalize a replay and must remain visible.
	capture.Record(&agentv1.Event{Type: agentv1.EventTypeString(agentv1.EventType_EVENT_TYPE_CAPABILITY_UPDATE), Payload: capPayload})
	statusPayload, _ := anypb.New(&agentv1.StatusUpdate{Resource: &agentv1.ResourceRef{Kind: "Application", Name: "inari-one", Namespace: "argocd"}, Health: agentv1.HealthStatus_HEALTH_STATUS_HEALTHY, Sync: agentv1.SyncState_SYNC_STATE_SYNCED})
	capture.Record(&agentv1.Event{Type: agentv1.EventTypeString(agentv1.EventType_EVENT_TYPE_STATUS_UPDATE), Payload: statusPayload})
	addonDoc, _ := structpb.NewStruct(map[string]any{"addons": []any{map[string]any{"catalogItem": "platform:cert-manager", "releaseName": "cert-manager", "namespace": "cert-manager", "chart": "cert-manager"}}})
	addonPayload, _ := anypb.New(addonDoc)
	capture.Record(&agentv1.Event{Type: addonscan.ReportAddonsEventType, Payload: addonPayload})

	raw, summary, err := capture.Freeze()
	if err != nil {
		t.Fatal(err)
	}
	if raw.Source != "real-agent" || len(raw.SHA256) != 64 || raw.CapturedAt.IsZero() {
		t.Fatalf("invalid capture provenance: %+v", raw)
	}
	if summary.CapabilityCount != 1 || summary.StatusCount != 1 || summary.AddonReports != 1 || summary.FullSyncChunks != 2 || summary.EmptyFullSyncChunks != 0 {
		t.Fatalf("unexpected shape summary: %+v", summary)
	}
	if summary.Messages != 4 || summary.Bytes <= 0 || summary.MessagesPerSecond <= 0 {
		t.Fatalf("missing protocol rates: %+v", summary)
	}
	if len(raw.Capabilities) != 1 || raw.Capabilities[0].ManagementMode != "observe-only" || len(raw.Statuses) != 1 || len(raw.Addons) != 1 {
		t.Fatalf("raw replay templates missing: %+v", raw)
	}
	for i, want := range []string{"EVENT_TYPE_CAPABILITY_UPDATE", "EVENT_TYPE_CAPABILITY_UPDATE", "EVENT_TYPE_STATUS_UPDATE", "EVENT_TYPE_REPORT_ADDONS"} {
		if raw.Samples[i].Type != want {
			t.Fatalf("sample %d family = %q, want %q", i, raw.Samples[i].Type, want)
		}
	}

	// An explicitly empty terminal chunk is distinguished from data chunks.
	terminalPayload, _ := anypb.New(&agentv1.CapabilityUpdate{FullSync: true})
	capture.Record(&agentv1.Event{Type: agentv1.EventTypeString(agentv1.EventType_EVENT_TYPE_CAPABILITY_UPDATE), Payload: terminalPayload})
	_, summary, err = capture.Freeze()
	if err != nil || summary.EmptyFullSyncChunks != 1 {
		t.Fatalf("terminal chunk count = %d, err=%v", summary.EmptyFullSyncChunks, err)
	}
}
