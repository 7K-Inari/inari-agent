package agentfleet

import (
	"testing"
	"time"

	"k8s.io/client-go/rest"
)

func TestValidateShapeOptionsRequiresRealTargetAndFixedWindow(t *testing.T) {
	opts := ShapeOptions{
		RestConfig: &rest.Config{}, ControlPlane: "https://inari-e2e.7kgroup.org", TenantID: "org:e2e",
		Namespace: "e2e-run-load-canary", CaptureDuration: 15 * time.Minute,
	}
	if err := ValidateShapeOptions(opts); err != nil {
		t.Fatalf("valid canary options rejected: %v", err)
	}
	opts.CaptureDuration = time.Minute
	if err := ValidateShapeOptions(opts); err == nil {
		t.Fatal("non-representative capture window passed")
	}
	opts.CaptureDuration = 15 * time.Minute
	opts.ControlPlane = "https://production.example.com"
	if err := ValidateShapeOptions(opts); err == nil {
		t.Fatal("non-disposable control plane passed")
	}
}
