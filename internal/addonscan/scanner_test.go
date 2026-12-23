package addonscan

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/structpb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/metadata"
	metadatafake "k8s.io/client-go/metadata/fake"

	agentv1 "github.com/7K-Inari/inari-api/gen/go/inari/agent/v1"
)

// helmSecret projects a helm storage Secret to the metadata the
// metadata-only informer serves (labels only; blobs never decoded).
func helmSecret(ns, release, revision, status string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetAPIVersion("v1")
	u.SetKind("Secret")
	u.SetName("sh.helm.release.v1." + release + ".v" + revision)
	u.SetNamespace(ns)
	u.SetLabels(map[string]string{
		"owner":   "helm",
		"name":    release,
		"version": revision,
		"status":  status,
	})
	return u
}

type eventSink struct {
	mu     sync.Mutex
	events []*agentv1.Event
}

func (s *eventSink) Send(_ context.Context, ev *agentv1.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, ev)
	return nil
}

func (s *eventSink) reports() []*agentv1.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []*agentv1.Event{}
	for _, ev := range s.events {
		if ev.Type == ReportAddonsEventType {
			out = append(out, ev)
		}
	}
	return out
}

func fakeMeta(objs ...runtime.Object) metadata.Interface {
	scheme := runtime.NewScheme()
	pms := make([]runtime.Object, 0, len(objs))
	for _, o := range objs {
		u := o.(*unstructured.Unstructured)
		gvk := u.GroupVersionKind()
		scheme.AddKnownTypeWithName(gvk, &metav1.PartialObjectMetadata{})
		scheme.AddKnownTypeWithName(gvk.GroupVersion().WithKind(gvk.Kind+"List"), &metav1.PartialObjectMetadataList{})
		pm := &metav1.PartialObjectMetadata{
			TypeMeta: metav1.TypeMeta{APIVersion: u.GetAPIVersion(), Kind: u.GetKind()},
		}
		pm.SetName(u.GetName())
		pm.SetNamespace(u.GetNamespace())
		pm.SetLabels(u.GetLabels())
		pms = append(pms, pm)
	}
	return metadatafake.NewSimpleMetadataClient(scheme, pms...)
}

func lastReportItems(t *testing.T, ev *agentv1.Event) map[string]map[string]interface{} {
	t.Helper()
	var doc structpb.Struct
	if err := ev.Payload.UnmarshalTo(&doc); err != nil {
		t.Fatalf("payload not struct: %v", err)
	}
	addons := doc.GetFields()["addons"].GetListValue().GetValues()
	out := map[string]map[string]interface{}{}
	for _, a := range addons {
		item := a.GetStructValue().AsMap()
		out[item["catalogItem"].(string)] = item
	}
	return out
}

func runScanner(t *testing.T, meta metadata.Interface, sink *eventSink) context.CancelFunc {
	t.Helper()
	s := NewScanner(meta, sink, DefaultKnownAddons, []string{"cert-manager", "eso", "kube-system"})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run: %v", err)
		}
	})
	return cancel
}

func waitForReport(t *testing.T, sink *eventSink, want int) *agentv1.Event {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		reps := sink.reports()
		if len(reps) >= want {
			return reps[len(reps)-1]
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d report(s), got %d", want, len(sink.reports()))
	return nil
}

func waitForReportItems(t *testing.T, sink *eventSink, expected ...string) map[string]map[string]interface{} {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for {
		reports := sink.reports()
		if len(reports) > 0 {
			items := lastReportItems(t, reports[len(reports)-1])
			complete := true
			for _, name := range expected {
				if _, ok := items[name]; !ok {
					complete = false
					break
				}
			}
			if complete {
				return items
			}
		}
		select {
		case <-ticker.C:
		case <-deadline.C:
			t.Fatalf("timed out waiting for report containing %v", expected)
		}
	}
}

func TestScannerReportsKnownAddons(t *testing.T) {
	sink := &eventSink{}
	meta := fakeMeta(
		helmSecret("cert-manager", "cert-manager", "3", "deployed"),
		helmSecret("cert-manager", "cert-manager", "2", "superseded"),
		helmSecret("kube-system", "random-thing", "1", "deployed"),
		helmSecret("eso", "external-secrets", "1", "deployed"),
	)
	runScanner(t, meta, sink)

	items := waitForReportItems(t, sink, "platform:cert-manager", "platform:external-secrets")
	if len(items) != 2 {
		t.Fatalf("reported %v, want cert-manager + external-secrets", items)
	}
	cm := items["platform:cert-manager"]
	if cm["releaseName"] != "cert-manager" || cm["namespace"] != "cert-manager" {
		t.Errorf("cert-manager item = %v", cm)
	}
	if cm["chart"] != "cert-manager" || cm["repoUrl"] != "https://charts.jetstack.io" {
		t.Errorf("chart/repoUrl = %v", cm)
	}
	if items["platform:external-secrets"]["namespace"] != "eso" {
		t.Errorf("external-secrets item = %v", items["platform:external-secrets"])
	}
}

func TestScannerIgnoresNonDeployedRevisions(t *testing.T) {
	sink := &eventSink{}
	meta := fakeMeta(helmSecret("cert-manager", "cert-manager", "1", "uninstalling"))
	runScanner(t, meta, sink)

	// No deployed revision → no report at all (empty reports are not sent).
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		if len(sink.reports()) != 0 {
			t.Fatalf("unexpected report for non-deployed release: %v", sink.reports())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A failed send must NOT mark the snapshot as reported: the next informer
// event retries it (status.Streamer contract).
func TestScannerRetriesAfterSendFailure(t *testing.T) {
	sink := &flakySink{failFirst: true}
	meta := fakeMeta(helmSecret("cert-manager", "cert-manager", "1", "deployed"))
	s := NewScanner(meta, sink, DefaultKnownAddons, []string{"cert-manager", "eso", "kube-system"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = s.Run(ctx) }()

	// First attempt fails → nothing recorded; a Reset (or next event)
	// re-emits and succeeds.
	waitFor(t, 5*time.Second, "report retried after failure", func() bool {
		return len(sink.events()) >= 1
	})
}

type flakySink struct {
	mu        sync.Mutex
	failFirst bool
	failed    bool
	evts      []*agentv1.Event
}

func (f *flakySink) Send(_ context.Context, ev *agentv1.Event) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failFirst && !f.failed {
		f.failed = true
		return fmt.Errorf("transient send failure")
	}
	f.evts = append(f.evts, ev)
	return nil
}

func (f *flakySink) events() []*agentv1.Event {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*agentv1.Event{}, f.evts...)
}

func waitFor(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// Least-privilege (config/rbac): the agent has no cluster-wide secrets
// grant, so the scanner must watch ONLY the configured namespaces.
// Releases elsewhere are invisible — never reported.
func TestScannerWatchesOnlyConfiguredNamespaces(t *testing.T) {
	sink := &eventSink{}
	meta := fakeMeta(
		helmSecret("cert-manager", "cert-manager", "1", "deployed"),
		helmSecret("other-ns", "external-secrets", "1", "deployed"),
	)
	s := NewScanner(meta, sink, DefaultKnownAddons, []string{"cert-manager"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = s.Run(ctx) }()

	ev := waitForReport(t, sink, 1)
	items := lastReportItems(t, ev)
	if _, ok := items["platform:cert-manager"]; !ok {
		t.Errorf("watched-namespace release missing: %v", items)
	}
	if _, ok := items["platform:external-secrets"]; ok {
		t.Errorf("release in unwatched namespace leaked into report: %v", items)
	}
}

// With no namespaces configured the scanner is a no-op: no watch, no
// report, clean shutdown.
func TestScannerNoNamespacesIsNoop(t *testing.T) {
	sink := &eventSink{}
	s := NewScanner(fakeMeta(helmSecret("cert-manager", "cert-manager", "1", "deployed")), sink, DefaultKnownAddons, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	time.Sleep(200 * time.Millisecond)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if len(sink.reports()) != 0 {
		t.Errorf("no-op scanner reported: %v", sink.reports())
	}
}

func TestScannerDedupesAndResets(t *testing.T) {
	sink := &eventSink{}
	meta := fakeMeta(helmSecret("cert-manager", "cert-manager", "1", "deployed"))
	s := NewScanner(meta, sink, DefaultKnownAddons, []string{"cert-manager", "eso", "kube-system"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = s.Run(ctx) }()

	waitForReport(t, sink, 1)
	// No change → no second emission.
	time.Sleep(300 * time.Millisecond)
	if n := len(sink.reports()); n != 1 {
		t.Fatalf("emissions = %d, want 1 (deduped)", n)
	}
	// Reset (stream reconnect) forces a fresh snapshot.
	s.Reset(ctx)
	waitForReport(t, sink, 2)
}
