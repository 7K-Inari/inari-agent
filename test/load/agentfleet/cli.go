package agentfleet

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
)

// RunCLI executes only after explicit run/shape/directed-run selection and mounted secrets.
func RunCLI(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("agentfleet: run, shape or directed-run command required")
	}
	switch args[0] {
	case "run":
		return runFleetCLI(ctx, args[1:])
	case "shape":
		return runShapeCLI(ctx, args[1:])
	case "directed-run":
		return runDirectedCLI(ctx, args[1:])
	default:
		return fmt.Errorf("agentfleet: unsupported command %q", args[0])
	}
}

func runFleetCLI(ctx context.Context, args []string) error {
	opts, err := ParseRunOptions(args)
	if err != nil {
		return err
	}
	dataset, err := LoadDataset(opts.DatasetPath, true)
	if err != nil {
		return err
	}
	identities, err := LoadIdentities(opts.IdentitiesPath)
	if err != nil {
		return err
	}
	shard, err := SelectShard(dataset, identities, opts.ShardIndex, opts.ShardCount)
	if err != nil {
		return err
	}
	token, err := readMountedToken(opts.ControlTokenPath)
	if err != nil {
		return err
	}
	fleet, err := NewFleet(shard, RuntimeOptions{
		CapabilityInterval: time.Duration(dataset.CapabilityIntervalSeconds * float64(time.Second)),
		StatusInterval:     time.Duration(dataset.StatusIntervalSeconds * float64(time.Second)),
		ApplyLatency:       opts.ApplyLatency, SendTimeout: opts.SendTimeout,
	})
	if err != nil {
		return err
	}
	if err := fleet.Start(ctx); err != nil {
		return err
	}
	defer fleet.Stop()
	server := &http.Server{Addr: opts.ListenAddress, Handler: ControlHandler(token, fleet), ReadHeaderTimeout: 5 * time.Second}
	return serveUntilContext(ctx, server)
}

type shapeControl struct{ observation *Observation }

func (s *shapeControl) Reconnect([]string) error {
	return errors.New("agentfleet: shape canary cannot reconnect")
}
func (s *shapeControl) Summaries() []AgentSummary {
	return []AgentSummary{s.observation.Summary()}
}

func runShapeCLI(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("agentfleet-shape", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var opts ShapeOptions
	var bootstrapPath, controlPath, listenAddress, helmNamespaces string
	flags.StringVar(&opts.ControlPlane, "control-plane", "https://"+ExpectedAgentIngress, "control plane URL")
	flags.StringVar(&opts.TenantID, "tenant-id", "", "tenant ID")
	flags.StringVar(&opts.Namespace, "namespace", "", "run-scoped canary namespace")
	flags.StringVar(&bootstrapPath, "bootstrap-token-file", "", "optional mounted one-time token")
	flags.StringVar(&controlPath, "control-token-file", "", "mounted control token")
	flags.StringVar(&opts.AgentVersion, "agent-version", "agentfleet-shape-v1", "reported agent version")
	flags.StringVar(&helmNamespaces, "helm-namespaces", "inari-system", "comma-separated namespaces")
	flags.StringVar(&listenAddress, "metrics-bind-address", ":8080", "control listener")
	flags.StringVar(&listenAddress, "listen-address", ":8080", "control listener")
	flags.DurationVar(&opts.CaptureDuration, "capture-duration", 15*time.Minute, "fixed representative window")
	var chartHealthAddress string
	flags.StringVar(&chartHealthAddress, "health-probe-bind-address", ":8081", "chart health/readiness listener")
	if err := flags.Parse(args); err != nil {
		return err
	}
	restConfig, err := ctrl.GetConfig()
	if err != nil {
		return err
	}
	opts.RestConfig = restConfig
	opts.HelmNamespaces = splitNamespaces(helmNamespaces)
	if bootstrapPath != "" {
		token, err := readMountedToken(bootstrapPath)
		if err != nil {
			return err
		}
		opts.BootstrapToken = token
	}
	controlToken, err := readMountedToken(controlPath)
	if err != nil {
		return err
	}
	if err := ValidateShapeOptions(opts); err != nil {
		return err
	}

	observation := NewObservation("real-registration-canary")
	controller := &shapeControl{observation: observation}
	var raw CapturedShape
	var summary ShapeSummary
	captured := false
	var captureMu sync.RWMutex
	provider := func() (CapturedShape, ShapeSummary, error) {
		captureMu.RLock()
		defer captureMu.RUnlock()
		if !captured {
			return CapturedShape{}, ShapeSummary{}, errors.New("agentfleet: shape capture is still running")
		}
		return raw, summary, nil
	}
	server := &http.Server{Addr: listenAddress, Handler: ControlHandlerWithShape(controlToken, controller, provider), ReadHeaderTimeout: 5 * time.Second}
	defer func() { _ = server.Close() }()
	serverErr := make(chan error, 2)
	go func() { serverErr <- server.ListenAndServe() }()
	if chartHealthAddress != "" && chartHealthAddress != listenAddress {
		probeMux := http.NewServeMux()
		probeMux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
		probeMux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
		probeServer := &http.Server{Addr: chartHealthAddress, Handler: probeMux, ReadHeaderTimeout: 5 * time.Second}
		defer func() { _ = probeServer.Close() }()
		go func() { serverErr <- probeServer.ListenAndServe() }()
	}
	captureErr := make(chan error, 1)
	go func() {
		var err error
		raw, summary, err = RunShapeCapture(ctx, opts)
		if err == nil {
			captureMu.Lock()
			captured = true
			captureMu.Unlock()
		}
		captureErr <- err
	}()
	for {
		select {
		case err := <-captureErr:
			if err != nil {
				_ = server.Shutdown(context.Background())
				return err
			}
			captureErr = nil
		case err := <-serverErr:
			if errors.Is(err, http.ErrServerClosed) {
				return nil
			}
			return err
		case <-ctx.Done():
			_ = server.Shutdown(context.Background())
			return nil
		}
	}
}

func readMountedToken(path string) (string, error) {
	if path == "" {
		if token := strings.TrimSpace(os.Getenv("AGENTFLEET_CONTROL_TOKEN")); token != "" {
			return token, nil
		}
		return "", errors.New("agentfleet: mounted token path is required")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	token := strings.TrimSpace(string(raw))
	if token == "" {
		return "", errors.New("agentfleet: mounted token is empty")
	}
	return token, nil
}

func splitNamespaces(value string) []string {
	var out []string
	for _, part := range strings.Split(value, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func serveUntilContext(ctx context.Context, server *http.Server) error {
	errCh := make(chan error, 1)
	go func() { errCh <- server.ListenAndServe() }()
	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		_ = server.Shutdown(context.Background())
		return nil
	}
}
