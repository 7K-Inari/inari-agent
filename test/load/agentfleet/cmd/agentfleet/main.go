package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/7K-Inari/inari-agent/test/load/agentfleet"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	args := os.Args[1:]
	if len(args) > 0 && args[0] != "run" && args[0] != "shape" && args[0] != "directed-run" {
		if mode := os.Getenv("AGENTFLEET_MODE"); mode != "" {
			args = append([]string{mode}, args...)
		}
	}
	if err := agentfleet.RunCLI(ctx, args); err != nil {
		fmt.Fprintln(os.Stderr, agentfleet.Redact(err.Error(), nil))
		os.Exit(1)
	}
}
