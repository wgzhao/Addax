package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/wgzhao/addax/internal/worker"
	"github.com/wgzhao/addax/internal/workerproto"
)

func runWorkerCLI(rawArgs []string, _, stderr io.Writer) int {
	fs := flag.NewFlagSet("addax worker", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		serverURL         = fs.String("server", "", "addax-server base URL or WebSocket URL (e.g. ws://host:8080)")
		token             = fs.String("token", "", "shared authentication token (fallback: ADDAX_WORKER_TOKEN)")
		workerID          = fs.String("id", "", "unique worker ID (default: <hostname>-<rand>)")
		labelsStr         = fs.String("labels", "", "comma-separated worker labels (e.g. zone=prod,has-kerberos=true)")
		maxSlots          = fs.Int("max-slots", 20, "maximum concurrent job executions")
		workDir           = fs.String("work-dir", "", "working directory for temporary job snapshots")
		heartbeatInterval = fs.Duration("heartbeat-interval", 10*time.Second, "heartbeat interval")
		labelFlags        stringSliceFlag
	)
	fs.Var(&labelFlags, "label", "single worker label key=value (repeatable)")

	fs.Usage = func() {
		fmt.Fprintf(stderr, "Usage: addax worker --server <url> [flags]\n\nFlags:\n")
		fs.PrintDefaults()
	}

	if err := fs.Parse(rawArgs); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}

	if strings.TrimSpace(*serverURL) == "" {
		*serverURL = strings.TrimSpace(os.Getenv("ADDAX_SERVER_URL"))
	}
	if strings.TrimSpace(*serverURL) == "" {
		fmt.Fprintf(stderr, "ERROR: --server is required (or set ADDAX_SERVER_URL)\n")
		fs.Usage()
		return 2
	}

	effectiveToken := strings.TrimSpace(*token)
	if effectiveToken == "" {
		effectiveToken = strings.TrimSpace(os.Getenv("ADDAX_WORKER_TOKEN"))
	}

	labels := workerproto.ParseLabels(*labelsStr)
	for _, lf := range labelFlags {
		for k, v := range workerproto.ParseLabels(lf) {
			labels[k] = v
		}
	}

	agent, err := worker.NewAgent(worker.Config{
		ServerURL:         *serverURL,
		Token:             effectiveToken,
		WorkerID:          strings.TrimSpace(*workerID),
		Labels:            labels,
		MaxSlots:          *maxSlots,
		WorkDir:           strings.TrimSpace(*workDir),
		Version:           version,
		HeartbeatInterval: *heartbeatInterval,
		Logger:            log.New(stderr, "[addax-worker] ", log.LstdFlags),
	})
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := agent.Run(ctx); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	return 0
}
