package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	// Register all built-in plugins for control-plane introspection and schema catalog.
	_ "github.com/wgzhao/addax/internal/plugins/builtin"

	"github.com/wgzhao/addax/internal/server/api"
	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/worker"
	"github.com/wgzhao/addax/internal/workerproto"
	"github.com/wgzhao/addax/web"
)

// Build metadata injected via -ldflags.
var (
	version   = "next-dev"
	commit    = "unknown"
	buildDate = "unknown"
)

func main() {
	os.Exit(runServer())
}

func runServer() int {
	var (
		showVersion       = flag.Bool("version", false, "print version information and exit")
		showVersionSh     = flag.Bool("v", false, "shorthand for --version")
		listenAddr        = flag.String("listen", ":8080", "HTTP listen address (e.g. :8080 or 127.0.0.1:8080)")
		dataDir           = flag.String("data-dir", "./data", "directory for SQLite database and server state")
		dsn               = flag.String("dsn", "", "database DSN: SQLite file path or postgres://... URL (overrides --data-dir)")
		workerToken       = flag.String("worker-token", "", "shared bearer token required for worker registration (fallback: ADDAX_WORKER_TOKEN)")
		localWorker       = flag.Bool("local-worker", true, "start built-in local worker inside addax-server")
		localWorkerID     = flag.String("local-worker-id", "local", "worker ID for built-in local worker")
		localWorkerSlots  = flag.Int("local-worker-slots", 4, "max concurrent executions for built-in local worker")
		localWorkerLabels = flag.String("local-worker-labels", "local=true,zone=default", "comma-separated labels for built-in local worker")
		addaxBin          = flag.String("addax-bin", "", "path to addax binary used by built-in local worker (auto-discovered if omitted)")
		webDir            = flag.String("web-dir", "", "optional external directory serving frontend static files (overrides embedded UI)")
	)
	flag.Parse()

	if *showVersion || *showVersionSh {
		fmt.Printf("Addax Server %s (commit=%s, built=%s, go=%s, %s/%s)\n",
			version, commit, buildDate, runtime.Version(), runtime.GOOS, runtime.GOARCH)
		return 0
	}

	logger := log.New(os.Stderr, "[addax-server] ", log.LstdFlags)

	dbPath := strings.TrimSpace(*dsn)
	if dbPath == "" {
		dbPath = filepath.Join(*dataDir, "addax-server.db")
	}
	st, err := store.Open(dbPath)
	if err != nil {
		logger.Printf("ERROR: open store: %v", err)
		return 1
	}
	defer st.Close()

	effectiveToken := strings.TrimSpace(*workerToken)
	if effectiveToken == "" {
		effectiveToken = strings.TrimSpace(os.Getenv("ADDAX_WORKER_TOKEN"))
	}

	sched := scheduler.New(st, effectiveToken, logger)
	defer sched.Close()

	handler := api.NewServer(st, sched, api.Options{
		Version:    version,
		WebDir:     strings.TrimSpace(*webDir),
		EmbeddedFS: web.StaticFS,
	})

	ln, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		logger.Printf("ERROR: listen %s: %v", *listenAddr, err)
		return 1
	}

	httpSrv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 15 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	sched.StartCron(ctx)

	if *localWorker {
		resolvedBin := resolveAddaxBinary(strings.TrimSpace(*addaxBin))
		if resolvedBin == "" {
			logger.Printf("WARN: addax binary not found next to addax-server or in PATH; local worker can run metadata inspection but job execution requires --addax-bin or a remote `addax worker`")
		} else {
			logger.Printf("local worker enabled: id=%s slots=%d addaxBin=%s", *localWorkerID, *localWorkerSlots, resolvedBin)
		}

		localURL := buildLocalWSURL(ln.Addr())
		agent, err := worker.NewAgent(worker.Config{
			ServerURL: localURL,
			Token:     effectiveToken,
			WorkerID:  strings.TrimSpace(*localWorkerID),
			Labels:    workerproto.ParseLabels(*localWorkerLabels),
			MaxSlots:  *localWorkerSlots,
			AddaxBin:  resolvedBin,
			WorkDir:   filepath.Join(*dataDir, "local-worker"),
			Version:   version,
			Logger:    log.New(os.Stderr, "[local-worker] ", log.LstdFlags),
		})
		if err != nil {
			logger.Printf("WARN: failed to initialize local worker: %v", err)
		} else {
			go func() {
				_ = agent.Run(ctx)
			}()
		}
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Printf("listening on %s (db=%s)", ln.Addr().String(), dbPath)
		if err := httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		logger.Printf("shutting down addax-server (remote worker jobs remain unaffected)...")
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutCtx)
		return 0
	case err := <-errCh:
		if err != nil {
			logger.Printf("ERROR: http server: %v", err)
			return 1
		}
		return 0
	}
}

func resolveAddaxBinary(explicit string) string {
	if explicit != "" {
		return explicit
	}
	binName := "addax"
	if runtime.GOOS == "windows" {
		binName = "addax.exe"
	}
	if exe, err := os.Executable(); err == nil {
		sibling := filepath.Join(filepath.Dir(exe), binName)
		if st, err := os.Stat(sibling); err == nil && !st.IsDir() {
			return sibling
		}
	}
	if found, err := exec.LookPath(binName); err == nil {
		return found
	}
	return ""
}

func buildLocalWSURL(addr net.Addr) string {
	tcpAddr, ok := addr.(*net.TCPAddr)
	if !ok {
		return "ws://" + addr.String() + "/ws/worker"
	}
	host := "127.0.0.1"
	if tcpAddr.IP != nil && !tcpAddr.IP.IsUnspecified() {
		host = tcpAddr.IP.String()
	}
	return fmt.Sprintf("ws://%s/ws/worker", net.JoinHostPort(host, fmt.Sprintf("%d", tcpAddr.Port)))
}
