package scheduler

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"net"
	"net/http"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "github.com/wgzhao/addax/internal/plugins/sqlite"
	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/worker"
	"github.com/wgzhao/addax/internal/workerproto"
)

func startWSServer(t *testing.T, addr string, sched *Scheduler) (*http.Server, string) {
	t.Helper()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("listen %s: %v", addr, err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/ws/worker", sched.HandleWorkerWS)
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	return srv, ln.Addr().String()
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestSchedulerDispatchLogsCancelAndRemoteInspect(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "sched.db")
	st, err := store.OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	sched := New(st, "tok-123", log.New(io.Discard, "", 0))
	srv, addr := startWSServer(t, "127.0.0.1:0", sched)
	defer srv.Close()
	defer sched.Close()

	agent, err := worker.NewAgent(worker.Config{
		ServerURL:    "ws://" + addr,
		Token:        "tok-123",
		WorkerID:     "worker-a",
		Labels:       map[string]string{"zone": "finance"},
		MaxSlots:     2,
		WorkDir:      t.TempDir(),
		ReconnectMin: 50 * time.Millisecond,
		ReconnectMax: 200 * time.Millisecond,
		Logger:       log.New(io.Discard, "", 0),
		CommandFactory: func(ctx context.Context, _, _ string, req workerproto.DispatchExecPayload) *exec.Cmd {
			if strings.Contains(string(req.JobConfig), `"sleep"`) {
				return exec.Command("sh", "-c", "echo started; sleep 10")
			}
			return exec.Command("sh", "-c",
				`echo "2026-12-30 12:00:00.000 INFO  progress   - splits=2/2 (100.0%) | rows=500 (failed=0) | 1.50 MB | 250 rec/s | 0.75 MB/s" >&2; echo done`)
		},
	})
	if err != nil {
		t.Fatalf("NewAgent: %v", err)
	}

	agentCtx, agentCancel := context.WithCancel(context.Background())
	defer agentCancel()
	go func() { _ = agent.Run(agentCtx) }()

	waitForCondition(t, 5*time.Second, "worker registration", func() bool {
		return len(sched.ListWorkers()) == 1
	})

	ctx := context.Background()

	// 1. Remote inspect proxy routed by label.
	inspRes := sched.Inspect(ctx, workerproto.InspectRequestPayload{
		Action: "plugin-schema",
		Plugin: "sqlitereader",
	}, map[string]string{"zone": "finance"})
	if !inspRes.OK || !strings.Contains(string(inspRes.Data), "sqlitereader") {
		t.Fatalf("remote inspect failed: %#v", inspRes)
	}

	// 2. Dispatch job and verify metrics + logs.
	job := &store.Job{
		ID:           "job-fast",
		Name:         "fast-job",
		Config:       json.RawMessage(`{"job":"fast"}`),
		WorkerLabels: map[string]string{"zone": "finance"},
		CreatedAt:    time.Now().UnixMilli(),
		UpdatedAt:    time.Now().UnixMilli(),
	}
	if err := st.CreateJob(ctx, job); err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	execRec, err := sched.TriggerJob(ctx, job, nil)
	if err != nil {
		t.Fatalf("TriggerJob: %v", err)
	}

	waitForCondition(t, 5*time.Second, "fast job completion", func() bool {
		cur, err := st.GetExecution(ctx, execRec.ID)
		return err == nil && cur.Status == workerproto.StatusSucceeded
	})
	cur, _ := st.GetExecution(ctx, execRec.ID)
	if cur.TotalRows != 500 || cur.SplitsDone != 2 {
		t.Fatalf("expected parsed metrics rows=500 splits=2, got %#v", cur)
	}
	logs, err := st.ListLogs(ctx, execRec.ID, 0, 100)
	if err != nil || len(logs) == 0 {
		t.Fatalf("expected persisted logs, got %d err=%v", len(logs), err)
	}

	// 3. Cancel running job.
	slowJob := &store.Job{
		ID:           "job-slow",
		Name:         "slow-job",
		Config:       json.RawMessage(`{"job":"sleep"}`),
		WorkerLabels: map[string]string{"zone": "finance"},
		CreatedAt:    time.Now().UnixMilli(),
		UpdatedAt:    time.Now().UnixMilli(),
	}
	if err := st.CreateJob(ctx, slowJob); err != nil {
		t.Fatalf("CreateJob slow: %v", err)
	}
	slowExec, err := sched.TriggerJob(ctx, slowJob, nil)
	if err != nil {
		t.Fatalf("TriggerJob slow: %v", err)
	}
	waitForCondition(t, 5*time.Second, "slow job running", func() bool {
		c, err := st.GetExecution(ctx, slowExec.ID)
		return err == nil && c.Status == workerproto.StatusRunning
	})
	if _, err := sched.CancelExecution(ctx, slowExec.ID); err != nil {
		t.Fatalf("CancelExecution: %v", err)
	}
	waitForCondition(t, 5*time.Second, "slow job cancelled", func() bool {
		c, err := st.GetExecution(ctx, slowExec.ID)
		return err == nil && c.Status == workerproto.StatusCancelled
	})
}

func TestServerRestartReconciliation(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "reconcile.db")
	st1, err := store.OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("OpenSQLite 1: %v", err)
	}

	sched1 := New(st1, "", log.New(io.Discard, "", 0))
	srv1, addr := startWSServer(t, "127.0.0.1:0", sched1)

	agent, err := worker.NewAgent(worker.Config{
		ServerURL:    "ws://" + addr,
		WorkerID:     "worker-reconcile",
		MaxSlots:     2,
		WorkDir:      t.TempDir(),
		ReconnectMin: 50 * time.Millisecond,
		ReconnectMax: 150 * time.Millisecond,
		Logger:       log.New(io.Discard, "", 0),
		CommandFactory: func(ctx context.Context, _, _ string, _ workerproto.DispatchExecPayload) *exec.Cmd {
			// Emit first line immediately, wait during server restart, then finish cleanly.
			return exec.Command("sh", "-c", "echo before-restart; sleep 0.6; echo after-restart")
		},
	})
	if err != nil {
		t.Fatalf("NewAgent: %v", err)
	}

	agentCtx, agentCancel := context.WithCancel(context.Background())
	defer agentCancel()
	go func() { _ = agent.Run(agentCtx) }()

	waitForCondition(t, 5*time.Second, "worker connected to server 1", func() bool {
		return len(sched1.ListWorkers()) == 1
	})

	ctx := context.Background()
	job := &store.Job{
		ID:        "job-rec",
		Name:      "reconcile-job",
		Config:    json.RawMessage(`{"job":"reconcile"}`),
		CreatedAt: time.Now().UnixMilli(),
		UpdatedAt: time.Now().UnixMilli(),
	}
	if err := st1.CreateJob(ctx, job); err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	execRec, err := sched1.TriggerJob(ctx, job, nil)
	if err != nil {
		t.Fatalf("TriggerJob: %v", err)
	}

	waitForCondition(t, 5*time.Second, "job running before restart", func() bool {
		c, err := st1.GetExecution(ctx, execRec.ID)
		return err == nil && c.Status == workerproto.StatusRunning
	})

	// Simulate addax-server shutdown while remote worker child job is still running.
	sched1.Close()
	_ = srv1.Close()
	_ = st1.Close()

	// Wait long enough for the child job to finish while server is offline.
	time.Sleep(800 * time.Millisecond)

	// Bring up a fresh addax-server instance on the same address & SQLite DB.
	st2, err := store.OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("OpenSQLite 2: %v", err)
	}
	defer st2.Close()

	sched2 := New(st2, "", log.New(io.Discard, "", 0))
	srv2, _ := startWSServer(t, addr, sched2)
	defer srv2.Close()
	defer sched2.Close()

	// Worker should auto-reconnect and replay missed tail logs + succeeded status.
	waitForCondition(t, 5*time.Second, "reconciled terminal succeeded status", func() bool {
		c, err := st2.GetExecution(ctx, execRec.ID)
		return err == nil && c.Status == workerproto.StatusSucceeded
	})

	logs, err := st2.ListLogs(ctx, execRec.ID, 0, 100)
	if err != nil {
		t.Fatalf("ListLogs after restart: %v", err)
	}
	var combined strings.Builder
	for _, l := range logs {
		combined.WriteString(l.Data)
	}
	if !strings.Contains(combined.String(), "after-restart") {
		t.Fatalf("expected replayed tail log 'after-restart', got %q", combined.String())
	}
}

func TestSelectWorkerLabelErrorMessages(t *testing.T) {
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "labels.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	sched := New(st, "", log.New(io.Discard, "", 0))
	defer sched.Close()

	if _, err := sched.selectWorker(map[string]string{"zone": "a"}, true); err == nil || !strings.Contains(err.Error(), "no connected workers") {
		t.Fatalf("expected no connected workers error, got %v", err)
	}

	sched.mu.Lock()
	sched.workers["w1"] = &workerConn{
		info: WorkerInfo{
			WorkerID:    "w1",
			Labels:      map[string]string{"zone": "b", "env": "prod"},
			MaxSlots:    1,
			ActiveSlots: 1,
		},
	}
	sched.mu.Unlock()
	defer func() {
		sched.mu.Lock()
		delete(sched.workers, "w1")
		sched.mu.Unlock()
	}()

	_, err = sched.selectWorker(map[string]string{"zone": "a", "env": "prod"}, true)
	if err == nil || err.Error() != "no available worker matching labels env=prod, zone=a" {
		t.Fatalf("expected deterministic missing-label error, got %v", err)
	}

	_, err = sched.selectWorker(map[string]string{"zone": "b"}, true)
	if err == nil || err.Error() != "all workers matching labels zone=b are currently at full capacity" {
		t.Fatalf("expected matching-but-full error, got %v", err)
	}
	if !isRetryableDispatchError(err) {
		t.Fatalf("expected full-capacity error to remain retryable: %v", err)
	}
}

func TestNewIDTimeOrderedAndUnique(t *testing.T) {
	seen := make(map[string]struct{}, 1000)
	for i := 0; i < 1000; i++ {
		id := newID()
		if len(id) != 20 {
			t.Fatalf("expected 20 hex chars, got %d (%q)", len(id), id)
		}
		if _, dup := seen[id]; dup {
			t.Fatalf("duplicate id generated: %q", id)
		}
		seen[id] = struct{}{}
	}

	first := newID()
	time.Sleep(2 * time.Millisecond)
	second := newID()
	if !(first < second) {
		t.Fatalf("expected lexicographically increasing id across ms boundary: %q >= %q", first, second)
	}
}
