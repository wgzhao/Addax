// Package worker implements the addax worker agent that maintains a persistent
// WebSocket control channel to addax-server, executes data jobs in isolated
// addax child processes, streams logs/metrics, proxies metadata introspection,
// and reconciles in-flight or completed executions across server restarts.
package worker

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/wgzhao/addax/internal/workerproto"
)

const (
	defaultMaxSlots          = 20
	defaultHeartbeatInterval = 10 * time.Second
	defaultGracePeriod       = 5 * time.Second
	maxBufferedLogChunks     = 2000
	maxPendingResults        = 200
)

// Config configures a worker Agent instance.
type Config struct {
	ServerURL         string
	Token             string
	WorkerID          string
	Labels            map[string]string
	MaxSlots          int
	AddaxBin          string
	WorkDir           string
	Version           string
	HeartbeatInterval time.Duration
	ReconnectMin      time.Duration
	ReconnectMax      time.Duration
	Logger            *log.Logger

	// CommandFactory optionally overrides how a child addax process is constructed
	// (primarily for tests). When nil, AddaxBin is invoked directly.
	CommandFactory func(ctx context.Context, addaxBin, jobFile string, req workerproto.DispatchExecPayload) *exec.Cmd
}

type runningExec struct {
	mu           sync.Mutex
	executionID  string
	jobID        string
	status       string
	startedAt    int64
	cmd          *exec.Cmd
	cancelFn     context.CancelFunc
	cancelMarked bool
	lastSeq      int64
	metrics      workerproto.ExecMetrics
	logs         []workerproto.LogChunkPayload
	done         chan struct{}
}

type pendingResult struct {
	event workerproto.ExecEventPayload
	logs  []workerproto.LogChunkPayload
}

// Agent runs the long-lived worker loop connecting to addax-server.
type Agent struct {
	cfg    Config
	logger *log.Logger

	connMu sync.RWMutex
	conn   *workerproto.Conn

	execMu  sync.Mutex
	active  map[string]*runningExec
	pending map[string]*pendingResult
}

// NewAgent validates defaults and creates a new worker Agent.
func NewAgent(cfg Config) (*Agent, error) {
	if strings.TrimSpace(cfg.ServerURL) == "" {
		return nil, errors.New("worker ServerURL is required")
	}
	if cfg.WorkerID == "" {
		host, _ := os.Hostname()
		if host == "" {
			host = "worker"
		}
		cfg.WorkerID = host + "-" + shortRandomID(4)
	}
	if cfg.MaxSlots <= 0 {
		cfg.MaxSlots = defaultMaxSlots
	}
	if cfg.WorkDir == "" {
		cfg.WorkDir = filepath.Join(os.TempDir(), "addax-worker")
	}
	if cfg.Version == "" {
		cfg.Version = "next-dev"
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = defaultHeartbeatInterval
	}
	if cfg.ReconnectMin <= 0 {
		cfg.ReconnectMin = 1 * time.Second
	}
	if cfg.ReconnectMax <= 0 {
		cfg.ReconnectMax = 30 * time.Second
	}
	if cfg.Labels == nil {
		cfg.Labels = map[string]string{}
	}
	logger := cfg.Logger
	if logger == nil {
		logger = log.New(os.Stderr, "[addax-worker] ", log.LstdFlags)
	}

	return &Agent{
		cfg:     cfg,
		logger:  logger,
		active:  make(map[string]*runningExec),
		pending: make(map[string]*pendingResult),
	}, nil
}

// Run maintains the connection to addax-server with exponential backoff until
// ctx is cancelled. Child jobs already started continue running across temporary
// server disconnects and are reconciled once the connection recovers.
func (a *Agent) Run(ctx context.Context) error {
	if err := os.MkdirAll(a.cfg.WorkDir, 0o755); err != nil {
		return fmt.Errorf("create work dir %q: %w", a.cfg.WorkDir, err)
	}

	wsURL := normalizeWorkerWSURL(a.cfg.ServerURL)
	backoff := a.cfg.ReconnectMin

	for {
		if ctx.Err() != nil {
			a.closeConn()
			return nil
		}

		err := a.runSession(ctx, wsURL)
		if ctx.Err() != nil {
			a.closeConn()
			return nil
		}

		a.logger.Printf("connection to %s closed (%v); reconnecting in %s", wsURL, err, backoff)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}
		backoff *= 2
		if backoff > a.cfg.ReconnectMax {
			backoff = a.cfg.ReconnectMax
		}
	}
}

func (a *Agent) runSession(ctx context.Context, wsURL string) error {
	headers := http.Header{}
	if tok := strings.TrimSpace(a.cfg.Token); tok != "" {
		headers.Set("Authorization", "Bearer "+tok)
	}

	dialCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	conn, err := workerproto.Dial(dialCtx, wsURL, headers)
	cancel()
	if err != nil {
		return err
	}

	regPayload := a.buildRegisterPayload()
	if err := a.writeEnvelope(conn, workerproto.TypeRegister, "", regPayload); err != nil {
		_ = conn.Close()
		return fmt.Errorf("send register: %w", err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(15 * time.Second))
	var ackEnv workerproto.Envelope
	if err := conn.ReadJSON(&ackEnv); err != nil {
		_ = conn.Close()
		return fmt.Errorf("read register_ack: %w", err)
	}
	_ = conn.SetReadDeadline(time.Time{})

	if ackEnv.Type != workerproto.TypeRegisterAck {
		_ = conn.Close()
		return fmt.Errorf("expected register_ack, got %q", ackEnv.Type)
	}
	var ack workerproto.RegisterAckPayload
	if err := json.Unmarshal(ackEnv.Payload, &ack); err != nil {
		_ = conn.Close()
		return fmt.Errorf("decode register_ack: %w", err)
	}
	if !ack.Accepted {
		_ = conn.Close()
		return fmt.Errorf("registration rejected: %s", ack.Message)
	}

	a.setConn(conn)
	defer a.clearConn(conn)

	a.logger.Printf("registered worker=%s maxSlots=%d labels=%v", a.cfg.WorkerID, a.cfg.MaxSlots, a.cfg.Labels)

	a.replayAfterReconnect(conn, ack.KnownExecs)

	hbInterval := a.cfg.HeartbeatInterval
	if ack.HeartbeatIntervalMs > 0 {
		hbInterval = time.Duration(ack.HeartbeatIntervalMs) * time.Millisecond
	}

	sessionCtx, sessionCancel := context.WithCancel(ctx)
	defer sessionCancel()

	go func() {
		<-sessionCtx.Done()
		_ = conn.Close()
	}()

	go a.heartbeatLoop(sessionCtx, conn, hbInterval)

	for {
		var env workerproto.Envelope
		if err := conn.ReadJSON(&env); err != nil {
			return err
		}
		a.handleServerMessage(ctx, env)
	}
}

func (a *Agent) buildRegisterPayload() workerproto.RegisterPayload {
	host, _ := os.Hostname()
	a.execMu.Lock()
	defer a.execMu.Unlock()

	activeList := make([]workerproto.ActiveExecState, 0, len(a.active))
	for _, rx := range a.active {
		rx.mu.Lock()
		mCopy := rx.metrics
		activeList = append(activeList, workerproto.ActiveExecState{
			ExecutionID: rx.executionID,
			JobID:       rx.jobID,
			Status:      rx.status,
			StartedAt:   rx.startedAt,
			LastLogSeq:  rx.lastSeq,
			Metrics:     &mCopy,
		})
		rx.mu.Unlock()
	}

	pendingList := make([]workerproto.ExecEventPayload, 0, len(a.pending))
	for _, pr := range a.pending {
		pendingList = append(pendingList, pr.event)
	}

	return workerproto.RegisterPayload{
		WorkerID:       a.cfg.WorkerID,
		Hostname:       host,
		Version:        a.cfg.Version,
		OS:             runtime.GOOS,
		Arch:           runtime.GOARCH,
		Labels:         a.cfg.Labels,
		MaxSlots:       a.cfg.MaxSlots,
		ActiveExecs:    activeList,
		PendingResults: pendingList,
	}
}

func (a *Agent) replayAfterReconnect(conn *workerproto.Conn, knownExecs map[string]int64) {
	a.execMu.Lock()
	activeSnap := make([]*runningExec, 0, len(a.active))
	for _, rx := range a.active {
		activeSnap = append(activeSnap, rx)
	}
	pendingSnap := make([]*pendingResult, 0, len(a.pending))
	for _, pr := range a.pending {
		pendingSnap = append(pendingSnap, pr)
	}
	a.execMu.Unlock()

	for _, rx := range activeSnap {
		lastKnown := knownExecs[rx.executionID]
		rx.mu.Lock()
		var toReplay []workerproto.LogChunkPayload
		for _, chunk := range rx.logs {
			if chunk.Seq > lastKnown {
				toReplay = append(toReplay, chunk)
			}
		}
		rx.mu.Unlock()
		for _, chunk := range toReplay {
			_ = a.writeEnvelope(conn, workerproto.TypeLogChunk, "", chunk)
		}
	}

	for _, pr := range pendingSnap {
		lastKnown := knownExecs[pr.event.ExecutionID]
		allSent := true
		for _, chunk := range pr.logs {
			if chunk.Seq > lastKnown {
				if err := a.writeEnvelope(conn, workerproto.TypeLogChunk, "", chunk); err != nil {
					allSent = false
					break
				}
			}
		}
		if !allSent {
			continue
		}
		if err := a.writeEnvelope(conn, workerproto.TypeExecEvent, "", pr.event); err == nil {
			a.execMu.Lock()
			delete(a.pending, pr.event.ExecutionID)
			a.execMu.Unlock()
		}
	}
}

func (a *Agent) heartbeatLoop(ctx context.Context, conn *workerproto.Conn, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			a.execMu.Lock()
			activeSlots := len(a.active)
			a.execMu.Unlock()

			var mem runtime.MemStats
			runtime.ReadMemStats(&mem)

			hb := workerproto.HeartbeatPayload{
				WorkerID:     a.cfg.WorkerID,
				ActiveSlots:  activeSlots,
				MaxSlots:     a.cfg.MaxSlots,
				NumGoroutine: runtime.NumGoroutine(),
				MemAllocMB:   float64(mem.Alloc) / (1024 * 1024),
			}
			if err := a.writeEnvelope(conn, workerproto.TypeHeartbeat, "", hb); err != nil {
				return
			}
		}
	}
}

func (a *Agent) handleServerMessage(ctx context.Context, env workerproto.Envelope) {
	switch env.Type {
	case workerproto.TypeDispatchExec:
		var req workerproto.DispatchExecPayload
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			a.logger.Printf("invalid dispatch_exec payload: %v", err)
			return
		}
		go a.executeJob(req)

	case workerproto.TypeCancelExec:
		var req workerproto.CancelExecPayload
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			a.logger.Printf("invalid cancel_exec payload: %v", err)
			return
		}
		go a.cancelExecution(req)

	case workerproto.TypeInspectRequest:
		var req workerproto.InspectRequestPayload
		if err := json.Unmarshal(env.Payload, &req); err != nil {
			a.logger.Printf("invalid inspect_request payload: %v", err)
			return
		}
		if req.RequestID == "" {
			req.RequestID = env.RequestID
		}
		go func() {
			res := RunInspect(ctx, req)
			a.sendEnvelope(workerproto.TypeInspectResult, res.RequestID, res)
		}()
	}
}

func (a *Agent) executeJob(req workerproto.DispatchExecPayload) {
	execID := strings.TrimSpace(req.ExecutionID)
	if execID == "" {
		return
	}

	a.execMu.Lock()
	if _, exists := a.active[execID]; exists {
		a.execMu.Unlock()
		return
	}
	if len(a.active) >= a.cfg.MaxSlots {
		a.execMu.Unlock()
		now := time.Now().UnixMilli()
		a.deliverTerminalEvent(execID, nil, workerproto.ExecEventPayload{
			ExecutionID: execID,
			Status:      workerproto.StatusFailed,
			ExitCode:    -1,
			Error:       fmt.Sprintf("worker %s has no free execution slots (%d/%d)", a.cfg.WorkerID, len(a.active), a.cfg.MaxSlots),
			FinishedAt:  now,
		})
		return
	}

	execCtx, cancelFn := context.WithCancel(context.Background())
	if req.TimeoutSec > 0 {
		execCtx, cancelFn = context.WithTimeout(context.Background(), time.Duration(req.TimeoutSec)*time.Second)
	}
	initialSeq := req.InitialLogSeq
	if initialSeq < 0 {
		initialSeq = 0
	}
	rx := &runningExec{
		executionID: execID,
		jobID:       req.JobID,
		status:      workerproto.StatusRunning,
		startedAt:   time.Now().UnixMilli(),
		cancelFn:    cancelFn,
		lastSeq:     initialSeq,
		done:        make(chan struct{}),
	}
	a.active[execID] = rx
	a.execMu.Unlock()

	defer func() {
		cancelFn()
		close(rx.done)
	}()

	execDir := filepath.Join(a.cfg.WorkDir, execID)
	if err := os.MkdirAll(execDir, 0o755); err != nil {
		a.finishExec(rx, workerproto.StatusFailed, -1, fmt.Errorf("create exec dir: %w", err))
		return
	}
	defer os.RemoveAll(execDir)

	jobFile := filepath.Join(execDir, "job.json")
	if err := os.WriteFile(jobFile, req.JobConfig, 0o600); err != nil {
		a.finishExec(rx, workerproto.StatusFailed, -1, fmt.Errorf("write job config: %w", err))
		return
	}

	addaxBin := a.cfg.AddaxBin
	if addaxBin == "" && a.cfg.CommandFactory == nil {
		exe, err := os.Executable()
		if err != nil {
			a.finishExec(rx, workerproto.StatusFailed, -1, fmt.Errorf("resolve addax binary: %w", err))
			return
		}
		addaxBin = exe
	}

	var cmd *exec.Cmd
	if a.cfg.CommandFactory != nil {
		cmd = a.cfg.CommandFactory(execCtx, addaxBin, jobFile, req)
	} else {
		args := []string{"--no-log-file", "--job-id", execID, "--report-interval", "2000"}
		for k, v := range req.Vars {
			args = append(args, "-D", fmt.Sprintf("%s=%s", k, v))
		}
		args = append(args, jobFile)
		cmd = exec.Command(addaxBin, args...)
	}
	configureChildProcess(cmd)

	// Merge stdout and stderr through a single pipe so interleaved engine logs
	// and plugin output preserve strict chronological order instead of racing
	// across two independently buffered stream scanners.
	pipeR, pipeW := io.Pipe()
	cmd.Stdout = pipeW
	cmd.Stderr = pipeW

	if err := cmd.Start(); err != nil {
		_ = pipeR.Close()
		_ = pipeW.Close()
		a.finishExec(rx, workerproto.StatusFailed, -1, fmt.Errorf("start addax process: %w", err))
		return
	}

	rx.mu.Lock()
	rx.cmd = cmd
	rx.mu.Unlock()

	// Mirrors addax-admin CommandExecutor's "Started process pid=N cmd=..."
	// line so each spawned collection process is traceable in the worker log.
	a.logger.Printf("INFO: exec process started exec=%s job=%s pid=%d cmd=%s jobFile=%s",
		execID, req.JobID, cmd.Process.Pid, addaxBin, jobFile)

	a.sendEnvelope(workerproto.TypeExecEvent, "", workerproto.ExecEventPayload{
		ExecutionID: execID,
		Status:      workerproto.StatusRunning,
		StartedAt:   rx.startedAt,
	})

	if req.TimeoutSec > 0 {
		go func() {
			select {
			case <-execCtx.Done():
				if errors.Is(execCtx.Err(), context.DeadlineExceeded) {
					_ = signalTerminate(cmd)
					select {
					case <-rx.done:
					case <-time.After(defaultGracePeriod):
						_ = signalKill(cmd)
					}
				}
			case <-rx.done:
			}
		}()
	}

	var streamWG sync.WaitGroup
	streamWG.Add(1)
	go func() {
		defer streamWG.Done()
		a.streamPipe(rx, "combined", pipeR)
	}()

	waitErr := cmd.Wait()
	_ = pipeW.Close()
	streamWG.Wait()
	_ = pipeR.Close()

	rx.mu.Lock()
	wasCancelled := rx.cancelMarked
	rx.mu.Unlock()

	switch {
	case wasCancelled:
		a.finishExec(rx, workerproto.StatusCancelled, exitCodeFromErr(waitErr), nil)
	case waitErr != nil:
		if errors.Is(execCtx.Err(), context.DeadlineExceeded) {
			a.finishExec(rx, workerproto.StatusFailed, exitCodeFromErr(waitErr), fmt.Errorf("execution timed out after %ds", req.TimeoutSec))
		} else {
			a.finishExec(rx, workerproto.StatusFailed, exitCodeFromErr(waitErr), waitErr)
		}
	default:
		a.finishExec(rx, workerproto.StatusSucceeded, 0, nil)
	}
}

func (a *Agent) streamPipe(rx *runningExec, stream string, r io.Reader) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)

	var (
		linesBuf     strings.Builder
		lastFlush    = time.Now()
		metricsDirty bool
	)

	flush := func() {
		if linesBuf.Len() == 0 {
			return
		}
		data := linesBuf.String()
		linesBuf.Reset()
		lastFlush = time.Now()

		rx.mu.Lock()
		rx.lastSeq++
		chunk := workerproto.LogChunkPayload{
			ExecutionID: rx.executionID,
			Seq:         rx.lastSeq,
			Stream:      stream,
			Data:        data,
			Timestamp:   time.Now().UnixMilli(),
		}
		if len(rx.logs) >= maxBufferedLogChunks {
			rx.logs = rx.logs[1:]
		}
		rx.logs = append(rx.logs, chunk)
		var metricsCopy *workerproto.ExecMetrics
		if metricsDirty {
			m := rx.metrics
			metricsCopy = &m
			metricsDirty = false
		}
		rx.mu.Unlock()

		a.sendEnvelope(workerproto.TypeLogChunk, "", chunk)
		if metricsCopy != nil {
			a.sendEnvelope(workerproto.TypeExecEvent, "", workerproto.ExecEventPayload{
				ExecutionID: rx.executionID,
				Status:      workerproto.StatusRunning,
				StartedAt:   rx.startedAt,
				Metrics:     metricsCopy,
			})
		}
	}

	for scanner.Scan() {
		line := scanner.Text()
		linesBuf.WriteString(line)
		linesBuf.WriteByte('\n')

		rx.mu.Lock()
		if parseMetricsLine(line, &rx.metrics) {
			metricsDirty = true
		}
		rx.mu.Unlock()

		if linesBuf.Len() >= 4096 || time.Since(lastFlush) >= 200*time.Millisecond || metricsDirty {
			flush()
		}
	}
	flush()
}

func (a *Agent) finishExec(rx *runningExec, status string, exitCode int, runErr error) {
	now := time.Now().UnixMilli()

	rx.mu.Lock()
	rx.status = status
	m := rx.metrics
	m.DurationMs = now - rx.startedAt
	if m.DurationMs < 0 {
		m.DurationMs = 0
	}
	logsCopy := append([]workerproto.LogChunkPayload(nil), rx.logs...)
	rx.mu.Unlock()

	ev := workerproto.ExecEventPayload{
		ExecutionID: rx.executionID,
		Status:      status,
		ExitCode:    exitCode,
		StartedAt:   rx.startedAt,
		FinishedAt:  now,
		Metrics:     &m,
	}
	if runErr != nil {
		ev.Error = runErr.Error()
	}

	// Terminal milestone in the worker log, aligned with addax-admin's
	// "Task x.y(N) completed, elapsed=Xs, result=true" style.
	if runErr != nil {
		a.logger.Printf("ERROR: exec finished exec=%s job=%s status=%s elapsed=%s exitCode=%d err=%v",
			rx.executionID, rx.jobID, status, time.Duration(m.DurationMs)*time.Millisecond, exitCode, runErr)
	} else {
		a.logger.Printf("INFO: exec finished exec=%s job=%s status=%s elapsed=%s exitCode=%d rows=%d bytes=%d",
			rx.executionID, rx.jobID, status, time.Duration(m.DurationMs)*time.Millisecond, exitCode, m.TotalRows, m.TotalBytes)
	}

	a.execMu.Lock()
	delete(a.active, rx.executionID)
	a.execMu.Unlock()

	a.deliverTerminalEvent(rx.executionID, logsCopy, ev)
}

func (a *Agent) deliverTerminalEvent(execID string, logs []workerproto.LogChunkPayload, ev workerproto.ExecEventPayload) {
	if err := a.sendEnvelopeErr(workerproto.TypeExecEvent, "", ev); err != nil {
		a.execMu.Lock()
		if len(a.pending) >= maxPendingResults {
			for k := range a.pending {
				delete(a.pending, k)
				break
			}
		}
		a.pending[execID] = &pendingResult{
			event: ev,
			logs:  logs,
		}
		a.execMu.Unlock()
	}
}

func (a *Agent) cancelExecution(req workerproto.CancelExecPayload) {
	a.execMu.Lock()
	rx, ok := a.active[req.ExecutionID]
	a.execMu.Unlock()
	if !ok {
		return
	}

	rx.mu.Lock()
	rx.cancelMarked = true
	cmd := rx.cmd
	rx.mu.Unlock()

	if cmd == nil {
		rx.cancelFn()
		return
	}

	_ = signalTerminate(cmd)
	grace := defaultGracePeriod
	if req.GracePeriodSec > 0 {
		grace = time.Duration(req.GracePeriodSec) * time.Second
	}
	select {
	case <-rx.done:
	case <-time.After(grace):
		_ = signalKill(cmd)
	}
}

func (a *Agent) setConn(c *workerproto.Conn) {
	a.connMu.Lock()
	a.conn = c
	a.connMu.Unlock()
}

func (a *Agent) clearConn(c *workerproto.Conn) {
	a.connMu.Lock()
	if a.conn == c {
		a.conn = nil
	}
	a.connMu.Unlock()
}

func (a *Agent) closeConn() {
	a.connMu.Lock()
	c := a.conn
	a.conn = nil
	a.connMu.Unlock()
	if c != nil {
		_ = c.Close()
	}
}

func (a *Agent) sendEnvelope(msgType, reqID string, payload any) {
	_ = a.sendEnvelopeErr(msgType, reqID, payload)
}

func (a *Agent) sendEnvelopeErr(msgType, reqID string, payload any) error {
	a.connMu.RLock()
	c := a.conn
	a.connMu.RUnlock()
	if c == nil {
		return errors.New("not connected to server")
	}
	return a.writeEnvelope(c, msgType, reqID, payload)
}

func (a *Agent) writeEnvelope(c *workerproto.Conn, msgType, reqID string, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return c.WriteJSON(workerproto.Envelope{
		Type:      msgType,
		RequestID: reqID,
		Timestamp: time.Now().UnixMilli(),
		Payload:   raw,
	})
}

func normalizeWorkerWSURL(raw string) string {
	s := strings.TrimSpace(raw)
	s = strings.TrimRight(s, "/")
	if !strings.Contains(s, "://") {
		s = "ws://" + s
	}
	if !strings.HasSuffix(s, "/ws/worker") {
		s += "/ws/worker"
	}
	return s
}

func exitCodeFromErr(err error) int {
	if err == nil {
		return 0
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode()
	}
	return 1
}

func shortRandomID(nBytes int) string {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano()%100000)
	}
	return hex.EncodeToString(b)
}
