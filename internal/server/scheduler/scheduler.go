// Package scheduler manages the live Worker pool, label-based job dispatch,
// remote metadata introspection proxying, server-restart execution
// reconciliation, and real-time SSE log/status fan-out.
package scheduler

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/worker"
	"github.com/wgzhao/addax/internal/workerproto"
)

// WorkerInfo is the read-only snapshot of a connected worker exposed via API.
type WorkerInfo struct {
	WorkerID      string            `json:"workerId"`
	Hostname      string            `json:"hostname"`
	Version       string            `json:"version"`
	OS            string            `json:"os"`
	Arch          string            `json:"arch"`
	Labels        map[string]string `json:"labels"`
	MaxSlots      int               `json:"maxSlots"`
	ActiveSlots   int               `json:"activeSlots"`
	ConnectedAt   int64             `json:"connectedAt"`
	LastHeartbeat int64             `json:"lastHeartbeat"`
	MemAllocMB    float64           `json:"memAllocMB"`
}

// StreamEvent is pushed to SSE subscribers watching an execution.
type StreamEvent struct {
	Type      string           `json:"type"` // "log" | "status"
	Log       *store.LogEntry  `json:"log,omitempty"`
	Execution *store.Execution `json:"execution,omitempty"`
}

type workerConn struct {
	info WorkerInfo
	conn *workerproto.Conn
}

// Scheduler coordinates connected workers, executions, and live event streams.
type Scheduler struct {
	store       store.Store
	workerToken string
	logger      *log.Logger

	mu         sync.RWMutex
	workers    map[string]*workerConn
	execWorker map[string]string // executionId -> workerId

	inspectMu      sync.Mutex
	pendingInspect map[string]chan workerproto.InspectResultPayload

	subMu sync.Mutex
	subs  map[string]map[chan StreamEvent]struct{}
}

// New creates a Scheduler backed by st. If workerToken is non-empty, connecting
// workers must send "Authorization: Bearer <workerToken>".
func New(st store.Store, workerToken string, logger *log.Logger) *Scheduler {
	if logger == nil {
		logger = log.New(os.Stderr, "[addax-server] ", log.LstdFlags)
	}
	return &Scheduler{
		store:          st,
		workerToken:    strings.TrimSpace(workerToken),
		logger:         logger,
		workers:        make(map[string]*workerConn),
		execWorker:     make(map[string]string),
		pendingInspect: make(map[string]chan workerproto.InspectResultPayload),
		subs:           make(map[string]map[chan StreamEvent]struct{}),
	}
}

// Close terminates all active worker connections during server shutdown.
// Remote worker child processes continue running unaffected and reconcile when
// the server starts back up.
func (s *Scheduler) Close() {
	s.mu.Lock()
	conns := make([]*workerproto.Conn, 0, len(s.workers))
	for _, wc := range s.workers {
		conns = append(conns, wc.conn)
	}
	s.workers = make(map[string]*workerConn)
	s.mu.Unlock()

	for _, c := range conns {
		_ = c.Close()
	}
}

// ListWorkers returns all currently connected workers sorted by workerId.
func (s *Scheduler) ListWorkers() []WorkerInfo {
	s.mu.RLock()
	out := make([]WorkerInfo, 0, len(s.workers))
	for _, wc := range s.workers {
		cp := wc.info
		cp.Labels = cloneLabels(wc.info.Labels)
		out = append(out, cp)
	}
	s.mu.RUnlock()

	sort.Slice(out, func(i, j int) bool { return out[i].WorkerID < out[j].WorkerID })
	return out
}

// HandleWorkerWS accepts a persistent WebSocket connection from an addax worker.
func (s *Scheduler) HandleWorkerWS(w http.ResponseWriter, r *http.Request) {
	if s.workerToken != "" {
		auth := strings.TrimSpace(r.Header.Get("Authorization"))
		if auth != "Bearer "+s.workerToken {
			http.Error(w, "unauthorized worker token", http.StatusUnauthorized)
			return
		}
	}

	conn, err := workerproto.Upgrade(w, r)
	if err != nil {
		return
	}
	defer conn.Close()

	// Expect initial register frame.
	_ = conn.SetReadDeadline(time.Now().Add(15 * time.Second))
	var regEnv workerproto.Envelope
	if err := conn.ReadJSON(&regEnv); err != nil {
		return
	}
	_ = conn.SetReadDeadline(time.Time{})

	if regEnv.Type != workerproto.TypeRegister {
		_ = s.sendEnvelope(conn, workerproto.TypeRegisterAck, "", workerproto.RegisterAckPayload{
			Accepted: false,
			Message:  "first frame must be register",
		})
		return
	}

	var reg workerproto.RegisterPayload
	if err := json.Unmarshal(regEnv.Payload, &reg); err != nil || strings.TrimSpace(reg.WorkerID) == "" {
		_ = s.sendEnvelope(conn, workerproto.TypeRegisterAck, "", workerproto.RegisterAckPayload{
			Accepted: false,
			Message:  "invalid register payload",
		})
		return
	}

	now := time.Now().UnixMilli()
	wc := &workerConn{
		conn: conn,
		info: WorkerInfo{
			WorkerID:      reg.WorkerID,
			Hostname:      reg.Hostname,
			Version:       reg.Version,
			OS:            reg.OS,
			Arch:          reg.Arch,
			Labels:        cloneLabels(reg.Labels),
			MaxSlots:      reg.MaxSlots,
			ActiveSlots:   len(reg.ActiveExecs),
			ConnectedAt:   now,
			LastHeartbeat: now,
		},
	}

	s.mu.Lock()
	if prev, exists := s.workers[reg.WorkerID]; exists {
		_ = prev.conn.Close()
	}
	s.workers[reg.WorkerID] = wc
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		if cur, ok := s.workers[reg.WorkerID]; ok && cur == wc {
			delete(s.workers, reg.WorkerID)
		}
		s.mu.Unlock()
		s.logger.Printf("worker disconnected: id=%s", reg.WorkerID)
	}()

	knownExecs := s.reconcileOnRegister(r.Context(), reg)

	if err := s.sendEnvelope(conn, workerproto.TypeRegisterAck, "", workerproto.RegisterAckPayload{
		Accepted:            true,
		HeartbeatIntervalMs: 10000,
		KnownExecs:          knownExecs,
	}); err != nil {
		return
	}

	s.logger.Printf("worker registered: id=%s host=%s slots=%d labels=%v active=%d pending=%d",
		reg.WorkerID, reg.Hostname, reg.MaxSlots, reg.Labels, len(reg.ActiveExecs), len(reg.PendingResults))

	for {
		var env workerproto.Envelope
		if err := conn.ReadJSON(&env); err != nil {
			return
		}
		s.handleWorkerFrame(wc, env)
	}
}

func (s *Scheduler) reconcileOnRegister(ctx context.Context, reg workerproto.RegisterPayload) map[string]int64 {
	known := make(map[string]int64)

	for _, active := range reg.ActiveExecs {
		s.mu.Lock()
		s.execWorker[active.ExecutionID] = reg.WorkerID
		s.mu.Unlock()

		ex, err := s.store.GetExecution(ctx, active.ExecutionID)
		if err != nil {
			continue
		}
		known[active.ExecutionID] = ex.LastLogSeq
		if !workerproto.IsTerminalStatus(ex.Status) {
			ex.Status = workerproto.StatusRunning
			ex.WorkerID = reg.WorkerID
			if ex.StartedAt == 0 && active.StartedAt > 0 {
				ex.StartedAt = active.StartedAt
			}
			applyMetrics(ex, active.Metrics)
			_ = s.store.UpdateExecution(ctx, ex)
			s.publish(ex.ID, StreamEvent{Type: "status", Execution: ex})
		}
	}

	for _, pending := range reg.PendingResults {
		if ex, err := s.store.GetExecution(ctx, pending.ExecutionID); err == nil {
			known[pending.ExecutionID] = ex.LastLogSeq
		}
	}
	return known
}

func (s *Scheduler) handleWorkerFrame(wc *workerConn, env workerproto.Envelope) {
	ctx := context.Background()
	switch env.Type {
	case workerproto.TypeHeartbeat:
		var hb workerproto.HeartbeatPayload
		if err := json.Unmarshal(env.Payload, &hb); err != nil {
			return
		}
		s.mu.Lock()
		wc.info.ActiveSlots = hb.ActiveSlots
		if hb.MaxSlots > 0 {
			wc.info.MaxSlots = hb.MaxSlots
		}
		wc.info.MemAllocMB = hb.MemAllocMB
		wc.info.LastHeartbeat = time.Now().UnixMilli()
		s.mu.Unlock()

	case workerproto.TypeLogChunk:
		var chunk workerproto.LogChunkPayload
		if err := json.Unmarshal(env.Payload, &chunk); err != nil {
			return
		}
		entry := store.LogEntry{
			ExecutionID: chunk.ExecutionID,
			Seq:         chunk.Seq,
			Stream:      chunk.Stream,
			Data:        chunk.Data,
			Timestamp:   chunk.Timestamp,
		}
		if err := s.store.AppendLog(ctx, entry); err != nil {
			s.logger.Printf("persist log chunk exec=%s seq=%d: %v", chunk.ExecutionID, chunk.Seq, err)
		}
		s.publish(chunk.ExecutionID, StreamEvent{Type: "log", Log: &entry})

	case workerproto.TypeExecEvent:
		var ev workerproto.ExecEventPayload
		if err := json.Unmarshal(env.Payload, &ev); err != nil {
			return
		}
		s.applyExecEvent(ctx, wc.info.WorkerID, ev)

	case workerproto.TypeInspectResult:
		var res workerproto.InspectResultPayload
		if err := json.Unmarshal(env.Payload, &res); err != nil {
			return
		}
		if res.RequestID == "" {
			res.RequestID = env.RequestID
		}
		s.inspectMu.Lock()
		ch, ok := s.pendingInspect[res.RequestID]
		if ok {
			delete(s.pendingInspect, res.RequestID)
		}
		s.inspectMu.Unlock()
		if ok {
			select {
			case ch <- res:
			default:
			}
		}
	}
}

func (s *Scheduler) applyExecEvent(ctx context.Context, workerID string, ev workerproto.ExecEventPayload) {
	ex, err := s.store.GetExecution(ctx, ev.ExecutionID)
	if err != nil {
		return
	}

	if ev.Status != "" {
		ex.Status = ev.Status
	}
	if workerID != "" {
		ex.WorkerID = workerID
	}
	if ev.StartedAt > 0 && ex.StartedAt == 0 {
		ex.StartedAt = ev.StartedAt
	}
	if ev.FinishedAt > 0 {
		ex.FinishedAt = ev.FinishedAt
	}
	if ev.Error != "" {
		ex.ErrorMessage = ev.Error
	}
	if workerproto.IsTerminalStatus(ev.Status) {
		ex.ExitCode = ev.ExitCode
	}
	applyMetrics(ex, ev.Metrics)

	if err := s.store.UpdateExecution(ctx, ex); err != nil {
		s.logger.Printf("update execution %s: %v", ex.ID, err)
	}

	if workerproto.IsTerminalStatus(ex.Status) {
		s.mu.Lock()
		delete(s.execWorker, ex.ID)
		if wc, ok := s.workers[workerID]; ok && wc.info.ActiveSlots > 0 {
			wc.info.ActiveSlots--
		}
		s.mu.Unlock()
	}

	s.publish(ex.ID, StreamEvent{Type: "status", Execution: ex})
}

// TriggerJob freezes a Job snapshot, selects a matching Worker, persists an
// Execution, and dispatches it over WebSocket.
func (s *Scheduler) TriggerJob(ctx context.Context, job *store.Job, vars map[string]string) (*store.Execution, error) {
	wc, err := s.selectWorker(job.WorkerLabels, true)
	if err != nil {
		return nil, err
	}

	now := time.Now().UnixMilli()
	ex := &store.Execution{
		ID:          "exec-" + newID(),
		JobID:       job.ID,
		JobName:     job.Name,
		Status:      workerproto.StatusDispatched,
		WorkerID:    wc.info.WorkerID,
		JobSnapshot: job.Config,
		CreatedAt:   now,
	}
	if err := s.store.CreateExecution(ctx, ex); err != nil {
		return nil, fmt.Errorf("create execution: %w", err)
	}

	s.mu.Lock()
	s.execWorker[ex.ID] = wc.info.WorkerID
	wc.info.ActiveSlots++
	s.mu.Unlock()

	dispatch := workerproto.DispatchExecPayload{
		ExecutionID: ex.ID,
		JobID:       job.ID,
		JobName:     job.Name,
		JobConfig:   job.Config,
		Vars:        vars,
		TimeoutSec:  job.TimeoutSec,
	}
	if err := s.sendEnvelope(wc.conn, workerproto.TypeDispatchExec, "", dispatch); err != nil {
		s.mu.Lock()
		delete(s.execWorker, ex.ID)
		if wc.info.ActiveSlots > 0 {
			wc.info.ActiveSlots--
		}
		s.mu.Unlock()
		ex.Status = workerproto.StatusFailed
		ex.ErrorMessage = fmt.Sprintf("dispatch to worker %s failed: %v", wc.info.WorkerID, err)
		ex.FinishedAt = time.Now().UnixMilli()
		_ = s.store.UpdateExecution(ctx, ex)
		return nil, fmt.Errorf("dispatch execution: %w", err)
	}

	s.publish(ex.ID, StreamEvent{Type: "status", Execution: ex})
	return ex, nil
}

// RerunExecution creates a fresh execution using the frozen JobSnapshot of a
// prior execution (or the current Job definition if found).
func (s *Scheduler) RerunExecution(ctx context.Context, execID string) (*store.Execution, error) {
	prev, err := s.store.GetExecution(ctx, execID)
	if err != nil {
		return nil, err
	}
	var workerLabels map[string]string
	var timeoutSec int
	if job, err := s.store.GetJob(ctx, prev.JobID); err == nil {
		workerLabels = job.WorkerLabels
		timeoutSec = job.TimeoutSec
	}
	tempJob := &store.Job{
		ID:           prev.JobID,
		Name:         prev.JobName,
		Config:       prev.JobSnapshot,
		WorkerLabels: workerLabels,
		TimeoutSec:   timeoutSec,
	}
	return s.TriggerJob(ctx, tempJob, nil)
}

// CancelExecution sends a CancelExec frame to the worker running execID.
func (s *Scheduler) CancelExecution(ctx context.Context, execID string) (*store.Execution, error) {
	ex, err := s.store.GetExecution(ctx, execID)
	if err != nil {
		return nil, err
	}
	if workerproto.IsTerminalStatus(ex.Status) {
		return ex, nil
	}

	s.mu.RLock()
	workerID := s.execWorker[execID]
	if workerID == "" {
		workerID = ex.WorkerID
	}
	wc := s.workers[workerID]
	s.mu.RUnlock()

	if wc == nil {
		ex.Status = workerproto.StatusCancelled
		ex.ErrorMessage = "cancelled while worker was offline"
		ex.FinishedAt = time.Now().UnixMilli()
		_ = s.store.UpdateExecution(ctx, ex)
		s.publish(ex.ID, StreamEvent{Type: "status", Execution: ex})
		return ex, nil
	}

	if err := s.sendEnvelope(wc.conn, workerproto.TypeCancelExec, "", workerproto.CancelExecPayload{
		ExecutionID:    execID,
		GracePeriodSec: 5,
	}); err != nil {
		return nil, fmt.Errorf("send cancel to worker %s: %w", workerID, err)
	}
	return ex, nil
}

// Inspect executes a metadata discovery action either locally in-process (when
// workerLabels is empty) or proxied through a matching connected Worker.
func (s *Scheduler) Inspect(ctx context.Context, req workerproto.InspectRequestPayload, workerLabels map[string]string) workerproto.InspectResultPayload {
	if len(workerLabels) == 0 {
		return worker.RunInspect(ctx, req)
	}

	wc, err := s.selectWorker(workerLabels, false)
	if err != nil {
		return workerproto.InspectResultPayload{
			RequestID: req.RequestID,
			OK:        false,
			Error:     err.Error(),
		}
	}

	if req.RequestID == "" {
		req.RequestID = "insp-" + newID()
	}

	ch := make(chan workerproto.InspectResultPayload, 1)
	s.inspectMu.Lock()
	s.pendingInspect[req.RequestID] = ch
	s.inspectMu.Unlock()

	defer func() {
		s.inspectMu.Lock()
		delete(s.pendingInspect, req.RequestID)
		s.inspectMu.Unlock()
	}()

	if err := s.sendEnvelope(wc.conn, workerproto.TypeInspectRequest, req.RequestID, req); err != nil {
		return workerproto.InspectResultPayload{
			RequestID: req.RequestID,
			OK:        false,
			Error:     fmt.Sprintf("send inspect request to worker %s: %v", wc.info.WorkerID, err),
		}
	}

	timeout := 35 * time.Second
	if req.TimeoutSec > 0 {
		timeout = time.Duration(req.TimeoutSec+5) * time.Second
	}
	select {
	case res := <-ch:
		return res
	case <-ctx.Done():
		return workerproto.InspectResultPayload{RequestID: req.RequestID, Error: ctx.Err().Error()}
	case <-time.After(timeout):
		return workerproto.InspectResultPayload{
			RequestID: req.RequestID,
			Error:     fmt.Sprintf("inspect request timed out waiting for worker %s", wc.info.WorkerID),
		}
	}
}

// Subscribe registers a buffered channel for live log and status events of execID.
func (s *Scheduler) Subscribe(execID string) (<-chan StreamEvent, func()) {
	ch := make(chan StreamEvent, 128)
	s.subMu.Lock()
	if s.subs[execID] == nil {
		s.subs[execID] = make(map[chan StreamEvent]struct{})
	}
	s.subs[execID][ch] = struct{}{}
	s.subMu.Unlock()

	unsub := func() {
		s.subMu.Lock()
		if m := s.subs[execID]; m != nil {
			delete(m, ch)
			if len(m) == 0 {
				delete(s.subs, execID)
			}
		}
		s.subMu.Unlock()
	}
	return ch, unsub
}

func (s *Scheduler) publish(execID string, ev StreamEvent) {
	s.subMu.Lock()
	m := s.subs[execID]
	targets := make([]chan StreamEvent, 0, len(m))
	for ch := range m {
		targets = append(targets, ch)
	}
	s.subMu.Unlock()

	for _, ch := range targets {
		select {
		case ch <- ev:
		default:
		}
	}
}

func (s *Scheduler) selectWorker(required map[string]string, requireFreeSlot bool) (*workerConn, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var candidates []*workerConn
	for _, wc := range s.workers {
		if !workerproto.MatchLabels(wc.info.Labels, required) {
			continue
		}
		if requireFreeSlot && wc.info.MaxSlots > 0 && wc.info.ActiveSlots >= wc.info.MaxSlots {
			continue
		}
		candidates = append(candidates, wc)
	}
	if len(candidates) == 0 {
		if len(s.workers) == 0 {
			return nil, errors.New("no connected workers available")
		}
		if len(required) > 0 {
			return nil, fmt.Errorf("no available worker matching labels %v", required)
		}
		return nil, errors.New("all connected workers are currently at full capacity")
	}

	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].info.ActiveSlots != candidates[j].info.ActiveSlots {
			return candidates[i].info.ActiveSlots < candidates[j].info.ActiveSlots
		}
		return candidates[i].info.WorkerID < candidates[j].info.WorkerID
	})
	return candidates[0], nil
}

func (s *Scheduler) sendEnvelope(c *workerproto.Conn, msgType, reqID string, payload any) error {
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

func applyMetrics(ex *store.Execution, m *workerproto.ExecMetrics) {
	if m == nil {
		return
	}
	if m.TotalRows > 0 {
		ex.TotalRows = m.TotalRows
	}
	if m.FailedRows > 0 {
		ex.FailedRows = m.FailedRows
	}
	if m.TotalBytes > 0 {
		ex.TotalBytes = m.TotalBytes
	}
	if m.SplitsDone > 0 {
		ex.SplitsDone = m.SplitsDone
	}
	if m.SplitsTotal > 0 {
		ex.SplitsTotal = m.SplitsTotal
	}
	if m.RowsPerSec > 0 {
		ex.RowsPerSec = m.RowsPerSec
	}
	if m.MBPerSec > 0 {
		ex.MBPerSec = m.MBPerSec
	}
}

func cloneLabels(src map[string]string) map[string]string {
	out := make(map[string]string, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

func newID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}
