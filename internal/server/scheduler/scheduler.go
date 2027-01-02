// Package scheduler manages the live Worker pool, label-based job dispatch,
// remote metadata introspection proxying, server-restart execution
// reconciliation, cron/calendar scheduling, fillback batch dispatching, and
// real-time SSE log/status fan-out.
package scheduler

import (
	"context"
	"crypto/rand"
	"encoding/binary"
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
	WorkerID       string            `json:"workerId"`
	Hostname       string            `json:"hostname"`
	Version        string            `json:"version"`
	OS             string            `json:"os"`
	Arch           string            `json:"arch"`
	Labels         map[string]string `json:"labels"`
	MaxSlots       int               `json:"maxSlots"`
	EffectiveSlots int               `json:"effectiveSlots"`
	Weight         float64           `json:"weight"`
	ActiveSlots    int               `json:"activeSlots"`
	ConnectedAt    int64             `json:"connectedAt"`
	LastHeartbeat  int64             `json:"lastHeartbeat"`
	MemAllocMB     float64           `json:"memAllocMB"`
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
	execSource map[string]string // executionId -> sourceId (for per-source concurrency cap)
	cronFired  map[string]string // collectionId -> last fired minute key

	fillbackMu sync.Mutex
	pendingMu  sync.Mutex

	calendar             *CalendarService
	dayCutMu             sync.Mutex
	dayCutStateMu        sync.Mutex
	dayCutLastFailedDate string
	dayCutRetryCount     int
	dayCutNextRetryAt    time.Time

	snapshotPurgeMu        sync.Mutex
	snapshotRetentionCount int
	snapshotPurgeLastDate  string

	retentionMu          sync.Mutex
	logRetentionDays     int
	logPurgeLastDate     string
	failureRetentionDays int
	failurePurgeLastDate string

	concMu       sync.RWMutex
	concLoadedAt time.Time
	nodeWeights  map[string]float64

	hookMu          sync.RWMutex
	dayCutRefreshFn DayCutRefreshTableFunc
	dayCutOutcomeFn DayCutOutcomeHook
	dailySummaryFn  DailySummaryHook
	calendarAlertFn CalendarAlertHook

	inspectMu      sync.Mutex
	pendingInspect map[string]chan workerproto.InspectResultPayload

	subMu sync.Mutex
	subs  map[string]map[chan StreamEvent]struct{}

	outcomeMu sync.RWMutex
	onOutcome func(context.Context, *store.Execution)
}

// SetOutcomeHook registers a callback invoked asynchronously whenever an
// execution reaches a terminal state (succeeded, failed, or cancelled).
func (s *Scheduler) SetOutcomeHook(fn func(context.Context, *store.Execution)) {
	s.outcomeMu.Lock()
	s.onOutcome = fn
	s.outcomeMu.Unlock()
}

func (s *Scheduler) notifyOutcome(ex *store.Execution) {
	s.outcomeMu.RLock()
	fn := s.onOutcome
	s.outcomeMu.RUnlock()
	if fn == nil || ex == nil {
		return
	}
	cp := *ex
	go fn(context.Background(), &cp)
}

// New creates a Scheduler backed by st. If workerToken is non-empty, connecting
// workers must send "Authorization: Bearer <workerToken>".
func New(st store.Store, workerToken string, logger *log.Logger) *Scheduler {
	if logger == nil {
		logger = log.New(os.Stderr, "[addax-server] ", log.LstdFlags)
	}
	return &Scheduler{
		store:                  st,
		workerToken:            strings.TrimSpace(workerToken),
		logger:                 logger,
		workers:                make(map[string]*workerConn),
		execWorker:             make(map[string]string),
		execSource:             make(map[string]string),
		cronFired:              make(map[string]string),
		calendar:               NewCalendarService(st, logger),
		snapshotRetentionCount: DefaultSnapshotRetentionCount,
		logRetentionDays:       DefaultLogRetentionDays,
		failureRetentionDays:   DefaultFailureRetentionDays,
		pendingInspect:         make(map[string]chan workerproto.InspectResultPayload),
		subs:                   make(map[string]map[chan StreamEvent]struct{}),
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
	weights := s.loadNodeWeights(context.Background())

	s.mu.RLock()
	out := make([]WorkerInfo, 0, len(s.workers))
	for _, wc := range s.workers {
		cp := wc.info
		cp.Labels = cloneLabels(wc.info.Labels)
		cp.Weight, cp.EffectiveSlots = effectiveSlotsForWorker(cp, weights)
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

	// A newly connected worker may unblock pending executions and fillback items.
	go s.ProcessPendingExecutions(context.Background())
	go s.ProcessPendingFillbacks(context.Background())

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
	prevStatus := ex.Status
	wasTerminal := workerproto.IsTerminalStatus(ex.Status)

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

	// Mirror addax-admin's execution lifecycle logs (started/completed/failed
	// with elapsed time) so the server log alone explains what happened to an
	// execution. Only real transitions are logged, never replayed frames.
	if statusChanged := ev.Status != "" && ev.Status != prevStatus; statusChanged {
		switch {
		case ev.Status == workerproto.StatusRunning:
			s.logger.Printf("INFO: execution started exec=%s job=%s collection=%s worker=%s bizDate=%s",
				ex.ID, ex.JobName, ex.CollectionID, workerID, ex.BizDate)
		case workerproto.IsTerminalStatus(ev.Status):
			started := ex.StartedAt
			if started == 0 {
				started = ex.CreatedAt
			}
			elapsed := time.Duration(0)
			if ex.FinishedAt > started {
				elapsed = time.Duration(ex.FinishedAt-started) * time.Millisecond
			}
			if ev.Status == workerproto.StatusFailed {
				s.logger.Printf("ERROR: execution failed exec=%s job=%s collection=%s worker=%s bizDate=%s elapsed=%s rows=%d failedRows=%d err=%s",
					ex.ID, ex.JobName, ex.CollectionID, workerID, ex.BizDate,
					elapsed.Round(time.Millisecond), ex.TotalRows, ex.FailedRows, ex.ErrorMessage)
			} else {
				s.logger.Printf("INFO: execution finished exec=%s job=%s collection=%s worker=%s bizDate=%s status=%s elapsed=%s rows=%d failedRows=%d bytes=%d splits=%d/%d",
					ex.ID, ex.JobName, ex.CollectionID, workerID, ex.BizDate,
					ev.Status, elapsed.Round(time.Millisecond), ex.TotalRows, ex.FailedRows, ex.TotalBytes, ex.SplitsDone, ex.SplitsTotal)
			}
		}
	}

	// Duplicate terminal frames (e.g. worker reconnect replay) must not
	// re-decrement retry_count, double-notify alerts, or enqueue a second retry.
	if !wasTerminal {
		if ex.CollectionID != "" {
			runAt := ex.FinishedAt
			if runAt == 0 {
				runAt = ex.StartedAt
			}
			if runAt == 0 {
				runAt = ex.CreatedAt
			}
			s.updateCollectionRunState(ctx, ex.CollectionID, ex.TriggerType, ex.Status, ex.ID, ex.BizDate, runAt)
		}
		if ex.FillbackBatchID != "" {
			_ = s.store.UpdateFillbackItemByExecution(ctx, ex.ID, mapExecToFillbackStatus(ex.Status), ex.ErrorMessage, ex.StartedAt, ex.FinishedAt)
		}

		if workerproto.IsTerminalStatus(ex.Status) {
			s.mu.Lock()
			delete(s.execWorker, ex.ID)
			delete(s.execSource, ex.ID)
			if wc, ok := s.workers[workerID]; ok && wc.info.ActiveSlots > 0 {
				wc.info.ActiveSlots--
			}
			s.mu.Unlock()
			s.notifyOutcome(ex)
			if ev.Status == workerproto.StatusFailed {
				s.scheduleAutoRetryIfEligible(ctx, ex)
			}
			go s.ProcessPendingExecutions(context.Background())
			go s.ProcessPendingFillbacks(context.Background())
		}
	}

	s.publish(ex.ID, StreamEvent{Type: "status", Execution: ex})
}

func mapExecToFillbackStatus(execStatus string) string {
	switch execStatus {
	case workerproto.StatusPending, workerproto.StatusDispatched:
		return store.FillbackStatusQueued
	case workerproto.StatusRunning:
		return store.FillbackStatusRunning
	case workerproto.StatusSucceeded:
		return store.FillbackStatusSucceeded
	case workerproto.StatusCancelled:
		return store.FillbackStatusCancelled
	case workerproto.StatusFailed:
		return store.FillbackStatusFailed
	default:
		return store.FillbackStatusRunning
	}
}

// TriggerJob freezes a Job snapshot, selects a matching Worker, persists an
// Execution, and dispatches it over WebSocket.
func (s *Scheduler) TriggerJob(ctx context.Context, job *store.Job, vars map[string]string) (*store.Execution, error) {
	return s.dispatchExecution(ctx, dispatchSpec{
		JobID:        job.ID,
		JobName:      job.Name,
		TriggerType:  store.TriggerManual,
		JobConfig:    job.Config,
		WorkerLabels: job.WorkerLabels,
		TimeoutSec:   job.TimeoutSec,
		Vars:         vars,
	})
}

// TriggerCollection freezes a Collection definition and its rendered Addax job
// into an immutable Execution snapshot and dispatches it onto a matching Worker.
func (s *Scheduler) TriggerCollection(
	ctx context.Context,
	collectionID string,
	triggerType string,
	bizDate string,
	fillbackBatchID string,
	extraVars map[string]string,
) (*store.Execution, error) {
	col, err := s.store.GetCollection(ctx, collectionID)
	if err != nil {
		return nil, err
	}
	if col.RetiredAt > 0 {
		return nil, fmt.Errorf("collection %s is retired; restore it before running", col.ID)
	}

	src, err := s.store.GetDataSource(ctx, col.SourceID)
	if err != nil {
		return nil, fmt.Errorf("load source datasource %s: %w", col.SourceID, err)
	}
	var dst *store.DataSource
	if strings.TrimSpace(col.TargetID) != "" {
		dst, err = s.store.GetDataSource(ctx, col.TargetID)
		if err != nil {
			return nil, fmt.Errorf("load target datasource %s: %w", col.TargetID, err)
		}
	}

	// Enforce per-source MaxConcurrency when configured.
	if src.MaxConcurrency > 0 && s.activeCountForSource(src.ID) >= src.MaxConcurrency {
		return nil, fmt.Errorf("source %s reached max concurrency (%d)", src.Name, src.MaxConcurrency)
	}

	if strings.TrimSpace(triggerType) == "" {
		triggerType = store.TriggerManual
	}
	if triggerType == store.TriggerSchedule && col.CollectionStatus == store.CollectionStatusWaitSchema {
		return nil, fmt.Errorf("collection %s is waiting for schema refresh (U)", col.ID)
	}
	cal := strings.TrimSpace(col.Calendar)
	if cal == "" {
		cal = src.Calendar
	}
	normCal := NormalizeCalendar(cal)
	now := time.Now()
	var rdc RunDateContext
	if strings.TrimSpace(bizDate) == "" {
		rdc = s.calendar.ContextForTable(ctx, normCal, now)
		bizDate = rdc.Effective
	} else {
		rdc = s.calendar.ContextForRunWithCtx(ctx, bizDate)
	}

	mappings, _ := s.store.ListColumnMappings(ctx, col.ID)
	partitions, _ := s.store.ListPartitionBindings(ctx, col.ID)

	renderOpts := s.LookupIncrementalRenderOptions(ctx, col, dst, mappings, partitions, triggerType, bizDate, extraVars)
	renderOpts.Templates = s.LoadJobTemplates(ctx)
	jobCfg, defSnap, err := RenderCollectionJobWithOptions(col, src, dst, mappings, partitions, triggerType, rdc, s.calendar.NowInLocation(ctx, now), extraVars, renderOpts)
	if err != nil {
		return nil, err
	}

	labels := col.WorkerLabels
	if len(labels) == 0 {
		labels = src.WorkerLabels
	}

	initialLogs := buildIncrementalInitialLogs(s.logger, col, renderOpts, defSnap)

	ex, err := s.dispatchExecution(ctx, dispatchSpec{
		JobID:              col.ID,
		JobName:            col.Name,
		CollectionID:       col.ID,
		SourceID:           src.ID,
		TriggerType:        triggerType,
		BizDate:            bizDate,
		FillbackBatchID:    fillbackBatchID,
		JobConfig:          jobCfg,
		DefinitionSnapshot: defSnap,
		WorkerLabels:       labels,
		TimeoutSec:         col.EffectiveTimeoutSec(),
		Vars:               extraVars,
		InitialLogs:        initialLogs,
	})
	if err != nil {
		return nil, err
	}

	s.updateCollectionRunState(ctx, col.ID, triggerType, ex.Status, ex.ID, bizDate, ex.CreatedAt)
	return ex, nil
}

func (s *Scheduler) currentCollectionBizDate(ctx context.Context, colID string) string {
	col, err := s.store.GetCollection(ctx, colID)
	if err != nil {
		return ""
	}
	cal := strings.TrimSpace(col.Calendar)
	if cal == "" && strings.TrimSpace(col.SourceID) != "" {
		if src, err := s.store.GetDataSource(ctx, col.SourceID); err == nil {
			cal = src.Calendar
		}
	}
	return s.calendar.ContextForTable(ctx, NormalizeCalendar(cal), time.Now()).Effective
}

// updateCollectionRunState persists execution lifecycle transitions on the
// collection row while skipping non-schedule runs for a different business
// date (e.g. historical fillbacks or explicit past-date manual runs), so they
// never overwrite the current cycle's status or last_biz_date.
func (s *Scheduler) updateCollectionRunState(ctx context.Context, colID, triggerType, execStatus, execID, bizDate string, runAt int64) {
	if colID == "" {
		return
	}
	baseCtx := context.Background()
	if ctx != nil {
		baseCtx = context.WithoutCancel(ctx)
	}
	isManual := triggerType != store.TriggerSchedule
	if isManual && strings.TrimSpace(bizDate) != "" {
		if cur := s.currentCollectionBizDate(baseCtx, colID); cur != "" && strings.TrimSpace(bizDate) != cur {
			return
		}
	}
	if err := s.store.UpdateCollectionRunState(baseCtx, colID, execStatus, execID, bizDate, runAt, isManual); err != nil && s.logger != nil {
		s.logger.Printf("WARN: update collection run state failed collection=%s exec=%s status=%s: %v",
			colID, execID, execStatus, err)
	}
}

type dispatchSpec struct {
	ExistingExec       *store.Execution
	JobID              string
	JobName            string
	CollectionID       string
	SourceID           string
	TriggerType        string
	BizDate            string
	FillbackBatchID    string
	JobConfig          json.RawMessage
	DefinitionSnapshot json.RawMessage
	WorkerLabels       map[string]string
	TimeoutSec         int
	Vars               map[string]string
	InitialLogs        []store.LogEntry
}

func (s *Scheduler) dispatchExecution(ctx context.Context, spec dispatchSpec) (*store.Execution, error) {
	// Redact once and compute digest from the exact stored redacted JSON so
	// plaintext credentials never reach the executions table.
	redactedSnap, err := RedactJobJSON(spec.JobConfig)
	if err != nil {
		s.logger.Printf("ERROR: redact job snapshot failed (job=%s collection=%s): %v", spec.JobID, spec.CollectionID, err)
		return nil, fmt.Errorf("redact job snapshot: %w", err)
	}
	jobDigest := JobSnapshotDigest(redactedSnap)

	wc, err := s.selectWorker(spec.WorkerLabels, true)
	if err != nil {
		return nil, err
	}

	now := time.Now().UnixMilli()
	var ex *store.Execution
	if spec.ExistingExec != nil {
		// Atomically promote a pending row before writing logs or sending the
		// frame so concurrent cancellations never race with worker dispatch.
		ex = spec.ExistingExec
		ex.Status = workerproto.StatusDispatched
		ex.WorkerID = wc.info.WorkerID
		ex.JobDigest = jobDigest
		ex.HasJobSnapshot = HasJobSnapshot(redactedSnap)
		ex.JobSnapshot = redactedSnap
		ex.DefinitionSnapshot = spec.DefinitionSnapshot
		ex.ErrorMessage = ""
		ex.NextAttemptAt = 0
		ex.LastLogSeq = 0
		if err := s.store.PromotePendingExecution(ctx, ex); err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return nil, err
			}
			return nil, fmt.Errorf("promote pending execution: %w", err)
		}
	} else {
		ex = &store.Execution{
			ID:                 "exec-" + newID(),
			JobID:              spec.JobID,
			JobName:            spec.JobName,
			CollectionID:       spec.CollectionID,
			TriggerType:        spec.TriggerType,
			BizDate:            spec.BizDate,
			FillbackBatchID:    spec.FillbackBatchID,
			Status:             workerproto.StatusDispatched,
			WorkerID:           wc.info.WorkerID,
			JobDigest:          jobDigest,
			HasJobSnapshot:     HasJobSnapshot(redactedSnap),
			JobSnapshot:        redactedSnap,
			DefinitionSnapshot: spec.DefinitionSnapshot,
			CreatedAt:          now,
		}
		if err := s.store.CreateExecution(ctx, ex); err != nil {
			return nil, fmt.Errorf("create execution: %w", err)
		}
	}

	s.mu.Lock()
	s.execWorker[ex.ID] = wc.info.WorkerID
	if spec.SourceID != "" {
		s.execSource[ex.ID] = spec.SourceID
	}
	wc.info.ActiveSlots++
	s.mu.Unlock()

	// Persist control-plane pre-dispatch diagnostics (such as incremental 1=1
	// fallback warnings) starting at seq=1 and advance InitialLogSeq so worker
	// log chunks continue sequentially without primary-key collisions.
	var initialLogSeq int64
	for _, entry := range spec.InitialLogs {
		nextSeq := initialLogSeq + 1
		entry.ExecutionID = ex.ID
		entry.Seq = nextSeq
		if entry.Stream == "" {
			entry.Stream = "stdout"
		}
		if entry.Timestamp == 0 {
			entry.Timestamp = now
		}
		if err := s.store.AppendLog(ctx, entry); err != nil {
			s.logger.Printf("WARN: failed to persist initial execution log for %s: %v", ex.ID, err)
			continue
		}
		initialLogSeq = nextSeq
		ex.LastLogSeq = initialLogSeq
	}

	dispatch := workerproto.DispatchExecPayload{
		ExecutionID:   ex.ID,
		JobID:         spec.JobID,
		JobName:       spec.JobName,
		JobConfig:     spec.JobConfig,
		Vars:          spec.Vars,
		TimeoutSec:    spec.TimeoutSec,
		InitialLogSeq: initialLogSeq,
	}
	if err := s.sendEnvelope(wc.conn, workerproto.TypeDispatchExec, "", dispatch); err != nil {
		s.mu.Lock()
		delete(s.execWorker, ex.ID)
		delete(s.execSource, ex.ID)
		if wc.info.ActiveSlots > 0 {
			wc.info.ActiveSlots--
		}
		s.mu.Unlock()
		bgCtx := context.Background()
		if ctx != nil {
			bgCtx = context.WithoutCancel(ctx)
		}
		ex.Status = workerproto.StatusFailed
		ex.ErrorMessage = fmt.Sprintf("dispatch to worker %s failed: %v", wc.info.WorkerID, err)
		ex.FinishedAt = time.Now().UnixMilli()
		if updErr := s.store.UpdateExecution(bgCtx, ex); updErr != nil && s.logger != nil {
			s.logger.Printf("WARN: update failed dispatch execution %s: %v", ex.ID, updErr)
		}
		if spec.CollectionID != "" {
			s.updateCollectionRunState(bgCtx, spec.CollectionID, spec.TriggerType, ex.Status, ex.ID, spec.BizDate, ex.FinishedAt)
		}
		s.notifyOutcome(ex)
		s.publish(ex.ID, StreamEvent{Type: "status", Execution: ex})
		return nil, fmt.Errorf("dispatch execution: %w", err)
	}

	// Corresponds to addax-admin MasterJobDispatcher's "Assigned job N to
	// worker ..." line: one INFO per successful dispatch with slot pressure.
	s.logger.Printf("INFO: dispatched exec=%s job=%s collection=%s trigger=%s bizDate=%s worker=%s (activeSlots=%d)",
		ex.ID, spec.JobName, spec.CollectionID, spec.TriggerType, spec.BizDate, wc.info.WorkerID, wc.info.ActiveSlots)

	s.publish(ex.ID, StreamEvent{Type: "status", Execution: ex})
	return ex, nil
}

func (s *Scheduler) activeCountForSource(sourceID string) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	count := 0
	for _, sid := range s.execSource {
		if sid == sourceID {
			count++
		}
	}
	return count
}

// RerunExecution creates a fresh execution using the frozen JobSnapshot and
// DefinitionSnapshot of a prior execution, unaffected by later config edits.
func (s *Scheduler) RerunExecution(ctx context.Context, execID string) (*store.Execution, error) {
	prev, err := s.store.GetExecution(ctx, execID)
	if err != nil {
		return nil, err
	}
	if !HasJobSnapshot(prev.JobSnapshot) {
		s.logger.Printf("WARN: rerun refused: execution=%s collection=%s has no saved job snapshot (purged or empty)", prev.ID, prev.CollectionID)
		return nil, errors.New("execution job snapshot is unavailable (purged or empty); trigger a new run instead")
	}
	var workerLabels map[string]string
	var timeoutSec int
	var sourceID string
	var readerCfg, writerCfg, jobCfg json.RawMessage
	if prev.CollectionID != "" {
		if col, err := s.store.GetCollection(ctx, prev.CollectionID); err == nil {
			workerLabels = col.WorkerLabels
			timeoutSec = col.EffectiveTimeoutSec()
			sourceID = col.SourceID
			if src, err := s.store.GetDataSource(ctx, col.SourceID); err == nil {
				readerCfg = src.Config
				if len(workerLabels) == 0 {
					workerLabels = src.WorkerLabels
				}
			}
			if col.TargetID != "" {
				if dst, err := s.store.GetDataSource(ctx, col.TargetID); err == nil {
					writerCfg = dst.Config
				}
			}
		}
	} else if job, err := s.store.GetJob(ctx, prev.JobID); err == nil {
		workerLabels = job.WorkerLabels
		timeoutSec = job.TimeoutSec
		jobCfg = job.Config
	}

	runConfig, err := RestoreRedactedCredentials(prev.JobSnapshot, readerCfg, writerCfg, jobCfg)
	if err != nil {
		s.logger.Printf("ERROR: rerun restore credentials failed: execution=%s collection=%s err=%v", prev.ID, prev.CollectionID, err)
		return nil, err
	}
	s.logger.Printf("INFO: rerunning execution=%s collection=%s job=%s digest=%s", prev.ID, prev.CollectionID, prev.JobID, ShortDigest(prev.JobDigest))

	return s.dispatchExecution(ctx, dispatchSpec{
		JobID:              prev.JobID,
		JobName:            prev.JobName,
		CollectionID:       prev.CollectionID,
		SourceID:           sourceID,
		TriggerType:        store.TriggerRerun,
		BizDate:            prev.BizDate,
		JobConfig:          runConfig,
		DefinitionSnapshot: prev.DefinitionSnapshot,
		WorkerLabels:       workerLabels,
		TimeoutSec:         timeoutSec,
	})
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
	s.logger.Printf("INFO: cancel requested exec=%s status=%s collection=%s job=%s",
		execID, ex.Status, ex.CollectionID, ex.JobName)
	if ex.Status == workerproto.StatusPending {
		s.cancelPendingExecution(ctx, ex, "cancelled while waiting in dispatch queue")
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
		if ex.FillbackBatchID != "" {
			_ = s.store.UpdateFillbackItemByExecution(ctx, ex.ID, store.FillbackStatusCancelled, ex.ErrorMessage, ex.StartedAt, ex.FinishedAt)
		}
		if ex.CollectionID != "" {
			s.updateCollectionRunState(ctx, ex.CollectionID, ex.TriggerType, ex.Status, ex.ID, ex.BizDate, ex.FinishedAt)
		}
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
		s.logger.Printf("WARN: inspect worker selection failed: action=%s plugin=%s labels=%v err=%v", req.Action, req.Plugin, workerLabels, err)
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
		errMsg := fmt.Sprintf("send inspect request to worker %s: %v", wc.info.WorkerID, err)
		s.logger.Printf("ERROR: inspect action=%s plugin=%s failed: %s", req.Action, req.Plugin, errMsg)
		return workerproto.InspectResultPayload{
			RequestID: req.RequestID,
			OK:        false,
			Error:     errMsg,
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
		s.logger.Printf("WARN: inspect action=%s plugin=%s cancelled: %v", req.Action, req.Plugin, ctx.Err())
		return workerproto.InspectResultPayload{RequestID: req.RequestID, Error: ctx.Err().Error()}
	case <-time.After(timeout):
		errMsg := fmt.Sprintf("inspect request timed out waiting for worker %s", wc.info.WorkerID)
		s.logger.Printf("ERROR: inspect action=%s plugin=%s: %s", req.Action, req.Plugin, errMsg)
		return workerproto.InspectResultPayload{
			RequestID: req.RequestID,
			Error:     errMsg,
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

func formatLabels(labels map[string]string) string {
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = k + "=" + labels[k]
	}
	return strings.Join(parts, ", ")
}

func (s *Scheduler) selectWorker(required map[string]string, requireFreeSlot bool) (*workerConn, error) {
	weights := s.loadNodeWeights(context.Background())

	s.mu.RLock()
	defer s.mu.RUnlock()

	type scoredCandidate struct {
		wc  *workerConn
		eff int
	}
	var candidates []scoredCandidate
	matchedAny := false
	for _, wc := range s.workers {
		if !workerproto.MatchLabels(wc.info.Labels, required) {
			continue
		}
		matchedAny = true
		_, eff := effectiveSlotsForWorker(wc.info, weights)
		if requireFreeSlot && eff > 0 && wc.info.ActiveSlots >= eff {
			continue
		}
		candidates = append(candidates, scoredCandidate{wc: wc, eff: eff})
	}
	if len(candidates) == 0 {
		if len(s.workers) == 0 {
			return nil, errors.New("no connected workers available")
		}
		if len(required) > 0 {
			if matchedAny {
				return nil, fmt.Errorf("all workers matching labels %s are currently at full capacity", formatLabels(required))
			}
			return nil, fmt.Errorf("no available worker matching labels %s", formatLabels(required))
		}
		return nil, errors.New("all connected workers are currently at full capacity")
	}

	// Prefer the least-loaded worker relative to its effective slot capacity so
	// higher-weight workers naturally absorb proportionally more work.
	sort.Slice(candidates, func(i, j int) bool {
		ci, cj := candidates[i], candidates[j]
		ai, aj := ci.wc.info.ActiveSlots, cj.wc.info.ActiveSlots
		if ci.eff > 0 && cj.eff > 0 {
			lhs := int64(ai) * int64(cj.eff)
			rhs := int64(aj) * int64(ci.eff)
			if lhs != rhs {
				return lhs < rhs
			}
		}
		if ai != aj {
			return ai < aj
		}
		return ci.wc.info.WorkerID < cj.wc.info.WorkerID
	})
	return candidates[0].wc, nil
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
	// Prefix with a 48-bit big-endian Unix millisecond timestamp so B-tree inserts
	// stay near the right edge on both SQLite and PostgreSQL without changing TEXT PKs.
	var b [10]byte
	ms := uint64(time.Now().UnixMilli())
	b[0] = byte(ms >> 40)
	b[1] = byte(ms >> 32)
	b[2] = byte(ms >> 24)
	b[3] = byte(ms >> 16)
	b[4] = byte(ms >> 8)
	b[5] = byte(ms)
	if _, err := rand.Read(b[6:]); err != nil {
		binary.BigEndian.PutUint32(b[6:], uint32(time.Now().UnixNano()))
	}
	return hex.EncodeToString(b[:])
}
