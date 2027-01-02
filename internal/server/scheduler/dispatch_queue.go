package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/exitcode"
	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/workerproto"
)

const (
	// RetryBaseBackoff matches addax-admin WorkerJobRunner's initial retry delay.
	RetryBaseBackoff = 30 * time.Second
	// RetryMaxBackoff caps exponential retry backoff at 30 minutes.
	RetryMaxBackoff = 1800 * time.Second
	// maxWaitReasonLen prevents oversized error stacks from bloating pending rows.
	maxWaitReasonLen = 400
)

// ComputeRetryBackoff returns exponential backoff starting at 30s and capped at
// 1800s (attempt 1 -> 30s, 2 -> 60s, 3 -> 120s, ..., capped at 1800s).
func ComputeRetryBackoff(attempt int) time.Duration {
	if attempt <= 1 {
		return RetryBaseBackoff
	}
	d := RetryBaseBackoff
	for i := 1; i < attempt; i++ {
		if d >= RetryMaxBackoff/2 {
			return RetryMaxBackoff
		}
		d *= 2
	}
	if d > RetryMaxBackoff {
		return RetryMaxBackoff
	}
	return d
}

func truncateReason(s string) string {
	trimmed := strings.TrimSpace(s)
	if len(trimmed) <= maxWaitReasonLen {
		return trimmed
	}
	return trimmed[:maxWaitReasonLen] + "..."
}

func buildIncrementalInitialLogs(
	logger interface{ Printf(string, ...any) },
	col *store.Collection,
	renderOpts RenderOptions,
	defSnap json.RawMessage,
) []store.LogEntry {
	var snap CollectionRuntimeSnapshot
	_ = json.Unmarshal(defSnap, &snap)
	msg := strings.TrimSpace(snap.IncrementalWarning)
	if snap.IncrementalFallback {
		// LookupIncrementalRenderOptions already logs WARN for MaxValueFallback;
		// emit WARN here for render-stage fallbacks (e.g. FormatIncrementalPredicate).
		if !renderOpts.MaxValueFallback && logger != nil {
			logger.Printf("WARN: collection %s (%s): incremental filter %q fell back to %s: %s",
				col.ID, col.Name, snap.IncrementalFilter, snap.IncrementalResolved, msg)
		}
		detail := msg
		if detail == "" {
			detail = "watermark unavailable"
		}
		return []store.LogEntry{{
			Stream: "stderr",
			Data:   fmt.Sprintf("WARN: incremental filter %q fell back to %s: %s\n", snap.IncrementalFilter, snap.IncrementalResolved, detail),
		}}
	}
	if msg != "" {
		return []store.LogEntry{{
			Stream: "stdout",
			Data:   fmt.Sprintf("INFO: %s\n", msg),
		}}
	}
	return nil
}

// enqueueScheduledPending persists a pending scheduled execution so capacity
// contention or retry backoff survives addax-server restarts without dropping
// the business cycle.
func (s *Scheduler) enqueueScheduledPending(
	ctx context.Context,
	col *store.Collection,
	bizDate string,
	nextAttemptAt int64,
	retryAttempt int,
	reason string,
) (*store.Execution, bool, error) {
	if col == nil {
		return nil, false, errors.New("collection is required")
	}
	exists, err := s.store.HasPendingScheduledExecution(ctx, col.ID, bizDate)
	if err != nil {
		return nil, false, err
	}
	if exists {
		return nil, false, nil
	}

	now := time.Now().UnixMilli()
	ex := &store.Execution{
		ID:            "exec-" + newID(),
		JobID:         col.ID,
		JobName:       col.Name,
		CollectionID:  col.ID,
		TriggerType:   store.TriggerSchedule,
		BizDate:       bizDate,
		Status:        workerproto.StatusPending,
		ErrorMessage:  truncateReason(reason),
		NextAttemptAt: nextAttemptAt,
		RetryAttempt:  retryAttempt,
		CreatedAt:     now,
	}
	if err := s.store.CreateExecution(ctx, ex); err != nil {
		return nil, false, fmt.Errorf("enqueue pending execution: %w", err)
	}
	_ = s.store.UpdateCollectionRunState(ctx, col.ID, ex.Status, ex.ID, bizDate, now, false)
	s.publish(ex.ID, StreamEvent{Type: "status", Execution: ex})
	return ex, true, nil
}

// scheduleAutoRetryIfEligible checks whether a newly failed scheduled execution
// still has remaining retry_count budget and enqueues a delayed retry with
// exponential backoff (30s -> 1800s). Manual, fillback, rerun, and cancelled
// executions never trigger automatic retries.
func (s *Scheduler) scheduleAutoRetryIfEligible(ctx context.Context, failed *store.Execution) {
	if failed == nil || failed.CollectionID == "" || failed.TriggerType != store.TriggerSchedule {
		return
	}
	if exitcode.IsNonRetryable(failed.ExitCode) {
		if s.logger != nil {
			s.logger.Printf("INFO: auto-retry skipped for non-retryable exitCode=%d (%s) execution=%s collection=%s",
				failed.ExitCode, exitcode.Name(failed.ExitCode), failed.ID, failed.CollectionID)
		}
		return
	}
	col, err := s.store.GetCollection(ctx, failed.CollectionID)
	if err != nil {
		if s.logger != nil {
			s.logger.Printf("WARN: auto-retry skipped for execution=%s collection=%s: load collection: %v",
				failed.ID, failed.CollectionID, err)
		}
		return
	}
	if col.RetiredAt > 0 || col.Paused ||
		col.CollectionStatus == store.CollectionStatusCollected ||
		col.CollectionStatus == store.CollectionStatusWaitSchema ||
		col.RetryCount <= 0 {
		return
	}

	src, err := s.store.GetDataSource(ctx, col.SourceID)
	if err != nil || !src.Enabled {
		return
	}
	if strings.TrimSpace(col.TargetID) != "" {
		dst, err := s.store.GetDataSource(ctx, col.TargetID)
		if err != nil || !dst.Enabled {
			return
		}
	}

	attempt := failed.RetryAttempt + 1
	backoff := ComputeRetryBackoff(attempt)
	nextAt := time.Now().Add(backoff).UnixMilli()
	reason := fmt.Sprintf("auto-retry #%d scheduled after %s (remaining retry budget: %d)", attempt, backoff, col.RetryCount)
	if msg := strings.TrimSpace(failed.ErrorMessage); msg != "" {
		reason = fmt.Sprintf("%s; previous error: %s", reason, msg)
	}

	retried, created, err := s.enqueueScheduledPending(ctx, col, failed.BizDate, nextAt, attempt, reason)
	if err != nil {
		if s.logger != nil {
			s.logger.Printf("WARN: auto-retry enqueue failed for collection=%s (%s): %v", col.ID, col.Name, err)
		}
		return
	}
	if created && s.logger != nil {
		s.logger.Printf("INFO: auto-retry #%d queued for collection=%s (%s) bizDate=%s exec=%s delay=%s remaining=%d",
			attempt, col.ID, col.Name, failed.BizDate, retried.ID, backoff, col.RetryCount)
	}
}

// EnqueueManualExecution persists a pending manual execution row so batch runs
// return immediately while slow preparation (such as Hive MAX-value probes) and
// worker capacity queuing execute asynchronously in the background.
// Returns (nil, false, nil) when an identical pending manual run already exists.
func (s *Scheduler) EnqueueManualExecution(
	ctx context.Context,
	col *store.Collection,
	bizDate string,
) (*store.Execution, bool, error) {
	if col == nil {
		return nil, false, errors.New("collection is required")
	}
	if col.RetiredAt > 0 {
		return nil, false, fmt.Errorf("collection %s is retired; restore it before running", col.ID)
	}

	src, err := s.store.GetDataSource(ctx, col.SourceID)
	if err != nil {
		return nil, false, fmt.Errorf("load source datasource %s: %w", col.SourceID, err)
	}
	if !src.Enabled {
		return nil, false, fmt.Errorf("source datasource %s is disabled", src.Name)
	}
	if strings.TrimSpace(col.TargetID) != "" {
		dst, err := s.store.GetDataSource(ctx, col.TargetID)
		if err != nil {
			return nil, false, fmt.Errorf("load target datasource %s: %w", col.TargetID, err)
		}
		if !dst.Enabled {
			return nil, false, fmt.Errorf("target datasource %s is disabled", dst.Name)
		}
	}

	targetBizDate := strings.TrimSpace(bizDate)
	if targetBizDate == "" {
		cal := strings.TrimSpace(col.Calendar)
		if cal == "" {
			cal = src.Calendar
		}
		targetBizDate = s.calendar.ContextForTable(ctx, NormalizeCalendar(cal), time.Now()).Effective
	}

	exists, err := s.store.HasPendingExecution(ctx, col.ID, targetBizDate, store.TriggerManual)
	if err != nil {
		return nil, false, err
	}
	if exists {
		return nil, false, nil
	}

	now := time.Now().UnixMilli()
	ex := &store.Execution{
		ID:           "exec-" + newID(),
		JobID:        col.ID,
		JobName:      col.Name,
		CollectionID: col.ID,
		TriggerType:  store.TriggerManual,
		BizDate:      targetBizDate,
		Status:       workerproto.StatusPending,
		CreatedAt:    now,
	}
	if err := s.store.CreateExecution(ctx, ex); err != nil {
		return nil, false, fmt.Errorf("enqueue pending manual execution: %w", err)
	}
	s.updateCollectionRunState(ctx, col.ID, store.TriggerManual, ex.Status, ex.ID, targetBizDate, now)
	s.publish(ex.ID, StreamEvent{Type: "status", Execution: ex})
	return ex, true, nil
}

// KickPendingExecutions triggers background dispatch of pending executions
// detached from any HTTP request context.
func (s *Scheduler) KickPendingExecutions() {
	go s.ProcessPendingExecutions(context.Background())
}

// ProcessPendingExecutions dispatches due pending executions (queued due to
// worker/source capacity contention, manual batch submission, or scheduled
// auto-retry backoff).
func (s *Scheduler) ProcessPendingExecutions(ctx context.Context) int {
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()

	dispatched := 0
	for {
		nowMs := time.Now().UnixMilli()
		pending, err := s.store.ListPendingExecutions(ctx, nowMs, 50)
		if err != nil || len(pending) == 0 {
			break
		}

		progressed := 0
		for i := range pending {
			ex := pending[i]
			ok, err := s.tryDispatchPending(ctx, &ex)
			if err != nil {
				if s.logger != nil {
					s.logger.Printf("WARN: pending dispatch exec=%s collection=%s: %v", ex.ID, ex.CollectionID, err)
				}
			}
			if ok {
				dispatched++
			}
			if ex.Status != workerproto.StatusPending {
				progressed++
			}
		}
		if len(pending) < 50 || progressed == 0 {
			break
		}
	}
	return dispatched
}

func (s *Scheduler) cancelPendingExecution(ctx context.Context, ex *store.Execution, reason string) {
	ex.Status = workerproto.StatusCancelled
	ex.NextAttemptAt = 0
	ex.ErrorMessage = truncateReason(reason)
	ex.FinishedAt = time.Now().UnixMilli()
	_ = s.store.UpdateExecution(ctx, ex)
	if ex.CollectionID != "" {
		s.updateCollectionRunState(ctx, ex.CollectionID, ex.TriggerType, ex.Status, ex.ID, ex.BizDate, ex.FinishedAt)
	}
	if s.logger != nil {
		s.logger.Printf("INFO: pending execution cancelled exec=%s collection=%s bizDate=%s reason=%s",
			ex.ID, ex.CollectionID, ex.BizDate, reason)
	}
	s.publish(ex.ID, StreamEvent{Type: "status", Execution: ex})
}

func (s *Scheduler) updatePendingWaitReason(ctx context.Context, ex *store.Execution, reason string) {
	r := truncateReason(reason)
	if ex.ErrorMessage == r {
		return
	}
	ex.ErrorMessage = r
	if err := s.store.UpdateExecution(ctx, ex); err == nil {
		s.publish(ex.ID, StreamEvent{Type: "status", Execution: ex})
	}
}

func (s *Scheduler) tryDispatchPending(ctx context.Context, ex *store.Execution) (bool, error) {
	col, err := s.store.GetCollection(ctx, ex.CollectionID)
	if errors.Is(err, store.ErrNotFound) {
		s.cancelPendingExecution(ctx, ex, "collection not found")
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if col.RetiredAt > 0 {
		s.cancelPendingExecution(ctx, ex, "collection is retired")
		return false, nil
	}
	if ex.TriggerType == store.TriggerSchedule {
		if col.Paused {
			s.cancelPendingExecution(ctx, ex, "collection is paused")
			return false, nil
		}
		if col.CollectionStatus == store.CollectionStatusWaitSchema {
			s.cancelPendingExecution(ctx, ex, "collection is waiting for schema refresh (U)")
			return false, nil
		}
		if col.CollectionStatus == store.CollectionStatusCollected {
			s.cancelPendingExecution(ctx, ex, "collection already succeeded for current cycle")
			return false, nil
		}
	}

	src, err := s.store.GetDataSource(ctx, col.SourceID)
	if err != nil || !src.Enabled {
		s.cancelPendingExecution(ctx, ex, "source datasource unavailable or disabled")
		return false, nil
	}
	var dst *store.DataSource
	if strings.TrimSpace(col.TargetID) != "" {
		dst, err = s.store.GetDataSource(ctx, col.TargetID)
		if err != nil || !dst.Enabled {
			s.cancelPendingExecution(ctx, ex, "target datasource unavailable or disabled")
			return false, nil
		}
	}

	// Fast capacity check before rendering job JSON or querying incremental MAX
	// values so large pending queues stay cheap while workers/sources are busy.
	if src.MaxConcurrency > 0 && s.activeCountForSource(src.ID) >= src.MaxConcurrency {
		s.updatePendingWaitReason(ctx, ex, fmt.Sprintf("waiting for source %s max concurrency (%d)", src.Name, src.MaxConcurrency))
		return false, nil
	}
	labels := col.WorkerLabels
	if len(labels) == 0 {
		labels = src.WorkerLabels
	}
	if _, err := s.selectWorker(labels, true); err != nil {
		s.updatePendingWaitReason(ctx, ex, fmt.Sprintf("waiting for worker capacity: %v", err))
		return false, nil
	}

	cal := strings.TrimSpace(col.Calendar)
	if cal == "" {
		cal = src.Calendar
	}
	normCal := NormalizeCalendar(cal)
	now := time.Now()
	bizDate := strings.TrimSpace(ex.BizDate)
	var rdc RunDateContext
	if bizDate == "" {
		rdc = s.calendar.ContextForTable(ctx, normCal, now)
		bizDate = rdc.Effective
		ex.BizDate = bizDate
	} else {
		rdc = s.calendar.ContextForRunWithCtx(ctx, bizDate)
	}

	mappings, _ := s.store.ListColumnMappings(ctx, col.ID)
	partitions, _ := s.store.ListPartitionBindings(ctx, col.ID)
	renderOpts := s.LookupIncrementalRenderOptions(ctx, col, dst, mappings, partitions, ex.TriggerType, bizDate, nil)
	renderOpts.Templates = s.LoadJobTemplates(ctx)
	jobCfg, defSnap, err := RenderCollectionJobWithOptions(col, src, dst, mappings, partitions, ex.TriggerType, rdc, s.calendar.NowInLocation(ctx, now), nil, renderOpts)
	if err != nil {
		ex.Status = workerproto.StatusFailed
		ex.NextAttemptAt = 0
		ex.ErrorMessage = truncateReason(fmt.Sprintf("render job config failed: %v", err))
		ex.FinishedAt = time.Now().UnixMilli()
		_ = s.store.UpdateExecution(ctx, ex)
		s.updateCollectionRunState(ctx, col.ID, ex.TriggerType, ex.Status, ex.ID, bizDate, ex.FinishedAt)
		s.notifyOutcome(ex)
		s.publish(ex.ID, StreamEvent{Type: "status", Execution: ex})
		return false, err
	}

	initialLogs := buildIncrementalInitialLogs(s.logger, col, renderOpts, defSnap)
	if _, err := s.dispatchExecution(ctx, dispatchSpec{
		ExistingExec:       ex,
		JobID:              col.ID,
		JobName:            col.Name,
		CollectionID:       col.ID,
		SourceID:           src.ID,
		TriggerType:        ex.TriggerType,
		BizDate:            bizDate,
		FillbackBatchID:    ex.FillbackBatchID,
		JobConfig:          jobCfg,
		DefinitionSnapshot: defSnap,
		WorkerLabels:       labels,
		TimeoutSec:         col.EffectiveTimeoutSec(),
		InitialLogs:        initialLogs,
	}); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			// Execution was cancelled or promoted concurrently.
			ex.Status = workerproto.StatusCancelled
			return false, nil
		}
		if isRetryableDispatchError(err) {
			s.updatePendingWaitReason(ctx, ex, fmt.Sprintf("waiting for dispatch: %v", err))
			return false, nil
		}
		// Failed before PromotePendingExecution (e.g. snapshot redaction error):
		// mark terminal so the row does not stay stuck in pending forever.
		if ex.Status == workerproto.StatusPending {
			ex.Status = workerproto.StatusFailed
			ex.NextAttemptAt = 0
			ex.ErrorMessage = truncateReason(err.Error())
			ex.FinishedAt = time.Now().UnixMilli()
			_ = s.store.UpdateExecution(ctx, ex)
			s.updateCollectionRunState(ctx, col.ID, ex.TriggerType, ex.Status, ex.ID, bizDate, ex.FinishedAt)
			s.notifyOutcome(ex)
			s.publish(ex.ID, StreamEvent{Type: "status", Execution: ex})
		}
		return false, err
	}

	s.updateCollectionRunState(ctx, col.ID, ex.TriggerType, ex.Status, ex.ID, bizDate, time.Now().UnixMilli())
	return true, nil
}
