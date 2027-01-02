package scheduler

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/workerproto"
)

func TestComputeRetryBackoff(t *testing.T) {
	cases := []struct {
		attempt int
		want    time.Duration
	}{
		{0, 30 * time.Second},
		{1, 30 * time.Second},
		{2, 60 * time.Second},
		{3, 120 * time.Second},
		{4, 240 * time.Second},
		{5, 480 * time.Second},
		{6, 960 * time.Second},
		{7, 1800 * time.Second},
		{10, 1800 * time.Second},
	}
	for _, tc := range cases {
		if got := ComputeRetryBackoff(tc.attempt); got != tc.want {
			t.Errorf("ComputeRetryBackoff(%d) = %s, want %s", tc.attempt, got, tc.want)
		}
	}
}

func seedScheduledCollection(t *testing.T, st store.Store, id, cronExpr string, maxConcurrency int) *store.Collection {
	t.Helper()
	ctx := context.Background()
	now := time.Now().UnixMilli()
	src := &store.DataSource{
		ID:             "src-" + id,
		Name:           "src-" + id,
		Kind:           "reader",
		Plugin:         "mysqlreader",
		Enabled:        true,
		MaxConcurrency: maxConcurrency,
		Config:         json.RawMessage(`{"username":"u","password":"p","connection":[{"jdbcUrl":["jdbc:mysql://127.0.0.1:3306/db"]}]}`),
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	if err := st.CreateDataSource(ctx, src); err != nil {
		t.Fatalf("CreateDataSource: %v", err)
	}
	col := &store.Collection{
		ID:               id,
		Name:             "tbl-" + id,
		SourceID:         src.ID,
		SourceSchema:     "db",
		SourceTable:      "orders",
		TargetTable:      "orders",
		WriteMode:        "overwrite",
		SchemaMode:       store.SchemaModeManaged,
		ScheduleCron:     cronExpr,
		CollectionStatus: store.CollectionStatusNotCollected,
		RetryCount:       store.DefaultMaxRetries,
		MaxRetries:       store.DefaultMaxRetries,
		CreatedAt:        now,
		UpdatedAt:        now,
	}
	if err := st.CreateCollection(ctx, col); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	return col
}

func TestScheduledQueuePersistsOnCapacityContentionAndDispatchesLater(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "queue.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	sched := New(st, "", log.New(io.Discard, "", 0))
	defer sched.Close()

	// Fire cron with NO connected workers -> must enqueue a durable pending execution.
	loc, _ := time.LoadLocation("Asia/Shanghai")
	fireAt := time.Date(2026, 12, 30, 3, 0, 0, 0, loc)
	col := seedScheduledCollection(t, st, "col-q1", "03:00", 0)

	if got := sched.EvaluateScheduledCollections(ctx, fireAt); got != 1 {
		t.Fatalf("EvaluateScheduledCollections got %d triggered/queued, want 1", got)
	}
	pending, err := st.ListPendingExecutions(ctx, time.Now().UnixMilli(), 10)
	if err != nil || len(pending) != 1 {
		t.Fatalf("expected 1 pending execution, got %d err=%v", len(pending), err)
	}
	if pending[0].TriggerType != store.TriggerSchedule || pending[0].RetryAttempt != 0 {
		t.Fatalf("unexpected pending execution: %#v", pending[0])
	}
	if !strings.Contains(pending[0].ErrorMessage, "waiting for dispatch:") {
		t.Fatalf("expected wait reason in errorMessage, got %q", pending[0].ErrorMessage)
	}

	// Duplicate enqueue for the same (collection, bizDate) must be a no-op.
	if _, created, err := sched.enqueueScheduledPending(ctx, col, pending[0].BizDate, time.Now().UnixMilli(), 0, "dup"); err != nil || created {
		t.Fatalf("expected duplicate pending enqueue to be skipped, created=%v err=%v", created, err)
	}

	// Connect worker: registration hook must automatically unblock and promote
	// the pending execution in-place without waiting for the next cron tick.
	dispatched, cleanup := connectMockWorker(t, sched, "w-q1", 2)
	defer cleanup()

	var gotDispatch workerproto.DispatchExecPayload
	select {
	case gotDispatch = <-dispatched:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for promoted pending dispatch")
	}
	if gotDispatch.ExecutionID != pending[0].ID {
		t.Fatalf("expected same execution ID %s to be promoted, got %s", pending[0].ID, gotDispatch.ExecutionID)
	}

	promoted, err := st.GetExecution(ctx, pending[0].ID)
	if err != nil {
		t.Fatalf("GetExecution: %v", err)
	}
	if promoted.Status != workerproto.StatusDispatched || promoted.NextAttemptAt != 0 || promoted.ErrorMessage != "" {
		t.Fatalf("unexpected promoted execution state: %#v", promoted)
	}
	if !promoted.HasJobSnapshot {
		t.Fatalf("expected promoted execution to carry frozen job snapshot")
	}
}

func TestCancelPendingExecutionMarksCancelledImmediately(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "cancel-pending.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	sched := New(st, "", log.New(io.Discard, "", 0))
	defer sched.Close()

	col := seedScheduledCollection(t, st, "col-cp", "03:00", 0)
	pendingEx, created, err := sched.enqueueScheduledPending(ctx, col, "2026-12-30", time.Now().Add(time.Minute).UnixMilli(), 1, "waiting retry")
	if err != nil || !created {
		t.Fatalf("enqueueScheduledPending: created=%v err=%v", created, err)
	}

	cancelled, err := sched.CancelExecution(ctx, pendingEx.ID)
	if err != nil {
		t.Fatalf("CancelExecution: %v", err)
	}
	if cancelled.Status != workerproto.StatusCancelled || cancelled.NextAttemptAt != 0 {
		t.Fatalf("unexpected cancelled execution: %#v", cancelled)
	}
	if strings.Contains(cancelled.ErrorMessage, "offline") {
		t.Fatalf("pending cancel should not claim worker offline, got %q", cancelled.ErrorMessage)
	}
	afterCol, _ := st.GetCollection(ctx, col.ID)
	if afterCol.CollectionStatus != store.CollectionStatusNotCollected {
		t.Fatalf("expected collection status back to N after cancelling pending run, got %q", afterCol.CollectionStatus)
	}
}

func TestScheduledFailureAutoRetryWithBackoffAndExhaustion(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "autoretry.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	sched := New(st, "", log.New(io.Discard, "", 0))
	defer sched.Close()
	dispatched, cleanup := connectMockWorker(t, sched, "w-ar", 4)
	defer cleanup()

	col := seedScheduledCollection(t, st, "col-ar", "03:00", 0)

	// Initial scheduled run (attempt 0, retry_count=3).
	ex0, err := sched.TriggerCollection(ctx, col.ID, store.TriggerSchedule, "2026-12-30", "", nil)
	if err != nil {
		t.Fatalf("TriggerCollection ex0: %v", err)
	}
	<-dispatched

	// Fail attempt 0 -> retry_count 3->2, schedules retry #1 after 30s.
	before0 := time.Now().UnixMilli()
	failEv0 := workerproto.ExecEventPayload{ExecutionID: ex0.ID, Status: workerproto.StatusFailed, ExitCode: 1, Error: "transient timeout", FinishedAt: before0}
	sched.applyExecEvent(ctx, "w-ar", failEv0)
	// Duplicate terminal failure event must NOT schedule another retry.
	sched.applyExecEvent(ctx, "w-ar", failEv0)

	list, err := st.ListExecutionsByCollection(ctx, col.ID, 10)
	if err != nil {
		t.Fatalf("ListExecutionsByCollection: %v", err)
	}
	if len(list) != 2 {
		t.Fatalf("expected 2 executions (ex0 + retry #1), got %d", len(list))
	}
	// List is ordered DESC by created_at; find pending retry #1.
	var retry1 *store.Execution
	for i := range list {
		if list[i].Status == workerproto.StatusPending {
			retry1 = &list[i]
			break
		}
	}
	if retry1 == nil || retry1.RetryAttempt != 1 {
		t.Fatalf("expected pending retry #1, got %#v", list)
	}
	delay1 := time.Duration(retry1.NextAttemptAt-before0) * time.Millisecond
	if delay1 < 28*time.Second || delay1 > 35*time.Second {
		t.Fatalf("expected retry #1 delay ~30s, got %s", delay1)
	}
	// Must NOT dispatch early before NextAttemptAt.
	if n := sched.ProcessPendingExecutions(ctx); n != 0 {
		t.Fatalf("expected retry #1 to wait until backoff elapsed, dispatched=%d", n)
	}

	// Fast-forward retry #1 and let it fail -> retry_count 2->1, schedules retry #2 after 60s.
	retry1.NextAttemptAt = time.Now().Add(-time.Second).UnixMilli()
	if err := st.UpdateExecution(ctx, retry1); err != nil {
		t.Fatalf("UpdateExecution retry1: %v", err)
	}
	sched.ProcessPendingExecutions(ctx)
	select {
	case d := <-dispatched:
		if d.ExecutionID != retry1.ID {
			t.Fatalf("expected retry #1 %s to dispatch, got %s", retry1.ID, d.ExecutionID)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for retry #1 dispatch")
	}

	before1 := time.Now().UnixMilli()
	sched.applyExecEvent(ctx, "w-ar", workerproto.ExecEventPayload{ExecutionID: retry1.ID, Status: workerproto.StatusFailed, ExitCode: 1, Error: "still failing", FinishedAt: before1})
	pending, _ := st.ListPendingExecutions(ctx, time.Now().Add(2*time.Minute).UnixMilli(), 10)
	if len(pending) != 1 || pending[0].RetryAttempt != 2 {
		t.Fatalf("expected pending retry #2, got %#v", pending)
	}
	retry2 := pending[0]
	delay2 := time.Duration(retry2.NextAttemptAt-before1) * time.Millisecond
	if delay2 < 58*time.Second || delay2 > 65*time.Second {
		t.Fatalf("expected retry #2 delay ~60s, got %s", delay2)
	}

	// Fast-forward retry #2 and let it fail -> retry_count 1->0, NO more retries!
	retry2.NextAttemptAt = time.Now().Add(-time.Second).UnixMilli()
	if err := st.UpdateExecution(ctx, &retry2); err != nil {
		t.Fatalf("UpdateExecution retry2: %v", err)
	}
	sched.ProcessPendingExecutions(ctx)
	select {
	case d := <-dispatched:
		if d.ExecutionID != retry2.ID {
			t.Fatalf("expected retry #2 %s to dispatch, got %s", retry2.ID, d.ExecutionID)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for retry #2 dispatch")
	}
	sched.applyExecEvent(ctx, "w-ar", workerproto.ExecEventPayload{ExecutionID: retry2.ID, Status: workerproto.StatusFailed, ExitCode: 1, Error: "permanent error", FinishedAt: time.Now().UnixMilli()})

	afterPending, _ := st.ListPendingExecutions(ctx, time.Now().Add(time.Hour).UnixMilli(), 10)
	if len(afterPending) != 0 {
		t.Fatalf("expected no pending retries after budget exhausted, got %#v", afterPending)
	}
	afterCol, _ := st.GetCollection(ctx, col.ID)
	if afterCol.RetryCount != 0 || afterCol.CollectionStatus != store.CollectionStatusFailed {
		t.Fatalf("expected retryCount=0 status=E, got retry=%d status=%q", afterCol.RetryCount, afterCol.CollectionStatus)
	}
}

func TestManualAndCancelledRunsDoNotAutoRetry(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "no-retry.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	sched := New(st, "", log.New(io.Discard, "", 0))
	defer sched.Close()
	dispatched, cleanup := connectMockWorker(t, sched, "w-nr", 4)
	defer cleanup()

	col := seedScheduledCollection(t, st, "col-nr", "03:00", 0)

	// Manual failure must NOT enqueue retry or decrement retry_count.
	manualEx, err := sched.TriggerCollection(ctx, col.ID, store.TriggerManual, "2026-12-30", "", nil)
	if err != nil {
		t.Fatalf("TriggerCollection manual: %v", err)
	}
	<-dispatched
	sched.applyExecEvent(ctx, "w-nr", workerproto.ExecEventPayload{ExecutionID: manualEx.ID, Status: workerproto.StatusFailed, ExitCode: 1, Error: "manual boom", FinishedAt: time.Now().UnixMilli()})

	// Cancelled scheduled run must NOT enqueue retry.
	schedEx, err := sched.TriggerCollection(ctx, col.ID, store.TriggerSchedule, "2026-12-30", "", nil)
	if err != nil {
		t.Fatalf("TriggerCollection schedule: %v", err)
	}
	<-dispatched
	sched.applyExecEvent(ctx, "w-nr", workerproto.ExecEventPayload{ExecutionID: schedEx.ID, Status: workerproto.StatusCancelled, ExitCode: -1, FinishedAt: time.Now().UnixMilli()})

	pending, _ := st.ListPendingExecutions(ctx, time.Now().Add(time.Hour).UnixMilli(), 10)
	if len(pending) != 0 {
		t.Fatalf("expected 0 pending retries for manual/cancelled runs, got %#v", pending)
	}
	afterCol, _ := st.GetCollection(ctx, col.ID)
	if afterCol.RetryCount != store.DefaultMaxRetries {
		t.Fatalf("expected retry_count unchanged (%d), got %d", store.DefaultMaxRetries, afterCol.RetryCount)
	}

	// Scheduled run failing with non-retryable exit code (20 AUTH_FAILED) must NOT enqueue retry.
	authEx, err := sched.TriggerCollection(ctx, col.ID, store.TriggerSchedule, "2026-12-30", "", nil)
	if err != nil {
		t.Fatalf("TriggerCollection schedule auth: %v", err)
	}
	<-dispatched
	sched.applyExecEvent(ctx, "w-nr", workerproto.ExecEventPayload{ExecutionID: authEx.ID, Status: workerproto.StatusFailed, ExitCode: 20, Error: "access denied", FinishedAt: time.Now().UnixMilli()})

	pendingAfterAuth, _ := st.ListPendingExecutions(ctx, time.Now().Add(time.Hour).UnixMilli(), 10)
	if len(pendingAfterAuth) != 0 {
		t.Fatalf("expected 0 pending retries for non-retryable exit code 20, got %#v", pendingAfterAuth)
	}
}

func TestEnqueueManualExecutionDedupAndFailureTransitions(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "manual-queue.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	outcomeCh := make(chan store.Execution, 2)
	sched := New(st, "", log.New(io.Discard, "", 0))
	defer sched.Close()
	sched.SetOutcomeHook(func(_ context.Context, ex *store.Execution) {
		outcomeCh <- *ex
	})

	col := seedScheduledCollection(t, st, "col-m1", "03:00", 0)
	curBizDate := sched.currentCollectionBizDate(ctx, col.ID)

	// No workers connected: manual enqueue still succeeds immediately as pending ('W').
	ex, created, err := sched.EnqueueManualExecution(ctx, col, "")
	if err != nil || !created || ex == nil {
		t.Fatalf("EnqueueManualExecution: ex=%v created=%v err=%v", ex, created, err)
	}
	if ex.Status != workerproto.StatusPending || ex.TriggerType != store.TriggerManual || ex.BizDate != curBizDate {
		t.Fatalf("unexpected enqueued execution: %#v (want bizDate=%s)", ex, curBizDate)
	}
	afterCol, _ := st.GetCollection(ctx, col.ID)
	if afterCol.CollectionStatus != store.CollectionStatusWaiting || afterCol.LastExecID != ex.ID {
		t.Fatalf("expected collection status W and lastExecId=%s, got status=%s lastExecId=%s",
			ex.ID, afterCol.CollectionStatus, afterCol.LastExecID)
	}

	// Duplicate manual enqueue for the same (collection, bizDate) is skipped.
	if dup, created, err := sched.EnqueueManualExecution(ctx, col, curBizDate); err != nil || created || dup != nil {
		t.Fatalf("expected duplicate manual enqueue skipped, got dup=%v created=%v err=%v", dup, created, err)
	}

	// Cancelled caller context must not prevent collection run-state updates.
	cancelledCtx, cancel := context.WithCancel(ctx)
	cancel()
	sched.updateCollectionRunState(cancelledCtx, col.ID, store.TriggerManual, workerproto.StatusFailed, "exec-cancel-ctx", curBizDate, time.Now().UnixMilli())
	afterCol, _ = st.GetCollection(ctx, col.ID)
	if afterCol.CollectionStatus != store.CollectionStatusFailed || afterCol.LastExecID != "exec-cancel-ctx" {
		t.Fatalf("expected collection transitioned to E despite cancelled ctx, got status=%s lastExecId=%s",
			afterCol.CollectionStatus, afterCol.LastExecID)
	}

	// Verify dispatch send failure marks both execution=failed and collection=E
	// and fires the outcome hook even when the caller context is canceled.
	col2 := seedScheduledCollection(t, st, "col-m2", "03:00", 0)
	_, cleanup := connectMockWorker(t, sched, "w-dead", 2)
	sched.mu.RLock()
	closedConn := sched.workers["w-dead"].conn
	sched.mu.RUnlock()
	cleanup()
	// Wait briefly for disconnect cleanup, then re-register the already-closed
	// conn directly (no reader goroutine) so selectWorker deterministically
	// picks it and sendEnvelope fails.
	time.Sleep(20 * time.Millisecond)
	sched.mu.Lock()
	sched.workers["w-closed"] = &workerConn{
		info: WorkerInfo{WorkerID: "w-closed", MaxSlots: 2},
		conn: closedConn,
	}
	sched.mu.Unlock()
	defer func() {
		sched.mu.Lock()
		delete(sched.workers, "w-closed")
		sched.mu.Unlock()
	}()

	_, err = sched.dispatchExecution(ctx, dispatchSpec{
		JobID:        col2.ID,
		JobName:      col2.Name,
		CollectionID: col2.ID,
		SourceID:     col2.SourceID,
		TriggerType:  store.TriggerManual,
		BizDate:      curBizDate,
		JobConfig:    json.RawMessage(`{"job":{"content":[{"reader":{"name":"mysqlreader"},"writer":{"name":"streamwriter"}}]}}`),
	})
	if err == nil || !strings.Contains(err.Error(), "dispatch execution:") {
		t.Fatalf("expected sendEnvelope dispatch failure, got err=%v", err)
	}

	afterCol2, _ := st.GetCollection(ctx, col2.ID)
	if afterCol2.CollectionStatus != store.CollectionStatusFailed || afterCol2.LastStatus != workerproto.StatusFailed {
		t.Fatalf("expected col2 transitioned to E on dispatch send failure, got status=%s lastStatus=%s",
			afterCol2.CollectionStatus, afterCol2.LastStatus)
	}
	select {
	case ev := <-outcomeCh:
		if ev.CollectionID != col2.ID || ev.Status != workerproto.StatusFailed {
			t.Fatalf("unexpected outcome hook event: %#v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected outcome hook to fire on dispatch send failure")
	}
}
