package store

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
)

func TestCleanupExecutionLogsMultiBatchAndPreservesExecutions(t *testing.T) {
	ctx := context.Background()
	st, err := OpenSQLite(filepath.Join(t.TempDir(), "log-cleanup.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	prevBatch := executionLogCleanupBatchSize
	executionLogCleanupBatchSize = 2
	defer func() { executionLogCleanupBatchSize = prevBatch }()

	if err := st.CreateExecution(ctx, &Execution{
		ID:        "exec-1",
		JobID:     "job-1",
		JobName:   "j1",
		Status:    "succeeded",
		CreatedAt: 1000,
	}); err != nil {
		t.Fatalf("CreateExecution: %v", err)
	}

	// 5 chunks strictly older than cutoff (5000), 1 chunk exactly at cutoff, 1 newer.
	timestamps := []int64{1000, 2000, 3000, 4000, 4999, 5000, 6000}
	for i, ts := range timestamps {
		if err := st.AppendLog(ctx, LogEntry{
			ExecutionID: "exec-1",
			Seq:         int64(i + 1),
			Stream:      "stdout",
			Data:        fmt.Sprintf("line-%d", i+1),
			Timestamp:   ts,
		}); err != nil {
			t.Fatalf("AppendLog %d: %v", i, err)
		}
	}

	// Guard against uninitialized zero/negative cutoff.
	if _, _, err := st.CleanupExecutionLogs(ctx, 0, false); err == nil {
		t.Fatal("expected error for beforeMs <= 0")
	}

	// Dry-run must count accurately without deleting anything.
	matched, deleted, err := st.CleanupExecutionLogs(ctx, 5000, true)
	if err != nil {
		t.Fatalf("dryRun CleanupExecutionLogs: %v", err)
	}
	if matched != 5 || deleted != 0 {
		t.Fatalf("dryRun got matched=%d deleted=%d, want 5/0", matched, deleted)
	}

	// Real cleanup must iterate across multiple batches (batchSize=2) and keep >= 5000.
	matched, deleted, err = st.CleanupExecutionLogs(ctx, 5000, false)
	if err != nil {
		t.Fatalf("CleanupExecutionLogs: %v", err)
	}
	if matched != 5 || deleted != 5 {
		t.Fatalf("cleanup got matched=%d deleted=%d, want 5/5", matched, deleted)
	}

	remaining, err := st.ListLogs(ctx, "exec-1", 0, 100)
	if err != nil {
		t.Fatalf("ListLogs: %v", err)
	}
	if len(remaining) != 2 || remaining[0].Timestamp != 5000 || remaining[1].Timestamp != 6000 {
		t.Fatalf("unexpected remaining logs: %+v", remaining)
	}

	// Execution record must remain untouched.
	if _, err := st.GetExecution(ctx, "exec-1"); err != nil {
		t.Fatalf("execution row must be preserved, got: %v", err)
	}

	// Second call must be idempotent.
	matched2, deleted2, err := st.CleanupExecutionLogs(ctx, 5000, false)
	if err != nil || matched2 != 0 || deleted2 != 0 {
		t.Fatalf("expected idempotent 0/0, got %d/%d err=%v", matched2, deleted2, err)
	}
}

func TestCleanupFailureFactsFiltersAndMultiBatch(t *testing.T) {
	ctx := context.Background()
	st, err := OpenSQLite(filepath.Join(t.TempDir(), "failure-cleanup.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	prevBatch := failureCleanupBatchSize
	failureCleanupBatchSize = 2
	defer func() { failureCleanupBatchSize = prevBatch }()

	facts := []FailureFact{
		{ID: "f1", ExecutionID: "e1", CollectionID: "c1", SourceID: "s1", Stage: "EXECUTION", Category: "NETWORK", Fingerprint: "fp1", Summary: "err1", CreatedAt: 1000},
		{ID: "f2", ExecutionID: "e2", CollectionID: "c1", SourceID: "s1", Stage: "EXECUTION", Category: "NETWORK", Fingerprint: "fp1", Summary: "err2", CreatedAt: 2000},
		{ID: "f3", ExecutionID: "e3", CollectionID: "c1", SourceID: "s1", Stage: "EXECUTION", Category: "NETWORK", Fingerprint: "fp1", Summary: "err3", CreatedAt: 3000},
		{ID: "f4", ExecutionID: "e4", CollectionID: "c2", SourceID: "s1", Stage: "SOURCE_SCHEMA", Category: "SCHEMA", Fingerprint: "fp2", Summary: "err4", CreatedAt: 2000},
		{ID: "f5", ExecutionID: "e5", CollectionID: "c3", SourceID: "s2", Stage: "EXECUTION", Category: "AUTH", Fingerprint: "fp3", Summary: "err5", CreatedAt: 2000},
		{ID: "f6", ExecutionID: "e6", CollectionID: "c1", SourceID: "s1", Stage: "EXECUTION", Category: "NETWORK", Fingerprint: "fp1", Summary: "err6", CreatedAt: 5000},
	}
	for i := range facts {
		if err := st.CreateFailureFact(ctx, &facts[i]); err != nil {
			t.Fatalf("CreateFailureFact %s: %v", facts[i].ID, err)
		}
	}

	// Guard against uninitialized zero/negative cutoff.
	if _, _, err := st.CleanupFailureFacts(ctx, FailureCleanupFilter{BeforeMs: 0}, false); err == nil {
		t.Fatal("expected error for BeforeMs <= 0")
	}

	// Dry-run scoped by source + collection + lowercase stage.
	filter := FailureCleanupFilter{BeforeMs: 5000, SourceID: "s1", CollectionID: "c1", Stage: "execution"}
	matched, deleted, err := st.CleanupFailureFacts(ctx, filter, true)
	if err != nil {
		t.Fatalf("dryRun CleanupFailureFacts: %v", err)
	}
	if matched != 3 || deleted != 0 {
		t.Fatalf("dryRun got matched=%d deleted=%d, want 3/0", matched, deleted)
	}

	// Execute across multiple batches (batchSize=2).
	matched, deleted, err = st.CleanupFailureFacts(ctx, filter, false)
	if err != nil {
		t.Fatalf("CleanupFailureFacts: %v", err)
	}
	if matched != 3 || deleted != 3 {
		t.Fatalf("cleanup got matched=%d deleted=%d, want 3/3", matched, deleted)
	}

	rest, err := st.ListFailureFacts(ctx, FailureFilter{Limit: 100})
	if err != nil {
		t.Fatalf("ListFailureFacts: %v", err)
	}
	if len(rest) != 3 {
		t.Fatalf("expected 3 remaining failure facts (f4, f5, f6), got %d: %+v", len(rest), rest)
	}

	// Ensure unrelated records survived intact.
	for _, id := range []string{"f4", "f5", "f6"} {
		if _, err := st.GetFailureFact(ctx, id); err != nil {
			t.Fatalf("expected %s to remain, got err=%v", id, err)
		}
	}
}
