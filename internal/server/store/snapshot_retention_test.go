package store

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
)

func TestPurgeOldJobSnapshots(t *testing.T) {
	ctx := context.Background()
	st, err := OpenSQLite(filepath.Join(t.TempDir(), "retention.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	// Seed 5 executions for col-1 (mix of started_at=0 fallback to created_at),
	// 2 executions for col-2, and 4 executions for standalone job-1.
	for i := 1; i <= 5; i++ {
		started := int64(i * 100)
		if i == 5 {
			// Newest created_at with started_at=0 must still be retained via fallback.
			started = 0
		}
		if err := st.CreateExecution(ctx, &Execution{
			ID:           fmt.Sprintf("exec-c1-%d", i),
			JobID:        "col-1",
			JobName:      "c1",
			CollectionID: "col-1",
			Status:       "succeeded",
			JobDigest:    fmt.Sprintf("digest-c1-%d", i),
			JobSnapshot:  json.RawMessage(fmt.Sprintf(`{"n":%d}`, i)),
			CreatedAt:    int64(i * 1000),
			StartedAt:    started,
		}); err != nil {
			t.Fatalf("create exec-c1-%d: %v", i, err)
		}
	}
	for i := 1; i <= 2; i++ {
		if err := st.CreateExecution(ctx, &Execution{
			ID:           fmt.Sprintf("exec-c2-%d", i),
			JobID:        "col-2",
			JobName:      "c2",
			CollectionID: "col-2",
			Status:       "succeeded",
			JobDigest:    fmt.Sprintf("digest-c2-%d", i),
			JobSnapshot:  json.RawMessage(fmt.Sprintf(`{"n":%d}`, i)),
			CreatedAt:    int64(i * 1000),
			StartedAt:    int64(i * 1000),
		}); err != nil {
			t.Fatalf("create exec-c2-%d: %v", i, err)
		}
	}
	for i := 1; i <= 4; i++ {
		if err := st.CreateExecution(ctx, &Execution{
			ID:          fmt.Sprintf("exec-j1-%d", i),
			JobID:       "job-1",
			JobName:     "j1",
			Status:      "succeeded",
			JobDigest:   fmt.Sprintf("digest-j1-%d", i),
			JobSnapshot: json.RawMessage(fmt.Sprintf(`{"n":%d}`, i)),
			CreatedAt:   int64(i * 1000),
			StartedAt:   int64(i * 1000),
		}); err != nil {
			t.Fatalf("create exec-j1-%d: %v", i, err)
		}
	}

	// Guard: retention < 1 must return error without clearing anything.
	if _, err := st.PurgeOldJobSnapshots(ctx, 0); err == nil {
		t.Fatal("expected error when keepPerEntity < 1")
	}

	// Keep newest 2 per collection / standalone job.
	// Expected cleared: col-1 (5-2=3) + col-2 (0) + job-1 (4-2=2) = 5.
	cleared, err := st.PurgeOldJobSnapshots(ctx, 2)
	if err != nil {
		t.Fatalf("PurgeOldJobSnapshots: %v", err)
	}
	if cleared != 5 {
		t.Fatalf("expected 5 snapshots cleared, got %d", cleared)
	}

	// Second purge must be idempotent (0 cleared).
	cleared2, err := st.PurgeOldJobSnapshots(ctx, 2)
	if err != nil || cleared2 != 0 {
		t.Fatalf("expected idempotent 0 cleared, got %d err=%v", cleared2, err)
	}

	// ListExecutionsByCollection must omit raw JobSnapshot blob and expose accurate HasJobSnapshot + JobDigest.
	c1Execs, err := st.ListExecutionsByCollection(ctx, "col-1", 10)
	if err != nil {
		t.Fatalf("ListExecutionsByCollection: %v", err)
	}
	if len(c1Execs) != 5 {
		t.Fatalf("expected all 5 execution rows preserved, got %d", len(c1Execs))
	}
	for _, ex := range c1Execs {
		if len(ex.JobSnapshot) != 0 {
			t.Fatalf("list query must not load JobSnapshot blob for %s", ex.ID)
		}
		if ex.JobDigest == "" {
			t.Fatalf("expected JobDigest preserved for %s", ex.ID)
		}
		wantHas := ex.ID == "exec-c1-5" || ex.ID == "exec-c1-4"
		if ex.HasJobSnapshot != wantHas {
			t.Fatalf("exec %s HasJobSnapshot=%v, want %v", ex.ID, ex.HasJobSnapshot, wantHas)
		}
	}

	// Verify purged row still exists in GetExecution with empty snapshot and preserved digest.
	purged, err := st.GetExecution(ctx, "exec-c1-1")
	if err != nil {
		t.Fatalf("GetExecution purged: %v", err)
	}
	if purged.HasJobSnapshot || purged.JobDigest != "digest-c1-1" {
		t.Fatalf("unexpected purged execution: %+v", purged)
	}

	// Verify col-2 untouched.
	c2Execs, err := st.ListExecutionsByCollection(ctx, "col-2", 10)
	if err != nil || len(c2Execs) != 2 || !c2Execs[0].HasJobSnapshot || !c2Execs[1].HasJobSnapshot {
		t.Fatalf("unexpected col-2 executions: %+v err=%v", c2Execs, err)
	}

	// Verify standalone job-1 kept only newest 2.
	j1Execs, err := st.ListExecutions(ctx, "job-1", 10)
	if err != nil || len(j1Execs) != 4 {
		t.Fatalf("unexpected job-1 executions: %+v err=%v", j1Execs, err)
	}
	for _, ex := range j1Execs {
		wantHas := ex.ID == "exec-j1-4" || ex.ID == "exec-j1-3"
		if ex.HasJobSnapshot != wantHas {
			t.Fatalf("job exec %s HasJobSnapshot=%v, want %v", ex.ID, ex.HasJobSnapshot, wantHas)
		}
	}
}
