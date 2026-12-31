package scheduler

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
)

func TestScheduledLogAndFailureRetention(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "sched-retention.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	sched := New(st, "", nil)
	defer sched.Close()

	loc := sched.Calendar().Location(ctx)
	now := time.Date(2026, 12, 31, 3, 14, 0, 0, loc)
	oldLogTs := time.Date(2026, 6, 1, 12, 0, 0, 0, loc).UnixMilli()
	recentLogTs := time.Date(2026, 12, 1, 12, 0, 0, 0, loc).UnixMilli()

	_ = st.AppendLog(ctx, store.LogEntry{ExecutionID: "e1", Seq: 1, Stream: "stdout", Data: "old", Timestamp: oldLogTs})
	_ = st.AppendLog(ctx, store.LogEntry{ExecutionID: "e1", Seq: 2, Stream: "stdout", Data: "recent", Timestamp: recentLogTs})

	// Before 03:15 must be a no-op.
	sched.MaybePurgeExpiredLogs(ctx, now)
	logs, _ := st.ListLogs(ctx, "e1", 0, 10)
	if len(logs) != 2 {
		t.Fatalf("expected no purge before 03:15, got %d logs", len(logs))
	}

	// Disabled retention (<1) must refuse to purge.
	sched.SetLogRetentionDays(0)
	if deleted, err := sched.PurgeExpiredLogs(ctx, now); err != nil || deleted != 0 {
		t.Fatalf("expected disabled log purge 0/nil, got %d/%v", deleted, err)
	}

	// Default 180 days at 03:15 deletes oldLogTs (213 days ago) and keeps recentLogTs.
	sched.SetLogRetentionDays(DefaultLogRetentionDays)
	sched.MaybePurgeExpiredLogs(ctx, now.Add(time.Minute))
	logs, _ = st.ListLogs(ctx, "e1", 0, 10)
	if len(logs) != 1 || logs[0].Data != "recent" {
		t.Fatalf("expected only recent log to remain, got %+v", logs)
	}

	// Adding another old log same day must not trigger a second purge run.
	_ = st.AppendLog(ctx, store.LogEntry{ExecutionID: "e1", Seq: 3, Stream: "stdout", Data: "late-old", Timestamp: oldLogTs})
	sched.MaybePurgeExpiredLogs(ctx, now.Add(2*time.Minute))
	logs, _ = st.ListLogs(ctx, "e1", 0, 10)
	if len(logs) != 2 {
		t.Fatalf("expected dedup within same business day, got %d logs", len(logs))
	}

	// Next day at 03:15 runs again.
	sched.MaybePurgeExpiredLogs(ctx, now.Add(24*time.Hour+time.Minute))
	logs, _ = st.ListLogs(ctx, "e1", 0, 10)
	if len(logs) != 1 || logs[0].Data != "recent" {
		t.Fatalf("expected next-day purge to remove late-old, got %+v", logs)
	}

	// Failure fact retention: clamp guard prevents < 30 days from erasing recent failures.
	veryOldTs := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	twentyDaysAgoTs := now.AddDate(0, 0, -20).UnixMilli()
	_ = st.CreateFailureFact(ctx, &store.FailureFact{ID: "f-old", Stage: "EXECUTION", Category: "NETWORK", Fingerprint: "fp", Summary: "old", CreatedAt: veryOldTs})
	_ = st.CreateFailureFact(ctx, &store.FailureFact{ID: "f-20d", Stage: "EXECUTION", Category: "NETWORK", Fingerprint: "fp", Summary: "20d", CreatedAt: twentyDaysAgoTs})

	sched.SetFailureRetentionDays(0)
	if deleted, err := sched.PurgeExpiredFailures(ctx, now); err != nil || deleted != 0 {
		t.Fatalf("expected disabled failure purge 0/nil, got %d/%v", deleted, err)
	}

	// Setting 5 days must clamp to 30 days so f-20d survives while f-old is purged.
	sched.SetFailureRetentionDays(5)
	atFailHour := time.Date(2026, 12, 31, 3, 40, 0, 0, loc)
	sched.MaybePurgeExpiredFailures(ctx, atFailHour.Add(-time.Minute))
	facts, _ := st.ListFailureFacts(ctx, store.FailureFilter{Limit: 10})
	if len(facts) != 2 {
		t.Fatalf("expected no failure purge before 03:40, got %d", len(facts))
	}

	sched.MaybePurgeExpiredFailures(ctx, atFailHour)
	facts, _ = st.ListFailureFacts(ctx, store.FailureFilter{Limit: 10})
	if len(facts) != 1 || facts[0].ID != "f-20d" {
		t.Fatalf("expected f-20d preserved by 30-day clamp, got %+v", facts)
	}
}
