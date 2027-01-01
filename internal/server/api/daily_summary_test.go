package api

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/workerproto"
)

func TestDailySummaryAlertBeforeResetAndDedup(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "daily-summary.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer st.Close()
	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test"})

	now := time.Now()
	nowMs := now.UnixMilli()
	_ = st.CreateDataSource(ctx, &store.DataSource{
		ID: "s1", Name: "src", Plugin: "mysqlreader", Kind: "reader",
		Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: nowMs, UpdatedAt: nowMs,
	})
	_ = st.CreateCollection(ctx, &store.Collection{
		ID: "c-ok", Name: "ok", SourceID: "s1", SourceTable: "ok", TargetTable: "ok",
		CollectionStatus: store.CollectionStatusCollected, CreatedAt: nowMs, UpdatedAt: nowMs,
	})
	_ = st.CreateCollection(ctx, &store.Collection{
		ID: "c-fail", Name: "fail", SourceID: "s1", SourceTable: "fail", TargetTable: "fail",
		CollectionStatus: store.CollectionStatusFailed, CreatedAt: nowMs, UpdatedAt: nowMs,
	})
	_ = st.CreateCollection(ctx, &store.Collection{
		ID: "c-paused", Name: "paused", SourceID: "s1", SourceTable: "paused", TargetTable: "paused",
		Paused: true, CollectionStatus: store.CollectionStatusNotCollected, CreatedAt: nowMs, UpdatedAt: nowMs,
	})
	_ = st.CreateCollection(ctx, &store.Collection{
		ID: "c-retired", Name: "retired", SourceID: "s1", SourceTable: "retired", TargetTable: "retired",
		RetiredAt: nowMs, CollectionStatus: store.CollectionStatusNotCollected, CreatedAt: nowMs, UpdatedAt: nowMs,
	})

	// Seed execution stats across a weekend gap (Friday vs Sunday) to ensure a
	// natural-day table with runs on both dates is counted only once.
	tradeBiz := "2026-12-25"
	summaryBiz := "2026-12-27"
	_ = st.CreateExecution(ctx, &store.Execution{
		ID: "e-old", JobID: "c-ok", JobName: "ok", CollectionID: "c-ok",
		BizDate: tradeBiz, Status: workerproto.StatusSucceeded, TotalRows: 500, TotalBytes: 5000,
		CreatedAt: nowMs - 3000, StartedAt: nowMs - 3000, FinishedAt: nowMs - 2000,
	})
	_ = st.CreateExecution(ctx, &store.Execution{
		ID: "e-sun-old", JobID: "c-ok", JobName: "ok", CollectionID: "c-ok",
		BizDate: summaryBiz, Status: workerproto.StatusSucceeded, TotalRows: 100, TotalBytes: 1000,
		CreatedAt: nowMs - 1500, StartedAt: nowMs - 1500, FinishedAt: nowMs - 1000,
	})
	_ = st.CreateExecution(ctx, &store.Execution{
		ID: "e-sun-new", JobID: "c-ok", JobName: "ok", CollectionID: "c-ok",
		BizDate: summaryBiz, Status: workerproto.StatusSucceeded, TotalRows: 250, TotalBytes: 2500,
		CreatedAt: nowMs - 500, StartedAt: nowMs - 500, FinishedAt: nowMs,
	})

	cols, err := st.ListCollections(ctx, store.CollectionFilter{Scope: store.ScopeActive})
	if err != nil {
		t.Fatalf("list collections: %v", err)
	}
	srv.handleDailySummary(ctx, summaryBiz, tradeBiz, cols)
	// Second invocation for the same business date must be a no-op.
	srv.handleDailySummary(ctx, summaryBiz, tradeBiz, cols)

	events, err := st.ListAlertEvents(ctx, "", store.AlertEventDailySummary, 10)
	if err != nil {
		t.Fatalf("list alert events: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("expected exactly 1 DAILY_SUMMARY event, got %d", len(events))
	}
	ev := events[0]
	if ev.Status != store.AlertStatusResolved {
		t.Fatalf("expected auto-resolved status, got %s", ev.Status)
	}
	if ev.Severity != store.AlertSeverityWarning {
		t.Fatalf("expected WARNING severity when failed>0, got %s", ev.Severity)
	}

	var payload struct {
		Total          int     `json:"total"`
		Succeeded      int     `json:"succeeded"`
		Failed         int     `json:"failed"`
		Paused         int     `json:"paused"`
		CompletionRate float64 `json:"completionRate"`
		TotalRows      int64   `json:"totalRows"`
		TotalBytes     int64   `json:"totalBytes"`
	}
	if err := json.Unmarshal(ev.Payload, &payload); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if payload.Total != 2 || payload.Succeeded != 1 || payload.Failed != 1 || payload.Paused != 1 {
		t.Fatalf("unexpected counts: %+v", payload)
	}
	if payload.CompletionRate != 50.0 {
		t.Fatalf("expected completionRate=50.0, got %.1f", payload.CompletionRate)
	}
	if payload.TotalRows != 250 || payload.TotalBytes != 2500 {
		t.Fatalf("expected deduplicated latest rows=250 bytes=2500, got rows=%d bytes=%d", payload.TotalRows, payload.TotalBytes)
	}
}
