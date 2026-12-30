package store

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
)

func TestCollectionStatusMachineAndInvariants(t *testing.T) {
	ctx := context.Background()
	st, err := OpenSQLite(filepath.Join(t.TempDir(), "status.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer st.Close()

	_ = st.CreateDataSource(ctx, &DataSource{ID: "src-nat", Name: "nat", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: true, Calendar: "NATURAL_DAY", CreatedAt: 1, UpdatedAt: 1})
	_ = st.CreateDataSource(ctx, &DataSource{ID: "src-trd", Name: "trd", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: true, Calendar: "TRADE_DAY", CreatedAt: 1, UpdatedAt: 1})

	seed := func(id, srcID, table, colStatus string, paused bool, retiredAt int64, retry int) {
		if err := st.CreateCollection(ctx, &Collection{
			ID: id, Name: id, SourceID: srcID, SourceTable: table, TargetTable: table,
			Paused: paused, RetiredAt: retiredAt, CollectionStatus: colStatus,
			RetryCount: retry, MaxRetries: 3, CreatedAt: 1, UpdatedAt: 1,
		}); err != nil {
			t.Fatalf("seed %s: %v", id, err)
		}
	}

	seed("c-nat-done", "src-nat", "t1", CollectionStatusCollected, false, 0, 3)
	seed("c-nat-fail", "src-nat", "t2", CollectionStatusFailed, false, 0, 1)
	seed("c-nat-wait-schema", "src-nat", "t3", CollectionStatusWaitSchema, false, 0, 2)
	seed("c-nat-paused", "src-nat", "t4", CollectionStatusNotCollected, true, 0, 3)
	seed("c-nat-retired", "src-nat", "t5", CollectionStatusCollected, false, 999, 3)
	seed("c-trd-done", "src-trd", "t6", CollectionStatusCollected, false, 0, 3)

	// 1. Reset only NATURAL_DAY (rest day for TRADE_DAY).
	n, err := st.ResetCollectionsForCalendars(ctx, []string{"NATURAL_DAY"}, 10)
	if err != nil || n != 2 {
		t.Fatalf("expected 2 collections reset, got n=%d err=%v", n, err)
	}
	check := func(id, wantStatus string, wantRetry int) {
		t.Helper()
		c, err := st.GetCollection(ctx, id)
		if err != nil {
			t.Fatalf("get %s: %v", id, err)
		}
		if c.CollectionStatus != wantStatus || c.RetryCount != wantRetry {
			t.Fatalf("%s: want status=%s retry=%d, got status=%s retry=%d", id, wantStatus, wantRetry, c.CollectionStatus, c.RetryCount)
		}
	}
	check("c-nat-done", CollectionStatusNotCollected, 3)
	check("c-nat-fail", CollectionStatusNotCollected, 3)
	check("c-nat-wait-schema", CollectionStatusWaitSchema, 2) // untouched
	check("c-nat-paused", CollectionStatusNotCollected, 3)    // untouched
	check("c-nat-retired", CollectionStatusCollected, 3)      // untouched
	check("c-trd-done", CollectionStatusCollected, 3)         // rest-day untouched

	// 2. Execution lifecycle: W -> R -> E (auto decrements retry) -> Y (resets retry).
	_ = st.UpdateCollectionRunState(ctx, "c-nat-done", "dispatched", "e1", "2026-12-30", 20, false)
	check("c-nat-done", CollectionStatusWaiting, 3)
	_ = st.UpdateCollectionRunState(ctx, "c-nat-done", "running", "e1", "2026-12-30", 21, false)
	check("c-nat-done", CollectionStatusRunning, 3)
	_ = st.UpdateCollectionRunState(ctx, "c-nat-done", "failed", "e1", "2026-12-30", 22, false)
	check("c-nat-done", CollectionStatusFailed, 2)
	// Manual failure must not spend auto-schedule retry budget.
	_ = st.UpdateCollectionRunState(ctx, "c-nat-done", "failed", "e2", "2026-12-30", 23, true)
	check("c-nat-done", CollectionStatusFailed, 2)
	_ = st.UpdateCollectionRunState(ctx, "c-nat-done", "succeeded", "e3", "2026-12-30", 24, false)
	check("c-nat-done", CollectionStatusCollected, 3)
	// Stale failure must not downgrade Y -> E.
	_ = st.UpdateCollectionRunState(ctx, "c-nat-done", "failed", "e-stale", "2026-12-30", 25, false)
	check("c-nat-done", CollectionStatusCollected, 3)

	// 3. Paused collection records last_* but never mutates collection_status/retry_count.
	_ = st.UpdateCollectionRunState(ctx, "c-nat-paused", "succeeded", "e-man", "2026-12-30", 30, true)
	check("c-nat-paused", CollectionStatusNotCollected, 3)
	pausedCol, _ := st.GetCollection(ctx, "c-nat-paused")
	if !pausedCol.Paused || pausedCol.LastExecID != "e-man" || pausedCol.LastStatus != "succeeded" {
		t.Fatalf("paused col last run not recorded properly: %+v", pausedCol)
	}

	// 4. Wait-schema ('U') guards & filter queries.
	_ = st.SetCollectionWaitSchema(ctx, "c-nat-paused", 40)
	check("c-nat-paused", CollectionStatusNotCollected, 3) // paused never becomes U
	_ = st.SetCollectionWaitSchema(ctx, "c-nat-fail", 40)
	check("c-nat-fail", CollectionStatusWaitSchema, 3)
	_ = st.ClearCollectionWaitSchema(ctx, "c-nat-fail", 41)
	check("c-nat-fail", CollectionStatusNotCollected, 3)

	waitList, err := st.ListCollections(ctx, CollectionFilter{Scope: ScopeActive, Status: CollectionStatusWaitSchema})
	if err != nil || len(waitList) != 1 || waitList[0].ID != "c-nat-wait-schema" {
		t.Fatalf("expected only c-nat-wait-schema for status=U filter, got %+v (err=%v)", waitList, err)
	}
	pausedList, err := st.ListCollections(ctx, CollectionFilter{Scope: ScopeActive, Status: CollectionStatusPaused})
	if err != nil || len(pausedList) != 1 || pausedList[0].ID != "c-nat-paused" {
		t.Fatalf("expected only c-nat-paused for status=X filter, got %+v (err=%v)", pausedList, err)
	}
}
