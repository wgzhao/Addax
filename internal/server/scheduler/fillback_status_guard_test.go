package scheduler

import (
	"context"
	"io"
	"log"
	"path/filepath"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/workerproto"
)

func TestNonCurrentBizDateRunsDoNotMutateCollectionState(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "bizdate-guard.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	sched := New(st, "", log.New(io.Discard, "", 0))
	defer sched.Close()

	now := time.Now().UnixMilli()
	if err := st.CreateDataSource(ctx, &store.DataSource{
		ID: "src-bg", Name: "src-bg", Kind: "reader", Plugin: "mysqlreader",
		Enabled: true, Calendar: CalendarNaturalDay, Config: []byte(`{}`),
		CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("CreateDataSource: %v", err)
	}
	if err := st.CreateCollection(ctx, &store.Collection{
		ID: "col-bg", Name: "col-bg", SourceID: "src-bg",
		SourceTable: "orders", TargetTable: "orders",
		Calendar:         CalendarNaturalDay,
		CollectionStatus: store.CollectionStatusNotCollected,
		RetryCount:       2, MaxRetries: 2,
		CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	curBizDate := sched.currentCollectionBizDate(ctx, "col-bg")
	if curBizDate == "" {
		t.Fatal("expected non-empty current business date")
	}
	curTime, err := time.Parse("2006-01-02", curBizDate)
	if err != nil {
		t.Fatalf("parse current bizDate %q: %v", curBizDate, err)
	}
	pastBizDate := curTime.AddDate(0, 0, -5).Format("2006-01-02")

	// Historical fillback lifecycle must leave today's 'N' status and metadata untouched.
	for _, stVal := range []string{"dispatched", "running", "succeeded", "failed", "cancelled"} {
		sched.updateCollectionRunState(ctx, "col-bg", store.TriggerFillback, stVal, "exec-fb-"+stVal, pastBizDate, now)
		col, err := st.GetCollection(ctx, "col-bg")
		if err != nil {
			t.Fatalf("GetCollection: %v", err)
		}
		if col.CollectionStatus != store.CollectionStatusNotCollected || col.LastBizDate != "" || col.LastExecID != "" || col.RetryCount != 2 {
			t.Fatalf("historical fillback (%s) mutated collection state: %+v", stVal, col)
		}
	}

	// Historical manual run via API must not flip today's 'N' status to 'Y'.
	sched.updateCollectionRunState(ctx, "col-bg", store.TriggerManual, workerproto.StatusSucceeded, "exec-man-past", pastBizDate, now)
	col, _ := st.GetCollection(ctx, "col-bg")
	if col.CollectionStatus != store.CollectionStatusNotCollected || col.LastBizDate != "" || col.LastExecID != "" {
		t.Fatalf("historical manual run mutated collection state: %+v", col)
	}

	// Current-cycle manual run must update collection state normally.
	sched.updateCollectionRunState(ctx, "col-bg", store.TriggerManual, workerproto.StatusSucceeded, "exec-man-cur", curBizDate, now)
	col, _ = st.GetCollection(ctx, "col-bg")
	if col.CollectionStatus != store.CollectionStatusCollected || col.LastBizDate != curBizDate || col.LastExecID != "exec-man-cur" {
		t.Fatalf("current-cycle manual run did not update collection state: %+v", col)
	}

	// A subsequent historical fillback failing or running must not overwrite today's 'Y' or last_biz_date.
	sched.updateCollectionRunState(ctx, "col-bg", store.TriggerFillback, workerproto.StatusRunning, "exec-fb-run", pastBizDate, now+1000)
	sched.updateCollectionRunState(ctx, "col-bg", store.TriggerFillback, workerproto.StatusFailed, "exec-fb-fail", pastBizDate, now+2000)
	col, _ = st.GetCollection(ctx, "col-bg")
	if col.CollectionStatus != store.CollectionStatusCollected || col.LastBizDate != curBizDate || col.LastExecID != "exec-man-cur" {
		t.Fatalf("historical fillback overwrote current-cycle state: %+v", col)
	}

	// Current-cycle fillback succeeding must update state normally.
	sched.updateCollectionRunState(ctx, "col-bg", store.TriggerFillback, workerproto.StatusSucceeded, "exec-fb-cur", curBizDate, now+3000)
	col, _ = st.GetCollection(ctx, "col-bg")
	if col.CollectionStatus != store.CollectionStatusCollected || col.LastBizDate != curBizDate || col.LastExecID != "exec-fb-cur" {
		t.Fatalf("current-cycle fillback did not update collection state: %+v", col)
	}
}
