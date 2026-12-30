package scheduler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/workerproto"
)

func TestParseScheduleAndCalendar(t *testing.T) {
	daily, err := ParseSchedule("02:30")
	if err != nil {
		t.Fatalf("ParseSchedule 02:30: %v", err)
	}
	if !daily.Matches(time.Date(2026, 12, 30, 2, 30, 0, 0, time.UTC)) {
		t.Fatalf("expected 02:30 to match")
	}
	if daily.Matches(time.Date(2026, 12, 30, 2, 31, 0, 0, time.UTC)) {
		t.Fatalf("expected 02:31 not to match")
	}

	cron, err := ParseSchedule("*/15 9-17 * * 1-5")
	if err != nil {
		t.Fatalf("ParseSchedule 5-field: %v", err)
	}
	// 2026-12-30 is Wednesday.
	if !cron.Matches(time.Date(2026, 12, 30, 10, 45, 0, 0, time.UTC)) {
		t.Fatalf("expected Wed 10:45 to match")
	}
	// 2026-12-27 is Sunday.
	if cron.Matches(time.Date(2026, 12, 27, 10, 45, 0, 0, time.UTC)) {
		t.Fatalf("expected Sun 10:45 not to match")
	}

	if _, err := ParseSchedule("99:00"); err == nil {
		t.Fatalf("expected error for invalid hour")
	}
	if _, err := ParseSchedule("* * *"); err == nil {
		t.Fatalf("expected error for 3-field cron")
	}

	wed := time.Date(2026, 12, 30, 8, 0, 0, 0, time.UTC)
	sat := time.Date(2026, 12, 26, 8, 0, 0, 0, time.UTC)
	if !MatchesCalendar("WORK_DAY", wed) || MatchesCalendar("WORK_DAY", sat) {
		t.Fatalf("WORK_DAY calendar mismatch")
	}
	if !MatchesCalendar("", sat) {
		t.Fatalf("natural day should match Saturday")
	}
}

func TestExpandFillbackDates(t *testing.T) {
	dates, err := ExpandFillbackDates(nil, "2026-12-01", "2026-12-03")
	if err != nil {
		t.Fatalf("ExpandFillbackDates range: %v", err)
	}
	if len(dates) != 3 || dates[0] != "2026-12-01" || dates[2] != "2026-12-03" {
		t.Fatalf("unexpected dates: %v", dates)
	}

	dedup, err := ExpandFillbackDates([]string{"2026-12-05", "2026-12-01", "2026-12-05"}, "", "")
	if err != nil || len(dedup) != 2 || dedup[0] != "2026-12-01" {
		t.Fatalf("unexpected dedup dates: %v (err=%v)", dedup, err)
	}

	if _, err := ExpandFillbackDates(nil, "2026-12-10", "2026-12-01"); err == nil {
		t.Fatalf("expected error when startDate > endDate")
	}
}

func connectMockWorker(t *testing.T, sched *Scheduler, workerID string, maxSlots int) (<-chan workerproto.DispatchExecPayload, func()) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(sched.HandleWorkerWS))
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	conn, err := workerproto.Dial(context.Background(), wsURL, nil)
	if err != nil {
		srv.Close()
		t.Fatalf("dial mock worker: %v", err)
	}
	regPayload, _ := json.Marshal(workerproto.RegisterPayload{
		WorkerID: workerID,
		Hostname: "mock-host",
		MaxSlots: maxSlots,
		Labels:   map[string]string{"zone": "default"},
	})
	if err := conn.WriteJSON(workerproto.Envelope{Type: workerproto.TypeRegister, Payload: regPayload}); err != nil {
		t.Fatalf("write register: %v", err)
	}
	var ack workerproto.Envelope
	if err := conn.ReadJSON(&ack); err != nil {
		t.Fatalf("read register ack: %v", err)
	}

	dispatched := make(chan workerproto.DispatchExecPayload, 16)
	go func() {
		for {
			var env workerproto.Envelope
			if err := conn.ReadJSON(&env); err != nil {
				return
			}
			if env.Type == workerproto.TypeDispatchExec {
				var d workerproto.DispatchExecPayload
				_ = json.Unmarshal(env.Payload, &d)
				dispatched <- d
			}
		}
	}()

	cleanup := func() {
		_ = conn.Close()
		srv.Close()
	}
	return dispatched, cleanup
}

func TestCronRespectsLifecycleAndDedup(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "cron.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	_ = st.UpsertSysItem(ctx, &store.SysItem{DictCode: store.DictCodeSystemConfig, ItemKey: store.SettingTimezone, ItemValue: "UTC"})
	sched := New(st, "", nil)
	defer sched.Close()

	dispatched, cleanup := connectMockWorker(t, sched, "w-cron", 4)
	defer cleanup()

	srcEnabled := &store.DataSource{
		ID: "ds-src-on", Name: "src-on", Plugin: "mysqlreader", Kind: "reader",
		Config:  json.RawMessage(`{"connection":[{"jdbcUrl":["jdbc:mysql://localhost/db"]}]}`),
		Enabled: true, ScheduleCron: "03:00", CreatedAt: 1, UpdatedAt: 1,
	}
	srcDisabled := &store.DataSource{
		ID: "ds-src-off", Name: "src-off", Plugin: "mysqlreader", Kind: "reader",
		Config: json.RawMessage(`{}`), Enabled: false, ScheduleCron: "03:00", CreatedAt: 1, UpdatedAt: 1,
	}
	_ = st.CreateDataSource(ctx, srcEnabled)
	_ = st.CreateDataSource(ctx, srcDisabled)

	// 1. Active eligible collection (inherits source 03:00 schedule)
	_ = st.CreateCollection(ctx, &store.Collection{
		ID: "col-ok", Name: "ok", SourceID: srcEnabled.ID, SourceTable: "t_ok", TargetTable: "t_ok",
		WriteMode: "overwrite", SchemaMode: store.SchemaModeManaged, Parallelism: 1, CreatedAt: 1, UpdatedAt: 1,
	})
	// 2. Table-paused collection
	_ = st.CreateCollection(ctx, &store.Collection{
		ID: "col-paused", Name: "paused", SourceID: srcEnabled.ID, SourceTable: "t_paused", TargetTable: "t_paused",
		Paused: true, WriteMode: "overwrite", SchemaMode: store.SchemaModeManaged, Parallelism: 1, CreatedAt: 1, UpdatedAt: 1,
	})
	// 3. Retired collection
	_ = st.CreateCollection(ctx, &store.Collection{
		ID: "col-retired", Name: "retired", SourceID: srcEnabled.ID, SourceTable: "t_ret", TargetTable: "t_ret",
		RetiredAt: 99, WriteMode: "overwrite", SchemaMode: store.SchemaModeManaged, Parallelism: 1, CreatedAt: 1, UpdatedAt: 1,
	})
	// 4. Source-disabled collection
	_ = st.CreateCollection(ctx, &store.Collection{
		ID: "col-src-off", Name: "src-off", SourceID: srcDisabled.ID, SourceTable: "t_off", TargetTable: "t_off",
		WriteMode: "overwrite", SchemaMode: store.SchemaModeManaged, Parallelism: 1, CreatedAt: 1, UpdatedAt: 1,
	})

	runTime := time.Date(2026, 12, 30, 3, 0, 12, 0, time.UTC)
	if n := sched.EvaluateScheduledCollections(ctx, runTime); n != 1 {
		t.Fatalf("expected exactly 1 scheduled trigger, got %d", n)
	}
	// Calling again in the same minute must deduplicate.
	if n := sched.EvaluateScheduledCollections(ctx, runTime.Add(20*time.Second)); n != 0 {
		t.Fatalf("expected 0 triggers on same-minute dedup, got %d", n)
	}

	select {
	case d := <-dispatched:
		if d.JobID != "col-ok" {
			t.Fatalf("expected col-ok to dispatch, got %s", d.JobID)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for cron dispatch")
	}
}

func TestFillbackSubmitAndCancel(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "fb.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	_ = st.UpsertSysItem(ctx, &store.SysItem{DictCode: store.DictCodeSystemConfig, ItemKey: store.SettingTimezone, ItemValue: "UTC"})
	sched := New(st, "", nil)
	defer sched.Close()

	// Connect a worker with 1 slot so the 2nd date stays pending and can be cancelled.
	_, cleanup := connectMockWorker(t, sched, "w-fb", 1)
	defer cleanup()

	_ = st.CreateDataSource(ctx, &store.DataSource{
		ID: "ds-1", Name: "src", Plugin: "mysqlreader", Kind: "reader",
		Config:  json.RawMessage(`{"connection":[{"jdbcUrl":["jdbc:mysql://localhost/db"]}]}`),
		Enabled: true, CreatedAt: 1, UpdatedAt: 1,
	})
	_ = st.CreateCollection(ctx, &store.Collection{
		ID: "col-active", Name: "orders", SourceID: "ds-1", SourceTable: "orders", TargetTable: "orders",
		Filter: "dt = '${biz_date}'", WriteMode: "overwrite", SchemaMode: store.SchemaModeManaged, Parallelism: 1,
		CreatedAt: 1, UpdatedAt: 1,
	})
	_ = st.CreateCollection(ctx, &store.Collection{
		ID: "col-ret", Name: "legacy", SourceID: "ds-1", SourceTable: "legacy", TargetTable: "legacy",
		RetiredAt: 100, WriteMode: "overwrite", SchemaMode: store.SchemaModeManaged, Parallelism: 1,
		CreatedAt: 1, UpdatedAt: 1,
	})

	detail, err := sched.SubmitFillback(ctx, FillbackRequest{
		CollectionIDs: []string{"col-active", "col-ret"},
		StartDate:     "2026-12-01",
		EndDate:       "2026-12-02",
		Submitter:     "tester",
	})
	if err != nil {
		t.Fatalf("SubmitFillback: %v", err)
	}
	if detail.Counts.Total != 4 || detail.Counts.Skipped != 2 || detail.Counts.Running != 1 || detail.Counts.Pending != 1 {
		t.Fatalf("unexpected fillback counts: %+v", detail.Counts)
	}

	// Cancel remaining pending item.
	cancelled, err := sched.CancelFillbackBatch(ctx, detail.Batch.ID)
	if err != nil {
		t.Fatalf("CancelFillbackBatch: %v", err)
	}
	if cancelled.Counts.Pending != 0 || cancelled.Counts.Cancelled < 1 {
		t.Fatalf("expected pending item cancelled, got %+v", cancelled.Counts)
	}
}
