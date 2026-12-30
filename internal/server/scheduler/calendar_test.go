package scheduler

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
)

func seedCalendarDates(t *testing.T, st store.Store, dictCode int, dates ...string) {
	t.Helper()
	ctx := context.Background()
	for _, d := range dates {
		if err := st.UpsertSysItem(ctx, &store.SysItem{
			DictCode:  dictCode,
			ItemKey:   d,
			ItemValue: d,
			UpdatedAt: 1,
		}); err != nil {
			t.Fatalf("seed calendar %d/%s: %v", dictCode, d, err)
		}
	}
}

func TestCalendarBusinessPeriodAndDateSemantics(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "cal.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer st.Close()

	// Configure SWITCH_TIME=16:30, TIMEZONE=Asia/Shanghai.
	_ = st.UpsertSysItem(ctx, &store.SysItem{DictCode: store.DictCodeSystemConfig, ItemKey: store.SettingSwitchTime, ItemValue: "16:30"})
	_ = st.UpsertSysItem(ctx, &store.SysItem{DictCode: store.DictCodeSystemConfig, ItemKey: store.SettingTimezone, ItemValue: "Asia/Shanghai"})

	// Trade calendar: Mon 2026-12-28 open, Tue 2026-12-29 holiday, Wed 2026-12-30 open,
	// Sat 2026-12-26 closed, Thu 2026-12-24 open, Fri 2026-12-25 holiday.
	seedCalendarDates(t, st, store.DictCodeTradeDay, "20261224", "20261228", "20261230")
	// Work calendar: Sat 2026-12-26 is a makeup workday!
	seedCalendarDates(t, st, store.DictCodeWorkDay, "20261224", "20261225", "20261226", "20261228", "20261230")

	cal := NewCalendarService(st, nil)
	loc := cal.Location(ctx)

	// 1. Before switch time on Sat 2026-12-26 01:30 CST:
	//    periodDate = Fri 2026-12-25 (holiday for TRADE_DAY, workday for WORK_DAY)
	satEarly := time.Date(2026, 12, 26, 1, 30, 0, 0, loc)
	period := cal.BusinessPeriodDate(ctx, satEarly)
	if period.Format("2006-01-02") != "2026-12-25" {
		t.Fatalf("expected periodDate 2026-12-25, got %s", period.Format("2006-01-02"))
	}
	if v := cal.Evaluate(ctx, CalendarTradeDay, period); v.Due || v.Reason != ReasonNotBusinessDay {
		t.Fatalf("expected TRADE_DAY refused on holiday 2026-12-25, got %+v", v)
	}
	if v := cal.Evaluate(ctx, CalendarWorkDay, period); !v.Due {
		t.Fatalf("expected WORK_DAY allowed on 2026-12-25, got %+v", v)
	}
	if got := cal.BusinessDate(ctx, CalendarNaturalDay, satEarly); got != "2026-12-25" {
		t.Fatalf("expected natural bizDate 2026-12-25, got %s", got)
	}
	if got := cal.BusinessDate(ctx, CalendarTradeDay, satEarly); got != "2026-12-24" {
		t.Fatalf("expected trade bizDate 2026-12-24 (Thu), got %s", got)
	}

	// 2. After switch time on Sat 2026-12-26 17:00 CST (makeup workday):
	//    periodDate = 2026-12-26; WORK_DAY allows it even though it's Saturday.
	satLate := time.Date(2026, 12, 26, 17, 0, 0, 0, loc)
	periodLate := cal.BusinessPeriodDate(ctx, satLate)
	if periodLate.Format("2006-01-02") != "2026-12-26" {
		t.Fatalf("expected periodDate 2026-12-26, got %s", periodLate.Format("2006-01-02"))
	}
	if v := cal.Evaluate(ctx, CalendarWorkDay, periodLate); !v.Due {
		t.Fatalf("expected WORK_DAY allowed on makeup Saturday 2026-12-26, got %+v", v)
	}
	if got := cal.BusinessDate(ctx, CalendarWorkDay, satLate); got != "2026-12-26" {
		t.Fatalf("expected work bizDate 2026-12-26, got %s", got)
	}
	if got := cal.BusinessDate(ctx, CalendarTradeDay, satLate); got != "2026-12-24" {
		t.Fatalf("expected trade bizDate still 2026-12-24, got %s", got)
	}

	// 3. Cross-midnight at 23:59 stays in post-switch period (regression guard).
	wedLastMin := time.Date(2026, 12, 30, 23, 59, 30, 0, loc)
	if got := cal.BusinessDate(ctx, CalendarTradeDay, wedLastMin); got != "2026-12-30" {
		t.Fatalf("expected trade bizDate 2026-12-30 at 23:59:30, got %s", got)
	}

	// 4. Calendar expired beyond max covered date 2026-12-30.
	//    10:00 UTC is 18:00 Asia/Shanghai (past 16:30 switch time), so cursor
	//    advances to 2027-01-06 and fail-open yields 2027-01-05.
	janFuture := time.Date(2027, 1, 5, 10, 0, 0, 0, time.UTC)
	if v := cal.Evaluate(ctx, CalendarTradeDay, janFuture); v.Due || v.Reason != ReasonCalendarExpired {
		t.Fatalf("expected CALENDAR_EXPIRED for 2027-01-05, got %+v", v)
	}
	if got := cal.BusinessDate(ctx, CalendarTradeDay, janFuture); got != "2026-12-30" {
		t.Fatalf("expected latest covered trade date 2026-12-30, got %s", got)
	}
	// Empty calendar fails open to cursor-1 (2027-01-05 in Asia/Shanghai after 16:30).
	for _, d := range []string{"20261224", "20261228", "20261230"} {
		_ = st.DeleteSysItem(ctx, store.DictCodeTradeDay, d)
	}
	cal.Invalidate()
	if got := cal.BusinessDate(ctx, CalendarTradeDay, janFuture); got != "2027-01-05" {
		t.Fatalf("expected fail-open natural prev date 2027-01-05 on empty calendar, got %s", got)
	}
	seedCalendarDates(t, st, store.DictCodeTradeDay, "20261224", "20261228", "20261230")
	cal.Invalidate()

	// 5. RunDateContext anchors cross-calendar dates to effective date, not wall clock.
	rdc := cal.ContextForRunWithCtx(ctx, "2026-12-26")
	if rdc.Effective != "2026-12-26" || rdc.Natural != "2026-12-26" || rdc.Work != "2026-12-26" || rdc.Trade != "2026-12-24" {
		t.Fatalf("unexpected RunDateContext: %+v", rdc)
	}
}

func TestRenderCollectionJobWithRunDateContextAndPartitions(t *testing.T) {
	col := &store.Collection{
		ID:           "col-1",
		Name:         "orders",
		SourceID:     "src-1",
		SourceTable:  "t_order_${biz_date_short}",
		TargetID:     "dst-1",
		TargetSchema: "ods",
		TargetTable:  "ods_orders",
		Filter:       "biz='${biz_date_dash}' AND trade='${trade_date_short}' AND nat='${nature_date_dash}' AND curr='${curr_date_short}' AND legacy='${biz_date}'",
	}
	src := &store.DataSource{ID: "src-1", Plugin: "mysqlreader", Config: json.RawMessage(`{"connection":[{"jdbcUrl":["jdbc:mysql://localhost/db"]}]}`)}
	dst := &store.DataSource{ID: "dst-1", Plugin: "hdfswriter", TargetFamily: store.TargetFamilyHDFS, Config: json.RawMessage(`{"path":"/warehouse/ods_orders"}`)}
	parts := []store.PartitionBinding{
		{OrdinalNo: 1, PartitionName: "logdate", ValueType: store.PartitionValueBizDate, DateFormat: "yyyyMMdd"},
		{OrdinalNo: 2, PartitionName: "tradedate", ValueType: store.PartitionValueTradeDate, DateFormat: "yyyyMMdd"},
		{OrdinalNo: 3, PartitionName: "natdate", ValueType: store.PartitionValueNaturalDate, DateFormat: "yyyy-MM-dd"},
	}
	rdc := RunDateContext{Effective: "2026-12-26", Natural: "2026-12-26", Work: "2026-12-26", Trade: "2026-12-24"}
	genAt := time.Date(2026, 12, 30, 9, 15, 0, 0, time.UTC)

	jobRaw, snapRaw, err := RenderCollectionJobWithContext(col, src, dst, nil, parts, store.TriggerFillback, rdc, genAt, nil)
	if err != nil {
		t.Fatalf("RenderCollectionJobWithContext: %v", err)
	}
	jobStr := string(jobRaw)
	for _, want := range []string{
		"biz='2026-12-26'",
		"trade='20261224'",
		"nat='2026-12-26'",
		"curr='20261230'",
		"legacy='2026-12-26'",
		"/warehouse/ods_orders/logdate=20261226/tradedate=20261224/natdate=2026-12-26",
	} {
		if !strings.Contains(jobStr, want) {
			t.Fatalf("expected %q in rendered job:\n%s", want, jobStr)
		}
	}

	var snap CollectionRuntimeSnapshot
	if err := json.Unmarshal(snapRaw, &snap); err != nil {
		t.Fatalf("unmarshal snapshot: %v", err)
	}
	if snap.DateContext == nil || snap.DateContext.Trade != "2026-12-24" {
		t.Fatalf("expected frozen DateContext in snapshot, got %+v", snap.DateContext)
	}
}

func TestDayCutRefreshAndDedup(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "daycut.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer st.Close()

	sched := New(st, "", nil)
	defer sched.Close()

	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "src-1", Name: "s1", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: 1, UpdatedAt: 1})
	_ = st.CreateCollection(ctx, &store.Collection{ID: "c-active", Name: "active", SourceID: "src-1", SourceTable: "t1", SchemaMode: store.SchemaModeManaged, CreatedAt: 1, UpdatedAt: 1})
	_ = st.CreateCollection(ctx, &store.Collection{ID: "c-paused", Name: "paused", SourceID: "src-1", SourceTable: "t2", Paused: true, SchemaMode: store.SchemaModeManaged, CreatedAt: 1, UpdatedAt: 1})

	var called []string
	sched.SetDayCutRefreshFunc(func(_ context.Context, col *store.Collection, rdc RunDateContext) store.DayCutTableResult {
		called = append(called, col.ID+"@"+rdc.Effective)
		return store.DayCutTableResult{Status: "changed", Changes: 1, ContractOK: true}
	})

	loc := sched.Calendar().Location(ctx)
	roundTime := time.Date(2026, 12, 30, 16, 30, 5, 0, loc)
	run, err := sched.RunDayCutRefresh(ctx, store.DayCutTriggerSchedule, roundTime)
	if err != nil {
		t.Fatalf("RunDayCutRefresh: %v", err)
	}
	if run.Status != store.DayCutStatusSuccess || run.TablesTotal != 1 || run.TablesChanged != 1 {
		t.Fatalf("unexpected run summary: %+v", run)
	}
	if len(called) != 1 || called[0] != "c-active@2026-12-30" {
		t.Fatalf("unexpected refreshed tables: %v", called)
	}

	done, err := st.HasSucceededDayCutRun(ctx, "2026-12-30")
	if err != nil || !done {
		t.Fatalf("expected HasSucceededDayCutRun=true, got %v (err=%v)", done, err)
	}

	// Failed schema refresh marks collection 'U' and subsequent success clears it back to 'N'.
	sched.SetDayCutRefreshFunc(func(_ context.Context, col *store.Collection, _ RunDateContext) store.DayCutTableResult {
		return store.DayCutTableResult{Status: "failed", Error: "ddl error"}
	})
	_, _ = sched.RunDayCutRefresh(ctx, store.DayCutTriggerManual, roundTime)
	colAfterFail, _ := st.GetCollection(ctx, "c-active")
	if colAfterFail.CollectionStatus != store.CollectionStatusWaitSchema {
		t.Fatalf("expected collection marked U after failed refresh, got %s", colAfterFail.CollectionStatus)
	}
	if _, err := sched.TriggerCollection(ctx, "c-active", store.TriggerSchedule, "2026-12-30", "", nil); err == nil {
		t.Fatalf("expected scheduled trigger refused for U collection")
	}
	sched.SetDayCutRefreshFunc(func(_ context.Context, col *store.Collection, _ RunDateContext) store.DayCutTableResult {
		return store.DayCutTableResult{Status: "unchanged", ContractOK: true}
	})
	_, _ = sched.RunDayCutRefresh(ctx, store.DayCutTriggerManual, roundTime)
	colAfterOK, _ := st.GetCollection(ctx, "c-active")
	if colAfterOK.CollectionStatus != store.CollectionStatusNotCollected {
		t.Fatalf("expected U cleared back to N after successful refresh, got %s", colAfterOK.CollectionStatus)
	}
}
