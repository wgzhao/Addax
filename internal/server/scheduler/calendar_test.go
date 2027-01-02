package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
)

type syncLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *syncLogBuffer) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Len()
}

func (b *syncLogBuffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}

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

func TestDayCutSkipsOffDaySchemaRefresh(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "daycut-offday.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer st.Close()

	sched := New(st, "", nil)
	defer sched.Close()

	_ = st.UpsertSysItem(ctx, &store.SysItem{DictCode: store.DictCodeSystemConfig, ItemKey: store.SettingTimezone, ItemValue: "Asia/Shanghai", UpdatedAt: 1})
	_ = st.UpsertSysItem(ctx, &store.SysItem{DictCode: store.DictCodeSystemConfig, ItemKey: store.SettingSwitchTime, ItemValue: "16:30", UpdatedAt: 1})
	// Cover Fri 2026-12-25 and Mon 2026-12-28 so Sat 2026-12-26 is ReasonNotBusinessDay.
	for _, d := range []string{"20261225", "20261228"} {
		_ = st.UpsertSysItem(ctx, &store.SysItem{DictCode: store.DictCodeTradeDay, ItemKey: d, ItemValue: d, UpdatedAt: 1})
		_ = st.UpsertSysItem(ctx, &store.SysItem{DictCode: store.DictCodeWorkDay, ItemKey: d, ItemValue: d, UpdatedAt: 1})
	}
	sched.Calendar().Invalidate()

	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "s-nat", Name: "nat", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: 1, UpdatedAt: 1})
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "s-trade", Name: "trade", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: true, Calendar: CalendarTradeDay, CreatedAt: 1, UpdatedAt: 1})
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "s-work", Name: "work", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: true, Calendar: CalendarWorkDay, CreatedAt: 1, UpdatedAt: 1})

	_ = st.CreateCollection(ctx, &store.Collection{ID: "c-nat", Name: "nat", SourceID: "s-nat", SourceTable: "t1", SchemaMode: store.SchemaModeManaged, CollectionStatus: store.CollectionStatusCollected, CreatedAt: 1, UpdatedAt: 1})
	_ = st.CreateCollection(ctx, &store.Collection{ID: "c-trade", Name: "trade", SourceID: "s-trade", SourceTable: "t2", SchemaMode: store.SchemaModeManaged, CollectionStatus: store.CollectionStatusCollected, CreatedAt: 1, UpdatedAt: 1})
	_ = st.CreateCollection(ctx, &store.Collection{ID: "c-work", Name: "work", SourceID: "s-work", SourceTable: "t3", SchemaMode: store.SchemaModeManaged, CollectionStatus: store.CollectionStatusFailed, CreatedAt: 1, UpdatedAt: 1})

	var called []string
	sched.SetDayCutRefreshFunc(func(_ context.Context, col *store.Collection, _ RunDateContext) store.DayCutTableResult {
		called = append(called, col.ID)
		if col.ID != "c-nat" {
			return store.DayCutTableResult{Status: "failed", Error: "weekend maintenance"}
		}
		return store.DayCutTableResult{Status: "unchanged", ContractOK: true}
	})

	loc, _ := time.LoadLocation("Asia/Shanghai")
	satCut := time.Date(2026, 12, 26, 16, 30, 5, 0, loc)
	run, err := sched.RunDayCutRefresh(ctx, store.DayCutTriggerSchedule, satCut)
	if err != nil {
		t.Fatalf("scheduled sat day-cut: %v", err)
	}
	if run.Status != store.DayCutStatusSuccess || run.TablesTotal != 3 || run.TablesRefreshed != 1 || run.TablesSkipped != 2 || run.TablesFailed != 0 {
		t.Fatalf("unexpected sat day-cut summary: %+v", run)
	}
	if len(called) != 1 || called[0] != "c-nat" {
		t.Fatalf("expected only c-nat refreshed on Saturday, got %v", called)
	}
	cNat, _ := st.GetCollection(ctx, "c-nat")
	cTrade, _ := st.GetCollection(ctx, "c-trade")
	cWork, _ := st.GetCollection(ctx, "c-work")
	if cNat.CollectionStatus != store.CollectionStatusNotCollected {
		t.Fatalf("expected c-nat reset to N, got %s", cNat.CollectionStatus)
	}
	if cTrade.CollectionStatus != store.CollectionStatusCollected {
		t.Fatalf("expected c-trade to stay Y (not reset or marked U), got %s", cTrade.CollectionStatus)
	}
	if cWork.CollectionStatus != store.CollectionStatusFailed {
		t.Fatalf("expected c-work to stay E (not reset or marked U), got %s", cWork.CollectionStatus)
	}

	// Manual trigger still refreshes non-business-day tables when operators ask for it.
	called = nil
	_, err = sched.RunDayCutRefresh(ctx, store.DayCutTriggerManual, satCut)
	if err != nil {
		t.Fatalf("manual sat day-cut: %v", err)
	}
	if len(called) != 3 {
		t.Fatalf("expected manual day-cut to refresh all 3 tables, got %v", called)
	}
	cTradeAfterManual, _ := st.GetCollection(ctx, "c-trade")
	if cTradeAfterManual.CollectionStatus != store.CollectionStatusWaitSchema {
		t.Fatalf("expected manual failed refresh on c-trade to mark U, got %s", cTradeAfterManual.CollectionStatus)
	}

	// Expired calendar (2026-12-30 > 2026-12-28) must NOT be skipped on auto day-cut.
	called = nil
	expiredCut := time.Date(2026, 12, 30, 16, 30, 5, 0, loc)
	expRun, err := sched.RunDayCutRefresh(ctx, store.DayCutTriggerSchedule, expiredCut)
	if err != nil {
		t.Fatalf("expired day-cut: %v", err)
	}
	if len(called) != 3 || expRun.TablesSkipped != 0 {
		t.Fatalf("expired calendar must not be treated as off-day, called=%v skipped=%d", called, expRun.TablesSkipped)
	}
}

func TestDayCutRescheduleAndLogs(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "reschedule.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer st.Close()

	var logBuf syncLogBuffer
	logger := log.New(&logBuf, "", 0)
	sched := New(st, "", logger)
	defer sched.Close()

	// Seed a fixed timezone and an initial SWITCH_TIME=15:00.
	_ = st.UpsertSysItem(ctx, &store.SysItem{DictCode: store.DictCodeSystemConfig, ItemKey: store.SettingTimezone, ItemValue: "Asia/Shanghai", UpdatedAt: 1})
	_ = st.UpsertSysItem(ctx, &store.SysItem{DictCode: store.DictCodeSystemConfig, ItemKey: store.SettingSwitchTime, ItemValue: "15:00", UpdatedAt: 1})
	sched.Calendar().Invalidate()

	loc := sched.Calendar().Location(ctx)
	bizDate := "2026-12-30"
	dayStart := time.Date(2026, 12, 30, 0, 0, 0, 0, loc)

	// 1. Simulate a succeeded day-cut run at 15:00:05.
	if err := st.CreateDayCutRun(ctx, &store.DayCutRun{
		ID:          "dc-1500",
		BizDate:     bizDate,
		TriggerType: store.DayCutTriggerSchedule,
		Status:      store.DayCutStatusSuccess,
		Stage:       "DONE",
		StartedAt:   dayStart.Add(15*time.Hour + 5*time.Second).UnixMilli(),
		FinishedAt:  dayStart.Add(15*time.Hour + 10*time.Second).UnixMilli(),
	}); err != nil {
		t.Fatalf("create 15:00 run: %v", err)
	}

	// Simulate exhausted retry state from before the reschedule.
	sched.dayCutStateMu.Lock()
	sched.dayCutLastFailedDate = bizDate
	sched.dayCutRetryCount = 1
	sched.dayCutNextRetryAt = time.Time{}
	sched.dayCutStateMu.Unlock()

	// 2. Unchanged reschedule must be a no-op (no log, retry state untouched).
	sched.rescheduleDayCutAt(ctx, "15:00", "Asia/Shanghai", dayStart.Add(15*time.Hour+30*time.Minute))
	if logBuf.Len() != 0 {
		t.Fatalf("expected no log for unchanged switch time, got: %s", logBuf.String())
	}

	// 3. Move SWITCH_TIME forward to 16:00 while now=15:30.
	_ = st.UpsertSysItem(ctx, &store.SysItem{DictCode: store.DictCodeSystemConfig, ItemKey: store.SettingSwitchTime, ItemValue: "16:00", UpdatedAt: 2})
	sched.rescheduleDayCutAt(ctx, "15:00", "Asia/Shanghai", dayStart.Add(15*time.Hour+30*time.Minute))
	out := logBuf.String()
	for _, want := range []string{
		"INFO: rescheduling day-cut schema refresh trigger (switchTime: 15:00 -> 16:00",
		"INFO: scheduling day-cut refresh at 16:00 (cron: 0 0 16 * * *",
		"earlier day-cut run succeeded at 15:00:05",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("expected %q in reschedule log, got:\n%s", want, out)
		}
	}
	sched.dayCutStateMu.Lock()
	if sched.dayCutLastFailedDate != "" || sched.dayCutRetryCount != 0 || !sched.dayCutNextRetryAt.IsZero() {
		sched.dayCutStateMu.Unlock()
		t.Fatalf("expected retry state reset on reschedule")
	}
	sched.dayCutStateMu.Unlock()

	// 4. At 16:00:05, MaybeRunScheduledDayCut MUST trigger despite the earlier 15:00 run.
	triggered := make(chan string, 1)
	sched.SetDayCutRefreshFunc(func(_ context.Context, col *store.Collection, _ RunDateContext) store.DayCutTableResult {
		return store.DayCutTableResult{Status: "unchanged", ContractOK: true}
	})
	sched.SetDayCutOutcomeHook(func(_ context.Context, run *store.DayCutRun) {
		triggered <- run.TriggerType
	})
	sched.MaybeRunScheduledDayCut(ctx, dayStart.Add(16*time.Hour+5*time.Second))
	select {
	case tr := <-triggered:
		if tr != store.DayCutTriggerSchedule {
			t.Fatalf("expected schedule trigger at rescheduled time, got %s", tr)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("expected rescheduled day-cut refresh to trigger at 16:00:05")
	}

	// 5. Subsequent tick at 16:00:20 must NOT re-trigger (the new run started after 16:00:00).
	sched.MaybeRunScheduledDayCut(ctx, dayStart.Add(16*time.Hour+20*time.Second))
	select {
	case tr := <-triggered:
		t.Fatalf("expected no duplicate trigger after rescheduled run succeeded, got %s", tr)
	case <-time.After(150 * time.Millisecond):
	}

	// 6. Move SWITCH_TIME backward to 15:30 when latest succeeded run started after 15:30.
	logBuf.Reset()
	_ = st.UpsertSysItem(ctx, &store.SysItem{DictCode: store.DictCodeSystemConfig, ItemKey: store.SettingSwitchTime, ItemValue: "15:30", UpdatedAt: 3})
	sched.rescheduleDayCutAt(ctx, "16:00", "Asia/Shanghai", dayStart.Add(16*time.Hour+30*time.Minute))
	if !strings.Contains(logBuf.String(), "WARN: updated day-cut time 15:30 has already passed") ||
		!strings.Contains(logBuf.String(), "skipping today and taking effect tomorrow") {
		t.Fatalf("expected WARN skip log when moving SWITCH_TIME behind succeeded run, got:\n%s", logBuf.String())
	}

	// 7. Move SWITCH_TIME to a past time with no run since that time (catch-up expected).
	// Use a fresh date with no runs yet.
	logBuf.Reset()
	nextDay := dayStart.AddDate(0, 0, 1)
	_ = st.UpsertSysItem(ctx, &store.SysItem{DictCode: store.DictCodeSystemConfig, ItemKey: store.SettingSwitchTime, ItemValue: "14:00", UpdatedAt: 4})
	sched.rescheduleDayCutAt(ctx, "15:30", "Asia/Shanghai", nextDay.Add(14*time.Hour+10*time.Minute))
	if !strings.Contains(logBuf.String(), "catch-up day-cut refresh will trigger on the next scheduler tick") {
		t.Fatalf("expected WARN catch-up log when new SWITCH_TIME already passed with no run, got:\n%s", logBuf.String())
	}

	// 8. RescheduleDayCut must never block on an in-flight day-cut refresh holding dayCutMu.
	sched.dayCutMu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = st.UpsertSysItem(ctx, &store.SysItem{DictCode: store.DictCodeSystemConfig, ItemKey: store.SettingSwitchTime, ItemValue: "17:00", UpdatedAt: 5})
		sched.rescheduleDayCutAt(ctx, "14:00", "Asia/Shanghai", nextDay.Add(15*time.Hour))
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		sched.dayCutMu.Unlock()
		t.Fatalf("rescheduleDayCutAt blocked on dayCutMu")
	}
	sched.dayCutMu.Unlock()
}

func TestManualDayCutBeforeSwitchTimeDoesNotSuppressScheduled(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "manual-before-switch.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer st.Close()

	sched := New(st, "", nil)
	defer sched.Close()

	_ = st.UpsertSysItem(ctx, &store.SysItem{DictCode: store.DictCodeSystemConfig, ItemKey: store.SettingTimezone, ItemValue: "Asia/Shanghai", UpdatedAt: 1})
	_ = st.UpsertSysItem(ctx, &store.SysItem{DictCode: store.DictCodeSystemConfig, ItemKey: store.SettingSwitchTime, ItemValue: "16:30", UpdatedAt: 1})
	sched.Calendar().Invalidate()

	loc := sched.Calendar().Location(ctx)
	bizDate := "2026-12-30"
	dayStart := time.Date(2026, 12, 30, 0, 0, 0, 0, loc)

	// Manual run succeeded at 10:00:00 (before 16:30).
	if err := st.CreateDayCutRun(ctx, &store.DayCutRun{
		ID:          "dc-manual-1000",
		BizDate:     bizDate,
		TriggerType: store.DayCutTriggerManual,
		Status:      store.DayCutStatusSuccess,
		Stage:       "DONE",
		StartedAt:   dayStart.Add(10 * time.Hour).UnixMilli(),
		FinishedAt:  dayStart.Add(10*time.Hour + 5*time.Second).UnixMilli(),
	}); err != nil {
		t.Fatalf("create manual run: %v", err)
	}

	triggered := make(chan string, 1)
	sched.SetDayCutRefreshFunc(func(_ context.Context, col *store.Collection, _ RunDateContext) store.DayCutTableResult {
		return store.DayCutTableResult{Status: "unchanged", ContractOK: true}
	})
	sched.SetDayCutOutcomeHook(func(_ context.Context, run *store.DayCutRun) {
		triggered <- run.TriggerType
	})
	sched.MaybeRunScheduledDayCut(ctx, dayStart.Add(16*time.Hour+30*time.Minute+5*time.Second))
	select {
	case tr := <-triggered:
		if tr != store.DayCutTriggerSchedule {
			t.Fatalf("expected scheduled run at 16:30 after morning manual run, got %s", tr)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("expected scheduled day-cut refresh at 16:30 to fire despite morning manual run")
	}
}
