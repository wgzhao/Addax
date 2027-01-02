package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/workerproto"
)

func TestDashboardSummaryAPI(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "dash.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer st.Close()
	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test"})

	nowMs := time.Now().UnixMilli()
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "s1", Name: "src", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: nowMs, UpdatedAt: nowMs})
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "s-off", Name: "src-disabled", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: false, CreatedAt: nowMs, UpdatedAt: nowMs})
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "t1", Name: "dst", Plugin: "hdfswriter", Kind: "writer", Config: json.RawMessage(`{}`), Enabled: false, CreatedAt: nowMs, UpdatedAt: nowMs})

	_ = st.CreateCollection(ctx, &store.Collection{ID: "c1", Name: "c1", SourceID: "s1", SourceTable: "a", TargetTable: "a", CollectionStatus: store.CollectionStatusCollected, CreatedAt: nowMs, UpdatedAt: nowMs})
	_ = st.CreateCollection(ctx, &store.Collection{ID: "c2", Name: "c2", SourceID: "s1", SourceTable: "b", TargetTable: "b", Paused: true, CollectionStatus: store.CollectionStatusNotCollected, CreatedAt: nowMs, UpdatedAt: nowMs})
	_ = st.CreateCollection(ctx, &store.Collection{ID: "c3", Name: "c3", SourceID: "s1", SourceTable: "c", TargetTable: "c", RetiredAt: nowMs, CreatedAt: nowMs, UpdatedAt: nowMs})
	// Collection on a disabled source must stay outside eligible/sourceRatios/collectible byStatus.
	_ = st.CreateCollection(ctx, &store.Collection{ID: "c4", Name: "c4", SourceID: "s-off", SourceTable: "d", TargetTable: "d", CollectionStatus: store.CollectionStatusFailed, CreatedAt: nowMs, UpdatedAt: nowMs})

	_ = st.CreateExecution(ctx, &store.Execution{ID: "e1", JobID: "c1", JobName: "c1", CollectionID: "c1", Status: workerproto.StatusSucceeded, TotalRows: 100, TotalBytes: 2048, JobSnapshot: json.RawMessage(`{"huge":true}`), CreatedAt: nowMs})
	_ = st.CreateExecution(ctx, &store.Execution{ID: "e2", JobID: "c1", JobName: "c1", CollectionID: "c1", Status: workerproto.StatusFailed, CreatedAt: nowMs})

	_ = st.CreateFailureFact(ctx, &store.FailureFact{ID: "f1", CollectionID: "c1", Stage: "EXECUTION", Category: "NETWORK", Fingerprint: "fp-net", Summary: "timeout", CreatedAt: nowMs})
	_ = st.CreateFailureFact(ctx, &store.FailureFact{ID: "f2", CollectionID: "c1", Stage: "EXECUTION", Category: "NETWORK", Fingerprint: "fp-net", Summary: "timeout", CreatedAt: nowMs})

	req := httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/summary", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	var body struct {
		DataSources struct {
			Readers  int `json:"readers"`
			Writers  int `json:"writers"`
			Disabled int `json:"disabled"`
		} `json:"datasources"`
		Collections struct {
			Total           int            `json:"total"`
			Active          int            `json:"active"`
			Eligible        int            `json:"eligible"`
			Paused          int            `json:"paused"`
			SourceDisabled  int            `json:"sourceDisabled"`
			OffDay          int            `json:"offDay"`
			OffDayFailed    int            `json:"offDayFailed"`
			CalendarExpired int            `json:"calendarExpired"`
			Retired         int            `json:"retired"`
			CompletionRate  float64        `json:"completionRate"`
			ByStatus        map[string]int `json:"byStatus"`
		} `json:"collections"`
		SourceRatios []dashboardSourceRatio `json:"sourceRatios"`
		Executions7d struct {
			Total       int     `json:"total"`
			Succeeded   int     `json:"succeeded"`
			Failed      int     `json:"failed"`
			SuccessRate float64 `json:"successRate"`
			TotalRows   int64   `json:"totalRows"`
			Trend       []any   `json:"trend"`
		} `json:"executions7d"`
		TopFailures      []store.FailureAggregate `json:"topFailures"`
		RecentExecutions []store.Execution        `json:"recentExecutions"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if body.DataSources.Readers != 2 || body.DataSources.Writers != 1 || body.DataSources.Disabled != 2 {
		t.Fatalf("unexpected datasources: %+v", body.DataSources)
	}
	if body.Collections.Total != 4 || body.Collections.Active != 3 || body.Collections.Eligible != 1 || body.Collections.Paused != 1 || body.Collections.SourceDisabled != 1 || body.Collections.Retired != 1 {
		t.Fatalf("unexpected collections: %+v", body.Collections)
	}
	if body.Collections.CompletionRate != 100.0 {
		t.Fatalf("expected completionRate=100.0 (excluding paused & disabled source), got %v", body.Collections.CompletionRate)
	}
	if body.Collections.ByStatus["Y"] != 1 || body.Collections.ByStatus["E"] != 0 {
		t.Fatalf("unexpected byStatus: %+v", body.Collections.ByStatus)
	}
	if _, hasX := body.Collections.ByStatus["X"]; hasX {
		t.Fatalf("byStatus must not contain legacy X key: %+v", body.Collections.ByStatus)
	}
	if len(body.SourceRatios) != 1 || body.SourceRatios[0].SourceID != "s1" || body.SourceRatios[0].CompletionRate != 100.0 {
		t.Fatalf("expected only enabled source s1 at 100%% in sourceRatios, got %+v", body.SourceRatios)
	}
	if body.Executions7d.Total != 2 || body.Executions7d.SuccessRate != 50 || body.Executions7d.TotalRows != 100 || len(body.Executions7d.Trend) != 7 {
		t.Fatalf("unexpected executions7d: %+v", body.Executions7d)
	}
	if len(body.TopFailures) != 1 || body.TopFailures[0].Fingerprint != "fp-net" || body.TopFailures[0].Count != 2 {
		t.Fatalf("unexpected topFailures: %+v", body.TopFailures)
	}
	if len(body.RecentExecutions) != 2 || len(body.RecentExecutions[0].JobSnapshot) != 0 {
		t.Fatalf("expected snapshots stripped from recentExecutions: %+v", body.RecentExecutions)
	}
}

func TestDashboardAnalyticsDedupAndNo500Cap(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "dash-analytics.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer st.Close()
	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test"})

	now := time.Now()
	nowMs := now.UnixMilli()
	today := now.Format("2006-01-02")

	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "s1", Name: "src-a", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: nowMs, UpdatedAt: nowMs})
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "s2", Name: "src-b", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: nowMs, UpdatedAt: nowMs})

	// s1 has 2/3 done -> 66.6% (floored, not rounded to 66.7%). s2 has 1/1 done -> 100%.
	_ = st.CreateCollection(ctx, &store.Collection{ID: "c1", Name: "a.t1", SourceID: "s1", SourceTable: "t1", TargetTable: "t1", CollectionStatus: store.CollectionStatusCollected, CreatedAt: nowMs, UpdatedAt: nowMs})
	_ = st.CreateCollection(ctx, &store.Collection{ID: "c2", Name: "a.t2", SourceID: "s1", SourceTable: "t2", TargetTable: "t2", CollectionStatus: store.CollectionStatusCollected, CreatedAt: nowMs, UpdatedAt: nowMs})
	_ = st.CreateCollection(ctx, &store.Collection{ID: "c3", Name: "a.t3", SourceID: "s1", SourceTable: "t3", TargetTable: "t3", CollectionStatus: store.CollectionStatusFailed, CreatedAt: nowMs, UpdatedAt: nowMs})
	_ = st.CreateCollection(ctx, &store.Collection{ID: "c4", Name: "b.t1", SourceID: "s2", SourceTable: "t1", TargetTable: "t1", CollectionStatus: store.CollectionStatusCollected, CreatedAt: nowMs, UpdatedAt: nowMs})

	// Same (c1, today) fails twice then succeeds -> deduped metrics see 1 success (500 rows, 40s);
	// topFailTables and hourlyPulse24h still see both failures and all 3 runs.
	_ = st.CreateExecution(ctx, &store.Execution{ID: "run-1", JobID: "c1", JobName: "a.t1", CollectionID: "c1", BizDate: today, Status: workerproto.StatusFailed, TotalRows: 100, CreatedAt: nowMs - 3000, FinishedAt: nowMs - 2500})
	_ = st.CreateExecution(ctx, &store.Execution{ID: "run-2", JobID: "c1", JobName: "a.t1", CollectionID: "c1", BizDate: today, Status: workerproto.StatusFailed, TotalRows: 100, CreatedAt: nowMs - 2000, FinishedAt: nowMs - 1500})
	_ = st.CreateExecution(ctx, &store.Execution{ID: "run-3", JobID: "c1", JobName: "a.t1", CollectionID: "c1", BizDate: today, Status: workerproto.StatusSucceeded, TotalRows: 500, FailedRows: 5, TotalBytes: 4096, CreatedAt: nowMs - 1000, StartedAt: nowMs - 41000, FinishedAt: nowMs - 1000})

	// Insert 520 distinct standalone succeeded executions (> old 500-row cap) to prove no truncation.
	for i := 0; i < 520; i++ {
		_ = st.CreateExecution(ctx, &store.Execution{
			ID:         "bulk-" + time.Duration(i).String(),
			JobID:      "standalone",
			JobName:    "bulk",
			Status:     workerproto.StatusSucceeded,
			TotalRows:  10,
			TotalBytes: 100,
			CreatedAt:  nowMs - 5000 - int64(i),
			StartedAt:  nowMs - 15000 - int64(i),
			FinishedAt: nowMs - 10000 - int64(i),
		})
	}

	// Verify summary counts all 521 deduped runs (520 bulk + 1 deduped c1) and floors sourceRatios.
	sumRec := httptest.NewRecorder()
	srv.ServeHTTP(sumRec, httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/summary?days=14", nil))
	if sumRec.Code != http.StatusOK {
		t.Fatalf("summary expected 200, got %d: %s", sumRec.Code, sumRec.Body.String())
	}
	var sumBody struct {
		WindowDays   int `json:"windowDays"`
		Executions7d struct {
			Total     int   `json:"total"`
			Succeeded int   `json:"succeeded"`
			Failed    int   `json:"failed"`
			Trend     []any `json:"trend"`
		} `json:"executions7d"`
		Cumulative struct {
			TotalBytes int64 `json:"totalBytes"`
			TotalRows  int64 `json:"totalRows"`
			TotalDays  int   `json:"totalDays"`
			TotalRuns  int   `json:"totalRuns"`
		} `json:"cumulative"`
		SourceRatios []dashboardSourceRatio `json:"sourceRatios"`
	}
	if err := json.Unmarshal(sumRec.Body.Bytes(), &sumBody); err != nil {
		t.Fatalf("decode summary: %v", err)
	}
	if sumBody.WindowDays != 14 || len(sumBody.Executions7d.Trend) != 14 {
		t.Fatalf("expected 14-day window, got %d / %d", sumBody.WindowDays, len(sumBody.Executions7d.Trend))
	}
	if sumBody.Executions7d.Total != 521 || sumBody.Executions7d.Succeeded != 521 || sumBody.Executions7d.Failed != 0 {
		t.Fatalf("expected 521 deduped succeeded runs (past 500 cap), got %+v", sumBody.Executions7d)
	}
	if sumBody.Cumulative.TotalBytes != 4096 || sumBody.Cumulative.TotalRows != 500 || sumBody.Cumulative.TotalDays != 1 || sumBody.Cumulative.TotalRuns != 1 {
		t.Fatalf("expected cumulative stats from deduped collection run only, got %+v", sumBody.Cumulative)
	}
	if len(sumBody.SourceRatios) != 2 || sumBody.SourceRatios[0].SourceID != "s1" || sumBody.SourceRatios[0].CompletionRate != 66.6 {
		t.Fatalf("expected s1 first with floored 66.6%%, got %+v", sumBody.SourceRatios)
	}

	// Verify analytics exposes real failure counts alongside deduped SLA & contribution.
	anRec := httptest.NewRecorder()
	srv.ServeHTTP(anRec, httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/analytics?days=30", nil))
	if anRec.Code != http.StatusOK {
		t.Fatalf("analytics expected 200, got %d: %s", anRec.Code, anRec.Body.String())
	}
	var anBody struct {
		TopFailTables      []dashboardFailTable          `json:"topFailTables"`
		SourceContribution []dashboardSourceContribution `json:"sourceContribution"`
		HourlyPulse24h     []dashboardHourlyPulse        `json:"hourlyPulse24h"`
		DurationStats      dashboardDurationStats        `json:"durationStats"`
		DurationHistogram  []dashboardHistogramBucket    `json:"durationHistogram"`
		SlowTopTables      []dashboardSlowTable          `json:"slowTopTables"`
	}
	if err := json.Unmarshal(anRec.Body.Bytes(), &anBody); err != nil {
		t.Fatalf("decode analytics: %v", err)
	}
	if len(anBody.TopFailTables) != 1 || anBody.TopFailTables[0].FailCount != 2 {
		t.Fatalf("expected non-deduped failCount=2 for a.t1, got %+v", anBody.TopFailTables)
	}
	if len(anBody.HourlyPulse24h) != 24 {
		t.Fatalf("expected 24 hourly pulse buckets, got %d", len(anBody.HourlyPulse24h))
	}
	if anBody.DurationStats.SampleCount != 521 || anBody.DurationStats.MaxSec != 40 {
		t.Fatalf("unexpected durationStats: %+v", anBody.DurationStats)
	}
	if len(anBody.SlowTopTables) == 0 || anBody.SlowTopTables[0].CollectionName != "a.t1" || anBody.SlowTopTables[0].AvgSec != 40 {
		t.Fatalf("expected a.t1 slowest with 40s, got %+v", anBody.SlowTopTables)
	}
	if len(anBody.DurationHistogram) != 6 {
		t.Fatalf("expected 6 histogram buckets, got %d", len(anBody.DurationHistogram))
	}
}

func TestDashboardSummaryCalendarEligibility(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "dash-cal.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer st.Close()
	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test"})

	// Configure timezone=Asia/Shanghai, switch=16:30.
	nowMs := time.Now().UnixMilli()
	_ = st.UpsertSysItem(ctx, &store.SysItem{DictCode: store.DictCodeSystemConfig, ItemKey: store.SettingTimezone, ItemValue: "Asia/Shanghai", UpdatedAt: nowMs})
	_ = st.UpsertSysItem(ctx, &store.SysItem{DictCode: store.DictCodeSystemConfig, ItemKey: store.SettingSwitchTime, ItemValue: "16:30", UpdatedAt: nowMs})
	// Friday 2026-12-25 is a WORK_DAY and TRADE_DAY; Saturday 2026-12-26 & Sunday 2026-12-27 are off.
	// Monday 2026-12-28 is covered so 2026-12-26/27 evaluate as ReasonNotBusinessDay (not expired).
	for _, d := range []string{"20261224", "20261225", "20261228"} {
		_ = st.UpsertSysItem(ctx, &store.SysItem{DictCode: store.DictCodeWorkDay, ItemKey: d, ItemValue: d, UpdatedAt: nowMs})
		_ = st.UpsertSysItem(ctx, &store.SysItem{DictCode: store.DictCodeTradeDay, ItemKey: d, ItemValue: d, UpdatedAt: nowMs})
	}
	sched.Calendar().Invalidate()

	loc, _ := time.LoadLocation("Asia/Shanghai")
	sourceNames := map[string]string{
		"s-nat":   "natural-src",
		"s-trade": "trade-src",
		"s-work":  "work-src",
		"s-off":   "disabled-src",
	}
	sourceCals := map[string]string{
		"s-nat":   "",
		"s-trade": scheduler.CalendarTradeDay,
		"s-work":  scheduler.CalendarWorkDay,
		"s-off":   "",
	}
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "s-nat", Name: "natural-src", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: nowMs, UpdatedAt: nowMs})
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "s-trade", Name: "trade-src", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: true, Calendar: scheduler.CalendarTradeDay, CreatedAt: nowMs, UpdatedAt: nowMs})
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "s-work", Name: "work-src", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: true, Calendar: scheduler.CalendarWorkDay, CreatedAt: nowMs, UpdatedAt: nowMs})
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "s-off", Name: "disabled-src", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: false, CreatedAt: nowMs, UpdatedAt: nowMs})

	// 6 total rows: 1 natural Y, 1 trade E (Fri unresolved failure), 1 work N, 1 paused X, 1 disabled source, 1 retired.
	_ = st.CreateCollection(ctx, &store.Collection{ID: "c-nat", Name: "nat", SourceID: "s-nat", SourceTable: "t1", TargetTable: "t1", CollectionStatus: store.CollectionStatusCollected, CreatedAt: nowMs, UpdatedAt: nowMs})
	_ = st.CreateCollection(ctx, &store.Collection{ID: "c-trade", Name: "trade", SourceID: "s-trade", SourceTable: "t2", TargetTable: "t2", CollectionStatus: store.CollectionStatusFailed, CreatedAt: nowMs, UpdatedAt: nowMs})
	_ = st.CreateCollection(ctx, &store.Collection{ID: "c-work", Name: "work", SourceID: "s-work", SourceTable: "t3", TargetTable: "t3", CollectionStatus: store.CollectionStatusNotCollected, CreatedAt: nowMs, UpdatedAt: nowMs})
	_ = st.CreateCollection(ctx, &store.Collection{ID: "c-paused", Name: "paused", SourceID: "s-nat", SourceTable: "t4", TargetTable: "t4", Paused: true, CollectionStatus: store.CollectionStatusNotCollected, CreatedAt: nowMs, UpdatedAt: nowMs})
	_ = st.CreateCollection(ctx, &store.Collection{ID: "c-disabled", Name: "dis", SourceID: "s-off", SourceTable: "t5", TargetTable: "t5", CollectionStatus: store.CollectionStatusNotCollected, CreatedAt: nowMs, UpdatedAt: nowMs})
	_ = st.CreateCollection(ctx, &store.Collection{ID: "c-retired", Name: "ret", SourceID: "s-nat", SourceTable: "t6", TargetTable: "t6", RetiredAt: nowMs, CreatedAt: nowMs, UpdatedAt: nowMs})

	// 1. Saturday 01:30 (< 16:30) belongs to Friday's business period: all 3 enabled unpaused tables are eligible.
	satBefore := time.Date(2026, 12, 26, 1, 30, 0, 0, loc)
	sum, ratios, err := srv.summarizeDashboardCollections(ctx, satBefore, sourceNames, sourceCals)
	if err != nil {
		t.Fatalf("satBefore: %v", err)
	}
	if sum.Total != 6 || sum.Active != 5 || sum.Eligible != 3 || sum.OffDay != 0 || sum.Paused != 1 || sum.SourceDisabled != 1 || sum.Retired != 1 {
		t.Fatalf("satBefore unexpected summary: %+v", sum)
	}
	if sum.CompletionRate != 33.3 || sum.ByStatus["E"] != 1 || sum.ByStatus["N"] != 1 || sum.ByStatus["Y"] != 1 {
		t.Fatalf("satBefore expected 1/3=33.3%%, got %+v", sum)
	}
	if len(ratios) != 3 {
		t.Fatalf("satBefore expected 3 due sources, got %+v", ratios)
	}

	// 2. Saturday 18:00 (>= 16:30) & Sunday 10:00/18:00: trade & work leave denominator; natural is 1/1 = 100%,
	// while the unresolved failure on trade-src stays surfaced via offDayFailed=1.
	for _, ts := range []time.Time{
		time.Date(2026, 12, 26, 18, 0, 0, 0, loc),
		time.Date(2026, 12, 27, 10, 0, 0, 0, loc),
		time.Date(2026, 12, 27, 18, 0, 0, 0, loc),
	} {
		sum, ratios, err = srv.summarizeDashboardCollections(ctx, ts, sourceNames, sourceCals)
		if err != nil {
			t.Fatalf("%v: %v", ts, err)
		}
		if sum.Total != 6 || sum.Eligible != 1 || sum.OffDay != 2 || sum.OffDayFailed != 1 || sum.CalendarExpired != 0 {
			t.Fatalf("%v unexpected summary: %+v", ts, sum)
		}
		if sum.CompletionRate != 100.0 || sum.ByStatus["Y"] != 1 || sum.ByStatus["E"] != 0 || sum.ByStatus["N"] != 0 {
			t.Fatalf("%v expected natural 1/1=100%%, got %+v", ts, sum)
		}
		if !ratios[0].DueToday || ratios[0].SourceID != "s-nat" || ratios[0].CompletionRate != 100.0 {
			t.Fatalf("%v expected s-nat due first, got %+v", ts, ratios)
		}
		if ratios[1].DueToday || ratios[1].SourceID != "s-trade" || ratios[1].OffDayFailed != 1 {
			t.Fatalf("%v expected s-trade off-day with offDayFailed=1 second, got %+v", ts, ratios)
		}
	}

	// 3. Past calendar coverage (2026-12-30 > maxCoveredDate 2026-12-28): MUST NOT disguise expired calendars as off-day.
	expired := time.Date(2026, 12, 30, 18, 0, 0, 0, loc)
	sum, _, err = srv.summarizeDashboardCollections(ctx, expired, sourceNames, sourceCals)
	if err != nil {
		t.Fatalf("expired: %v", err)
	}
	if sum.CalendarExpired != 2 || sum.OffDay != 0 || sum.Eligible != 3 {
		t.Fatalf("expired calendars must stay eligible/flagged, got %+v", sum)
	}
}
