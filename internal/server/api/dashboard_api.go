package api

import (
	"context"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/workerproto"
)

type dashboardDayPoint struct {
	Date      string `json:"date"`
	Total     int    `json:"total"`
	Succeeded int    `json:"succeeded"`
	Failed    int    `json:"failed"`
	Rows      int64  `json:"rows"`
	Bytes     int64  `json:"bytes"`
}

type dashboardSourceRatio struct {
	SourceID       string  `json:"sourceId"`
	SourceName     string  `json:"sourceName"`
	Calendar       string  `json:"calendar,omitempty"`
	DueToday       bool    `json:"dueToday"`
	Total          int     `json:"total"`
	Done           int     `json:"done"`
	Failed         int     `json:"failed"`
	Running        int     `json:"running"`
	Pending        int     `json:"pending"`
	OffDay         int     `json:"offDay,omitempty"`
	OffDayFailed   int     `json:"offDayFailed,omitempty"`
	OffDayRunning  int     `json:"offDayRunning,omitempty"`
	CompletionRate float64 `json:"completionRate"`
}

type dashboardCollectionsSummary struct {
	Total           int
	Active          int
	Eligible        int
	Paused          int
	SourceDisabled  int
	OffDay          int
	OffDayFailed    int
	OffDayRunning   int
	CalendarExpired int
	Retired         int
	CompletionRate  float64
	ByStatus        map[string]int
}

type dashboardSourceContribution struct {
	SourceID   string  `json:"sourceId"`
	SourceName string  `json:"sourceName"`
	Bytes      int64   `json:"bytes"`
	Rows       int64   `json:"rows"`
	Executions int     `json:"executions"`
	SharePct   float64 `json:"sharePct"`
}

type dashboardFailTable struct {
	CollectionID   string `json:"collectionId"`
	CollectionName string `json:"collectionName"`
	SourceName     string `json:"sourceName"`
	FailCount      int    `json:"failCount"`
	LastFailedAt   int64  `json:"lastFailedAt"`
}

type dashboardErrorRatePoint struct {
	Date         string  `json:"date"`
	TotalRows    int64   `json:"totalRows"`
	FailedRows   int64   `json:"failedRows"`
	ErrorRatePct float64 `json:"errorRatePct"`
}

type dashboardHourlyPulse struct {
	Hour      string `json:"hour"`
	Succeeded int    `json:"succeeded"`
	Failed    int    `json:"failed"`
	Running   int    `json:"running"`
	Total     int    `json:"total"`
}

type dashboardDurationStats struct {
	SampleCount int     `json:"sampleCount"`
	AvgSec      float64 `json:"avgSec"`
	P50Sec      float64 `json:"p50Sec"`
	P95Sec      float64 `json:"p95Sec"`
	MaxSec      float64 `json:"maxSec"`
}

type dashboardHistogramBucket struct {
	Label string `json:"label"`
	Count int    `json:"count"`
}

type dashboardSlowTable struct {
	CollectionID   string  `json:"collectionId"`
	CollectionName string  `json:"collectionName"`
	SourceName     string  `json:"sourceName"`
	AvgSec         float64 `json:"avgSec"`
	MaxSec         float64 `json:"maxSec"`
	AvgRows        int64   `json:"avgRows"`
	Runs           int     `json:"runs"`
}

func parseDashboardDays(raw string, def int) int {
	n, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || n <= 0 {
		return def
	}
	if n < 7 {
		return 7
	}
	if n > 30 {
		return 30
	}
	return n
}

func round1(v float64) float64 {
	return math.Round(v*10) / 10
}

// floorPercent floors incomplete ratios to one decimal so 99.96% never reads as 100.0%.
func floorPercent(done, total int) float64 {
	if total <= 0 {
		return 0
	}
	if done >= total {
		return 100.0
	}
	return math.Floor(float64(done)*1000/float64(total)) / 10
}

// dedupExecutionStats collapses repeated runs of the same (collection_id, biz_date)
// down to the latest execution so retries do not double-count rows, bytes, or SLA
// samples. Runs without a collection_id or biz_date are preserved individually.
func dedupExecutionStats(rows []store.ExecutionStatRow) []store.ExecutionStatRow {
	best := make(map[string]store.ExecutionStatRow, len(rows))
	out := make([]store.ExecutionStatRow, 0, len(rows))
	order := make([]string, 0, len(rows))

	for _, r := range rows {
		biz := strings.TrimSpace(r.BizDate)
		if r.CollectionID == "" || biz == "" {
			out = append(out, r)
			continue
		}
		key := r.CollectionID + "\x00" + biz
		prev, exists := best[key]
		if !exists {
			best[key] = r
			order = append(order, key)
			continue
		}
		prevTs := prev.FinishedAt
		if prevTs == 0 {
			prevTs = prev.CreatedAt
		}
		curTs := r.FinishedAt
		if curTs == 0 {
			curTs = r.CreatedAt
		}
		if curTs > prevTs || (curTs == prevTs && r.CreatedAt > prev.CreatedAt) {
			best[key] = r
		}
	}
	for _, key := range order {
		out = append(out, best[key])
	}
	return out
}

// summarizeDashboardCollections computes period-aware collection health metrics
// using BusinessPeriodDate(now) so non-business days (e.g. WORK_DAY / TRADE_DAY
// after Saturday cutover or on Sunday) leave the denominator while Saturday
// pre-cutover keeps Friday's business period. Expired calendars stay visible and
// are never disguised as off-days.
func (s *Server) summarizeDashboardCollections(
	ctx context.Context,
	now time.Time,
	sourceNames map[string]string,
	sourceCalendars map[string]string,
) (dashboardCollectionsSummary, []dashboardSourceRatio, error) {
	cal := s.scheduler.Calendar()
	periodDate := cal.BusinessPeriodDate(ctx, now)
	verdictCache := make(map[string]scheduler.CalendarVerdict, 3)
	evalCal := func(normCal string) scheduler.CalendarVerdict {
		if v, ok := verdictCache[normCal]; ok {
			return v
		}
		v := cal.Evaluate(ctx, normCal, periodDate)
		verdictCache[normCal] = v
		return v
	}

	summary := dashboardCollectionsSummary{
		ByStatus: map[string]int{
			store.CollectionStatusNotCollected: 0,
			store.CollectionStatusWaiting:      0,
			store.CollectionStatusRunning:      0,
			store.CollectionStatusCollected:    0,
			store.CollectionStatusFailed:       0,
			store.CollectionStatusWaitSchema:   0,
			store.CollectionStatusPaused:       0,
		},
	}

	cols, err := s.store.ListCollections(ctx, store.CollectionFilter{Scope: store.ScopeAll})
	if err != nil {
		return summary, nil, err
	}

	ratioMap := make(map[string]*dashboardSourceRatio)
	getRatio := func(sid string) *dashboardSourceRatio {
		if rm := ratioMap[sid]; rm != nil {
			return rm
		}
		name := sourceNames[sid]
		if name == "" {
			name = sid
		}
		rm := &dashboardSourceRatio{
			SourceID:   sid,
			SourceName: name,
			Calendar:   scheduler.NormalizeCalendar(sourceCalendars[sid]),
		}
		ratioMap[sid] = rm
		return rm
	}

	for _, c := range cols {
		summary.Total++
		if c.RetiredAt > 0 {
			summary.Retired++
			continue
		}
		summary.Active++
		if c.Paused {
			summary.Paused++
			summary.ByStatus[store.CollectionStatusPaused]++
			continue
		}
		if !c.SourceEnabled {
			summary.SourceDisabled++
			continue
		}

		st := strings.ToUpper(strings.TrimSpace(c.CollectionStatus))
		if st == "" {
			st = store.CollectionStatusNotCollected
		}

		effCal := strings.TrimSpace(c.Calendar)
		if effCal == "" {
			effCal = sourceCalendars[c.SourceID]
		}
		normCal := scheduler.NormalizeCalendar(effCal)
		verdict := evalCal(normCal)

		sid := strings.TrimSpace(c.SourceID)
		if verdict.Reason == scheduler.ReasonNotBusinessDay {
			summary.OffDay++
			if st == store.CollectionStatusFailed {
				summary.OffDayFailed++
			} else if st == store.CollectionStatusRunning || st == store.CollectionStatusWaiting {
				summary.OffDayRunning++
			}
			if sid != "" {
				rm := getRatio(sid)
				rm.OffDay++
				if st == store.CollectionStatusFailed {
					rm.OffDayFailed++
				} else if st == store.CollectionStatusRunning || st == store.CollectionStatusWaiting {
					rm.OffDayRunning++
				}
			}
			continue
		}

		if verdict.Reason == scheduler.ReasonCalendarExpired {
			summary.CalendarExpired++
		}
		summary.Eligible++
		summary.ByStatus[st]++

		if sid == "" {
			continue
		}
		rm := getRatio(sid)
		rm.DueToday = true
		rm.Total++
		switch st {
		case store.CollectionStatusCollected:
			rm.Done++
		case store.CollectionStatusFailed:
			rm.Failed++
		case store.CollectionStatusRunning, store.CollectionStatusWaiting:
			rm.Running++
		default:
			rm.Pending++
		}
	}

	summary.CompletionRate = floorPercent(summary.ByStatus[store.CollectionStatusCollected], summary.Eligible)

	sourceRatios := make([]dashboardSourceRatio, 0, len(ratioMap))
	for _, rm := range ratioMap {
		rm.CompletionRate = floorPercent(rm.Done, rm.Total)
		sourceRatios = append(sourceRatios, *rm)
	}
	sort.Slice(sourceRatios, func(i, j int) bool {
		// Due-today sources always precede off-day-only sources so inactive
		// calendars never mask or dilute incomplete sources.
		iDue := sourceRatios[i].Total > 0
		jDue := sourceRatios[j].Total > 0
		if iDue != jDue {
			return iDue
		}
		if iDue {
			if sourceRatios[i].CompletionRate != sourceRatios[j].CompletionRate {
				return sourceRatios[i].CompletionRate < sourceRatios[j].CompletionRate
			}
			if sourceRatios[i].Failed != sourceRatios[j].Failed {
				return sourceRatios[i].Failed > sourceRatios[j].Failed
			}
		} else {
			if sourceRatios[i].OffDayFailed != sourceRatios[j].OffDayFailed {
				return sourceRatios[i].OffDayFailed > sourceRatios[j].OffDayFailed
			}
			if sourceRatios[i].OffDayRunning != sourceRatios[j].OffDayRunning {
				return sourceRatios[i].OffDayRunning > sourceRatios[j].OffDayRunning
			}
		}
		return sourceRatios[i].SourceName < sourceRatios[j].SourceName
	})
	return summary, sourceRatios, nil
}

func (s *Server) handleDashboardSummary(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	now := time.Now()
	days := parseDashboardDays(r.URL.Query().Get("days"), 7)
	cal := s.scheduler.Calendar()
	loc := cal.Location(ctx)
	localNow := now.In(loc)
	switchTime, _, _ := cal.SwitchTime(ctx)
	periodDate := cal.BusinessPeriodDate(ctx, now).Format("2006-01-02")
	globalBizDate := cal.GlobalBizDate(ctx, now)

	// 1. Datasources
	var readers, writers, dsDisabled int
	sourceNames := make(map[string]string)
	sourceCalendars := make(map[string]string)
	if dss, err := s.store.ListDataSources(ctx); err == nil {
		for _, ds := range dss {
			sourceNames[ds.ID] = ds.Name
			sourceCalendars[ds.ID] = ds.Calendar
			if strings.EqualFold(ds.Kind, "writer") {
				writers++
			} else {
				readers++
			}
			if !ds.Enabled {
				dsDisabled++
			}
		}
	} else {
		s.logf("ERROR: dashboard summary failed to list datasources: %v", err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	// 2. Collections, period-aware daily status distribution & per-source completion ratios.
	colSummary, sourceRatios, err := s.summarizeDashboardCollections(ctx, now, sourceNames, sourceCalendars)
	if err != nil {
		s.logf("ERROR: dashboard summary failed to list collections: %v", err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	// 3. Workers (using effectiveSlots after NODE_WEIGHTS)
	workers := s.scheduler.ListWorkers()
	totalSlots, activeSlots := 0, 0
	for _, wk := range workers {
		slots := wk.EffectiveSlots
		if slots <= 0 {
			slots = wk.MaxSlots
		}
		totalSlots += slots
		activeSlots += wk.ActiveSlots
	}

	// 4. Open alerts
	openAlerts := 0
	if evs, err := s.store.ListAlertEvents(ctx, store.AlertStatusOpen, "", 200); err == nil {
		openAlerts = len(evs)
	}

	// 5. Build N-day trend window in the configured business timezone without a 500-row cap.
	today := time.Date(localNow.Year(), localNow.Month(), localNow.Day(), 0, 0, 0, 0, loc)
	windowStart := today.AddDate(0, 0, -(days - 1))
	windowStartMs := windowStart.UnixMilli()

	trendMap := make(map[string]*dashboardDayPoint, days)
	trend := make([]dashboardDayPoint, 0, days)
	for i := 0; i < days; i++ {
		d := windowStart.AddDate(0, 0, i).Format("2006-01-02")
		trendMap[d] = &dashboardDayPoint{Date: d}
	}

	rawStats, err := s.store.ListExecutionStatsSince(ctx, windowStartMs)
	if err != nil {
		s.logf("ERROR: dashboard summary failed to query execution stats: %v", err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	stats := dedupExecutionStats(rawStats)

	var execTotal, execSucceeded, execFailed, execRunning, execCancelled int
	var totalRows, totalBytes int64
	for _, ex := range stats {
		dayKey := strings.TrimSpace(ex.BizDate)
		pt := trendMap[dayKey]
		if pt == nil {
			dayKey = time.UnixMilli(ex.CreatedAt).In(loc).Format("2006-01-02")
			pt = trendMap[dayKey]
		}
		execTotal++
		totalRows += ex.TotalRows
		totalBytes += ex.TotalBytes
		if pt != nil {
			pt.Total++
			pt.Rows += ex.TotalRows
			pt.Bytes += ex.TotalBytes
		}
		switch strings.ToLower(ex.Status) {
		case workerproto.StatusSucceeded:
			execSucceeded++
			if pt != nil {
				pt.Succeeded++
			}
		case workerproto.StatusFailed:
			execFailed++
			if pt != nil {
				pt.Failed++
			}
		case workerproto.StatusRunning, workerproto.StatusDispatched, workerproto.StatusPending:
			execRunning++
		case workerproto.StatusCancelled:
			execCancelled++
		}
	}
	for i := 0; i < days; i++ {
		d := windowStart.AddDate(0, 0, i).Format("2006-01-02")
		trend = append(trend, *trendMap[d])
	}

	recent := make([]store.Execution, 0, 5)
	if execs, err := s.store.ListExecutions(ctx, "", 5); err == nil {
		for _, ex := range execs {
			cp := ex
			cp.JobSnapshot = nil
			cp.DefinitionSnapshot = nil
			recent = append(recent, cp)
		}
	}

	finished := execSucceeded + execFailed
	successRate := 0.0
	if finished > 0 {
		successRate = round1(float64(execSucceeded) * 100 / float64(finished))
	}

	// 5.5. Cumulative all-time succeeded collection stats (deduped by collection_id, biz_date).
	cumulative, err := s.store.GetCumulativeExecutionStats(ctx)
	if err != nil {
		s.logf("ERROR: dashboard summary failed to query cumulative stats: %v", err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	// 6. Top 5 failure fingerprints over the selected window.
	topFailures, _ := s.store.AggregateFailureFacts(ctx, store.FailureFilter{
		SinceMs: windowStartMs,
		Limit:   20,
	})
	sort.Slice(topFailures, func(i, j int) bool {
		if topFailures[i].Count != topFailures[j].Count {
			return topFailures[i].Count > topFailures[j].Count
		}
		return topFailures[i].LastSeenAt > topFailures[j].LastSeenAt
	})
	if len(topFailures) > 5 {
		topFailures = topFailures[:5]
	}

	// 7. Calendar warnings
	var calWarnings []string
	for _, calName := range []string{scheduler.CalendarWorkDay, scheduler.CalendarTradeDay} {
		if wmsg := cal.CoverageWarning(ctx, calName, now); wmsg != "" {
			calWarnings = append(calWarnings, wmsg)
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"generatedAt": now.UnixMilli(),
		"version":     s.opts.Version,
		"uptimeSec":   int64(time.Since(s.startedAt).Seconds()),
		"authEnabled": s.opts.AuthEnabled,
		"windowDays":  days,
		"datasources": map[string]any{
			"readers":  readers,
			"writers":  writers,
			"disabled": dsDisabled,
		},
		"collections": map[string]any{
			"total":           colSummary.Total,
			"active":          colSummary.Active,
			"eligible":        colSummary.Eligible,
			"paused":          colSummary.Paused,
			"sourceDisabled":  colSummary.SourceDisabled,
			"offDay":          colSummary.OffDay,
			"offDayFailed":    colSummary.OffDayFailed,
			"offDayRunning":   colSummary.OffDayRunning,
			"calendarExpired": colSummary.CalendarExpired,
			"retired":         colSummary.Retired,
			"completionRate":  colSummary.CompletionRate,
			"byStatus":        colSummary.ByStatus,
		},
		"workers": map[string]any{
			"online":      len(workers),
			"totalSlots":  totalSlots,
			"activeSlots": activeSlots,
		},
		"alerts": map[string]any{
			"open": openAlerts,
		},
		"dayCut": map[string]any{
			"switchTime":       switchTime,
			"timezone":         loc.String(),
			"periodDate":       periodDate,
			"globalBizDate":    globalBizDate,
			"calendarWarnings": calWarnings,
		},
		"executions7d": map[string]any{
			"total":       execTotal,
			"succeeded":   execSucceeded,
			"failed":      execFailed,
			"running":     execRunning,
			"cancelled":   execCancelled,
			"successRate": successRate,
			"totalRows":   totalRows,
			"totalBytes":  totalBytes,
			"trend":       trend,
		},
		"cumulative":       cumulative,
		"sourceRatios":     sourceRatios,
		"topFailures":      topFailures,
		"recentExecutions": recent,
	})
}

func (s *Server) handleDashboardAnalytics(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	now := time.Now()
	days := parseDashboardDays(r.URL.Query().Get("days"), 30)
	cal := s.scheduler.Calendar()
	loc := cal.Location(ctx)
	localNow := now.In(loc)

	sourceNames := make(map[string]string)
	if dss, err := s.store.ListDataSources(ctx); err == nil {
		for _, ds := range dss {
			sourceNames[ds.ID] = ds.Name
		}
	}

	colByID := make(map[string]store.Collection)
	if cols, err := s.store.ListCollections(ctx, store.CollectionFilter{Scope: store.ScopeAll}); err == nil {
		for _, c := range cols {
			colByID[c.ID] = c
		}
	}

	today := time.Date(localNow.Year(), localNow.Month(), localNow.Day(), 0, 0, 0, 0, loc)
	windowStart := today.AddDate(0, 0, -(days - 1))
	windowStartMs := windowStart.UnixMilli()

	pulseStart := time.Date(localNow.Year(), localNow.Month(), localNow.Day(), localNow.Hour(), 0, 0, 0, loc).Add(-23 * time.Hour)
	pulseStartMs := pulseStart.UnixMilli()

	querySinceMs := windowStartMs
	if pulseStartMs < querySinceMs {
		querySinceMs = pulseStartMs
	}

	rawStats, err := s.store.ListExecutionStatsSince(ctx, querySinceMs)
	if err != nil {
		s.logf("ERROR: dashboard analytics failed to query execution stats: %v", err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	// Non-deduplicated metrics: real failure count & hourly execution pulse.
	failByCol := make(map[string]*dashboardFailTable)
	pulseBuckets := make([]dashboardHourlyPulse, 24)
	pulseIndex := make(map[int64]int, 24)
	for i := 0; i < 24; i++ {
		ts := pulseStart.Add(time.Duration(i) * time.Hour)
		pulseBuckets[i] = dashboardHourlyPulse{Hour: ts.Format("15:00")}
		pulseIndex[ts.Unix()/3600] = i
	}

	windowRaw := make([]store.ExecutionStatRow, 0, len(rawStats))
	for _, ex := range rawStats {
		if ex.CreatedAt >= pulseStartMs {
			t := time.UnixMilli(ex.CreatedAt).In(loc)
			hourKey := time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), 0, 0, 0, loc).Unix() / 3600
			if idx, ok := pulseIndex[hourKey]; ok {
				pulseBuckets[idx].Total++
				switch strings.ToLower(ex.Status) {
				case workerproto.StatusSucceeded:
					pulseBuckets[idx].Succeeded++
				case workerproto.StatusFailed:
					pulseBuckets[idx].Failed++
				case workerproto.StatusRunning, workerproto.StatusDispatched, workerproto.StatusPending:
					pulseBuckets[idx].Running++
				}
			}
		}
		if ex.CreatedAt < windowStartMs {
			continue
		}
		windowRaw = append(windowRaw, ex)

		if strings.EqualFold(ex.Status, workerproto.StatusFailed) {
			key := ex.CollectionID
			if key == "" {
				key = "job:" + ex.JobName
			}
			ft := failByCol[key]
			if ft == nil {
				colName := ex.JobName
				srcName := ""
				if c, ok := colByID[ex.CollectionID]; ok {
					colName = c.Name
					srcName = sourceNames[c.SourceID]
				}
				ft = &dashboardFailTable{
					CollectionID:   ex.CollectionID,
					CollectionName: colName,
					SourceName:     srcName,
				}
				failByCol[key] = ft
			}
			ft.FailCount++
			ts := ex.FinishedAt
			if ts == 0 {
				ts = ex.CreatedAt
			}
			if ts > ft.LastFailedAt {
				ft.LastFailedAt = ts
			}
		}
	}

	topFailTables := make([]dashboardFailTable, 0, len(failByCol))
	for _, ft := range failByCol {
		topFailTables = append(topFailTables, *ft)
	}
	sort.Slice(topFailTables, func(i, j int) bool {
		if topFailTables[i].FailCount != topFailTables[j].FailCount {
			return topFailTables[i].FailCount > topFailTables[j].FailCount
		}
		return topFailTables[i].LastFailedAt > topFailTables[j].LastFailedAt
	})
	if len(topFailTables) > 10 {
		topFailTables = topFailTables[:10]
	}

	// Deduplicated metrics: source contribution, error rate trend, SLA duration & slow tables.
	deduped := dedupExecutionStats(windowRaw)

	errDayMap := make(map[string]*dashboardErrorRatePoint, days)
	for i := 0; i < days; i++ {
		d := windowStart.AddDate(0, 0, i).Format("2006-01-02")
		errDayMap[d] = &dashboardErrorRatePoint{Date: d}
	}

	contribMap := make(map[string]*dashboardSourceContribution)
	var grandBytes int64

	type slowAccum struct {
		colID    string
		colName  string
		srcName  string
		totalSec float64
		maxSec   float64
		totalRow int64
		runs     int
	}
	slowMap := make(map[string]*slowAccum)
	durations := make([]float64, 0, len(deduped))
	histLabels := []string{"< 10s", "10–30s", "30s–1m", "1–5m", "5–15m", "> 15m"}
	histCounts := make([]int, len(histLabels))

	for _, ex := range deduped {
		dayKey := strings.TrimSpace(ex.BizDate)
		ep := errDayMap[dayKey]
		if ep == nil {
			dayKey = time.UnixMilli(ex.CreatedAt).In(loc).Format("2006-01-02")
			ep = errDayMap[dayKey]
		}
		if ep != nil {
			ep.TotalRows += ex.TotalRows
			ep.FailedRows += ex.FailedRows
		}

		sid := "standalone"
		sname := "独立任务"
		colName := ex.JobName
		if c, ok := colByID[ex.CollectionID]; ok {
			if c.SourceID != "" {
				sid = c.SourceID
				sname = sourceNames[c.SourceID]
				if sname == "" {
					sname = c.SourceID
				}
			}
			colName = c.Name
		}
		cm := contribMap[sid]
		if cm == nil {
			cm = &dashboardSourceContribution{SourceID: sid, SourceName: sname}
			contribMap[sid] = cm
		}
		cm.Bytes += ex.TotalBytes
		cm.Rows += ex.TotalRows
		cm.Executions++
		grandBytes += ex.TotalBytes

		if strings.EqualFold(ex.Status, workerproto.StatusSucceeded) && ex.StartedAt > 0 && ex.FinishedAt >= ex.StartedAt {
			sec := float64(ex.FinishedAt-ex.StartedAt) / 1000.0
			durations = append(durations, sec)
			switch {
			case sec < 10:
				histCounts[0]++
			case sec < 30:
				histCounts[1]++
			case sec < 60:
				histCounts[2]++
			case sec < 300:
				histCounts[3]++
			case sec < 900:
				histCounts[4]++
			default:
				histCounts[5]++
			}

			skey := ex.CollectionID
			if skey == "" {
				skey = "job:" + ex.JobName
			}
			sa := slowMap[skey]
			if sa == nil {
				sa = &slowAccum{colID: ex.CollectionID, colName: colName, srcName: sname}
				slowMap[skey] = sa
			}
			sa.totalSec += sec
			if sec > sa.maxSec {
				sa.maxSec = sec
			}
			sa.totalRow += ex.TotalRows
			sa.runs++
		}
	}

	// Build source contribution: Top 8 + "其他".
	contribAll := make([]dashboardSourceContribution, 0, len(contribMap))
	for _, cm := range contribMap {
		if grandBytes > 0 {
			cm.SharePct = round1(float64(cm.Bytes) * 100 / float64(grandBytes))
		}
		contribAll = append(contribAll, *cm)
	}
	sort.Slice(contribAll, func(i, j int) bool {
		if contribAll[i].Bytes != contribAll[j].Bytes {
			return contribAll[i].Bytes > contribAll[j].Bytes
		}
		return contribAll[i].Executions > contribAll[j].Executions
	})
	sourceContribution := contribAll
	if len(contribAll) > 8 {
		var other dashboardSourceContribution
		other.SourceID = "_other"
		other.SourceName = "其他"
		for _, item := range contribAll[8:] {
			other.Bytes += item.Bytes
			other.Rows += item.Rows
			other.Executions += item.Executions
		}
		if grandBytes > 0 {
			other.SharePct = round1(float64(other.Bytes) * 100 / float64(grandBytes))
		}
		sourceContribution = append(append([]dashboardSourceContribution{}, contribAll[:8]...), other)
	}

	errorRateTrend := make([]dashboardErrorRatePoint, 0, days)
	for i := 0; i < days; i++ {
		d := windowStart.AddDate(0, 0, i).Format("2006-01-02")
		ep := *errDayMap[d]
		denom := ep.TotalRows + ep.FailedRows
		if denom > 0 {
			ep.ErrorRatePct = math.Round(float64(ep.FailedRows)*10000/float64(denom)) / 100
		}
		errorRateTrend = append(errorRateTrend, ep)
	}

	var durStats dashboardDurationStats
	if len(durations) > 0 {
		sort.Float64s(durations)
		sum := 0.0
		for _, d := range durations {
			sum += d
		}
		p50Idx := int(math.Ceil(float64(len(durations))*0.5)) - 1
		p95Idx := int(math.Ceil(float64(len(durations))*0.95)) - 1
		if p50Idx < 0 {
			p50Idx = 0
		}
		if p95Idx < 0 {
			p95Idx = 0
		}
		durStats = dashboardDurationStats{
			SampleCount: len(durations),
			AvgSec:      round1(sum / float64(len(durations))),
			P50Sec:      round1(durations[p50Idx]),
			P95Sec:      round1(durations[p95Idx]),
			MaxSec:      round1(durations[len(durations)-1]),
		}
	}

	histogram := make([]dashboardHistogramBucket, len(histLabels))
	for i, lbl := range histLabels {
		histogram[i] = dashboardHistogramBucket{Label: lbl, Count: histCounts[i]}
	}

	slowTopTables := make([]dashboardSlowTable, 0, len(slowMap))
	for _, sa := range slowMap {
		slowTopTables = append(slowTopTables, dashboardSlowTable{
			CollectionID:   sa.colID,
			CollectionName: sa.colName,
			SourceName:     sa.srcName,
			AvgSec:         round1(sa.totalSec / float64(sa.runs)),
			MaxSec:         round1(sa.maxSec),
			AvgRows:        sa.totalRow / int64(sa.runs),
			Runs:           sa.runs,
		})
	}
	sort.Slice(slowTopTables, func(i, j int) bool {
		if slowTopTables[i].AvgSec != slowTopTables[j].AvgSec {
			return slowTopTables[i].AvgSec > slowTopTables[j].AvgSec
		}
		return slowTopTables[i].MaxSec > slowTopTables[j].MaxSec
	})
	if len(slowTopTables) > 10 {
		slowTopTables = slowTopTables[:10]
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"generatedAt":        now.UnixMilli(),
		"days":               days,
		"sourceContribution": sourceContribution,
		"topFailTables":      topFailTables,
		"errorRateTrend":     errorRateTrend,
		"hourlyPulse24h":     pulseBuckets,
		"durationStats":      durStats,
		"durationHistogram":  histogram,
		"slowTopTables":      slowTopTables,
	})
}
