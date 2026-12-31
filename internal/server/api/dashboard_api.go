package api

import (
	"math"
	"net/http"
	"sort"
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
}

func (s *Server) handleDashboardSummary(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	now := time.Now()
	cal := s.scheduler.Calendar()
	loc := cal.Location(ctx)
	localNow := now.In(loc)
	switchTime, _, _ := cal.SwitchTime(ctx)
	periodDate := cal.BusinessPeriodDate(ctx, now).Format("2006-01-02")
	globalBizDate := cal.GlobalBizDate(ctx, now)

	// 1. Datasources
	var readers, writers, dsDisabled int
	if dss, err := s.store.ListDataSources(ctx); err == nil {
		for _, ds := range dss {
			if strings.EqualFold(ds.Kind, "writer") {
				writers++
			} else {
				readers++
			}
			if !ds.Enabled {
				dsDisabled++
			}
		}
	}

	// 2. Collections & daily status distribution
	byStatus := map[string]int{
		store.CollectionStatusNotCollected: 0,
		store.CollectionStatusWaiting:      0,
		store.CollectionStatusRunning:      0,
		store.CollectionStatusCollected:    0,
		store.CollectionStatusFailed:       0,
		store.CollectionStatusWaitSchema:   0,
		store.CollectionStatusPaused:       0,
	}
	var colActive, colPaused, colRetired int
	if cols, err := s.store.ListCollections(ctx, store.CollectionFilter{Scope: store.ScopeAll}); err == nil {
		for _, c := range cols {
			if c.RetiredAt > 0 {
				colRetired++
				continue
			}
			colActive++
			if c.Paused {
				colPaused++
				byStatus[store.CollectionStatusPaused]++
				continue
			}
			st := strings.ToUpper(strings.TrimSpace(c.CollectionStatus))
			if st == "" {
				st = store.CollectionStatusNotCollected
			}
			byStatus[st]++
		}
	}

	// 3. Workers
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

	// 5. Build 7-day trend window in the configured business timezone.
	today := time.Date(localNow.Year(), localNow.Month(), localNow.Day(), 0, 0, 0, 0, loc)
	windowStart := today.AddDate(0, 0, -6)
	windowStartMs := windowStart.UnixMilli()

	trendMap := make(map[string]*dashboardDayPoint, 7)
	trend := make([]dashboardDayPoint, 0, 7)
	for i := 0; i < 7; i++ {
		d := windowStart.AddDate(0, 0, i).Format("2006-01-02")
		pt := &dashboardDayPoint{Date: d}
		trendMap[d] = pt
	}

	var execTotal, execSucceeded, execFailed, execRunning, execCancelled int
	var totalRows, totalBytes int64
	recent := make([]store.Execution, 0, 5)
	if execs, err := s.store.ListExecutions(ctx, "", 500); err == nil {
		for i, ex := range execs {
			if i < 5 {
				// Strip large snapshot payloads from the summary endpoint.
				cp := ex
				cp.JobSnapshot = nil
				cp.DefinitionSnapshot = nil
				recent = append(recent, cp)
			}
			if ex.CreatedAt < windowStartMs {
				continue
			}
			dayKey := strings.TrimSpace(ex.BizDate)
			if dayKey == "" {
				dayKey = time.UnixMilli(ex.CreatedAt).In(loc).Format("2006-01-02")
			}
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
	}
	for i := 0; i < 7; i++ {
		d := windowStart.AddDate(0, 0, i).Format("2006-01-02")
		trend = append(trend, *trendMap[d])
	}

	finished := execSucceeded + execFailed
	successRate := 0.0
	if finished > 0 {
		successRate = math.Round(float64(execSucceeded)*1000/float64(finished)) / 10
	}

	// 6. Top 5 failure fingerprints over the last 7 days.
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
		"datasources": map[string]any{
			"readers":  readers,
			"writers":  writers,
			"disabled": dsDisabled,
		},
		"collections": map[string]any{
			"active":   colActive,
			"paused":   colPaused,
			"retired":  colRetired,
			"byStatus": byStatus,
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
		"topFailures":      topFailures,
		"recentExecutions": recent,
	})
}
