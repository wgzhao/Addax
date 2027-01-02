package scheduler

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
)

// DayCutRefreshTableFunc refreshes one collection definition during a day-cut
// round under the pinned RunDateContext. The API layer injects this so the
// scheduler does not depend on DDL/contract packages directly.
type DayCutRefreshTableFunc func(ctx context.Context, col *store.Collection, rdc RunDateContext) store.DayCutTableResult

// DayCutOutcomeHook receives terminal day-cut runs so the control plane can
// emit or auto-resolve SYSTEM alerts.
type DayCutOutcomeHook func(ctx context.Context, run *store.DayCutRun)

// DailySummaryHook is invoked synchronously before day-cut resets collection
// flags so the control plane can emit a DAILY_SUMMARY batch report event for
// the business cycle that just ended without racing against RESET_FLAGS.
type DailySummaryHook func(ctx context.Context, summaryBizDate, tradeBizDate string, cols []store.Collection)

// CalendarAlertHook notifies the control plane when a collection calendar has
// expired (deduplicated by alert eventKey).
type CalendarAlertHook func(ctx context.Context, calendar, periodDate, maxCovered string)

// SetDayCutRefreshFunc wires the per-table schema/contract refresher invoked
// during each daily cutover round.
func (s *Scheduler) SetDayCutRefreshFunc(fn DayCutRefreshTableFunc) {
	s.hookMu.Lock()
	s.dayCutRefreshFn = fn
	s.hookMu.Unlock()
}

// SetDayCutOutcomeHook registers a callback invoked after a day-cut run completes.
func (s *Scheduler) SetDayCutOutcomeHook(fn DayCutOutcomeHook) {
	s.hookMu.Lock()
	s.dayCutOutcomeFn = fn
	s.hookMu.Unlock()
}

// SetDailySummaryHook registers a callback invoked before day-cut resets flags.
func (s *Scheduler) SetDailySummaryHook(fn DailySummaryHook) {
	s.hookMu.Lock()
	s.dailySummaryFn = fn
	s.hookMu.Unlock()
}

// SetCalendarAlertHook registers a callback for expired-calendar refusals.
func (s *Scheduler) SetCalendarAlertHook(fn CalendarAlertHook) {
	s.hookMu.Lock()
	s.calendarAlertFn = fn
	s.hookMu.Unlock()
}

// Calendar returns the Scheduler's CalendarService.
func (s *Scheduler) Calendar() *CalendarService {
	return s.calendar
}

// formatDayCutCron formats a daily HH:mm switch time as a 6-field cron
// expression matching addax-admin's SchemaRefreshScheduler.
func formatDayCutCron(hour, min int) string {
	return fmt.Sprintf("0 %d %d * * *", min, hour)
}

// LogDayCutSchedule logs the currently configured daily day-cut refresh time,
// cron expression, and timezone (mirroring addax-admin's startup log).
func (s *Scheduler) LogDayCutSchedule(ctx context.Context) {
	switchTime, sh, sm := s.calendar.SwitchTime(ctx)
	loc := s.calendar.Location(ctx)
	s.logger.Printf("INFO: scheduling day-cut refresh at %s (cron: %s, timezone=%s)",
		switchTime, formatDayCutCron(sh, sm), loc.String())
}

// RescheduleDayCut invalidates cached calendar settings, clears any failed-run
// retry backoff for the previous schedule, and logs the updated cutover trigger
// (mirroring addax-admin's SchemaRefreshScheduler.reschedule). It never blocks
// on an in-flight day-cut refresh.
func (s *Scheduler) RescheduleDayCut(ctx context.Context, prevSwitchTime, prevTimezone string) {
	s.rescheduleDayCutAt(ctx, prevSwitchTime, prevTimezone, time.Now())
}

func (s *Scheduler) rescheduleDayCutAt(ctx context.Context, prevSwitchTime, prevTimezone string, now time.Time) {
	s.calendar.Invalidate()
	newSwitch, sh, sm := s.calendar.SwitchTime(ctx)
	loc := s.calendar.Location(ctx)
	newTZ := loc.String()

	if prevSwitchTime == newSwitch && prevTimezone == newTZ {
		return
	}

	// Reset retry backoff under dayCutStateMu so a previous failure under the
	// old SWITCH_TIME cannot suppress the newly configured cutover.
	s.dayCutStateMu.Lock()
	s.dayCutLastFailedDate = ""
	s.dayCutRetryCount = 0
	s.dayCutNextRetryAt = time.Time{}
	s.dayCutStateMu.Unlock()

	cron := formatDayCutCron(sh, sm)
	s.logger.Printf("INFO: rescheduling day-cut schema refresh trigger (switchTime: %s -> %s, timezone: %s -> %s)",
		prevSwitchTime, newSwitch, prevTimezone, newTZ)

	local := now.In(loc)
	bizDate := local.Format(dashDateLayout)
	switchAt := time.Date(local.Year(), local.Month(), local.Day(), sh, sm, 0, 0, loc)
	latest, err := s.store.GetLatestSucceededDayCutRun(ctx, bizDate)
	hasDBErr := err != nil && !errors.Is(err, store.ErrNotFound)

	if local.Before(switchAt) {
		s.logger.Printf("INFO: scheduling day-cut refresh at %s (cron: %s, timezone=%s, nextRun=%s)",
			newSwitch, cron, newTZ, switchAt.Format(time.RFC3339))
		if err == nil && latest != nil && latest.StartedAt < switchAt.UnixMilli() {
			s.logger.Printf("INFO: earlier day-cut run succeeded at %s for %s; new cutover at %s will still execute",
				time.UnixMilli(latest.StartedAt).In(loc).Format("15:04:05"), bizDate, newSwitch)
		}
		return
	}

	if hasDBErr {
		s.logger.Printf("WARN: updated day-cut time %s has already passed for %s (cron: %s, timezone=%s); failed to check today's run history: %v",
			newSwitch, bizDate, cron, newTZ, err)
		return
	}
	if latest != nil && latest.StartedAt >= switchAt.UnixMilli() {
		s.logger.Printf("WARN: updated day-cut time %s has already passed for %s, and a day-cut run already succeeded at %s; skipping today and taking effect tomorrow (cron: %s, timezone=%s)",
			newSwitch, bizDate, time.UnixMilli(latest.StartedAt).In(loc).Format("15:04:05"), cron, newTZ)
		return
	}
	s.logger.Printf("WARN: updated day-cut time %s has already passed for %s with no completed run since %s; catch-up day-cut refresh will trigger on the next scheduler tick (cron: %s, timezone=%s)",
		newSwitch, bizDate, newSwitch, cron, newTZ)
}

// MaybeRunScheduledDayCut triggers the daily day-cut refresh once SWITCH_TIME
// has passed for the current local business day and no successful run has
// started at or after today's SWITCH_TIME yet. Checking started_at against the
// current switch instant ensures a rescheduled SWITCH_TIME (or an earlier
// manual run) does not suppress the new cutover point, even across restarts.
func (s *Scheduler) MaybeRunScheduledDayCut(ctx context.Context, now time.Time) {
	local := s.calendar.NowInLocation(ctx, now)
	switchTime, sh, sm := s.calendar.SwitchTime(ctx)
	switchAt := time.Date(local.Year(), local.Month(), local.Day(), sh, sm, 0, 0, local.Location())
	if local.Before(switchAt) {
		return
	}

	bizDate := local.Format(dashDateLayout)
	latest, err := s.store.GetLatestSucceededDayCutRun(ctx, bizDate)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		s.logger.Printf("WARN: day-cut: check completed run for %s (since %s): %v", bizDate, switchTime, err)
		return
	}
	if latest != nil && latest.StartedAt >= switchAt.UnixMilli() {
		return
	}

	// Distinguish a normal on-time trigger (within 2 minutes of SWITCH_TIME) from
	// a catch-up run after downtime or missed minute.
	trigger := store.DayCutTriggerCatchUp
	switchMinutes := sh*60 + sm
	nowMinutes := local.Hour()*60 + local.Minute()
	if nowMinutes-switchMinutes <= 2 {
		trigger = store.DayCutTriggerSchedule
	}

	// Respect the single-retry backoff guard after a failed attempt today.
	// Use TryLock so a running refresh never stalls the cron ticker.
	if !s.dayCutMu.TryLock() {
		return
	}
	s.dayCutStateMu.Lock()
	if !s.dayCutNextRetryAt.IsZero() && now.Before(s.dayCutNextRetryAt) {
		s.dayCutStateMu.Unlock()
		s.dayCutMu.Unlock()
		return
	}
	if s.dayCutLastFailedDate == bizDate && s.dayCutRetryCount >= 1 && s.dayCutNextRetryAt.IsZero() {
		s.dayCutStateMu.Unlock()
		s.dayCutMu.Unlock()
		return
	}
	if !s.dayCutNextRetryAt.IsZero() && !now.Before(s.dayCutNextRetryAt) {
		trigger = store.DayCutTriggerRetry
		s.dayCutNextRetryAt = time.Time{}
	}
	s.dayCutStateMu.Unlock()
	s.dayCutMu.Unlock()

	go func() {
		if _, err := s.RunDayCutRefresh(ctx, trigger, now); err != nil {
			s.logger.Printf("ERROR: day-cut: %s run failed: %v", trigger, err)
		}
	}()
}

// RunDayCutRefresh executes one day-cut refresh round with a pinned clock so
// every table refreshed across SWITCH_TIME derives consistent dates.
func (s *Scheduler) RunDayCutRefresh(ctx context.Context, triggerType string, roundNow time.Time) (*store.DayCutRun, error) {
	if !s.dayCutMu.TryLock() {
		return nil, fmt.Errorf("day-cut refresh is already running")
	}
	defer s.dayCutMu.Unlock()

	if roundNow.IsZero() {
		roundNow = time.Now()
	}
	localRound := s.calendar.NowInLocation(ctx, roundNow)
	bizDate := localRound.Format(dashDateLayout)
	if strings.TrimSpace(triggerType) == "" {
		triggerType = store.DayCutTriggerManual
	}

	// Invalidate cached settings/calendar before starting the round so edits
	// made right before cutover are guaranteed visible.
	s.calendar.Invalidate()

	timeout := s.calendar.SchemaRefreshTimeout(ctx)
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	run := &store.DayCutRun{
		ID:          "dc-" + newID(),
		BizDate:     bizDate,
		TriggerType: triggerType,
		Status:      store.DayCutStatusRunning,
		Stage:       "LIST_TABLES",
		StartedAt:   time.Now().UnixMilli(),
	}
	if err := s.store.CreateDayCutRun(ctx, run); err != nil {
		return nil, fmt.Errorf("create day-cut run: %w", err)
	}

	s.logger.Printf("day-cut refresh started: id=%s bizDate=%s trigger=%s timeout=%s", run.ID, bizDate, triggerType, timeout)

	cols, err := s.store.ListCollections(runCtx, store.CollectionFilter{Scope: store.ScopeActive})
	if err != nil {
		run.Status = store.DayCutStatusFailed
		run.ErrorMessage = fmt.Sprintf("list collections: %v", err)
		run.FinishedAt = time.Now().UnixMilli()
		_ = s.store.UpdateDayCutRun(context.Background(), run)
		s.recordDayCutRetryState(bizDate, triggerType, false)
		s.notifyDayCutOutcome(run)
		return run, err
	}

	run.Stage = "RESET_FLAGS"
	periodDate := s.calendar.BusinessPeriodDate(runCtx, roundNow)
	if triggerType != store.DayCutTriggerManual {
		// Emit the daily batch summary before resetting collection_status to N,
		// otherwise every table would be reported as not collected.
		prevDay := periodDate.AddDate(0, 0, -1)
		summaryBizDate := prevDay.Format(dashDateLayout)
		tradeBizDate := s.calendar.CalendarDateAtOrBefore(runCtx, CalendarTradeDay, summaryBizDate)
		s.notifyDailySummary(runCtx, summaryBizDate, tradeBizDate, cols)
	}
	dueCalendars := []string{CalendarNaturalDay}
	for _, cal := range []string{CalendarWorkDay, CalendarTradeDay} {
		if s.calendar.Evaluate(runCtx, cal, periodDate).Due {
			dueCalendars = append(dueCalendars, cal)
		}
	}
	if resetCount, err := s.store.ResetCollectionsForCalendars(runCtx, dueCalendars, time.Now().UnixMilli()); err != nil {
		s.logger.Printf("day-cut: reset collection flags (%v): %v", dueCalendars, err)
	} else {
		s.logger.Printf("day-cut: reset %d collection(s) to N for due calendars=%v (periodDate=%s)",
			resetCount, dueCalendars, periodDate.Format(dashDateLayout))
	}

	s.hookMu.RLock()
	refreshFn := s.dayCutRefreshFn
	s.hookMu.RUnlock()

	run.Stage = "REFRESH_SCHEMA"
	sourceCache := make(map[string]*store.DataSource)
	details := make([]store.DayCutTableResult, 0, len(cols))

	for i := range cols {
		col := &cols[i]
		// Skip retired, table-paused, source-disabled, or target-disabled tables
		// during automated schema refresh.
		if col.RetiredAt > 0 || col.Paused || !col.SourceEnabled {
			continue
		}
		if col.TargetID != "" && !col.TargetEnabled {
			continue
		}

		if err := runCtx.Err(); err != nil {
			run.Status = store.DayCutStatusTimedOut
			run.ErrorMessage = fmt.Sprintf("day-cut refresh timed out after %s: %v", timeout, err)
			break
		}

		cal := strings.TrimSpace(col.Calendar)
		if cal == "" {
			if src, ok := sourceCache[col.SourceID]; ok {
				cal = src.Calendar
			} else if src, err := s.store.GetDataSource(runCtx, col.SourceID); err == nil {
				sourceCache[col.SourceID] = src
				cal = src.Calendar
			}
		}
		normCal := NormalizeCalendar(cal)
		rdc := s.calendar.ContextForTable(runCtx, normCal, roundNow)

		run.TablesTotal++
		if triggerType != store.DayCutTriggerManual {
			// Skip automated schema refresh on non-business days so weekend DB
			// maintenance never flips completed Y or failed E tables to U.
			// Expired calendars intentionally fall through and stay visible.
			if s.calendar.Evaluate(runCtx, normCal, periodDate).Reason == ReasonNotBusinessDay {
				details = append(details, store.DayCutTableResult{
					CollectionID:   col.ID,
					CollectionName: col.Name,
					Calendar:       normCal,
					BizDate:        rdc.Effective,
					Status:         "skipped",
					ContractOK:     true,
					Error:          fmt.Sprintf("skipped on non-business day (%s)", periodDate.Format(dashDateLayout)),
				})
				run.TablesSkipped++
				continue
			}
		}
		if refreshFn == nil {
			details = append(details, store.DayCutTableResult{
				CollectionID:   col.ID,
				CollectionName: col.Name,
				Calendar:       normCal,
				BizDate:        rdc.Effective,
				Status:         "skipped",
				ContractOK:     true,
				Error:          "schema refresher not configured",
			})
			run.TablesSkipped++
			continue
		}

		res := refreshFn(runCtx, col, rdc)
		if res.CollectionID == "" {
			res.CollectionID = col.ID
		}
		if res.CollectionName == "" {
			res.CollectionName = col.Name
		}
		if res.Calendar == "" {
			res.Calendar = normCal
		}
		if res.BizDate == "" {
			res.BizDate = rdc.Effective
		}
		switch res.Status {
		case "changed":
			run.TablesRefreshed++
			run.TablesChanged++
			_ = s.store.ClearCollectionWaitSchema(runCtx, col.ID, time.Now().UnixMilli())
		case "unchanged":
			run.TablesRefreshed++
			_ = s.store.ClearCollectionWaitSchema(runCtx, col.ID, time.Now().UnixMilli())
		case "skipped":
			run.TablesSkipped++
		case "failed":
			run.TablesFailed++
			_ = s.store.SetCollectionWaitSchema(runCtx, col.ID, time.Now().UnixMilli())
		}
		run.ContractErrors += res.ContractErrors
		details = append(details, res)
	}

	run.Details = details
	run.Stage = "DONE"
	run.FinishedAt = time.Now().UnixMilli()

	if run.Status == store.DayCutStatusRunning {
		if run.TablesFailed > 0 || run.ContractErrors > 0 {
			run.Status = store.DayCutStatusPartial
		} else {
			run.Status = store.DayCutStatusSuccess
		}
	}

	if err := s.store.UpdateDayCutRun(context.Background(), run); err != nil {
		s.logger.Printf("day-cut: update run %s: %v", run.ID, err)
	}

	succeeded := run.Status == store.DayCutStatusSuccess
	s.recordDayCutRetryState(bizDate, triggerType, succeeded)
	s.notifyDayCutOutcome(run)
	s.logger.Printf("day-cut refresh finished: id=%s bizDate=%s status=%s total=%d refreshed=%d changed=%d skipped=%d failed=%d contractErrors=%d",
		run.ID, run.BizDate, run.Status, run.TablesTotal, run.TablesRefreshed, run.TablesChanged, run.TablesSkipped, run.TablesFailed, run.ContractErrors)
	return run, nil
}

// recordDayCutRetryState enforces a single 5-minute retry after a failed or
// timed-out scheduled/catch-up refresh to avoid retry storms.
func (s *Scheduler) recordDayCutRetryState(bizDate, triggerType string, succeeded bool) {
	s.dayCutStateMu.Lock()
	defer s.dayCutStateMu.Unlock()
	if succeeded {
		s.dayCutLastFailedDate = ""
		s.dayCutRetryCount = 0
		s.dayCutNextRetryAt = time.Time{}
		return
	}
	if triggerType == store.DayCutTriggerManual {
		return
	}
	if s.dayCutLastFailedDate != bizDate {
		s.dayCutLastFailedDate = bizDate
		s.dayCutRetryCount = 0
	}
	if triggerType == store.DayCutTriggerRetry {
		s.dayCutRetryCount++
		s.dayCutNextRetryAt = time.Time{}
		return
	}
	if s.dayCutRetryCount == 0 {
		s.dayCutNextRetryAt = time.Now().Add(5 * time.Minute)
	}
}

func (s *Scheduler) notifyDayCutOutcome(run *store.DayCutRun) {
	s.hookMu.RLock()
	fn := s.dayCutOutcomeFn
	s.hookMu.RUnlock()
	if fn == nil || run == nil {
		return
	}
	cp := *run
	go fn(context.Background(), &cp)
}

func (s *Scheduler) notifyDailySummary(ctx context.Context, summaryBizDate, tradeBizDate string, cols []store.Collection) {
	s.hookMu.RLock()
	fn := s.dailySummaryFn
	s.hookMu.RUnlock()
	if fn == nil {
		return
	}
	fn(ctx, summaryBizDate, tradeBizDate, cols)
}
