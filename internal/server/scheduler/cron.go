package scheduler

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
)

// CronSchedule represents a parsed 5-field cron schedule (minute, hour,
// day-of-month, month, day-of-week) or daily "HH:mm" shorthand.
type CronSchedule struct {
	minutes [60]bool
	hours   [24]bool
	dom     [32]bool // 1..31
	months  [13]bool // 1..12
	dow     [7]bool  // 0=Sun .. 6=Sat
	domWild bool
	dowWild bool
}

// ParseSchedule parses either a daily "HH:mm" / "HH:mm:ss" time shorthand or a
// standard 5-field cron expression ("min hour dom mon dow").
func ParseSchedule(expr string) (*CronSchedule, error) {
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return nil, fmt.Errorf("schedule expression is empty")
	}

	// Support daily "HH:mm" or "HH:mm:ss" shorthand.
	if !strings.ContainsAny(expr, " \t") && strings.Contains(expr, ":") {
		parts := strings.Split(expr, ":")
		if len(parts) < 2 || len(parts) > 3 {
			return nil, fmt.Errorf("invalid daily time %q (expected HH:mm)", expr)
		}
		h, err := strconv.Atoi(parts[0])
		if err != nil || h < 0 || h > 23 {
			return nil, fmt.Errorf("invalid hour in %q", expr)
		}
		m, err := strconv.Atoi(parts[1])
		if err != nil || m < 0 || m > 59 {
			return nil, fmt.Errorf("invalid minute in %q", expr)
		}
		cs := &CronSchedule{domWild: true, dowWild: true}
		cs.minutes[m] = true
		cs.hours[h] = true
		for d := 1; d <= 31; d++ {
			cs.dom[d] = true
		}
		for mo := 1; mo <= 12; mo++ {
			cs.months[mo] = true
		}
		for w := 0; w <= 6; w++ {
			cs.dow[w] = true
		}
		return cs, nil
	}

	fields := strings.Fields(expr)
	if len(fields) != 5 {
		return nil, fmt.Errorf("invalid cron expression %q: expected 5 fields or HH:mm", expr)
	}

	cs := &CronSchedule{
		domWild: fields[2] == "*",
		dowWild: fields[4] == "*",
	}
	if err := parseCronField(fields[0], 0, 59, cs.minutes[:], false); err != nil {
		return nil, fmt.Errorf("cron minute %q: %w", fields[0], err)
	}
	if err := parseCronField(fields[1], 0, 23, cs.hours[:], false); err != nil {
		return nil, fmt.Errorf("cron hour %q: %w", fields[1], err)
	}
	if err := parseCronField(fields[2], 1, 31, cs.dom[:], false); err != nil {
		return nil, fmt.Errorf("cron dom %q: %w", fields[2], err)
	}
	if err := parseCronField(fields[3], 1, 12, cs.months[:], false); err != nil {
		return nil, fmt.Errorf("cron month %q: %w", fields[3], err)
	}
	if err := parseCronField(fields[4], 0, 7, cs.dow[:], true); err != nil {
		return nil, fmt.Errorf("cron dow %q: %w", fields[4], err)
	}
	return cs, nil
}

func parseCronField(field string, minVal, maxVal int, target []bool, wrapSunday bool) error {
	for _, token := range strings.Split(field, ",") {
		token = strings.TrimSpace(token)
		if token == "" {
			return fmt.Errorf("empty list token")
		}
		step := 1
		rangePart := token
		if strings.Contains(token, "/") {
			sp := strings.Split(token, "/")
			if len(sp) != 2 {
				return fmt.Errorf("invalid step %q", token)
			}
			n, err := strconv.Atoi(sp[1])
			if err != nil || n <= 0 {
				return fmt.Errorf("invalid step value %q", sp[1])
			}
			step = n
			rangePart = sp[0]
		}

		var start, end int
		switch {
		case rangePart == "*":
			start = minVal
			end = maxVal
			if wrapSunday && end == 7 {
				end = 6
			}
		case strings.Contains(rangePart, "-"):
			rp := strings.Split(rangePart, "-")
			if len(rp) != 2 {
				return fmt.Errorf("invalid range %q", rangePart)
			}
			var err error
			start, err = strconv.Atoi(rp[0])
			if err != nil {
				return fmt.Errorf("invalid range start %q", rp[0])
			}
			end, err = strconv.Atoi(rp[1])
			if err != nil {
				return fmt.Errorf("invalid range end %q", rp[1])
			}
			if start > end {
				return fmt.Errorf("range start %d > end %d", start, end)
			}
		default:
			v, err := strconv.Atoi(rangePart)
			if err != nil {
				return fmt.Errorf("invalid value %q", rangePart)
			}
			start, end = v, v
		}

		if start < minVal || end > maxVal {
			return fmt.Errorf("value out of bounds [%d..%d]", minVal, maxVal)
		}
		for v := start; v <= end; v += step {
			idx := v
			if wrapSunday && idx == 7 {
				idx = 0
			}
			target[idx] = true
		}
	}
	return nil
}

// Matches reports whether t falls on a scheduled minute.
func (c *CronSchedule) Matches(t time.Time) bool {
	if !c.minutes[t.Minute()] || !c.hours[t.Hour()] || !c.months[int(t.Month())] {
		return false
	}
	domMatch := c.dom[t.Day()]
	dowMatch := c.dow[int(t.Weekday())]
	if c.domWild && c.dowWild {
		return true
	}
	if c.domWild {
		return dowMatch
	}
	if c.dowWild {
		return domMatch
	}
	// Standard Vixie cron semantics: when both DOM and DOW are restricted,
	// matching either satisfies the schedule.
	return domMatch || dowMatch
}

// MatchesCalendar checks whether t is an eligible run day under calendar.
func MatchesCalendar(calendar string, t time.Time) bool {
	switch strings.ToUpper(strings.TrimSpace(calendar)) {
	case "", "NATURAL_DAY":
		return true
	case "WORK_DAY", "TRADE_DAY":
		wd := t.Weekday()
		return wd != time.Saturday && wd != time.Sunday
	default:
		return true
	}
}

// StartCron runs the background minute-level cron evaluator, day-cut refresh
// checker, and pending fillback dispatcher until ctx is cancelled.
func (s *Scheduler) StartCron(ctx context.Context) {
	go func() {
		// Kick any pending executions or fillback items left over from before server restart.
		s.ProcessPendingExecutions(ctx)
		s.ProcessPendingFillbacks(ctx)
		// Log the active day-cut schedule (aligned with addax-admin) and run
		// catch-up refresh immediately if today's SWITCH_TIME passed while down.
		s.LogDayCutSchedule(ctx)
		s.MaybeRunScheduledDayCut(ctx, time.Now())

		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				s.MaybeRunScheduledDayCut(ctx, now)
				s.MaybePurgeOldSnapshots(ctx, now)
				s.MaybePurgeExpiredLogs(ctx, now)
				s.MaybePurgeExpiredFailures(ctx, now)
				s.EvaluateScheduledCollections(ctx, now)
				s.ProcessPendingExecutions(ctx)
				s.ProcessPendingFillbacks(ctx)
			}
		}
	}()
}

// EvaluateScheduledCollections checks all active collection definitions against
// now (in the configured business timezone) and triggers eligible ones at most
// once per minute. Returns the count of newly triggered executions.
func (s *Scheduler) EvaluateScheduledCollections(ctx context.Context, now time.Time) int {
	cols, err := s.store.ListCollections(ctx, store.CollectionFilter{Scope: store.ScopeActive})
	if err != nil {
		s.logger.Printf("cron: list collections: %v", err)
		return 0
	}

	localNow := s.calendar.NowInLocation(ctx, now)
	periodDate := s.calendar.BusinessPeriodDate(ctx, now)
	minuteKey := localNow.Format("2006-01-02T15:04")
	triggered := 0

	sourceCache := make(map[string]*store.DataSource)
	for _, col := range cols {
		// Enforce lifecycle invariants: retired, table-paused, wait-schema ('U'),
		// source-disabled, and target-disabled definitions never enter auto-scheduling.
		if col.RetiredAt > 0 || col.Paused || !col.SourceEnabled || col.CollectionStatus == store.CollectionStatusWaitSchema {
			continue
		}
		if col.TargetID != "" && !col.TargetEnabled {
			continue
		}

		src, ok := sourceCache[col.SourceID]
		if !ok {
			loaded, err := s.store.GetDataSource(ctx, col.SourceID)
			if err != nil {
				continue
			}
			src = loaded
			sourceCache[col.SourceID] = src
		}
		if !src.Enabled {
			continue
		}

		expr := strings.TrimSpace(col.ScheduleCron)
		if expr == "" {
			expr = strings.TrimSpace(src.ScheduleCron)
		}
		if expr == "" {
			continue
		}

		sched, err := ParseSchedule(expr)
		if err != nil || !sched.Matches(localNow) {
			continue
		}

		cal := strings.TrimSpace(col.Calendar)
		if cal == "" {
			cal = strings.TrimSpace(src.Calendar)
		}
		normCal := NormalizeCalendar(cal)
		verdict := s.calendar.Evaluate(ctx, normCal, periodDate)
		if !verdict.Due {
			if verdict.Reason == ReasonCalendarExpired {
				maxCovered := s.calendar.MaxCoveredDate(ctx, normCal)
				s.logger.Printf("cron: calendar %s expired (max=%s), refusing collection %s (%s)", normCal, maxCovered, col.ID, col.Name)
				s.hookMu.RLock()
				fn := s.calendarAlertFn
				s.hookMu.RUnlock()
				if fn != nil {
					go fn(context.Background(), normCal, periodDate.Format(dashDateLayout), maxCovered)
				}
			}
			continue
		}

		// Deduplicate within the same minute.
		s.mu.Lock()
		if s.cronFired[col.ID] == minuteKey {
			s.mu.Unlock()
			continue
		}
		s.cronFired[col.ID] = minuteKey
		s.mu.Unlock()

		rdc := s.calendar.ContextForTable(ctx, normCal, now)
		ex, err := s.TriggerCollection(ctx, col.ID, store.TriggerSchedule, rdc.Effective, "", nil)
		if err != nil {
			if isRetryableDispatchError(err) {
				if pendingEx, created, enqErr := s.enqueueScheduledPending(ctx, &col, rdc.Effective, now.UnixMilli(), 0, "waiting for dispatch: "+err.Error()); enqErr != nil {
					s.logger.Printf("cron: enqueue pending collection %s (%s): %v", col.ID, col.Name, enqErr)
				} else if created {
					s.logger.Printf("cron: queued pending collection %s (%s) bizDate=%s exec=%s: %v", col.ID, col.Name, rdc.Effective, pendingEx.ID, err)
					triggered++
				}
				continue
			}
			s.logger.Printf("cron: trigger collection %s (%s): %v", col.ID, col.Name, err)
			continue
		}
		triggered++
		// addax-admin logs "Scheduling task for source X at HH:mm"; keep a
		// successful scheduled trigger visible instead of only logging failures.
		s.logger.Printf("INFO: cron triggered collection=%s (%s) bizDate=%s exec=%s schedule=%q",
			col.ID, col.Name, rdc.Effective, ex.ID, expr)
	}
	return triggered
}
