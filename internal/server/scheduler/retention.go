package scheduler

import (
	"context"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
)

const (
	// DefaultLogRetentionDays matches addax-admin ADDAX_LOG_RETENTION_DAYS.
	DefaultLogRetentionDays = 180
	// LogPurgeHour and LogPurgeMinute match addax-admin's 0 15 3 * * * cron schedule.
	LogPurgeHour   = 3
	LogPurgeMinute = 15

	// DefaultFailureRetentionDays matches addax-admin COLLECTION_FAILURE_RETENTION_DAYS.
	DefaultFailureRetentionDays = 365
	// MinFailureRetentionDays prevents a misconfigured small retention value
	// from erasing recent failure history operators still need.
	MinFailureRetentionDays = 30
	// FailurePurgeHour and FailurePurgeMinute match addax-admin's 0 40 3 * * * cron schedule.
	FailurePurgeHour   = 3
	FailurePurgeMinute = 40
)

// SetLogRetentionDays overrides raw execution log retention in days.
// Values < 1 disable automatic log purging.
func (s *Scheduler) SetLogRetentionDays(days int) {
	s.retentionMu.Lock()
	s.logRetentionDays = days
	s.retentionMu.Unlock()
}

// LogRetentionDays returns the configured raw execution log retention in days.
func (s *Scheduler) LogRetentionDays() int {
	s.retentionMu.Lock()
	defer s.retentionMu.Unlock()
	return s.logRetentionDays
}

// SetFailureRetentionDays overrides failure fact retention in days.
// Values < 1 disable automatic failure purging; values in [1, 29] are clamped
// to MinFailureRetentionDays at purge time.
func (s *Scheduler) SetFailureRetentionDays(days int) {
	s.retentionMu.Lock()
	s.failureRetentionDays = days
	s.retentionMu.Unlock()
}

// FailureRetentionDays returns the configured failure fact retention in days.
func (s *Scheduler) FailureRetentionDays() int {
	s.retentionMu.Lock()
	defer s.retentionMu.Unlock()
	return s.failureRetentionDays
}

// MaybePurgeExpiredLogs runs raw execution log retention once per business day
// at or after 03:15 in the configured business timezone.
func (s *Scheduler) MaybePurgeExpiredLogs(ctx context.Context, now time.Time) {
	local := s.calendar.NowInLocation(ctx, now)
	if local.Hour()*60+local.Minute() < LogPurgeHour*60+LogPurgeMinute {
		return
	}
	dayKey := local.Format(dashDateLayout)

	s.retentionMu.Lock()
	if s.logPurgeLastDate == dayKey {
		s.retentionMu.Unlock()
		return
	}
	s.logPurgeLastDate = dayKey
	s.retentionMu.Unlock()

	if _, err := s.PurgeExpiredLogs(ctx, now); err != nil {
		// Allow retry on the next tick after a transient DB failure.
		s.retentionMu.Lock()
		if s.logPurgeLastDate == dayKey {
			s.logPurgeLastDate = ""
		}
		s.retentionMu.Unlock()
	}
}

// PurgeExpiredLogs deletes raw execution logs older than the configured
// retention window relative to start-of-day in the business timezone.
func (s *Scheduler) PurgeExpiredLogs(ctx context.Context, now time.Time) (int64, error) {
	days := s.LogRetentionDays()
	if days < 1 {
		s.logger.Printf("WARN: execution log retention is %d, refusing to purge", days)
		return 0, nil
	}
	local := s.calendar.NowInLocation(ctx, now)
	cutoff := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, local.Location()).AddDate(0, 0, -days)
	_, deleted, err := s.store.CleanupExecutionLogs(ctx, cutoff.UnixMilli(), false)
	if err != nil {
		s.logger.Printf("WARN: failed to purge expired execution logs (before=%s, days=%d, deleted=%d): %v",
			cutoff.Format(dashDateLayout), days, deleted, err)
		return deleted, err
	}
	if deleted > 0 {
		s.logger.Printf("INFO: purged %d execution log row(s) older than %s (%d days)",
			deleted, cutoff.Format(dashDateLayout), days)
	}
	return deleted, nil
}

// MaybePurgeExpiredFailures runs failure fact retention once per business day
// at or after 03:40 in the configured business timezone.
func (s *Scheduler) MaybePurgeExpiredFailures(ctx context.Context, now time.Time) {
	local := s.calendar.NowInLocation(ctx, now)
	if local.Hour()*60+local.Minute() < FailurePurgeHour*60+FailurePurgeMinute {
		return
	}
	dayKey := local.Format(dashDateLayout)

	s.retentionMu.Lock()
	if s.failurePurgeLastDate == dayKey {
		s.retentionMu.Unlock()
		return
	}
	s.failurePurgeLastDate = dayKey
	s.retentionMu.Unlock()

	if _, err := s.PurgeExpiredFailures(ctx, now); err != nil {
		// Allow retry on the next tick after a transient DB failure.
		s.retentionMu.Lock()
		if s.failurePurgeLastDate == dayKey {
			s.failurePurgeLastDate = ""
		}
		s.retentionMu.Unlock()
	}
}

// PurgeExpiredFailures deletes failure facts older than the configured
// retention window relative to start-of-day in the business timezone, enforcing
// MinFailureRetentionDays as a safety guard against typos.
func (s *Scheduler) PurgeExpiredFailures(ctx context.Context, now time.Time) (int64, error) {
	days := s.FailureRetentionDays()
	if days < 1 {
		s.logger.Printf("WARN: failure fact retention is %d, refusing to purge", days)
		return 0, nil
	}
	if days < MinFailureRetentionDays {
		s.logger.Printf("WARN: failure fact retention %d is below minimum %d days; clamping to %d",
			days, MinFailureRetentionDays, MinFailureRetentionDays)
		days = MinFailureRetentionDays
	}
	local := s.calendar.NowInLocation(ctx, now)
	cutoff := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, local.Location()).AddDate(0, 0, -days)
	_, deleted, err := s.store.CleanupFailureFacts(ctx, store.FailureCleanupFilter{
		BeforeMs: cutoff.UnixMilli(),
	}, false)
	if err != nil {
		s.logger.Printf("WARN: failed to purge expired failure facts (before=%s, days=%d, deleted=%d): %v",
			cutoff.Format(dashDateLayout), days, deleted, err)
		return deleted, err
	}
	if deleted > 0 {
		s.logger.Printf("INFO: purged %d failure fact(s) older than %s (%d days)",
			deleted, cutoff.Format(dashDateLayout), days)
	}
	return deleted, nil
}
