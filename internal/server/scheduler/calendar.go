package scheduler

import (
	"context"
	"fmt"
	"log"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
)

// Calendar types supported by addax-server (aligned with addax-admin).
const (
	CalendarNaturalDay = "NATURAL_DAY"
	CalendarWorkDay    = "WORK_DAY"
	CalendarTradeDay   = "TRADE_DAY"
)

// CalendarReason explains why a calendar verdict allowed or refused a trigger.
type CalendarReason string

const (
	ReasonNaturalDay      CalendarReason = "NATURAL_DAY"
	ReasonBusinessDay     CalendarReason = "BUSINESS_DAY"
	ReasonNotBusinessDay  CalendarReason = "NOT_BUSINESS_DAY"
	ReasonCalendarExpired CalendarReason = "CALENDAR_EXPIRED"
)

// CalendarVerdict answers whether a calendar permits collection on a date.
type CalendarVerdict struct {
	Due    bool           `json:"due"`
	Reason CalendarReason `json:"reason"`
}

// RunDateContext anchors a single generation or execution (aligned with ADR-0024).
// It is a caller-owned value, never process-wide mutable state: Effective follows
// the table's own collection calendar and backs ${biz_*}, while Natural, Work,
// and Trade resolve at or before Effective for cross-calendar expressions and
// partition bindings.
type RunDateContext struct {
	Effective string `json:"effective"` // YYYY-MM-DD
	Natural   string `json:"natural"`   // YYYY-MM-DD
	Work      string `json:"work"`      // YYYY-MM-DD
	Trade     string `json:"trade"`     // YYYY-MM-DD
}

const (
	calendarCacheTTL      = time.Minute
	calendarExpiryWarnDay = 30
	compactDateLayout     = "20060102"
	dashDateLayout        = "2006-01-02"
)

type cachedString struct {
	value    string
	loadedAt time.Time
}

// CalendarService derives business dates and evaluates collection calendars
// against sys_items without requiring Redis. Lookups are cached in-process for
// a minute and explicitly invalidated whenever settings or calendar items change.
type CalendarService struct {
	store  store.Store
	logger *log.Logger

	mu       sync.RWMutex
	settings map[string]cachedString
	lastDate map[string]cachedString
	maxDate  map[int]cachedString
	locCache *cachedLocation
}

type cachedLocation struct {
	name     string
	loc      *time.Location
	loadedAt time.Time
}

// NewCalendarService constructs a CalendarService backed by st.
func NewCalendarService(st store.Store, logger *log.Logger) *CalendarService {
	return &CalendarService{
		store:    st,
		logger:   logger,
		settings: make(map[string]cachedString),
		lastDate: make(map[string]cachedString),
		maxDate:  make(map[int]cachedString),
	}
}

// Invalidate drops all cached settings and calendar lookups. Call after any
// mutation to dict 1000, 1021, or 1022.
func (c *CalendarService) Invalidate() {
	c.mu.Lock()
	c.settings = make(map[string]cachedString)
	c.lastDate = make(map[string]cachedString)
	c.maxDate = make(map[int]cachedString)
	c.locCache = nil
	c.mu.Unlock()
}

// NormalizeCalendar maps empty or mixed-case calendar names to canonical values.
func NormalizeCalendar(calendar string) string {
	switch strings.ToUpper(strings.TrimSpace(calendar)) {
	case "", CalendarNaturalDay, "NATURE_DAY", "NATURAL":
		return CalendarNaturalDay
	case CalendarWorkDay:
		return CalendarWorkDay
	case CalendarTradeDay:
		return CalendarTradeDay
	default:
		return CalendarNaturalDay
	}
}

func calendarDictCode(calendar string) (int, bool) {
	switch NormalizeCalendar(calendar) {
	case CalendarWorkDay:
		return store.DictCodeWorkDay, true
	case CalendarTradeDay:
		return store.DictCodeTradeDay, true
	default:
		return 0, false
	}
}

// SwitchTime returns the configured daily cutover time ("HH:mm") and its
// parsed hour and minute. Falls back to store.DefaultSwitchTime (16:30).
func (c *CalendarService) SwitchTime(ctx context.Context) (string, int, int) {
	raw := c.getSetting(ctx, store.SettingSwitchTime, store.DefaultSwitchTime)
	h, m, err := ParseSwitchTime(raw)
	if err != nil {
		if c.logger != nil {
			c.logger.Printf("calendar: invalid %s=%q, falling back to %s", store.SettingSwitchTime, raw, store.DefaultSwitchTime)
		}
		h, m, _ = ParseSwitchTime(store.DefaultSwitchTime)
		return store.DefaultSwitchTime, h, m
	}
	return fmt.Sprintf("%02d:%02d", h, m), h, m
}

// ParseSwitchTime validates and parses an "HH:mm" cutover string.
func ParseSwitchTime(raw string) (hour, min int, err error) {
	s := strings.TrimSpace(raw)
	parts := strings.Split(s, ":")
	if len(parts) != 2 {
		return 0, 0, fmt.Errorf("invalid switch time %q (expected HH:mm)", raw)
	}
	h, err := strconv.Atoi(parts[0])
	if err != nil || h < 0 || h > 23 {
		return 0, 0, fmt.Errorf("invalid hour in switch time %q", raw)
	}
	m, err := strconv.Atoi(parts[1])
	if err != nil || m < 0 || m > 59 {
		return 0, 0, fmt.Errorf("invalid minute in switch time %q", raw)
	}
	return h, m, nil
}

// Location returns the configured IANA timezone, never relying on host time.Local.
func (c *CalendarService) Location(ctx context.Context) *time.Location {
	name := strings.TrimSpace(c.getSetting(ctx, store.SettingTimezone, store.DefaultTimezone))
	if name == "" {
		name = store.DefaultTimezone
	}
	c.mu.RLock()
	if c.locCache != nil && c.locCache.name == name && time.Since(c.locCache.loadedAt) < calendarCacheTTL {
		loc := c.locCache.loc
		c.mu.RUnlock()
		return loc
	}
	c.mu.RUnlock()

	loc, err := time.LoadLocation(name)
	if err != nil {
		if c.logger != nil {
			c.logger.Printf("calendar: invalid %s=%q (%v), falling back to UTC", store.SettingTimezone, name, err)
		}
		loc = time.UTC
		name = "UTC"
	}
	c.mu.Lock()
	c.locCache = &cachedLocation{name: name, loc: loc, loadedAt: time.Now()}
	c.mu.Unlock()
	return loc
}

// SchemaRefreshTimeout returns the configured day-cut refresh timeout in seconds.
func (c *CalendarService) SchemaRefreshTimeout(ctx context.Context) time.Duration {
	raw := c.getSetting(ctx, store.SettingSchemaRefreshTimeout, strconv.Itoa(store.DefaultSchemaRefreshTimeout))
	n, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || n <= 0 {
		n = store.DefaultSchemaRefreshTimeout
	}
	return time.Duration(n) * time.Second
}

// NowInLocation converts t into the configured business timezone.
func (c *CalendarService) NowInLocation(ctx context.Context, t time.Time) time.Time {
	return t.In(c.Location(ctx))
}

// BusinessPeriodDate returns the calendar date of the business period open at t.
// Before SWITCH_TIME, early-morning triggers still belong to the previous day:
// Saturday 01:30 opens Friday's period and must be checked against Friday.
func (c *CalendarService) BusinessPeriodDate(ctx context.Context, t time.Time) time.Time {
	local := c.NowInLocation(ctx, t)
	_, sh, sm := c.SwitchTime(ctx)
	today := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, local.Location())
	if local.Hour()*60+local.Minute() < sh*60+sm {
		return today.AddDate(0, 0, -1)
	}
	return today
}

// BusinessDate derives the business date (YYYY-MM-DD) a run started at t belongs
// to under calendar. Once SWITCH_TIME has passed, the cursor advances to tomorrow
// and the result is the latest calendar date strictly before the cursor.
func (c *CalendarService) BusinessDate(ctx context.Context, calendar string, t time.Time) string {
	local := c.NowInLocation(ctx, t)
	_, sh, sm := c.SwitchTime(ctx)
	today := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, local.Location())
	cursor := today
	if local.Hour()*60+local.Minute() >= sh*60+sm {
		cursor = today.AddDate(0, 0, 1)
	}
	return c.previousBusinessDay(ctx, calendar, cursor).Format(dashDateLayout)
}

// GlobalBizDate returns the global trade-day anchor (aligned with legacy BIZ_DATE)
// for dashboards, day-cut status, and fillback limits.
func (c *CalendarService) GlobalBizDate(ctx context.Context, t time.Time) string {
	return c.BusinessDate(ctx, CalendarTradeDay, t)
}

// ContextForTable returns the RunDateContext for a scheduled or default run of a
// table belonging to calendar at instant t.
func (c *CalendarService) ContextForTable(ctx context.Context, calendar string, t time.Time) RunDateContext {
	effective := c.BusinessDate(ctx, calendar, t)
	return c.ContextForRun(effective)
}

// ContextForRun anchors Natural, Work, and Trade calendars to an explicit
// effective date (YYYY-MM-DD) so fillbacks and late retries remain reproducible.
func (c *CalendarService) ContextForRun(effective string) RunDateContext {
	return c.ContextForRunWithCtx(context.Background(), effective)
}

// ContextForRunWithCtx is like ContextForRun with caller context propagation.
func (c *CalendarService) ContextForRunWithCtx(ctx context.Context, effective string) RunDateContext {
	eff := strings.TrimSpace(effective)
	if _, err := time.Parse(dashDateLayout, eff); err != nil {
		return RunDateContext{Effective: eff, Natural: eff, Work: eff, Trade: eff}
	}
	return RunDateContext{
		Effective: eff,
		Natural:   eff,
		Work:      c.CalendarDateAtOrBefore(ctx, CalendarWorkDay, eff),
		Trade:     c.CalendarDateAtOrBefore(ctx, CalendarTradeDay, eff),
	}
}

// CalendarDateAtOrBefore returns the latest date covered by calendar on or before
// dateStr (YYYY-MM-DD). Falls back to dateStr when the calendar is empty/unreadable.
func (c *CalendarService) CalendarDateAtOrBefore(ctx context.Context, calendar, dateStr string) string {
	norm := NormalizeCalendar(calendar)
	dictCode, backed := calendarDictCode(norm)
	if !backed {
		return dateStr
	}
	t, err := time.Parse(dashDateLayout, strings.TrimSpace(dateStr))
	if err != nil {
		return dateStr
	}
	if found, ok := c.lastDateOnOrBefore(ctx, dictCode, t.Format(compactDateLayout)); ok {
		if ft, err := time.Parse(compactDateLayout, found); err == nil {
			return ft.Format(dashDateLayout)
		}
	}
	return dateStr
}

// Evaluate checks whether a source using calendar may collect on date.
func (c *CalendarService) Evaluate(ctx context.Context, calendar string, date time.Time) CalendarVerdict {
	norm := NormalizeCalendar(calendar)
	dictCode, backed := calendarDictCode(norm)
	if !backed {
		return CalendarVerdict{Due: true, Reason: ReasonNaturalDay}
	}
	target := date.Format(compactDateLayout)
	maxD := c.maxCalendarDate(ctx, dictCode)
	if maxD == "" || maxD < target {
		return CalendarVerdict{Due: false, Reason: ReasonCalendarExpired}
	}
	found, ok := c.lastDateOnOrBefore(ctx, dictCode, target)
	if ok && found == target {
		return CalendarVerdict{Due: true, Reason: ReasonBusinessDay}
	}
	return CalendarVerdict{Due: false, Reason: ReasonNotBusinessDay}
}

// BusinessDatesInWindow returns the expected business dates (YYYY-MM-DD,
// ascending) within [from, to] for calendar. For dictionary-backed calendars
// (WORK_DAY/TRADE_DAY), covered reports whether the dictionary contains any
// dates at or after from so callers can warn instead of flagging every table
// as missing when a calendar has not been imported yet.
func (c *CalendarService) BusinessDatesInWindow(ctx context.Context, calendar string, from, to time.Time) (dates []string, covered bool, err error) {
	if to.Before(from) {
		return nil, true, nil
	}
	start := time.Date(from.Year(), from.Month(), from.Day(), 0, 0, 0, 0, time.UTC)
	end := time.Date(to.Year(), to.Month(), to.Day(), 0, 0, 0, 0, time.UTC)

	norm := NormalizeCalendar(calendar)
	dictCode, backed := calendarDictCode(norm)
	if !backed {
		for d := start; !d.After(end); d = d.AddDate(0, 0, 1) {
			dates = append(dates, d.Format(dashDateLayout))
		}
		return dates, true, nil
	}

	raw, err := c.store.ListCalendarDatesBetween(ctx, dictCode, start.Format(compactDateLayout), end.Format(compactDateLayout))
	if err != nil {
		return nil, false, err
	}
	if len(raw) == 0 {
		maxD := c.maxCalendarDate(ctx, dictCode)
		if maxD == "" || maxD < start.Format(compactDateLayout) {
			return nil, false, nil
		}
		return nil, true, nil
	}
	dates = make([]string, 0, len(raw))
	for _, r := range raw {
		t, parseErr := time.Parse(compactDateLayout, r)
		if parseErr != nil {
			continue
		}
		dates = append(dates, t.Format(dashDateLayout))
	}
	return dates, true, nil
}

// CoverageWarning returns a human-readable warning when a dict-backed calendar
// is missing, already expired, or will expire within 30 days.
func (c *CalendarService) CoverageWarning(ctx context.Context, calendar string, now time.Time) string {
	norm := NormalizeCalendar(calendar)
	dictCode, backed := calendarDictCode(norm)
	if !backed {
		return ""
	}
	maxD := c.maxCalendarDate(ctx, dictCode)
	if maxD == "" {
		return fmt.Sprintf("%s 日历尚未导入任何日期，使用该日历的采集将停止触发", norm)
	}
	mt, err := time.Parse(compactDateLayout, maxD)
	if err != nil {
		return ""
	}
	local := c.NowInLocation(ctx, now)
	today := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, time.UTC)
	warnFrom := today.AddDate(0, 0, calendarExpiryWarnDay)
	if mt.Before(today) {
		return fmt.Sprintf("%s 日历仅覆盖到 %s，已经过期，使用该日历的采集已停止", norm, mt.Format(dashDateLayout))
	}
	if mt.Before(warnFrom) {
		return fmt.Sprintf("%s 日历仅覆盖到 %s，请及时导入后续日期", norm, mt.Format(dashDateLayout))
	}
	return ""
}

// MaxCoveredDate returns the last date (YYYY-MM-DD) covered by a dict-backed calendar.
func (c *CalendarService) MaxCoveredDate(ctx context.Context, calendar string) string {
	dictCode, backed := calendarDictCode(calendar)
	if !backed {
		return ""
	}
	raw := c.maxCalendarDate(ctx, dictCode)
	if raw == "" {
		return ""
	}
	if t, err := time.Parse(compactDateLayout, raw); err == nil {
		return t.Format(dashDateLayout)
	}
	return raw
}

func (c *CalendarService) previousBusinessDay(ctx context.Context, calendar string, cursor time.Time) time.Time {
	prev := cursor.AddDate(0, 0, -1)
	dictCode, backed := calendarDictCode(calendar)
	if !backed {
		return prev
	}
	// Fail open on a drained calendar so data writes still get a deterministic
	// anchor while the trigger gate (Evaluate) raises an operational alert.
	if found, ok := c.lastDateOnOrBefore(ctx, dictCode, prev.Format(compactDateLayout)); ok {
		if ft, err := time.Parse(compactDateLayout, found); err == nil {
			return ft
		}
	}
	if c.logger != nil {
		c.logger.Printf("calendar: no dates on or before %s for %s, falling back to natural day", prev.Format(dashDateLayout), NormalizeCalendar(calendar))
	}
	return prev
}

func (c *CalendarService) getSetting(ctx context.Context, key, fallback string) string {
	c.mu.RLock()
	if cached, ok := c.settings[key]; ok && time.Since(cached.loadedAt) < calendarCacheTTL {
		c.mu.RUnlock()
		if cached.value == "" {
			return fallback
		}
		return cached.value
	}
	c.mu.RUnlock()

	item, err := c.store.GetSysItem(ctx, store.DictCodeSystemConfig, key)
	val := ""
	if err == nil && item != nil {
		val = strings.TrimSpace(item.ItemValue)
	}
	c.mu.Lock()
	c.settings[key] = cachedString{value: val, loadedAt: time.Now()}
	c.mu.Unlock()
	if val == "" {
		return fallback
	}
	return val
}

func (c *CalendarService) maxCalendarDate(ctx context.Context, dictCode int) string {
	c.mu.RLock()
	if cached, ok := c.maxDate[dictCode]; ok && time.Since(cached.loadedAt) < calendarCacheTTL {
		c.mu.RUnlock()
		return cached.value
	}
	c.mu.RUnlock()

	val, err := c.store.FindMaxCalendarDate(ctx, dictCode)
	if err != nil {
		if c.logger != nil {
			c.logger.Printf("calendar: find max date dict=%d: %v", dictCode, err)
		}
		return ""
	}
	c.mu.Lock()
	c.maxDate[dictCode] = cachedString{value: val, loadedAt: time.Now()}
	c.mu.Unlock()
	return val
}

func (c *CalendarService) lastDateOnOrBefore(ctx context.Context, dictCode int, dateCompact string) (string, bool) {
	key := fmt.Sprintf("%d|%s", dictCode, dateCompact)
	c.mu.RLock()
	if cached, ok := c.lastDate[key]; ok && time.Since(cached.loadedAt) < calendarCacheTTL {
		c.mu.RUnlock()
		return cached.value, cached.value != ""
	}
	c.mu.RUnlock()

	val, err := c.store.FindLastCalendarDateOnOrBefore(ctx, dictCode, dateCompact)
	if err != nil {
		if c.logger != nil {
			c.logger.Printf("calendar: lookup dict=%d on/before %s: %v", dictCode, dateCompact, err)
		}
		return "", false
	}
	c.mu.Lock()
	if len(c.lastDate) > 256 {
		c.lastDate = make(map[string]cachedString)
	}
	c.lastDate[key] = cachedString{value: val, loadedAt: time.Now()}
	c.mu.Unlock()
	return val, val != ""
}

// ParseCompactOrDashDate normalizes YYYY-MM-DD or yyyyMMdd into (compact, dash).
func ParseCompactOrDashDate(raw string) (string, string, error) {
	s := strings.TrimSpace(raw)
	if len(s) == 8 {
		t, err := time.Parse(compactDateLayout, s)
		if err != nil {
			return "", "", fmt.Errorf("invalid date %q (expected yyyyMMdd or YYYY-MM-DD)", raw)
		}
		return t.Format(compactDateLayout), t.Format(dashDateLayout), nil
	}
	t, err := time.Parse(dashDateLayout, s)
	if err != nil {
		return "", "", fmt.Errorf("invalid date %q (expected yyyyMMdd or YYYY-MM-DD)", raw)
	}
	return t.Format(compactDateLayout), t.Format(dashDateLayout), nil
}
