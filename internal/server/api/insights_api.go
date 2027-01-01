package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
)

const (
	insightTypeMissing    = "missingCollect"
	insightTypeEmpty      = "emptyCollect"
	insightTypeNoChange   = "noChange"
	insightTypeLowChange  = "lowChange"
	insightTypeHighChange = "highChange"
	insightTypeTimeChange = "timeChange"

	insightDefaultWindowDays = 14
	insightMaxWindowDays     = 90
	insightLookbackDays      = 90
	insightMaxPageSize       = 200
	insightDefaultPageSize   = 50

	insightDefaultLowRatePct  = 2.0
	insightDefaultHighRatePct = 40.0
	insightDefaultTimeRatePct = 40.0
	insightDefaultMinDays     = 2
)

var insightAllTypes = []string{
	insightTypeMissing,
	insightTypeEmpty,
	insightTypeNoChange,
	insightTypeLowChange,
	insightTypeHighChange,
	insightTypeTimeChange,
}

var insightValidTypeSet = map[string]bool{
	insightTypeMissing:    true,
	insightTypeEmpty:      true,
	insightTypeNoChange:   true,
	insightTypeLowChange:  true,
	insightTypeHighChange: true,
	insightTypeTimeChange: true,
}

type insightThresholds struct {
	LowChangeRatePct  float64 `json:"lowChangeRatePct"`
	HighChangeRatePct float64 `json:"highChangeRatePct"`
	TimeChangeRatePct float64 `json:"timeChangeRatePct"`
	MinDays           int     `json:"minDays"`
	LookbackDays      int     `json:"lookbackDays"`
}

type insightSummary struct {
	MonitoredTables int64            `json:"monitoredTables"`
	ObservedTables  int64            `json:"observedTables"`
	AnomalyTables   int64            `json:"anomalyTables"`
	AckedCount      int              `json:"ackedCount"`
	ByType          map[string]int64 `json:"byType"`
}

type insightItem struct {
	CollectionID       string   `json:"collectionId"`
	CollectionName     string   `json:"collectionName"`
	SourceID           string   `json:"sourceId"`
	SourceName         string   `json:"sourceName"`
	SourceSchema       string   `json:"sourceSchema,omitempty"`
	SourceTable        string   `json:"sourceTable"`
	TargetID           string   `json:"targetId"`
	TargetName         string   `json:"targetName"`
	TargetSchema       string   `json:"targetSchema,omitempty"`
	TargetTable        string   `json:"targetTable"`
	Calendar           string   `json:"calendar"`
	WriteMode          string   `json:"writeMode,omitempty"`
	CollectionStatus   string   `json:"collectionStatus,omitempty"`
	Types              []string `json:"types"`
	Severity           int      `json:"severity"`
	StaticDays         *int     `json:"staticDays,omitempty"`
	LastSuccessBizDate string   `json:"lastSuccessBizDate,omitempty"`
	StartDate          string   `json:"startDate,omitempty"`
	EndDate            string   `json:"endDate,omitempty"`
	DayCount           *int     `json:"dayCount,omitempty"`
	ZeroDays           *int     `json:"zeroDays,omitempty"`
	MinRows            *int64   `json:"minRows,omitempty"`
	MaxRows            *int64   `json:"maxRows,omitempty"`
	ChangeRatePct      *float64 `json:"changeRatePct,omitempty"`
	MinSecs            *int     `json:"minSecs,omitempty"`
	MaxSecs            *int     `json:"maxSecs,omitempty"`
	TimeChangeRatePct  *float64 `json:"timeChangeRatePct,omitempty"`
	ExpectedDays       *int     `json:"expectedDays,omitempty"`
	ActualDays         *int     `json:"actualDays,omitempty"`
	MissingDays        *int     `json:"missingDays,omitempty"`
	FirstMissingDate   string   `json:"firstMissingDate,omitempty"`
	LastMissingDate    string   `json:"lastMissingDate,omitempty"`
	MissingDates       []string `json:"missingDates,omitempty"`
}

type insightResponse struct {
	BizDate          string            `json:"bizDate"`
	From             string            `json:"from"`
	To               string            `json:"to"`
	Days             int               `json:"days"`
	Thresholds       insightThresholds `json:"thresholds"`
	CalendarWarnings []string          `json:"calendarWarnings,omitempty"`
	Summary          insightSummary    `json:"summary"`
	Items            []insightItem     `json:"items"`
	Page             int               `json:"page"`
	PageSize         int               `json:"pageSize"`
	Total            int               `json:"total"`
}

type insightAckView struct {
	CollectionID   string `json:"collectionId"`
	CollectionName string `json:"collectionName,omitempty"`
	SourceID       string `json:"sourceId,omitempty"`
	SourceName     string `json:"sourceName,omitempty"`
	SourceTable    string `json:"sourceTable,omitempty"`
	TargetTable    string `json:"targetTable,omitempty"`
	AnomalyType    string `json:"anomalyType"`
	Reason         string `json:"reason,omitempty"`
	ExpiresOn      string `json:"expiresOn"`
	CreatedBy      string `json:"createdBy,omitempty"`
	CreatedAt      int64  `json:"createdAt"`
	Expired        bool   `json:"expired"`
}

type insightDayStat struct {
	rows int64
	secs int
}

type insightBuilder struct {
	col                store.Collection
	sourceName         string
	targetName         string
	calendar           string
	createdDate        string
	types              map[string]bool
	staticDays         *int
	lastSuccessBizDate string
	startDate          string
	endDate            string
	dayCount           int
	hasObserved        bool
	zeroDays           int
	minRows            int64
	maxRows            int64
	changeRatePct      *float64
	minSecs            int
	maxSecs            int
	hasSecs            bool
	timeChangeRatePct  *float64
	expectedDays       int
	actualDays         int
	missingDays        int
	firstMissingDate   string
	lastMissingDate    string
	missingDates       []string
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

func splitCSVQuery(values ...string) map[string]bool {
	out := make(map[string]bool)
	for _, raw := range values {
		for _, part := range strings.Split(raw, ",") {
			p := strings.TrimSpace(part)
			if p != "" {
				out[p] = true
			}
		}
	}
	return out
}

func parseInsightDate(raw string) (time.Time, error) {
	s := strings.TrimSpace(raw)
	if len(s) != 10 {
		return time.Time{}, fmt.Errorf("date %q must use YYYY-MM-DD", raw)
	}
	t, err := time.Parse("2006-01-02", s)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid date %q: %w", raw, err)
	}
	return t, nil
}

func resolveInsightWindow(qFrom, qTo, qDays, bizDateStr string) (from, to time.Time, days int, err error) {
	bizTime, err := parseInsightDate(bizDateStr)
	if err != nil {
		now := time.Now().UTC()
		bizTime = time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	}

	rawFrom := strings.TrimSpace(qFrom)
	rawTo := strings.TrimSpace(qTo)
	if rawFrom != "" || rawTo != "" {
		if rawFrom == "" || rawTo == "" {
			return time.Time{}, time.Time{}, 0, errors.New("both 'from' and 'to' are required for a custom range")
		}
		from, err = parseInsightDate(rawFrom)
		if err != nil {
			return time.Time{}, time.Time{}, 0, err
		}
		to, err = parseInsightDate(rawTo)
		if err != nil {
			return time.Time{}, time.Time{}, 0, err
		}
		if to.Before(from) {
			return time.Time{}, time.Time{}, 0, errors.New("'to' must be on or after 'from'")
		}
		days = int(to.Sub(from).Hours()/24) + 1
		if days > insightMaxWindowDays {
			return time.Time{}, time.Time{}, 0, fmt.Errorf("date range cannot exceed %d days", insightMaxWindowDays)
		}
		return from, to, days, nil
	}

	days = insightDefaultWindowDays
	if s := strings.TrimSpace(qDays); s != "" {
		n, convErr := strconv.Atoi(s)
		if convErr != nil || n <= 0 {
			return time.Time{}, time.Time{}, 0, fmt.Errorf("invalid days %q", qDays)
		}
		days = n
	}
	if days > insightMaxWindowDays {
		days = insightMaxWindowDays
	}
	to = bizTime
	from = to.AddDate(0, 0, -(days - 1))
	return from, to, days, nil
}

func (s *Server) handleGetInsights(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	q := r.URL.Query()
	cal := s.scheduler.Calendar()
	now := time.Now()
	loc := cal.Location(ctx)
	bizDateStr := cal.GlobalBizDate(ctx, now)

	fromTime, toTime, windowDays, err := resolveInsightWindow(q.Get("from"), q.Get("to"), q.Get("days"), bizDateStr)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	fromStr := fromTime.Format("2006-01-02")
	toStr := toTime.Format("2006-01-02")

	bizTime, err := parseInsightDate(bizDateStr)
	if err != nil {
		bizTime = toTime
		bizDateStr = toStr
	}

	sourceFilter := splitCSVQuery(q.Get("sourceId"), q.Get("sourceIds"))
	targetFilter := splitCSVQuery(q.Get("targetId"), q.Get("targetIds"))
	calFilter := make(map[string]bool)
	for raw := range splitCSVQuery(q.Get("calendar"), q.Get("calendars")) {
		calFilter[scheduler.NormalizeCalendar(raw)] = true
	}
	typeFilter := splitCSVQuery(q.Get("types"))
	keyword := strings.ToLower(strings.TrimSpace(q.Get("keyword")))

	minStaticDays := 0
	if raw := strings.TrimSpace(q.Get("minStaticDays")); raw != "" {
		if n, convErr := strconv.Atoi(raw); convErr == nil && n > 0 {
			minStaticDays = n
		}
	}

	page := 1
	if raw := strings.TrimSpace(q.Get("page")); raw != "" {
		if n, convErr := strconv.Atoi(raw); convErr == nil && n >= 1 {
			page = n
		}
	}
	pageSize := insightDefaultPageSize
	if raw := strings.TrimSpace(q.Get("pageSize")); raw != "" {
		if n, convErr := strconv.Atoi(raw); convErr == nil && n >= 1 {
			pageSize = n
		}
	}
	if pageSize > insightMaxPageSize {
		pageSize = insightMaxPageSize
	}
	sortBy := strings.TrimSpace(q.Get("sortBy"))
	sortDir := strings.TrimSpace(q.Get("sortDir"))

	// 1. Load datasources and filter valid monitored collections (source enabled,
	//    collection not paused, not retired).
	dss, err := s.store.ListDataSources(ctx)
	if err != nil {
		s.logf("ERROR: insights failed to list datasources: %v", err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	dsMap := make(map[string]store.DataSource, len(dss))
	for _, ds := range dss {
		dsMap[ds.ID] = ds
	}

	cols, err := s.store.ListCollections(ctx, store.CollectionFilter{Scope: store.ScopeActive})
	if err != nil {
		s.logf("ERROR: insights failed to list collections: %v", err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	type monitoredCol struct {
		col         store.Collection
		sourceName  string
		targetName  string
		calendar    string
		createdDate string
	}
	monitored := make([]monitoredCol, 0, len(cols))
	monitoredByID := make(map[string]monitoredCol, len(cols))
	calendarsInUse := make(map[string]bool)

	for _, c := range cols {
		if c.Paused || c.RetiredAt > 0 {
			continue
		}
		src, ok := dsMap[c.SourceID]
		if !ok || !src.Enabled {
			continue
		}
		if len(sourceFilter) > 0 && !sourceFilter[c.SourceID] {
			continue
		}
		if len(targetFilter) > 0 && !targetFilter[c.TargetID] {
			continue
		}
		rawCal := strings.TrimSpace(c.Calendar)
		if rawCal == "" {
			rawCal = strings.TrimSpace(src.Calendar)
		}
		effCal := scheduler.NormalizeCalendar(rawCal)
		if len(calFilter) > 0 && !calFilter[effCal] {
			continue
		}
		targetName := ""
		if tgt, ok := dsMap[c.TargetID]; ok {
			targetName = tgt.Name
		}
		if keyword != "" {
			hay := strings.ToLower(strings.Join([]string{
				c.ID, c.Name, c.SourceSchema, c.SourceTable,
				c.TargetSchema, c.TargetTable, src.Name, targetName,
			}, " "))
			if !strings.Contains(hay, keyword) {
				continue
			}
		}
		createdDate := ""
		if c.CreatedAt > 0 {
			createdDate = time.UnixMilli(c.CreatedAt).In(loc).Format("2006-01-02")
		}
		mc := monitoredCol{
			col:         c,
			sourceName:  src.Name,
			targetName:  targetName,
			calendar:    effCal,
			createdDate: createdDate,
		}
		monitored = append(monitored, mc)
		monitoredByID[c.ID] = mc
		calendarsInUse[effCal] = true
	}

	// 2. Single scan of succeeded executions covering both the requested window
	//    and the static-days lookback window (capped at insightLookbackDays).
	lookbackFrom := bizTime.AddDate(0, 0, -(insightLookbackDays - 1))
	queryFromStr := fromStr
	if lookbackFrom.Before(fromTime) {
		queryFromStr = lookbackFrom.Format("2006-01-02")
	}
	queryToStr := toStr
	if bizTime.After(toTime) {
		queryToStr = bizDateStr
	}

	statRows, err := s.store.ListSucceededExecutionStatsByBizDate(ctx, queryFromStr, queryToStr)
	if err != nil {
		s.logf("ERROR: insights failed to query execution stats [%s..%s]: %v", queryFromStr, queryToStr, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	// SQL returns rows ordered by biz_date ASC, finished_at DESC, created_at DESC,
	// so the first row seen per (collection_id, biz_date) is the latest attempt.
	byColDate := make(map[string]map[string]insightDayStat, len(monitored))
	for _, r := range statRows {
		if _, ok := monitoredByID[r.CollectionID]; !ok {
			continue
		}
		biz := strings.TrimSpace(r.BizDate)
		if biz == "" {
			continue
		}
		perDate := byColDate[r.CollectionID]
		if perDate == nil {
			perDate = make(map[string]insightDayStat)
			byColDate[r.CollectionID] = perDate
		}
		if _, exists := perDate[biz]; exists {
			continue
		}
		secs := 0
		if r.StartedAt > 0 && r.FinishedAt >= r.StartedAt {
			secs = int(math.Round(float64(r.FinishedAt-r.StartedAt) / 1000.0))
		}
		perDate[biz] = insightDayStat{rows: r.TotalRows, secs: secs}
	}

	// 3. Evaluate row/timing anomalies within [fromStr, toStr].
	builders := make(map[string]*insightBuilder)
	ensureBuilder := func(mc monitoredCol) *insightBuilder {
		b := builders[mc.col.ID]
		if b == nil {
			b = &insightBuilder{
				col:         mc.col,
				sourceName:  mc.sourceName,
				targetName:  mc.targetName,
				calendar:    mc.calendar,
				createdDate: mc.createdDate,
				types:       make(map[string]bool),
			}
			builders[mc.col.ID] = b
		}
		return b
	}

	var observedTables int64
	for _, mc := range monitored {
		perDate := byColDate[mc.col.ID]
		if len(perDate) == 0 {
			continue
		}
		var (
			dayCount  int
			zeroDays  int
			startDate string
			endDate   string
			minRows   int64
			maxRows   int64
			minSecs   int
			maxSecs   int
			hasSecs   bool
		)
		for d, st := range perDate {
			if d < fromStr || d > toStr {
				continue
			}
			if dayCount == 0 {
				startDate = d
				endDate = d
				minRows = st.rows
				maxRows = st.rows
			} else {
				if d < startDate {
					startDate = d
				}
				if d > endDate {
					endDate = d
				}
				if st.rows < minRows {
					minRows = st.rows
				}
				if st.rows > maxRows {
					maxRows = st.rows
				}
			}
			if st.rows == 0 {
				zeroDays++
			}
			if st.secs > 0 {
				if !hasSecs {
					minSecs = st.secs
					maxSecs = st.secs
					hasSecs = true
				} else {
					if st.secs < minSecs {
						minSecs = st.secs
					}
					if st.secs > maxSecs {
						maxSecs = st.secs
					}
				}
			}
			dayCount++
		}
		if dayCount == 0 {
			continue
		}
		observedTables++
		if dayCount < insightDefaultMinDays {
			continue
		}

		populateObs := func(b *insightBuilder) {
			b.hasObserved = true
			b.startDate = startDate
			b.endDate = endDate
			b.dayCount = dayCount
			b.zeroDays = zeroDays
			b.minRows = minRows
			b.maxRows = maxRows
			b.minSecs = minSecs
			b.maxSecs = maxSecs
			b.hasSecs = hasSecs
		}

		if minRows == 0 {
			b := ensureBuilder(mc)
			populateObs(b)
			b.types[insightTypeEmpty] = true
		} else {
			rate := round2(math.Abs(float64(maxRows-minRows)) * 100.0 / float64(minRows))
			if minRows == maxRows {
				b := ensureBuilder(mc)
				populateObs(b)
				b.types[insightTypeNoChange] = true
			} else if rate > 0 && rate < insightDefaultLowRatePct {
				b := ensureBuilder(mc)
				populateObs(b)
				rCopy := rate
				b.changeRatePct = &rCopy
				b.types[insightTypeLowChange] = true
			}
			if rate > insightDefaultHighRatePct {
				b := ensureBuilder(mc)
				populateObs(b)
				rCopy := rate
				b.changeRatePct = &rCopy
				b.types[insightTypeHighChange] = true
			}
		}

		if hasSecs && minSecs > 0 {
			timeRate := round2(math.Abs(float64(maxSecs-minSecs)) * 100.0 / float64(minSecs))
			if timeRate > insightDefaultTimeRatePct {
				b := ensureBuilder(mc)
				populateObs(b)
				rCopy := timeRate
				b.timeChangeRatePct = &rCopy
				b.types[insightTypeTimeChange] = true
			}
		}
	}

	// 4. Evaluate missing collection days per calendar.
	expectedByCal := make(map[string][]string, len(calendarsInUse))
	var calendarWarnings []string
	calKeys := make([]string, 0, len(calendarsInUse))
	for k := range calendarsInUse {
		calKeys = append(calKeys, k)
	}
	sort.Strings(calKeys)
	for _, calName := range calKeys {
		dates, covered, err := cal.BusinessDatesInWindow(ctx, calName, fromTime, toTime)
		if err != nil {
			s.logf("ERROR: insights failed to load calendar %s dates: %v", calName, err)
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		if !covered {
			msg := fmt.Sprintf("%s 日历未覆盖区间 %s ~ %s，已跳过该日历下的缺采检查", calName, fromStr, toStr)
			calendarWarnings = append(calendarWarnings, msg)
			s.logf("WARN: insights skipped missing-collect check: %s", msg)
			continue
		}
		expectedByCal[calName] = dates
	}

	for _, mc := range monitored {
		expected, ok := expectedByCal[mc.calendar]
		if !ok || len(expected) == 0 {
			continue
		}
		perDate := byColDate[mc.col.ID]
		var missing []string
		expectedDays := 0
		for _, d := range expected {
			if mc.createdDate != "" && d < mc.createdDate {
				continue
			}
			expectedDays++
			if _, ok := perDate[d]; !ok {
				missing = append(missing, d)
			}
		}
		if len(missing) == 0 {
			continue
		}
		b := ensureBuilder(mc)
		b.types[insightTypeMissing] = true
		b.expectedDays = expectedDays
		b.actualDays = expectedDays - len(missing)
		b.missingDays = len(missing)
		b.firstMissingDate = missing[0]
		b.lastMissingDate = missing[len(missing)-1]
		if len(missing) > 15 {
			b.missingDates = missing[:15]
		} else {
			b.missingDates = missing
		}
	}

	// Missing days take precedence over trend signals so an operator never sees a
	// table that stopped producing mislabeled as "no change" and pauses it.
	for _, b := range builders {
		if b.types[insightTypeMissing] {
			b.types = map[string]bool{insightTypeMissing: true}
		}
	}

	// 5. Suppress active acknowledgements (auto-expiring by business date).
	acks, err := s.store.ListInsightAcks(ctx, bizDateStr)
	if err != nil {
		s.logf("ERROR: insights failed to list acks: %v", err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	ackSet := make(map[string]map[string]bool, len(acks))
	for _, a := range acks {
		m := ackSet[a.CollectionID]
		if m == nil {
			m = make(map[string]bool)
			ackSet[a.CollectionID] = m
		}
		m[a.AnomalyType] = true
	}
	for id, b := range builders {
		if ackedTypes, ok := ackSet[id]; ok {
			for t := range ackedTypes {
				delete(b.types, t)
			}
		}
		if len(b.types) == 0 {
			delete(builders, id)
		}
	}

	// 6. Compute static days (lookback up to insightLookbackDays from bizDateStr)
	//    and apply minStaticDays filter strictly to noChange.
	lookbackFromStr := lookbackFrom.Format("2006-01-02")
	for id, b := range builders {
		perDate := byColDate[id]
		dates := make([]string, 0, len(perDate))
		for d := range perDate {
			if d >= lookbackFromStr && d <= bizDateStr {
				dates = append(dates, d)
			}
		}
		sort.Strings(dates)

		var (
			lastChange string
			lastStats  string
			prevRows   int64
			hasPrev    bool
		)
		for _, d := range dates {
			cur := perDate[d].rows
			if !hasPrev || cur != prevRows {
				lastChange = d
			}
			prevRows = cur
			hasPrev = true
			lastStats = d
		}
		if lastStats != "" {
			b.lastSuccessBizDate = lastStats
		} else {
			// Fall back to latest recorded biz date outside lookback if any.
			for d := range perDate {
				if d > b.lastSuccessBizDate && d <= bizDateStr {
					b.lastSuccessBizDate = d
				}
			}
		}
		baseline := ""
		if lastChange != "" {
			baseline = lastChange
		} else if lastStats != "" {
			baseline = b.createdDate
		}
		if baseline != "" {
			if bt, parseErr := parseInsightDate(baseline); parseErr == nil {
				sd := int(bizTime.Sub(bt).Hours() / 24)
				if sd < 0 {
					sd = 0
				}
				b.staticDays = &sd
			}
		}

		if minStaticDays > 0 && b.types[insightTypeNoChange] {
			if b.staticDays == nil || *b.staticDays < minStaticDays {
				delete(b.types, insightTypeNoChange)
			}
		}
		if len(b.types) == 0 {
			delete(builders, id)
		}
	}

	// 7. Build summary counts before type-tab filtering so tab badges stay accurate.
	byType := make(map[string]int64, len(insightAllTypes))
	for _, t := range insightAllTypes {
		byType[t] = 0
	}
	items := make([]insightItem, 0, len(builders))
	for _, b := range builders {
		for t := range b.types {
			byType[t]++
		}
		item := buildInsightItem(b)
		if len(typeFilter) > 0 {
			matched := false
			for _, t := range item.Types {
				if typeFilter[t] {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}
		items = append(items, item)
	}

	sortInsightItems(items, sortBy, sortDir)

	total := len(items)
	start := (page - 1) * pageSize
	if start > total {
		start = total
	}
	end := start + pageSize
	if end > total {
		end = total
	}
	pageItems := items[start:end]

	writeJSON(w, http.StatusOK, insightResponse{
		BizDate: bizDateStr,
		From:    fromStr,
		To:      toStr,
		Days:    windowDays,
		Thresholds: insightThresholds{
			LowChangeRatePct:  insightDefaultLowRatePct,
			HighChangeRatePct: insightDefaultHighRatePct,
			TimeChangeRatePct: insightDefaultTimeRatePct,
			MinDays:           insightDefaultMinDays,
			LookbackDays:      insightLookbackDays,
		},
		CalendarWarnings: calendarWarnings,
		Summary: insightSummary{
			MonitoredTables: int64(len(monitored)),
			ObservedTables:  observedTables,
			AnomalyTables:   int64(len(builders)),
			AckedCount:      len(acks),
			ByType:          byType,
		},
		Items:    pageItems,
		Page:     page,
		PageSize: pageSize,
		Total:    total,
	})
}

func buildInsightItem(b *insightBuilder) insightItem {
	types := make([]string, 0, len(b.types))
	for _, t := range insightAllTypes {
		if b.types[t] {
			types = append(types, t)
		}
	}
	item := insightItem{
		CollectionID:       b.col.ID,
		CollectionName:     b.col.Name,
		SourceID:           b.col.SourceID,
		SourceName:         b.sourceName,
		SourceSchema:       b.col.SourceSchema,
		SourceTable:        b.col.SourceTable,
		TargetID:           b.col.TargetID,
		TargetName:         b.targetName,
		TargetSchema:       b.col.TargetSchema,
		TargetTable:        b.col.TargetTable,
		Calendar:           b.calendar,
		WriteMode:          b.col.WriteMode,
		CollectionStatus:   b.col.CollectionStatus,
		Types:              types,
		Severity:           insightSeverity(b),
		StaticDays:         b.staticDays,
		LastSuccessBizDate: b.lastSuccessBizDate,
	}
	if b.hasObserved {
		dc := b.dayCount
		minR := b.minRows
		maxR := b.maxRows
		item.StartDate = b.startDate
		item.EndDate = b.endDate
		item.DayCount = &dc
		item.MinRows = &minR
		item.MaxRows = &maxR
		if b.types[insightTypeEmpty] {
			zd := b.zeroDays
			item.ZeroDays = &zd
		}
		if b.types[insightTypeLowChange] || b.types[insightTypeHighChange] {
			item.ChangeRatePct = b.changeRatePct
		}
		if b.types[insightTypeTimeChange] && b.hasSecs {
			ms := b.minSecs
			xs := b.maxSecs
			item.MinSecs = &ms
			item.MaxSecs = &xs
			item.TimeChangeRatePct = b.timeChangeRatePct
		}
	}
	if b.types[insightTypeMissing] {
		ed := b.expectedDays
		ad := b.actualDays
		md := b.missingDays
		item.ExpectedDays = &ed
		item.ActualDays = &ad
		item.MissingDays = &md
		item.FirstMissingDate = b.firstMissingDate
		item.LastMissingDate = b.lastMissingDate
		item.MissingDates = b.missingDates
	}
	return item
}

func insightSeverity(b *insightBuilder) int {
	max := 0
	for t := range b.types {
		v := 0
		switch t {
		case insightTypeMissing:
			switch {
			case b.missingDays >= 7:
				v = 100
			case b.missingDays >= 3:
				v = 80
			default:
				v = 60
			}
		case insightTypeEmpty:
			if b.dayCount > 0 && b.zeroDays >= b.dayCount {
				v = 90
			} else {
				v = 75
			}
		case insightTypeNoChange:
			switch {
			case b.staticDays != nil && *b.staticDays >= 90:
				v = 85
			case b.staticDays != nil && *b.staticDays >= 30:
				v = 70
			default:
				v = 50
			}
		case insightTypeHighChange:
			if b.changeRatePct != nil && *b.changeRatePct >= 100 {
				v = 65
			} else {
				v = 55
			}
		case insightTypeTimeChange:
			if b.timeChangeRatePct != nil && *b.timeChangeRatePct >= 200 {
				v = 55
			} else {
				v = 45
			}
		case insightTypeLowChange:
			v = 40
		}
		if v > max {
			max = v
		}
	}
	return max
}

func insightImpact(it insightItem) float64 {
	var impact float64
	if it.MissingDays != nil && float64(*it.MissingDays) > impact {
		impact = float64(*it.MissingDays)
	}
	if it.StaticDays != nil && float64(*it.StaticDays) > impact {
		impact = float64(*it.StaticDays)
	}
	if it.ChangeRatePct != nil && *it.ChangeRatePct > impact {
		impact = *it.ChangeRatePct
	}
	if it.TimeChangeRatePct != nil && *it.TimeChangeRatePct > impact {
		impact = *it.TimeChangeRatePct
	}
	if it.DayCount != nil && float64(*it.DayCount) > impact {
		impact = float64(*it.DayCount)
	}
	return impact
}

func cmpOptInt(a, b *int, desc bool) int {
	if a == nil && b == nil {
		return 0
	}
	if a == nil {
		return 1
	}
	if b == nil {
		return -1
	}
	if *a == *b {
		return 0
	}
	if desc {
		if *a > *b {
			return -1
		}
		return 1
	}
	if *a < *b {
		return -1
	}
	return 1
}

func cmpOptFloat(a, b *float64, desc bool) int {
	if a == nil && b == nil {
		return 0
	}
	if a == nil {
		return 1
	}
	if b == nil {
		return -1
	}
	if *a == *b {
		return 0
	}
	if desc {
		if *a > *b {
			return -1
		}
		return 1
	}
	if *a < *b {
		return -1
	}
	return 1
}

func cmpOptString(a, b string, desc bool) int {
	if a == "" && b == "" {
		return 0
	}
	if a == "" {
		return 1
	}
	if b == "" {
		return -1
	}
	c := strings.Compare(strings.ToLower(a), strings.ToLower(b))
	if desc {
		return -c
	}
	return c
}

func sortInsightItems(items []insightItem, sortBy, sortDir string) {
	ascDefault := sortBy == "lastSuccessBizDate" || sortBy == "sourceName" || sortBy == "sourceTable"
	desc := !ascDefault
	if strings.EqualFold(sortDir, "asc") {
		desc = false
	} else if strings.EqualFold(sortDir, "desc") {
		desc = true
	}

	sort.Slice(items, func(i, j int) bool {
		a, b := items[i], items[j]
		var c int
		switch sortBy {
		case "missingDays":
			c = cmpOptInt(a.MissingDays, b.MissingDays, desc)
		case "staticDays":
			c = cmpOptInt(a.StaticDays, b.StaticDays, desc)
		case "dayCount":
			c = cmpOptInt(a.DayCount, b.DayCount, desc)
		case "changeRatePct":
			c = cmpOptFloat(a.ChangeRatePct, b.ChangeRatePct, desc)
		case "timeChangeRatePct":
			c = cmpOptFloat(a.TimeChangeRatePct, b.TimeChangeRatePct, desc)
		case "lastSuccessBizDate":
			c = cmpOptString(a.LastSuccessBizDate, b.LastSuccessBizDate, desc)
		case "sourceName":
			c = cmpOptString(a.SourceName, b.SourceName, desc)
		case "sourceTable":
			c = cmpOptString(a.SourceTable, b.SourceTable, desc)
		default:
			if a.Severity != b.Severity {
				return a.Severity > b.Severity
			}
			ia, ib := insightImpact(a), insightImpact(b)
			if ia != ib {
				return ia > ib
			}
			return a.CollectionID < b.CollectionID
		}
		if c != 0 {
			return c < 0
		}
		if a.Severity != b.Severity {
			return a.Severity > b.Severity
		}
		return a.CollectionID < b.CollectionID
	})
}

func (s *Server) handleListInsightAcks(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	bizDate := s.scheduler.Calendar().GlobalBizDate(ctx, time.Now())
	includeExpired := strings.EqualFold(r.URL.Query().Get("includeExpired"), "true")

	queryBiz := bizDate
	if includeExpired {
		queryBiz = ""
	}
	acks, err := s.store.ListInsightAcks(ctx, queryBiz)
	if err != nil {
		s.logf("ERROR: list insight acks failed: %v", err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	colMap := make(map[string]store.Collection)
	if cols, err := s.store.ListCollections(ctx, store.CollectionFilter{Scope: store.ScopeAll}); err == nil {
		for _, c := range cols {
			colMap[c.ID] = c
		}
	}
	dsNames := make(map[string]string)
	if dss, err := s.store.ListDataSources(ctx); err == nil {
		for _, ds := range dss {
			dsNames[ds.ID] = ds.Name
		}
	}

	out := make([]insightAckView, 0, len(acks))
	for _, a := range acks {
		v := insightAckView{
			CollectionID: a.CollectionID,
			AnomalyType:  a.AnomalyType,
			Reason:       a.Reason,
			ExpiresOn:    a.ExpiresOn,
			CreatedBy:    a.CreatedBy,
			CreatedAt:    a.CreatedAt,
			Expired:      a.ExpiresOn < bizDate,
		}
		if col, ok := colMap[a.CollectionID]; ok {
			v.CollectionName = col.Name
			v.SourceID = col.SourceID
			v.SourceName = dsNames[col.SourceID]
			v.SourceTable = col.SourceTable
			v.TargetTable = col.TargetTable
		}
		out = append(out, v)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"bizDate": bizDate,
		"acks":    out,
	})
}

func (s *Server) handleCreateInsightAck(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	var req struct {
		CollectionID string `json:"collectionId"`
		AnomalyType  string `json:"anomalyType"`
		ExpiresOn    string `json:"expiresOn"`
		Reason       string `json:"reason"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json: "+err.Error())
		return
	}
	colID := strings.TrimSpace(req.CollectionID)
	anomalyType := strings.TrimSpace(req.AnomalyType)
	expiresOn := strings.TrimSpace(req.ExpiresOn)
	reason := strings.TrimSpace(req.Reason)

	if colID == "" {
		writeError(w, http.StatusBadRequest, "collectionId is required")
		return
	}
	if !insightValidTypeSet[anomalyType] {
		writeError(w, http.StatusBadRequest, "invalid anomalyType: "+anomalyType)
		return
	}
	if _, err := parseInsightDate(expiresOn); err != nil {
		writeError(w, http.StatusBadRequest, "expiresOn must be YYYY-MM-DD")
		return
	}
	bizDate := s.scheduler.Calendar().GlobalBizDate(ctx, time.Now())
	if expiresOn < bizDate {
		writeError(w, http.StatusBadRequest, "expiresOn cannot be before current business date "+bizDate)
		return
	}
	if len([]rune(reason)) > 500 {
		writeError(w, http.StatusBadRequest, "reason cannot exceed 500 characters")
		return
	}

	col, err := s.store.GetCollection(ctx, colID)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "collection not found")
		return
	}
	if err != nil {
		s.logf("ERROR: insight ack lookup collection %s failed: %v", colID, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if !s.requireSourceOperate(w, r, col.SourceID) {
		return
	}

	actor := s.insightActor(ctx)
	ack := &store.InsightAck{
		CollectionID: colID,
		AnomalyType:  anomalyType,
		Reason:       reason,
		ExpiresOn:    expiresOn,
		CreatedBy:    actor,
		CreatedAt:    time.Now().UnixMilli(),
	}
	if err := s.store.UpsertInsightAck(ctx, ack); err != nil {
		s.logf("ERROR: upsert insight ack (%s, %s) failed: %v", colID, anomalyType, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.recordAudit(r, "insight.ack.create", "collection", colID, col.SourceID, store.AuditOutcomeSuccess, map[string]any{
		"anomalyType": anomalyType,
		"expiresOn":   expiresOn,
		"reason":      reason,
	})
	s.logf("INFO: insight ack created collection=%s type=%s expiresOn=%s actor=%s", colID, anomalyType, expiresOn, actor)
	writeJSON(w, http.StatusOK, ack)
}

func (s *Server) handleDeleteInsightAck(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	colID := strings.TrimSpace(r.PathValue("collectionId"))
	anomalyType := strings.TrimSpace(r.PathValue("anomalyType"))
	if colID == "" || !insightValidTypeSet[anomalyType] {
		writeError(w, http.StatusBadRequest, "invalid collectionId or anomalyType")
		return
	}

	sourceID := ""
	col, err := s.store.GetCollection(ctx, colID)
	if err == nil {
		sourceID = col.SourceID
		if !s.requireSourceOperate(w, r, col.SourceID) {
			return
		}
	} else if errors.Is(err, store.ErrNotFound) {
		if !s.requireAdmin(w, r) {
			return
		}
	} else {
		s.logf("ERROR: delete insight ack lookup collection %s failed: %v", colID, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	if err := s.store.DeleteInsightAck(ctx, colID, anomalyType); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "acknowledgement not found")
			return
		}
		s.logf("ERROR: delete insight ack (%s, %s) failed: %v", colID, anomalyType, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.recordAudit(r, "insight.ack.delete", "collection", colID, sourceID, store.AuditOutcomeSuccess, map[string]any{
		"anomalyType": anomalyType,
	})
	s.logf("INFO: insight ack deleted collection=%s type=%s actor=%s", colID, anomalyType, s.insightActor(ctx))
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) insightActor(ctx context.Context) string {
	if p := principalFromContext(ctx); p != nil && strings.TrimSpace(p.Username) != "" {
		return p.Username
	}
	if !s.opts.AuthEnabled {
		return "system"
	}
	return "anonymous"
}
