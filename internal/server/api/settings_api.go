package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
)

var (
	templatePlaceholderRe = regexp.MustCompile(`\$\{([^{}]+)\}`)
	defaultJobTemplates   = map[string]string{
		"R2H": store.DefaultRdbms2HdfsJobTemplate,
		"R2R": store.DefaultRdbms2RdbmsJobTemplate,
		"rR":  store.DefaultRdbmsReaderTemplate,
		"wH":  store.DefaultHdfsWriterTemplate,
		"wR":  store.DefaultRdbmsWriterTemplate,
		"wD":  store.DefaultDorisWriterTemplate,
	}
)

// --- Day-Cut Hooks wired into Scheduler ---

func (s *Server) refreshCollectionForDayCut(ctx context.Context, col *store.Collection, rdc scheduler.RunDateContext) store.DayCutTableResult {
	res := store.DayCutTableResult{
		CollectionID:   col.ID,
		CollectionName: col.Name,
		BizDate:        rdc.Effective,
		ContractOK:     true,
	}

	src, err := s.store.GetDataSource(ctx, col.SourceID)
	if err != nil {
		res.Status = "skipped"
		res.Error = fmt.Sprintf("load source datasource: %v", err)
		return res
	}
	var dst *store.DataSource
	if strings.TrimSpace(col.TargetID) != "" {
		dst, err = s.store.GetDataSource(ctx, col.TargetID)
		if err != nil {
			res.Status = "skipped"
			res.Error = fmt.Sprintf("load target datasource: %v", err)
			return res
		}
	}

	sourceMeta, err := s.describeTable(ctx, src, col.SourceSchema, col.SourceTable)
	if err != nil {
		// Source unreachability during day-cut must not fail the collection itself.
		res.Status = "skipped"
		res.Error = fmt.Sprintf("source introspection skipped: %v", err)
		return res
	}

	prevMappings, err := s.store.ListColumnMappings(ctx, col.ID)
	if err != nil {
		res.Status = "failed"
		res.ContractOK = false
		res.Error = fmt.Sprintf("list column mappings: %v", err)
		return res
	}

	now := time.Now().UnixMilli()
	targetDialect := ResolveTargetDialect(dst)
	updatedMappings, changes := DiffSourceSchemaWithDict(col, prevMappings, sourceMeta, targetDialect, s.getHiveTypeMapping(ctx), now)

	if err := s.store.ReplaceColumnMappings(ctx, col.ID, updatedMappings); err != nil {
		res.Status = "failed"
		res.ContractOK = false
		res.Error = fmt.Sprintf("save column mappings: %v", err)
		return res
	}
	if len(changes) > 0 {
		if err := s.store.InsertSchemaChanges(ctx, changes); err != nil {
			res.Status = "failed"
			res.ContractOK = false
			res.Error = fmt.Sprintf("record schema changes: %v", err)
			return res
		}
		res.Changes = len(changes)
		res.Status = "changed"
	} else {
		res.Status = "unchanged"
	}

	if dst == nil {
		return res
	}

	partitions, err := s.store.ListPartitionBindings(ctx, col.ID)
	if err != nil {
		res.Status = "failed"
		res.ContractOK = false
		res.Error = fmt.Sprintf("list partition bindings: %v", err)
		return res
	}

	targetMeta, _ := s.describeTable(ctx, dst, col.TargetSchema, col.TargetTable)
	// EXTERNAL collections never execute DDL — only validate target contract.
	if !strings.EqualFold(col.SchemaMode, store.SchemaModeExternal) && len(changes) > 0 {
		ddlPlan := BuildEvolutionDDL(col, updatedMappings, partitions, targetMeta, targetDialect, dst.TargetFamily, dst.Config)
		if len(ddlPlan.Statements) > 0 {
			if err := s.executeManagedDDL(ctx, dst, col.ID, ddlPlan.Statements); err != nil {
				res.Status = "failed"
				res.ContractOK = false
				res.Error = fmt.Sprintf("apply managed ddl: %v", err)
				return res
			}
			targetMeta, _ = s.describeTable(ctx, dst, col.TargetSchema, col.TargetTable)
		}
	}

	report := ValidateTargetContract(col, updatedMappings, partitions, targetMeta, targetDialect, dst.TargetFamily)
	if report.Fingerprint != "" {
		_ = s.store.UpdateCollectionSchemaFingerprint(ctx, col.ID, report.Fingerprint, report.CheckedAt)
	}
	errCount := 0
	for _, f := range report.Findings {
		if strings.EqualFold(f.Severity, "ERROR") {
			errCount++
		}
	}
	res.ContractOK = report.Status != "ERROR"
	res.ContractErrors = errCount
	return res
}

func (s *Server) handleDailySummary(ctx context.Context, summaryBizDate, tradeBizDate string, cols []store.Collection) {
	if s.alerts == nil || strings.TrimSpace(summaryBizDate) == "" {
		return
	}
	eventKey := "daily-summary:" + summaryBizDate
	if existing, err := s.store.ListAlertEvents(ctx, "", store.AlertEventDailySummary, 60); err == nil {
		for _, ev := range existing {
			if ev.EventKey == eventKey {
				s.logf("INFO: daily summary already emitted for bizDate=%s, skipping", summaryBizDate)
				return
			}
		}
	} else {
		s.logf("ERROR: daily summary failed to check existing events: %v", err)
	}

	var (
		total        int
		succeeded    int
		failed       int
		running      int
		waiting      int
		waitSchema   int
		notCollected int
		paused       int
	)
	for _, c := range cols {
		if c.RetiredAt > 0 || !c.SourceEnabled {
			continue
		}
		if c.Paused {
			paused++
			continue
		}
		total++
		switch strings.ToUpper(strings.TrimSpace(c.CollectionStatus)) {
		case store.CollectionStatusCollected:
			succeeded++
		case store.CollectionStatusFailed:
			failed++
		case store.CollectionStatusRunning:
			running++
		case store.CollectionStatusWaiting:
			waiting++
		case store.CollectionStatusWaitSchema:
			waitSchema++
		default:
			notCollected++
		}
	}

	completionRate := 0.0
	if total > 0 {
		if succeeded == total {
			completionRate = 100.0
		} else {
			completionRate = float64(int(float64(succeeded)*1000/float64(total))) / 10
		}
	}

	// Count at most one latest succeeded business date per active collection
	// within [min(summaryBizDate, tradeBizDate), max(...)] so weekend/Monday
	// rollovers never double-count a natural-day table across Friday and Sunday.
	activeIDs := make(map[string]bool, len(cols))
	for _, c := range cols {
		if c.RetiredAt > 0 || !c.SourceEnabled || c.Paused {
			continue
		}
		activeIDs[c.ID] = true
	}
	fromBiz := summaryBizDate
	if tradeBizDate != "" && tradeBizDate < fromBiz {
		fromBiz = tradeBizDate
	}
	toBiz := summaryBizDate
	if tradeBizDate != "" && tradeBizDate > toBiz {
		toBiz = tradeBizDate
	}
	var totalRows, totalBytes int64
	if stats, err := s.store.ListSucceededExecutionStatsByBizDate(ctx, fromBiz, toBiz); err == nil {
		// SQL returns rows ordered by biz_date ASC, finished_at DESC, created_at DESC;
		// keep the latest biz_date (and latest finished attempt on that date) per table.
		type bestStat struct {
			bizDate string
			rows    int64
			bytes   int64
		}
		bestByCol := make(map[string]bestStat, len(activeIDs))
		for _, r := range stats {
			if !activeIDs[r.CollectionID] {
				continue
			}
			if r.BizDate != summaryBizDate && r.BizDate != tradeBizDate {
				continue
			}
			if prev, exists := bestByCol[r.CollectionID]; exists && prev.bizDate >= r.BizDate {
				continue
			}
			bestByCol[r.CollectionID] = bestStat{
				bizDate: r.BizDate,
				rows:    r.TotalRows,
				bytes:   r.TotalBytes,
			}
		}
		for _, bs := range bestByCol {
			totalRows += bs.rows
			totalBytes += bs.bytes
		}
	} else {
		s.logf("ERROR: daily summary failed to load execution stats [%s..%s]: %v", fromBiz, toBiz, err)
	}

	severity := store.AlertSeverityInfo
	if failed > 0 || notCollected > 0 || waitSchema > 0 {
		severity = store.AlertSeverityWarning
	}
	payload, _ := json.Marshal(map[string]any{
		"bizDate":        summaryBizDate,
		"tradeBizDate":   tradeBizDate,
		"total":          total,
		"succeeded":      succeeded,
		"failed":         failed,
		"running":        running,
		"waiting":        waiting,
		"waitSchema":     waitSchema,
		"notCollected":   notCollected,
		"paused":         paused,
		"completionRate": completionRate,
		"totalRows":      totalRows,
		"totalBytes":     totalBytes,
	})
	title := fmt.Sprintf("每日采集汇总 (%s) 完成率 %.1f%%", summaryBizDate, completionRate)
	msg := fmt.Sprintf(
		"业务日期: %s (交易日: %s)\n有效表: %d | 成功: %d | 失败: %d | 未采: %d | 运行/等待: %d | 待更新结构: %d | 已停采: %d\n成功总行数: %d | 成功总字节: %d",
		summaryBizDate, tradeBizDate, total, succeeded, failed, notCollected, running+waiting, waitSchema, paused, totalRows, totalBytes,
	)
	if _, err := s.alerts.EmitEvent(ctx, AlertEmitInput{
		EventKey:       eventKey,
		EventType:      store.AlertEventDailySummary,
		Severity:       severity,
		Title:          title,
		Message:        msg,
		Payload:        payload,
		AutoResolved:   true,
		SkipOpenDedupe: true,
	}); err != nil {
		s.logf("ERROR: emit daily summary event for %s failed: %v", summaryBizDate, err)
		return
	}
	s.logf("INFO: daily summary emitted bizDate=%s severity=%s total=%d succeeded=%d failed=%d notCollected=%d rows=%d",
		summaryBizDate, severity, total, succeeded, failed, notCollected, totalRows)
}

func (s *Server) handleDayCutOutcome(ctx context.Context, run *store.DayCutRun) {
	if s.alerts == nil || run == nil {
		return
	}
	const eventKey = "daycut:refresh"
	payload, _ := json.Marshal(map[string]any{
		"runId":          run.ID,
		"bizDate":        run.BizDate,
		"triggerType":    run.TriggerType,
		"status":         run.Status,
		"tablesTotal":    run.TablesTotal,
		"tablesChanged":  run.TablesChanged,
		"tablesSkipped":  run.TablesSkipped,
		"tablesFailed":   run.TablesFailed,
		"contractErrors": run.ContractErrors,
	})

	switch run.Status {
	case store.DayCutStatusSuccess:
		openEv, err := s.store.GetOpenAlertEventByKey(ctx, eventKey)
		if err != nil || openEv == nil {
			return
		}
		now := time.Now().UnixMilli()
		openEv.Status = store.AlertStatusResolved
		openEv.ResolvedAt = now
		openEv.LastSeenAt = now
		_ = s.store.UpdateAlertEvent(ctx, openEv)
		_, _ = s.alerts.EmitEvent(ctx, AlertEmitInput{
			EventKey:       eventKey + ":recovered:" + run.ID,
			EventType:      store.AlertEventSystem,
			Severity:       store.AlertSeverityInfo,
			Title:          fmt.Sprintf("切日刷新已恢复 (%s)", run.BizDate),
			Message:        fmt.Sprintf("共检查 %d 张表，变更 %d，跳过 %d，无失败或契约错误。", run.TablesTotal, run.TablesChanged, run.TablesSkipped),
			Payload:        payload,
			AutoResolved:   true,
			SkipOpenDedupe: true,
		})
	case store.DayCutStatusPartial:
		_, _ = s.alerts.EmitEvent(ctx, AlertEmitInput{
			EventKey:  eventKey,
			EventType: store.AlertEventSystem,
			Severity:  store.AlertSeverityWarning,
			Title:     fmt.Sprintf("切日刷新部分异常 (%s)", run.BizDate),
			Message: fmt.Sprintf("总表数: %d | 变更: %d | 跳过: %d | 失败: %d | 契约错误: %d",
				run.TablesTotal, run.TablesChanged, run.TablesSkipped, run.TablesFailed, run.ContractErrors),
			Payload: payload,
		})
	case store.DayCutStatusFailed, store.DayCutStatusTimedOut:
		_, _ = s.alerts.EmitEvent(ctx, AlertEmitInput{
			EventKey:  eventKey,
			EventType: store.AlertEventSystem,
			Severity:  store.AlertSeverityCritical,
			Title:     fmt.Sprintf("切日刷新失败 (%s)", run.BizDate),
			Message:   fmt.Sprintf("状态: %s | 阶段: %s | 错误: %s", run.Status, run.Stage, run.ErrorMessage),
			Payload:   payload,
		})
	}
}

func (s *Server) handleCalendarExpiredAlert(ctx context.Context, calendar, periodDate, maxCovered string) {
	if s.alerts == nil {
		return
	}
	eventKey := fmt.Sprintf("calendar:expired:%s:%s", calendar, periodDate)
	if maxCovered == "" {
		maxCovered = "空"
	}
	_, _ = s.alerts.EmitEvent(ctx, AlertEmitInput{
		EventKey:  eventKey,
		EventType: store.AlertEventSystem,
		Severity:  store.AlertSeverityCritical,
		Title:     fmt.Sprintf("采集日历 %s 已过期", calendar),
		Message:   fmt.Sprintf("周期日期 %s 超出日历覆盖范围（最后日期: %s），使用该日历的采集已暂停触发。", periodDate, maxCovered),
	})
}

// --- Settings Endpoints (Dict 1000) ---

func (s *Server) handleGetSettings(w http.ResponseWriter, r *http.Request) {
	items, err := s.store.ListSysItems(r.Context(), store.DictCodeSystemConfig)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	values := make(map[string]string, len(items))
	for _, it := range items {
		values[it.ItemKey] = it.ItemValue
	}
	if _, ok := values[store.SettingSwitchTime]; !ok {
		values[store.SettingSwitchTime] = store.DefaultSwitchTime
	}
	if _, ok := values[store.SettingTimezone]; !ok {
		values[store.SettingTimezone] = store.DefaultTimezone
	}
	if _, ok := values[store.SettingSchemaRefreshTimeout]; !ok {
		values[store.SettingSchemaRefreshTimeout] = strconv.Itoa(store.DefaultSchemaRefreshTimeout)
	}
	if _, ok := values[store.SettingNodeWeights]; !ok {
		values[store.SettingNodeWeights] = "{}"
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"settings": values,
		"items":    items,
	})
}

func (s *Server) handleUpdateSettings(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	var payload map[string]any
	if err := decodeJSON(r, &payload); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if raw, ok := payload["settings"].(map[string]any); ok {
		payload = raw
	}

	normalized := make(map[string]string, len(payload))
	for k, v := range payload {
		key := strings.TrimSpace(k)
		if key == "" {
			continue
		}
		val := ""
		if v != nil {
			val = strings.TrimSpace(fmt.Sprint(v))
		}
		switch key {
		case store.SettingSwitchTime:
			h, m, err := scheduler.ParseSwitchTime(val)
			if err != nil {
				writeError(w, http.StatusBadRequest, err.Error())
				return
			}
			val = fmt.Sprintf("%02d:%02d", h, m)
		case store.SettingTimezone:
			if val == "" {
				val = store.DefaultTimezone
			}
			if _, err := time.LoadLocation(val); err != nil {
				writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid timezone %q: %v", val, err))
				return
			}
		case store.SettingSchemaRefreshTimeout:
			n, err := strconv.Atoi(val)
			if err != nil || n <= 0 {
				writeError(w, http.StatusBadRequest, "SCHEMA_REFRESH_TIMEOUT must be a positive integer")
				return
			}
			val = strconv.Itoa(n)
		case store.SettingNodeWeights:
			canon, _, err := scheduler.NormalizeNodeWeights(val)
			if err != nil {
				writeError(w, http.StatusBadRequest, err.Error())
				return
			}
			val = canon
		}
		normalized[key] = val
	}

	prevSwitchTime, _, _ := s.scheduler.Calendar().SwitchTime(r.Context())
	prevTimezone := s.scheduler.Calendar().Location(r.Context()).String()

	now := time.Now().UnixMilli()
	for key, val := range normalized {
		remark := ""
		if existing, err := s.store.GetSysItem(r.Context(), store.DictCodeSystemConfig, key); err == nil {
			remark = existing.Remark
		}
		if err := s.store.UpsertSysItem(r.Context(), &store.SysItem{
			DictCode:  store.DictCodeSystemConfig,
			ItemKey:   key,
			ItemValue: val,
			Remark:    remark,
			UpdatedAt: now,
		}); err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
	}

	s.scheduler.Calendar().Invalidate()
	_, touchedSwitch := normalized[store.SettingSwitchTime]
	_, touchedTZ := normalized[store.SettingTimezone]
	if touchedSwitch || touchedTZ {
		s.scheduler.RescheduleDayCut(r.Context(), prevSwitchTime, prevTimezone)
	}
	if nw, touchedWeights := normalized[store.SettingNodeWeights]; touchedWeights {
		s.scheduler.InvalidateConcurrencyConfig()
		s.logf("INFO: updated %s=%s", store.SettingNodeWeights, nw)
	}
	s.recordAudit(r, "settings.update", "dict", strconv.Itoa(store.DictCodeSystemConfig), "", store.AuditOutcomeSuccess, map[string]any{"keys": sortedKeys(normalized)})
	s.handleGetSettings(w, r)
}

// --- Dictionary Endpoints ---

func (s *Server) handleListDicts(w http.ResponseWriter, r *http.Request) {
	dicts, err := s.store.ListSysDicts(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"dicts": dicts})
}

func (s *Server) handleListDictItems(w http.ResponseWriter, r *http.Request) {
	code, err := strconv.Atoi(r.PathValue("code"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid dict code")
		return
	}
	items, err := s.store.ListSysItems(r.Context(), code)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"dictCode": code, "items": items})
}

func (s *Server) handleUpsertDictItem(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	code, err := strconv.Atoi(r.PathValue("code"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid dict code")
		return
	}
	key := strings.TrimSpace(r.PathValue("key"))
	if key == "" {
		writeError(w, http.StatusBadRequest, "item key is required")
		return
	}
	var req struct {
		ItemValue string `json:"itemValue"`
		Remark    string `json:"remark"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	if code == store.DictCodeJobTemplate || code == store.DictCodePluginMod {
		if err := s.validateTemplateContract(r.Context(), code, key, req.ItemValue); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	if code == store.DictCodeSystemConfig && key == store.SettingSwitchTime {
		h, m, err := scheduler.ParseSwitchTime(req.ItemValue)
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		req.ItemValue = fmt.Sprintf("%02d:%02d", h, m)
	}
	if code == store.DictCodeSystemConfig && key == store.SettingTimezone {
		if _, err := time.LoadLocation(strings.TrimSpace(req.ItemValue)); err != nil {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid timezone %q: %v", req.ItemValue, err))
			return
		}
	}
	if code == store.DictCodeSystemConfig && key == store.SettingNodeWeights {
		canon, _, err := scheduler.NormalizeNodeWeights(req.ItemValue)
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		req.ItemValue = canon
	}

	isDayCutSetting := code == store.DictCodeSystemConfig && (key == store.SettingSwitchTime || key == store.SettingTimezone)
	var prevSwitchTime, prevTimezone string
	if isDayCutSetting {
		prevSwitchTime, _, _ = s.scheduler.Calendar().SwitchTime(r.Context())
		prevTimezone = s.scheduler.Calendar().Location(r.Context()).String()
	}

	item := &store.SysItem{
		DictCode:  code,
		ItemKey:   key,
		ItemValue: req.ItemValue,
		Remark:    req.Remark,
		UpdatedAt: time.Now().UnixMilli(),
	}
	if err := s.store.UpsertSysItem(r.Context(), item); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if code == store.DictCodeSystemConfig || code == store.DictCodeTradeDay || code == store.DictCodeWorkDay {
		s.scheduler.Calendar().Invalidate()
	}
	if isDayCutSetting {
		s.scheduler.RescheduleDayCut(r.Context(), prevSwitchTime, prevTimezone)
	}
	if code == store.DictCodeSystemConfig && key == store.SettingNodeWeights {
		s.scheduler.InvalidateConcurrencyConfig()
		s.logf("INFO: updated dict %d key=%s value=%s", code, key, req.ItemValue)
	}
	if code == store.DictCodeHiveTypeMap {
		s.invalidateHiveTypeMapping()
	}
	s.recordAudit(r, "dict.item.upsert", "dict_item", fmt.Sprintf("%d:%s", code, key), "", store.AuditOutcomeSuccess, nil)
	writeJSON(w, http.StatusOK, item)
}

func (s *Server) handleDeleteDictItem(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	code, err := strconv.Atoi(r.PathValue("code"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid dict code")
		return
	}
	key := strings.TrimSpace(r.PathValue("key"))
	isDayCutSetting := code == store.DictCodeSystemConfig && (key == store.SettingSwitchTime || key == store.SettingTimezone)
	var prevSwitchTime, prevTimezone string
	if isDayCutSetting {
		prevSwitchTime, _, _ = s.scheduler.Calendar().SwitchTime(r.Context())
		prevTimezone = s.scheduler.Calendar().Location(r.Context()).String()
	}
	if err := s.store.DeleteSysItem(r.Context(), code, key); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if code == store.DictCodeSystemConfig || code == store.DictCodeTradeDay || code == store.DictCodeWorkDay {
		s.scheduler.Calendar().Invalidate()
	}
	if isDayCutSetting {
		s.scheduler.RescheduleDayCut(r.Context(), prevSwitchTime, prevTimezone)
	}
	if code == store.DictCodeSystemConfig && key == store.SettingNodeWeights {
		s.scheduler.InvalidateConcurrencyConfig()
		s.logf("INFO: deleted dict %d key=%s", code, key)
	}
	if code == store.DictCodeHiveTypeMap {
		s.invalidateHiveTypeMapping()
	}
	s.recordAudit(r, "dict.item.delete", "dict_item", fmt.Sprintf("%d:%s", code, key), "", store.AuditOutcomeSuccess, nil)
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true})
}

func (s *Server) validateTemplateContract(ctx context.Context, dictCode int, key, value string) error {
	def, known := defaultJobTemplates[key]
	if !known {
		return fmt.Errorf("unknown job template key %q", key)
	}
	baseline := def
	if stored, err := s.store.GetSysItem(ctx, dictCode, key); err == nil && strings.TrimSpace(stored.ItemValue) != "" {
		baseline = stored.ItemValue
	}
	expected := extractPlaceholders(baseline)
	actual := extractPlaceholders(value)

	var missing, extra []string
	for k := range expected {
		if !actual[k] {
			missing = append(missing, k)
		}
	}
	for k := range actual {
		if !expected[k] {
			extra = append(extra, k)
		}
	}
	sort.Strings(missing)
	sort.Strings(extra)
	if len(missing) > 0 || len(extra) > 0 {
		return fmt.Errorf("template %s placeholder contract mismatch (missing=%v, extra=%v)", key, missing, extra)
	}

	masked := maskTemplatePlaceholders(value)
	var js any
	if err := json.Unmarshal([]byte(masked), &js); err != nil {
		return fmt.Errorf("template %s is not valid JSON: %w", key, err)
	}
	return nil
}

func extractPlaceholders(tmpl string) map[string]bool {
	out := make(map[string]bool)
	for _, m := range templatePlaceholderRe.FindAllStringSubmatch(tmpl, -1) {
		if len(m) >= 2 {
			out[strings.TrimSpace(m[1])] = true
		}
	}
	return out
}

func maskTemplatePlaceholders(text string) string {
	var out strings.Builder
	inString := false
	slot := 0
	for i := 0; i < len(text); {
		c := text[i]
		if inString {
			if c == '\\' && i+1 < len(text) {
				out.WriteByte(c)
				out.WriteByte(text[i+1])
				i += 2
				continue
			}
			if c == '"' {
				inString = false
			}
			out.WriteByte(c)
			i++
			continue
		}
		if c == '"' {
			inString = true
			out.WriteByte(c)
			i++
			continue
		}
		if c == '$' && i+1 < len(text) && text[i+1] == '{' {
			if end := strings.IndexByte(text[i+2:], '}'); end >= 0 {
				fmt.Fprintf(&out, `"__ADDAX_SLOT_%d__"`, slot)
				slot++
				i += 2 + end + 1
				continue
			}
		}
		out.WriteByte(c)
		i++
	}
	return out.String()
}

// --- Calendar Endpoints ---

func parseCalendarDict(raw string) (string, int, error) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case scheduler.CalendarTradeDay, "TRADE", "1021":
		return scheduler.CalendarTradeDay, store.DictCodeTradeDay, nil
	case scheduler.CalendarWorkDay, "WORK", "1022":
		return scheduler.CalendarWorkDay, store.DictCodeWorkDay, nil
	default:
		return "", 0, fmt.Errorf("unsupported calendar %q (expected TRADE_DAY or WORK_DAY)", raw)
	}
}

func (s *Server) handleListCalendarDates(w http.ResponseWriter, r *http.Request) {
	name, code, err := parseCalendarDict(r.PathValue("calendar"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	yearStr := strings.TrimSpace(r.URL.Query().Get("year"))
	var dates []string
	if yearStr != "" {
		y, err := strconv.Atoi(yearStr)
		if err != nil || y < 1970 || y > 2100 {
			writeError(w, http.StatusBadRequest, "invalid year")
			return
		}
		dates, err = s.store.ListCalendarDatesBetween(r.Context(), code, fmt.Sprintf("%04d0101", y), fmt.Sprintf("%04d1231", y))
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
	} else {
		items, err := s.store.ListSysItems(r.Context(), code)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		dates = make([]string, 0, len(items))
		for _, it := range items {
			dates = append(dates, it.ItemKey)
		}
	}
	dashDates := make([]string, 0, len(dates))
	for _, d := range dates {
		if _, dash, err := scheduler.ParseCompactOrDashDate(d); err == nil {
			dashDates = append(dashDates, dash)
		} else {
			dashDates = append(dashDates, d)
		}
	}
	cal := s.scheduler.Calendar()
	writeJSON(w, http.StatusOK, map[string]any{
		"calendar":        name,
		"dictCode":        code,
		"dates":           dashDates,
		"maxCoveredDate":  cal.MaxCoveredDate(r.Context(), name),
		"coverageWarning": cal.CoverageWarning(r.Context(), name, time.Now()),
	})
}

func (s *Server) handleGenerateCalendar(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	name, code, err := parseCalendarDict(r.PathValue("calendar"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	var req struct {
		Year           int  `json:"year"`
		IncludeWeekend bool `json:"includeWeekend"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.Year < 1970 || req.Year > 2100 {
		writeError(w, http.StatusBadRequest, "year must be between 1970 and 2100")
		return
	}

	start := time.Date(req.Year, 1, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(req.Year, 12, 31, 0, 0, 0, 0, time.UTC)
	now := time.Now().UnixMilli()
	added := 0
	for cur := start; !cur.After(end); cur = cur.AddDate(0, 0, 1) {
		if !req.IncludeWeekend && (cur.Weekday() == time.Saturday || cur.Weekday() == time.Sunday) {
			continue
		}
		key := cur.Format("20060102")
		// Never overwrite manually edited holiday or makeup-workday entries.
		inserted, err := s.store.InsertSysItemIfAbsent(r.Context(), &store.SysItem{
			DictCode:  code,
			ItemKey:   key,
			ItemValue: key,
			Remark:    "自动生成",
			UpdatedAt: now,
		})
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		if inserted {
			added++
		}
	}
	s.scheduler.Calendar().Invalidate()
	s.recordAudit(r, "calendar.generate", "calendar", name, "", store.AuditOutcomeSuccess, map[string]any{"year": req.Year, "added": added})
	writeJSON(w, http.StatusOK, map[string]any{"calendar": name, "year": req.Year, "added": added})
}

func (s *Server) handleAddCalendarDate(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	name, code, err := parseCalendarDict(r.PathValue("calendar"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	var req struct {
		Date   string `json:"date"`
		Remark string `json:"remark"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	compact, dash, err := scheduler.ParseCompactOrDashDate(req.Date)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	added, err := s.store.InsertSysItemIfAbsent(r.Context(), &store.SysItem{
		DictCode:  code,
		ItemKey:   compact,
		ItemValue: compact,
		Remark:    strings.TrimSpace(req.Remark),
		UpdatedAt: time.Now().UnixMilli(),
	})
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.scheduler.Calendar().Invalidate()
	writeJSON(w, http.StatusOK, map[string]any{"calendar": name, "date": dash, "added": added})
}

func (s *Server) handleDeleteCalendarDate(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	name, code, err := parseCalendarDict(r.PathValue("calendar"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	compact, dash, err := scheduler.ParseCompactOrDashDate(r.PathValue("date"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.store.DeleteSysItem(r.Context(), code, compact); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.scheduler.Calendar().Invalidate()
	writeJSON(w, http.StatusOK, map[string]any{"calendar": name, "date": dash, "deleted": true})
}

// --- Day-Cut Status & Manual Trigger Endpoints ---

func (s *Server) handleDayCutStatus(w http.ResponseWriter, r *http.Request) {
	now := time.Now()
	ctx := r.Context()
	cal := s.scheduler.Calendar()
	switchTime, _, _ := cal.SwitchTime(ctx)
	loc := cal.Location(ctx)
	periodDate := cal.BusinessPeriodDate(ctx, now).Format("2006-01-02")

	var latest *store.DayCutRun
	if runs, err := s.store.ListDayCutRuns(ctx, 1); err == nil && len(runs) > 0 {
		latest = &runs[0]
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"switchTime":    switchTime,
		"timezone":      loc.String(),
		"localNow":      now.In(loc).Format(time.RFC3339),
		"periodDate":    periodDate,
		"globalBizDate": cal.GlobalBizDate(ctx, now),
		"calendars": map[string]any{
			scheduler.CalendarNaturalDay: map[string]any{
				"businessDate": cal.BusinessDate(ctx, scheduler.CalendarNaturalDay, now),
			},
			scheduler.CalendarWorkDay: map[string]any{
				"businessDate":    cal.BusinessDate(ctx, scheduler.CalendarWorkDay, now),
				"maxCoveredDate":  cal.MaxCoveredDate(ctx, scheduler.CalendarWorkDay),
				"coverageWarning": cal.CoverageWarning(ctx, scheduler.CalendarWorkDay, now),
			},
			scheduler.CalendarTradeDay: map[string]any{
				"businessDate":    cal.BusinessDate(ctx, scheduler.CalendarTradeDay, now),
				"maxCoveredDate":  cal.MaxCoveredDate(ctx, scheduler.CalendarTradeDay),
				"coverageWarning": cal.CoverageWarning(ctx, scheduler.CalendarTradeDay, now),
			},
		},
		"latestRun": latest,
	})
}

func (s *Server) handleListDayCutRuns(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	runs, err := s.store.ListDayCutRuns(r.Context(), limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"runs": runs})
}

func (s *Server) handleTriggerDayCut(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	run, err := s.scheduler.RunDayCutRefresh(r.Context(), store.DayCutTriggerManual, time.Now())
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, context.DeadlineExceeded) {
			status = http.StatusGatewayTimeout
		} else if strings.Contains(err.Error(), "already running") {
			status = http.StatusConflict
		}
		writeError(w, status, err.Error())
		return
	}
	s.recordAudit(r, "day_cut.run", "day_cut", run.ID, "", store.AuditOutcomeSuccess, map[string]any{"bizDate": run.BizDate, "status": run.Status})
	writeJSON(w, http.StatusOK, run)
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
