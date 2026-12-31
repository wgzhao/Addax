package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/workerproto"
)

// IncrementalFilterPrefix marks a collection filter as a target-MAX incremental
// predicate (e.g. "__max__id"), matching addax-admin's Constants.SPECIAL_FILTER_PLACEHOLDER.
const IncrementalFilterPrefix = "__max__"

// IsIncrementalFilter reports whether rawFilter uses the standalone __max__<col>
// incremental placeholder syntax. Per addax-admin rules, __max__<col> must be the
// complete filter expression (not concatenated with AND/OR).
func IsIncrementalFilter(rawFilter string) bool {
	return strings.HasPrefix(strings.TrimSpace(rawFilter), IncrementalFilterPrefix)
}

// IncrementalColumn extracts the source field name from a __max__<col> filter.
func IncrementalColumn(rawFilter string) string {
	trimmed := strings.TrimSpace(rawFilter)
	if !strings.HasPrefix(trimmed, IncrementalFilterPrefix) {
		return ""
	}
	return strings.TrimSpace(strings.TrimPrefix(trimmed, IncrementalFilterPrefix))
}

// DefaultFilterForPlugin returns the engine-appropriate pass-through filter when
// an incremental filter has no prior watermark or falls back.
func DefaultFilterForPlugin(plugin string) string {
	p := strings.ToLower(strings.TrimSpace(plugin))
	switch {
	case strings.Contains(p, "mongo"):
		return "{}"
	case strings.Contains(p, "elastic") || p == "esreader":
		return `{"match_all":{}}`
	default:
		return "1=1"
	}
}

func isElasticsearchPlugin(plugin string) bool {
	p := strings.ToLower(strings.TrimSpace(plugin))
	return strings.Contains(p, "elastic") || p == "esreader"
}

// FormatIncrementalPredicate converts a resolved target MAX value into the
// reader plugin's native filter expression:
//   - RDBMS: SQL predicate `col > 123` or `col > 'val'`
//   - MongoDB: Extended JSON `{"col":{"$gt":{"$numberLong":"123"}}}`
//   - Elasticsearch: Query DSL `{"range":{"col":{"gt":123}}}`
func FormatIncrementalPredicate(plugin string, mappings []store.ColumnMapping, sourceCol string, maxVal any) (string, error) {
	col := strings.TrimSpace(sourceCol)
	if col == "" {
		return "", fmt.Errorf("incremental column is empty")
	}
	if maxVal == nil {
		return "", fmt.Errorf("incremental max value for %q is nil", col)
	}

	var srcType string
	for _, m := range mappings {
		if m.SourceActive && strings.EqualFold(strings.TrimSpace(m.SourceColumn), col) {
			srcType = strings.ToLower(strings.TrimSpace(m.SourceType))
			break
		}
	}

	switch {
	case isMongoPlugin(plugin):
		return formatMongoIncrementalQuery(col, srcType, maxVal)
	case isElasticsearchPlugin(plugin):
		return formatESIncrementalQuery(col, srcType, maxVal)
	default:
		return formatSQLIncrementalWhere(plugin, col, maxVal), nil
	}
}

func formatSQLIncrementalWhere(plugin, col string, maxVal any) string {
	quotedCol := quoteIncrementalIdent(plugin, col)
	switch v := maxVal.(type) {
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return fmt.Sprintf("%s > %v", quotedCol, v)
	case float32:
		return fmt.Sprintf("%s > %s", quotedCol, strconv.FormatFloat(float64(v), 'f', -1, 32))
	case float64:
		return fmt.Sprintf("%s > %s", quotedCol, strconv.FormatFloat(v, 'f', -1, 64))
	case json.Number:
		return fmt.Sprintf("%s > %s", quotedCol, v.String())
	default:
		s := strings.TrimSpace(fmt.Sprint(v))
		if _, err := strconv.ParseInt(s, 10, 64); err == nil {
			return fmt.Sprintf("%s > %s", quotedCol, s)
		}
		if _, ok := new(big.Float).SetString(s); ok && isNumericLiteral(s) {
			return fmt.Sprintf("%s > %s", quotedCol, s)
		}
		return fmt.Sprintf("%s > '%s'", quotedCol, strings.ReplaceAll(s, "'", "''"))
	}
}

func quoteIncrementalIdent(plugin, col string) string {
	p := strings.ToLower(strings.TrimSpace(plugin))
	switch {
	case strings.Contains(p, "mysql"), strings.Contains(p, "doris"), strings.Contains(p, "starrocks"), strings.Contains(p, "clickhouse"):
		return "`" + strings.ReplaceAll(col, "`", "``") + "`"
	case strings.Contains(p, "sqlserver"):
		return "[" + strings.ReplaceAll(col, "]", "]]") + "]"
	default:
		// PostgreSQL, Oracle, SQLite, etc. keep bare simple identifiers unquoted
		// to match existing RDBMS reader conventions.
		if isSimpleIdent(col) {
			return col
		}
		return `"` + strings.ReplaceAll(col, `"`, `""`) + `"`
	}
}

func isSimpleIdent(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || (i > 0 && c >= '0' && c <= '9') {
			continue
		}
		return false
	}
	return true
}

func isNumericLiteral(s string) bool {
	if s == "" {
		return false
	}
	if _, err := strconv.ParseFloat(s, 64); err == nil {
		return true
	}
	return false
}

func formatMongoIncrementalQuery(col, srcType string, maxVal any) (string, error) {
	gtVal, err := toMongoExtendedValue(srcType, maxVal)
	if err != nil {
		return "", err
	}
	doc := map[string]any{
		col: map[string]any{
			"$gt": gtVal,
		},
	}
	b, err := json.Marshal(doc)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func toMongoExtendedValue(srcType string, maxVal any) (any, error) {
	raw := strings.TrimSpace(fmt.Sprint(maxVal))
	switch {
	case srcType == "int" || srcType == "int32":
		n, err := parseExactIntString(raw)
		if err != nil {
			return nil, fmt.Errorf("convert max value %q to %s: %w", raw, srcType, err)
		}
		return map[string]string{"$numberInt": n}, nil
	case srcType == "bigint" || srcType == "long" || srcType == "int64":
		n, err := parseExactIntString(raw)
		if err != nil {
			return nil, fmt.Errorf("convert max value %q to %s: %w", raw, srcType, err)
		}
		return map[string]string{"$numberLong": n}, nil
	case srcType == "double" || srcType == "float":
		if _, err := strconv.ParseFloat(raw, 64); err != nil {
			return nil, fmt.Errorf("convert max value %q to %s: %w", raw, srcType, err)
		}
		return map[string]string{"$numberDouble": raw}, nil
	case srcType == "decimal":
		if !isNumericLiteral(raw) {
			return nil, fmt.Errorf("convert max value %q to decimal", raw)
		}
		return map[string]string{"$numberDecimal": raw}, nil
	case srcType == "bool" || srcType == "boolean":
		b, err := strconv.ParseBool(raw)
		if err != nil {
			return nil, fmt.Errorf("convert max value %q to boolean: %w", raw, err)
		}
		return b, nil
	case srcType == "date" || srcType == "timestamp":
		ms, err := parseTimestampMillis(maxVal)
		if err != nil {
			return nil, err
		}
		return map[string]int64{"$date": ms}, nil
	case srcType == "text" || srcType == "binary":
		return nil, fmt.Errorf("unsupported MongoDB incremental column type %q", srcType)
	default:
		// When sourceType is unavailable, infer int64 vs string so common IDs
		// still produce proper numeric comparisons.
		if _, err := strconv.ParseInt(raw, 10, 64); err == nil {
			return map[string]string{"$numberLong": raw}, nil
		}
		return raw, nil
	}
}

func formatESIncrementalQuery(col, srcType string, maxVal any) (string, error) {
	gtVal, err := toESRangeValue(srcType, maxVal)
	if err != nil {
		return "", err
	}
	doc := map[string]any{
		"range": map[string]any{
			col: map[string]any{
				"gt": gtVal,
			},
		},
	}
	b, err := json.Marshal(doc)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func toESRangeValue(srcType string, maxVal any) (any, error) {
	raw := strings.TrimSpace(fmt.Sprint(maxVal))
	switch {
	case srcType == "int" || srcType == "int32" || srcType == "bigint" || srcType == "long" || srcType == "int64":
		n, err := parseExactIntString(raw)
		if err != nil {
			return nil, fmt.Errorf("convert max value %q to %s: %w", raw, srcType, err)
		}
		iv, err := strconv.ParseInt(n, 10, 64)
		if err != nil {
			return nil, err
		}
		return iv, nil
	case srcType == "double" || srcType == "float" || srcType == "decimal":
		f, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			return nil, fmt.Errorf("convert max value %q to %s: %w", raw, srcType, err)
		}
		return f, nil
	case srcType == "bool" || srcType == "boolean":
		return strconv.ParseBool(raw)
	case srcType == "date" || srcType == "timestamp":
		ms, err := parseTimestampMillis(maxVal)
		if err != nil {
			return nil, err
		}
		return time.UnixMilli(ms).Format("2006-01-02T15:04:05.000-07:00"), nil
	case srcType == "binary":
		return nil, fmt.Errorf("unsupported Elasticsearch incremental column type %q", srcType)
	default:
		if iv, err := strconv.ParseInt(raw, 10, 64); err == nil {
			return iv, nil
		}
		return raw, nil
	}
}

func parseExactIntString(raw string) (string, error) {
	if _, err := strconv.ParseInt(raw, 10, 64); err == nil {
		return raw, nil
	}
	r, ok := new(big.Rat).SetString(raw)
	if !ok || !r.IsInt() {
		return "", fmt.Errorf("value %q is not an exact integer", raw)
	}
	return r.Num().String(), nil
}

func parseTimestampMillis(val any) (int64, error) {
	switch v := val.(type) {
	case time.Time:
		return v.UnixMilli(), nil
	case int64:
		return v, nil
	case int:
		return int64(v), nil
	case float64:
		return int64(v), nil
	}
	s := strings.TrimSpace(fmt.Sprint(val))
	if n, err := strconv.ParseInt(s, 10, 64); err == nil && len(s) >= 10 {
		return n, nil
	}
	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05",
		"2006-01-02",
		"20060102",
	} {
		if t, err := time.ParseInLocation(layout, s, time.Local); err == nil {
			return t.UnixMilli(), nil
		}
	}
	return 0, fmt.Errorf("cannot parse incremental timestamp %q", s)
}

func resolveTargetColumnName(mappings []store.ColumnMapping, sourceCol string) string {
	for _, m := range mappings {
		if m.SourceActive && strings.EqualFold(strings.TrimSpace(m.SourceColumn), strings.TrimSpace(sourceCol)) {
			if tc := strings.TrimSpace(m.TargetColumn); tc != "" {
				return tc
			}
		}
	}
	return strings.TrimSpace(sourceCol)
}

// LookupIncrementalRenderOptions resolves the __max__<col> placeholder for a
// collection run or job preview. When the target max value cannot be retrieved,
// it logs a WARN (unless quiet) and marks MaxValueFallback=true so rendering
// degrades cleanly to the engine's default filter (1=1 / {} / match_all) rather
// than leaking raw "__max__<col>" into SQL/JSON queries.
func (s *Scheduler) LookupIncrementalRenderOptions(
	ctx context.Context,
	col *store.Collection,
	dst *store.DataSource,
	mappings []store.ColumnMapping,
	partitions []store.PartitionBinding,
	triggerType string,
	bizDate string,
	extraVars map[string]string,
) RenderOptions {
	if col == nil || !IsIncrementalFilter(col.Filter) {
		return RenderOptions{}
	}
	srcCol := IncrementalColumn(col.Filter)
	if srcCol == "" {
		msg := fmt.Sprintf("invalid incremental filter %q: missing column name", col.Filter)
		s.logger.Printf("WARN: collection %s (%s): %s; falling back to default filter", col.ID, col.Name, msg)
		return RenderOptions{MaxValueFallback: true, IncrementalWarning: msg}
	}

	// Explicit override via vars (useful for tests or manual reruns).
	if extraVars != nil {
		if v, ok := extraVars["__max_value__"]; ok && strings.TrimSpace(v) != "" {
			val := strings.TrimSpace(v)
			s.logger.Printf("INFO: collection %s (%s): incremental column %q using explicit __max_value__ override=%s",
				col.ID, col.Name, srcCol, val)
			return RenderOptions{MaxValue: val, HasMaxValue: true}
		}
	}

	forceRefresh := false
	if extraVars != nil {
		if rf := strings.TrimSpace(extraVars["__refresh_max__"]); strings.EqualFold(rf, "true") || rf == "1" {
			forceRefresh = true
		}
	}

	lastDate := s.findPreviousCollectedDate(ctx, col.ID, triggerType, bizDate)
	if lastDate == "" {
		// First collection has no prior position; run without lower bound.
		msg := fmt.Sprintf("no prior succeeded execution before bizDate=%s for incremental column %q; using default filter", bizDate, srcCol)
		s.logger.Printf("INFO: collection %s (%s): %s", col.ID, col.Name, msg)
		return RenderOptions{IncrementalWarning: msg}
	}

	var cached *store.CollectionWatermark
	var cachedVal string
	if s.store != nil {
		if wm, err := s.store.GetCollectionWatermark(ctx, col.ID, srcCol); err == nil && wm != nil {
			cached = wm
			cachedVal = strings.TrimSpace(wm.MaxValue)
		}
	}

	// Same business-date cycle cache hit: avoid re-querying HiveServer2 / HDFS / RDBMS.
	if !forceRefresh && cached != nil && cachedVal != "" && cached.LastBizDate == lastDate {
		s.logger.Printf("INFO: collection %s (%s): incremental column %q cache hit (lastBizDate=%s, maxValue=%s)",
			col.ID, col.Name, srcCol, lastDate, cachedVal)
		return RenderOptions{
			MaxValue:    cachedVal,
			HasMaxValue: true,
		}
	}

	fallbackToCacheOrDefault := func(warnMsg string) RenderOptions {
		s.logger.Printf("WARN: collection %s (%s): %s", col.ID, col.Name, warnMsg)
		if cachedVal != "" {
			s.logger.Printf("INFO: collection %s (%s): reusing cached watermark=%s for incremental column %q",
				col.ID, col.Name, cachedVal, srcCol)
			return RenderOptions{
				MaxValue:           cachedVal,
				HasMaxValue:        true,
				IncrementalWarning: warnMsg + "; reusing cached watermark",
			}
		}
		return RenderOptions{MaxValueFallback: true, IncrementalWarning: warnMsg}
	}

	if dst == nil {
		return fallbackToCacheOrDefault(fmt.Sprintf("no target datasource configured for incremental column %q (lastBizDate=%s)", srcCol, lastDate))
	}

	targetCol := resolveTargetColumnName(mappings, srcCol)
	partFilter := buildTargetPartitionFilter(partitions, lastDate)

	inspectPlugin, inspectParam, viaHive := resolveMaxValueInspectTarget(dst)
	s.logger.Printf("INFO: collection %s (%s): querying target max value plugin=%s table=%s.%s column=%s filter=%q lastBizDate=%s forceRefresh=%t",
		col.ID, col.Name, inspectPlugin, col.TargetSchema, col.TargetTable, targetCol, partFilter, lastDate, forceRefresh)
	res := s.Inspect(ctx, workerproto.InspectRequestPayload{
		Action: "max-value",
		Plugin: inspectPlugin,
		Param:  inspectParam,
		Schema: strings.TrimSpace(col.TargetSchema),
		Table:  strings.TrimSpace(col.TargetTable),
		Column: targetCol,
		Filter: partFilter,
	}, dst.WorkerLabels)
	if !res.OK {
		return fallbackToCacheOrDefault(fmt.Sprintf("cannot read target max value for %s.%s(%s) on %s (lastBizDate=%s): %s",
			col.TargetSchema, col.TargetTable, targetCol, inspectPlugin, lastDate, res.Error))
	}

	var payload struct {
		Value any `json:"value"`
	}
	if err := json.Unmarshal(res.Data, &payload); err != nil {
		return fallbackToCacheOrDefault(fmt.Sprintf("decode target max value response for %s.%s(%s): %v",
			col.TargetSchema, col.TargetTable, targetCol, err))
	}
	if viaHive && isZeroNumeric(payload.Value) {
		// Match addax-admin HdfsTargetAdapter.queryMaxValue: numeric 0 on Hive
		// means the partition holds no usable watermark yet.
		payload.Value = nil
	}
	if payload.Value == nil {
		return fallbackToCacheOrDefault(fmt.Sprintf("target max value for %s.%s(%s) is NULL (lastBizDate=%s)",
			col.TargetSchema, col.TargetTable, targetCol, lastDate))
	}

	watermark := higherWatermark(payload.Value, cachedVal)
	watermarkStr := strings.TrimSpace(fmt.Sprint(watermark))
	s.logger.Printf("INFO: collection %s (%s): resolved target max value plugin=%s table=%s.%s column=%s fresh=%v cached=%q watermark=%s lastBizDate=%s",
		col.ID, col.Name, inspectPlugin, col.TargetSchema, col.TargetTable, targetCol, payload.Value, cachedVal, watermarkStr, lastDate)
	if s.store != nil && watermarkStr != "" && (cached == nil || cachedVal != watermarkStr || cached.LastBizDate != lastDate) {
		if err := s.store.UpsertCollectionWatermark(ctx, &store.CollectionWatermark{
			CollectionID: col.ID,
			ColumnName:   srcCol,
			MaxValue:     watermarkStr,
			LastBizDate:  lastDate,
			UpdatedAt:    time.Now().UnixMilli(),
		}); err != nil {
			s.logger.Printf("WARN: collection %s (%s): persist watermark cache failed: %v", col.ID, col.Name, err)
		}
	}
	return RenderOptions{
		MaxValue:    watermark,
		HasMaxValue: true,
	}
}

// higherWatermark mirrors addax-admin's HdfsTargetAdapter.higherWatermark:
// numeric values (int64) are compared numerically, others lexicographically,
// ensuring the high-water mark only moves forward.
func higherWatermark(fresh any, cached string) any {
	c := strings.TrimSpace(cached)
	if fresh == nil {
		if c == "" {
			return nil
		}
		return c
	}
	if c == "" {
		return fresh
	}
	fStr := strings.TrimSpace(fmt.Sprint(fresh))
	if fInt, errF := strconv.ParseInt(fStr, 10, 64); errF == nil {
		if cInt, errC := strconv.ParseInt(c, 10, 64); errC == nil {
			if cInt > fInt {
				return c
			}
			return fresh
		}
	}
	if strings.Compare(c, fStr) > 0 {
		return c
	}
	return fresh
}

// IsHDFSWriterTarget reports whether a datasource represents an HDFS/Hive writer target.
func IsHDFSWriterTarget(plugin, targetFamily string) bool {
	return isHDFSWriter(plugin, targetFamily)
}

// ResolveHiveInspectTarget routes HDFS/Hive targets that carry a HiveServer2
// JDBC URL (`url`, `jdbcUrl`, `hiveUrl`, `hiveServer2Url`, or `connection[0].jdbcUrl`)
// to `hivereader` so HiveServer2 SQL execution (DDL, DESCRIBE, SHOW DATABASES/TABLES,
// MAX) reuses hive.Dialect + rdbms.Introspector (backed by hive-go) while `hdfs`
// stays pure-HDFS.
func ResolveHiveInspectTarget(dst *store.DataSource) (plugin string, param json.RawMessage, viaHive bool) {
	if dst == nil {
		return "", nil, false
	}
	if !isHDFSWriter(dst.Plugin, dst.TargetFamily) {
		return dst.Plugin, dst.Config, false
	}
	cfg := cloneJSONMap(dst.Config)
	hiveURL := extractHiveJDBCURL(cfg)
	if hiveURL == "" {
		return dst.Plugin, dst.Config, false
	}
	hiveParam := map[string]any{
		"jdbcUrl": hiveURL,
	}
	if u, ok := cfg["username"].(string); ok && strings.TrimSpace(u) != "" {
		hiveParam["username"] = strings.TrimSpace(u)
	}
	if pw, ok := cfg["password"].(string); ok && pw != "" {
		hiveParam["password"] = pw
	}
	for _, kb := range []string{"enableKerberos", "haveKerberos"} {
		if v, ok := cfg[kb]; ok {
			hiveParam[kb] = v
		}
	}
	raw, err := json.Marshal(hiveParam)
	if err != nil {
		return dst.Plugin, dst.Config, false
	}
	return "hivereader", json.RawMessage(raw), true
}

func extractHiveJDBCURL(cfg map[string]any) string {
	for _, key := range []string{"url", "jdbcUrl", "hiveUrl", "hiveServer2Url"} {
		if s, ok := cfg[key].(string); ok {
			if trimmed := strings.TrimSpace(s); trimmed != "" {
				return trimmed
			}
		}
	}
	if conns, ok := cfg["connection"].([]any); ok && len(conns) > 0 {
		if first, ok := conns[0].(map[string]any); ok {
			switch u := first["jdbcUrl"].(type) {
			case string:
				if trimmed := strings.TrimSpace(u); trimmed != "" {
					return trimmed
				}
			case []any:
				if len(u) > 0 {
					if s, ok := u[0].(string); ok {
						if trimmed := strings.TrimSpace(s); trimmed != "" {
							return trimmed
						}
					}
				}
			}
		}
	}
	return ""
}

func resolveMaxValueInspectTarget(dst *store.DataSource) (plugin string, param json.RawMessage, viaHive bool) {
	return ResolveHiveInspectTarget(dst)
}

func isZeroNumeric(val any) bool {
	switch v := val.(type) {
	case int:
		return v == 0
	case int32:
		return v == 0
	case int64:
		return v == 0
	case uint64:
		return v == 0
	case float32:
		return v == 0
	case float64:
		return v == 0
	case json.Number:
		if n, err := v.Float64(); err == nil {
			return n == 0
		}
	}
	return false
}

func (s *Scheduler) findPreviousCollectedDate(ctx context.Context, colID, triggerType, bizDate string) string {
	// For fillback, use the previous calendar day of the target bizDate.
	if triggerType == store.TriggerFillback && strings.TrimSpace(bizDate) != "" {
		if t, err := time.Parse("2006-01-02", strings.TrimSpace(bizDate)); err == nil {
			return t.AddDate(0, 0, -1).Format("2006-01-02")
		}
	}
	dates, err := s.store.ListCollectedDates(ctx, colID, nil)
	if err != nil || len(dates) == 0 {
		return ""
	}
	best := ""
	for _, d := range dates {
		if bizDate != "" && d.BizDate >= bizDate {
			continue
		}
		if d.BizDate > best {
			best = d.BizDate
		}
	}
	if best != "" {
		return best
	}
	// If no strictly earlier date exists, return empty (first run semantics).
	return ""
}

func buildTargetPartitionFilter(partitions []store.PartitionBinding, lastBizDate string) string {
	if len(partitions) == 0 || strings.TrimSpace(lastBizDate) == "" {
		return ""
	}
	t, err := time.Parse("2006-01-02", strings.TrimSpace(lastBizDate))
	if err != nil {
		return ""
	}
	var clauses []string
	for _, p := range partitions {
		name := strings.TrimSpace(p.PartitionName)
		if name == "" {
			continue
		}
		vt := strings.ToUpper(strings.TrimSpace(p.ValueType))
		var val string
		if vt == store.PartitionValueConstant {
			val = p.ConstantValue
		} else {
			val = formatDatePattern(t, p.DateFormat)
		}
		clauses = append(clauses, fmt.Sprintf("%s = '%s'", name, strings.ReplaceAll(val, "'", "''")))
	}
	return strings.Join(clauses, " AND ")
}
