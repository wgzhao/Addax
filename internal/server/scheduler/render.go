package scheduler

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
)

// CollectionRuntimeSnapshot is the immutable domain context frozen into
// Execution.DefinitionSnapshot when a collection run starts.
type CollectionRuntimeSnapshot struct {
	SnapshotVersion    int                      `json:"snapshotVersion"`
	FrozenAt           int64                    `json:"frozenAt"`
	TriggerType        string                   `json:"triggerType"`
	BizDate            string                   `json:"bizDate"`
	Vars               map[string]string        `json:"vars,omitempty"`
	Collection         store.Collection         `json:"collection"`
	Source             SourceSummary            `json:"source"`
	Target             *SourceSummary           `json:"target,omitempty"`
	ColumnMappings     []store.ColumnMapping    `json:"columnMappings,omitempty"`
	PartitionBindings  []store.PartitionBinding `json:"partitionBindings,omitempty"`
	ResolvedPartitions map[string]string        `json:"resolvedPartitions,omitempty"`
}

// SourceSummary captures non-secret endpoint metadata for execution snapshots.
type SourceSummary struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	Plugin       string `json:"plugin"`
	Kind         string `json:"kind"`
	TargetFamily string `json:"targetFamily,omitempty"`
	Enabled      bool   `json:"enabled"`
}

// ResolvePartitionValues evaluates ordered PartitionBindings against bizDate
// (YYYY-MM-DD) and now, returning both an ordered slice of (name, value) pairs
// and a lookup map.
func ResolvePartitionValues(bindings []store.PartitionBinding, bizDate string, now time.Time) ([]struct{ Name, Value string }, map[string]string, error) {
	if len(bindings) == 0 {
		return nil, nil, nil
	}
	bizTime, err := time.Parse("2006-01-02", strings.TrimSpace(bizDate))
	if err != nil {
		bizTime = now.AddDate(0, 0, -1)
	}

	ordered := make([]struct{ Name, Value string }, 0, len(bindings))
	byName := make(map[string]string, len(bindings))

	for _, b := range bindings {
		name := strings.TrimSpace(b.PartitionName)
		if name == "" {
			continue
		}
		vt := strings.ToUpper(strings.TrimSpace(b.ValueType))
		var val string
		switch vt {
		case store.PartitionValueConstant:
			val = b.ConstantValue
		case store.PartitionValueNaturalDate:
			val = formatDatePattern(now, b.DateFormat)
		case store.PartitionValueWorkDate, store.PartitionValueTradeDate:
			val = formatDatePattern(latestWeekday(bizTime), b.DateFormat)
		case "", store.PartitionValueBizDate:
			val = formatDatePattern(bizTime, b.DateFormat)
		default:
			return nil, nil, fmt.Errorf("unsupported partition valueType %q for %q", b.ValueType, name)
		}
		ordered = append(ordered, struct{ Name, Value string }{Name: name, Value: val})
		byName[name] = val
	}
	return ordered, byName, nil
}

func latestWeekday(t time.Time) time.Time {
	for t.Weekday() == time.Saturday || t.Weekday() == time.Sunday {
		t = t.AddDate(0, 0, -1)
	}
	return t
}

func formatDatePattern(t time.Time, pattern string) string {
	p := strings.TrimSpace(pattern)
	if p == "" {
		return t.Format("20060102")
	}
	// Translate common Java/Hive date pattern tokens to Go reference time layout.
	r := strings.NewReplacer(
		"yyyy", "2006",
		"YYYY", "2006",
		"MM", "01",
		"dd", "02",
		"DD", "02",
		"HH", "15",
		"mm", "04",
		"ss", "05",
	)
	return t.Format(r.Replace(p))
}

// RenderCollectionJob renders an immutable Addax job JSON and frozen
// DefinitionSnapshot from a Collection, its reader Source, optional writer
// Target, explicit column mappings, partition bindings, and business date.
func RenderCollectionJob(
	col *store.Collection,
	src *store.DataSource,
	dst *store.DataSource,
	mappings []store.ColumnMapping,
	partitions []store.PartitionBinding,
	triggerType string,
	bizDate string,
	extraVars map[string]string,
) (json.RawMessage, json.RawMessage, error) {
	if col == nil {
		return nil, nil, fmt.Errorf("collection is required")
	}
	if src == nil {
		return nil, nil, fmt.Errorf("source datasource %q not found", col.SourceID)
	}

	now := time.Now()
	if strings.TrimSpace(bizDate) == "" {
		bizDate = now.AddDate(0, 0, -1).Format("2006-01-02")
	}

	orderedParts, resolvedParts, err := ResolvePartitionValues(partitions, bizDate, now)
	if err != nil {
		return nil, nil, err
	}

	vars := buildTemplateVars(bizDate, now, extraVars)
	for k, v := range resolvedParts {
		vars["part_"+k] = v
	}

	// Active 1-to-1 column mappings govern both reader output and writer target.
	var activeMappings []store.ColumnMapping
	for _, m := range mappings {
		if m.SourceActive && strings.TrimSpace(m.SourceColumn) != "" && strings.TrimSpace(m.TargetColumn) != "" {
			activeMappings = append(activeMappings, m)
		}
	}

	readerParam := cloneJSONMap(src.Config)
	applyOverrides(readerParam, col.ReaderOverrides)

	sourceTableRef := qualifyTable(src.Plugin, col.SourceSchema, col.SourceTable)
	if len(activeMappings) > 0 {
		srcCols := make([]string, len(activeMappings))
		for i, m := range activeMappings {
			srcCols[i] = m.SourceColumn
		}
		readerParam["column"] = srcCols
	} else if _, hasCol := readerParam["column"]; !hasCol {
		readerParam["column"] = []string{"*"}
	}

	if sourceTableRef != "" {
		if conns, ok := readerParam["connection"].([]any); ok && len(conns) > 0 {
			if c0, ok := conns[0].(map[string]any); ok {
				c0["table"] = []string{sourceTableRef}
			}
		} else if strings.Contains(strings.ToLower(src.Plugin), "mongo") {
			readerParam["collectionName"] = col.SourceTable
		}
	}
	if pk := strings.TrimSpace(col.SplitPK); pk != "" {
		readerParam["splitPk"] = pk
	}
	if flt := strings.TrimSpace(expandVars(col.Filter, vars)); flt != "" {
		readerParam["where"] = flt
	}

	writerPlugin := "streamwriter"
	writerParam := map[string]any{"print": true}
	if dst != nil {
		writerPlugin = dst.Plugin
		writerParam = cloneJSONMap(dst.Config)
		applyOverrides(writerParam, col.WriterOverrides)

		targetTable := strings.TrimSpace(expandVars(col.TargetTable, vars))
		if targetTable == "" {
			targetTable = col.SourceTable
		}
		targetTableRef := qualifyTable(dst.Plugin, col.TargetSchema, targetTable)
		if targetTableRef != "" {
			if conns, ok := writerParam["connection"].([]any); ok && len(conns) > 0 {
				if c0, ok := conns[0].(map[string]any); ok {
					c0["table"] = []string{targetTableRef}
				}
			}
		}
		if wm := strings.TrimSpace(col.WriteMode); wm != "" {
			if !isHDFSWriter(dst.Plugin, dst.TargetFamily) {
				// Map HDFS/collection-level writeMode defaults to RDBMS writer mode.
				switch strings.ToLower(wm) {
				case "overwrite", "append", "nonconflict":
					wm = "insert"
				}
			}
			writerParam["writeMode"] = wm
		}

		// Apply explicit target column contract.
		if len(activeMappings) > 0 {
			if isHDFSWriter(dst.Plugin, dst.TargetFamily) {
				hdfsCols := make([]map[string]string, len(activeMappings))
				for i, m := range activeMappings {
					typ := strings.TrimSpace(m.TargetType)
					if typ == "" {
						typ = "string"
					}
					hdfsCols[i] = map[string]string{
						"name": m.TargetColumn,
						"type": strings.ToLower(typ),
					}
				}
				writerParam["column"] = hdfsCols
			} else {
				dstCols := make([]string, len(activeMappings))
				for i, m := range activeMappings {
					dstCols[i] = m.TargetColumn
				}
				writerParam["column"] = dstCols
			}
		}

		// Apply resolved partition segments for HDFS/Hive writers.
		if len(orderedParts) > 0 && isHDFSWriter(dst.Plugin, dst.TargetFamily) {
			basePath, _ := writerParam["path"].(string)
			basePath = strings.TrimRight(expandVars(strings.TrimSpace(basePath), vars), "/")
			if basePath == "" {
				if col.TargetSchema != "" {
					basePath = fmt.Sprintf("/user/hive/warehouse/%s.db/%s", col.TargetSchema, targetTable)
				} else {
					basePath = fmt.Sprintf("/user/hive/warehouse/%s", targetTable)
				}
			}
			for _, kv := range orderedParts {
				seg := fmt.Sprintf("%s=%s", kv.Name, kv.Value)
				if !strings.Contains(basePath, "/"+seg) {
					basePath += "/" + seg
				}
			}
			writerParam["path"] = basePath
			if fn, _ := writerParam["fileName"].(string); strings.TrimSpace(fn) == "" {
				writerParam["fileName"] = targetTable
			}
		}
	}

	parallelism := col.Parallelism
	if parallelism <= 0 {
		parallelism = 1
	}

	jobObj := map[string]any{
		"job": map[string]any{
			"setting": map[string]any{
				"parallelism": parallelism,
			},
			"content": []map[string]any{
				{
					"reader": map[string]any{
						"name":      src.Plugin,
						"parameter": readerParam,
					},
					"writer": map[string]any{
						"name":      writerPlugin,
						"parameter": writerParam,
					},
				},
			},
		},
	}

	jobBytes, err := json.MarshalIndent(jobObj, "", "  ")
	if err != nil {
		return nil, nil, fmt.Errorf("marshal job config: %w", err)
	}

	snap := CollectionRuntimeSnapshot{
		SnapshotVersion: 2,
		FrozenAt:        now.UnixMilli(),
		TriggerType:     triggerType,
		BizDate:         bizDate,
		Vars:            vars,
		Collection:      *col,
		Source: SourceSummary{
			ID:           src.ID,
			Name:         src.Name,
			Plugin:       src.Plugin,
			Kind:         src.Kind,
			TargetFamily: src.TargetFamily,
			Enabled:      src.Enabled,
		},
		ColumnMappings:     activeMappings,
		PartitionBindings:  partitions,
		ResolvedPartitions: resolvedParts,
	}
	if dst != nil {
		snap.Target = &SourceSummary{
			ID:           dst.ID,
			Name:         dst.Name,
			Plugin:       dst.Plugin,
			Kind:         dst.Kind,
			TargetFamily: dst.TargetFamily,
			Enabled:      dst.Enabled,
		}
	}
	snapBytes, err := json.Marshal(snap)
	if err != nil {
		return nil, nil, fmt.Errorf("marshal definition snapshot: %w", err)
	}

	return json.RawMessage(jobBytes), json.RawMessage(snapBytes), nil
}

func isHDFSWriter(plugin, targetFamily string) bool {
	if strings.EqualFold(strings.TrimSpace(targetFamily), store.TargetFamilyHDFS) {
		return true
	}
	p := strings.ToLower(strings.TrimSpace(plugin))
	return strings.Contains(p, "hdfs") || strings.Contains(p, "hive")
}

func buildTemplateVars(bizDate string, now time.Time, extra map[string]string) map[string]string {
	compact := strings.ReplaceAll(bizDate, "-", "")
	vars := map[string]string{
		"biz_date":         bizDate,
		"biz_date_compact": compact,
		"natural_date":     now.Format("2006-01-02"),
		"logdate":          compact,
	}
	for k, v := range extra {
		vars[k] = v
	}
	return vars
}

func expandVars(s string, vars map[string]string) string {
	if s == "" || len(vars) == 0 {
		return s
	}
	out := s
	for k, v := range vars {
		out = strings.ReplaceAll(out, "${"+k+"}", v)
	}
	return out
}

func qualifyTable(plugin, schema, table string) string {
	tbl := strings.TrimSpace(table)
	sc := strings.TrimSpace(schema)
	if tbl == "" {
		return ""
	}
	if sc == "" || strings.Contains(tbl, ".") {
		return tbl
	}
	p := strings.ToLower(strings.TrimSpace(plugin))
	if p == "sqlitereader" || p == "sqlitewriter" {
		return tbl
	}
	return sc + "." + tbl
}

func cloneJSONMap(raw json.RawMessage) map[string]any {
	out := map[string]any{}
	if len(raw) == 0 {
		return out
	}
	_ = json.Unmarshal(raw, &out)
	return out
}

func applyOverrides(dst map[string]any, raw json.RawMessage) {
	if len(raw) == 0 {
		return
	}
	ovr := map[string]any{}
	if err := json.Unmarshal(raw, &ovr); err != nil {
		return
	}
	for k, v := range ovr {
		dst[k] = v
	}
}
