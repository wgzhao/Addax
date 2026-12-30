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
	SnapshotVersion int               `json:"snapshotVersion"`
	FrozenAt        int64             `json:"frozenAt"`
	TriggerType     string            `json:"triggerType"`
	BizDate         string            `json:"bizDate"`
	Vars            map[string]string `json:"vars,omitempty"`
	Collection      store.Collection  `json:"collection"`
	Source          SourceSummary     `json:"source"`
	Target          *SourceSummary    `json:"target,omitempty"`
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

// RenderCollectionJob renders an immutable Addax job JSON and frozen
// DefinitionSnapshot from a Collection, its reader Source, optional writer
// Target, and business date.
func RenderCollectionJob(
	col *store.Collection,
	src *store.DataSource,
	dst *store.DataSource,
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
	vars := buildTemplateVars(bizDate, now, extraVars)

	readerParam := cloneJSONMap(src.Config)
	applyOverrides(readerParam, col.ReaderOverrides)

	sourceTableRef := qualifyTable(src.Plugin, col.SourceSchema, col.SourceTable)
	if _, hasCol := readerParam["column"]; !hasCol {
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
			writerParam["writeMode"] = wm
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
		SnapshotVersion: 1,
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
