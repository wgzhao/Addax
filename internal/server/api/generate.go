package api

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/wgzhao/addax/internal/server/store"
)

type generateJobRequest struct {
	Name           string   `json:"name"`
	ReaderSourceID string   `json:"readerSourceId"`
	WriterSourceID string   `json:"writerSourceId"`
	Schema         string   `json:"schema,omitempty"`
	Table          string   `json:"table"`
	TargetTable    string   `json:"targetTable,omitempty"`
	Columns        []string `json:"columns,omitempty"`
	Parallelism    int      `json:"parallelism,omitempty"`
}

// buildGeneratedJobConfig assembles a ready-to-run Addax job JSON from reader
// and optional writer data sources plus a discovered table/column list.
func buildGeneratedJobConfig(readerDS, writerDS *store.DataSource, req generateJobRequest) (json.RawMessage, error) {
	if readerDS == nil {
		return nil, fmt.Errorf("readerSourceId is required")
	}
	readerParam := cloneJSONMap(readerDS.Config)

	cols := req.Columns
	if len(cols) == 0 {
		cols = []string{"*"}
	}

	tableRef := strings.TrimSpace(req.Table)
	if req.Schema != "" && tableRef != "" && !strings.Contains(tableRef, ".") {
		if !isSQLitePlugin(readerDS.Plugin) {
			tableRef = req.Schema + "." + tableRef
		}
	}

	if tableRef != "" {
		readerParam["column"] = cols
		if conns, ok := readerParam["connection"].([]any); ok && len(conns) > 0 {
			if c0, ok := conns[0].(map[string]any); ok {
				c0["table"] = []string{tableRef}
			}
		} else if _, hasTable := readerParam["table"]; hasTable || strings.Contains(readerDS.Plugin, "mongo") {
			readerParam["collectionName"] = tableRef
		}
	}

	writerPlugin := "streamwriter"
	writerParam := map[string]any{"print": true}
	if writerDS != nil {
		writerPlugin = writerDS.Plugin
		writerParam = cloneJSONMap(writerDS.Config)
		targetTable := strings.TrimSpace(req.TargetTable)
		if targetTable == "" {
			targetTable = tableRef
		}
		if targetTable != "" {
			if len(req.Columns) > 0 {
				writerParam["column"] = req.Columns
			}
			if conns, ok := writerParam["connection"].([]any); ok && len(conns) > 0 {
				if c0, ok := conns[0].(map[string]any); ok {
					c0["table"] = []string{targetTable}
				}
			}
		}
	}

	parallelism := req.Parallelism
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
						"name":      readerDS.Plugin,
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

	b, err := json.MarshalIndent(jobObj, "", "  ")
	if err != nil {
		return nil, err
	}
	return json.RawMessage(b), nil
}

func cloneJSONMap(raw json.RawMessage) map[string]any {
	out := map[string]any{}
	if len(raw) == 0 {
		return out
	}
	_ = json.Unmarshal(raw, &out)
	return out
}

func isSQLitePlugin(plugin string) bool {
	p := strings.ToLower(strings.TrimSpace(plugin))
	return p == "sqlitereader" || p == "sqlitewriter"
}
