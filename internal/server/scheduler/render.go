package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
)

// CollectionRuntimeSnapshot is the immutable domain context frozen into
// Execution.DefinitionSnapshot when a collection run starts.
type CollectionRuntimeSnapshot struct {
	SnapshotVersion       int                      `json:"snapshotVersion"`
	FrozenAt              int64                    `json:"frozenAt"`
	TriggerType           string                   `json:"triggerType"`
	BizDate               string                   `json:"bizDate"`
	DateContext           *RunDateContext          `json:"dateContext,omitempty"`
	Vars                  map[string]string        `json:"vars,omitempty"`
	Collection            store.Collection         `json:"collection"`
	Source                SourceSummary            `json:"source"`
	Target                *SourceSummary           `json:"target,omitempty"`
	ColumnMappings        []store.ColumnMapping    `json:"columnMappings,omitempty"`
	PartitionBindings     []store.PartitionBinding `json:"partitionBindings,omitempty"`
	ResolvedPartitions    map[string]string        `json:"resolvedPartitions,omitempty"`
	PartitionCreationMode string                   `json:"partitionCreationMode,omitempty"`
	IncrementalFilter     string                   `json:"incrementalFilter,omitempty"`
	IncrementalColumn     string                   `json:"incrementalColumn,omitempty"`
	IncrementalResolved   string                   `json:"incrementalResolved,omitempty"`
	IncrementalFallback   bool                     `json:"incrementalFallback,omitempty"`
	IncrementalWarning    string                   `json:"incrementalWarning,omitempty"`
}

// JobTemplates carries optional user-editable templates loaded from sys_items
// (dict 5000 for top-level job templates, dict 5001 for reader/writer modules).
type JobTemplates struct {
	R2HJob      string
	R2RJob      string
	RdbmsReader string
	HdfsWriter  string
	RdbmsWriter string
	DorisWriter string
}

// RenderOptions carries optional runtime values resolved outside the pure
// template renderer, such as target MAX values for __max__<col> filters and
// editable dict 5000/5001 job templates.
type RenderOptions struct {
	MaxValue           any
	HasMaxValue        bool
	MaxValueFallback   bool
	IncrementalWarning string
	Templates          *JobTemplates
}

// LoadJobTemplates reads dict 5000 (job) and dict 5001 (reader/writer module)
// templates from the backing store so changes saved in Settings take effect on
// subsequent renders without restarting the server.
func (s *Scheduler) LoadJobTemplates(ctx context.Context) *JobTemplates {
	if s == nil || s.store == nil {
		return nil
	}
	tpl := &JobTemplates{}
	if items, err := s.store.ListSysItems(ctx, store.DictCodeJobTemplate); err == nil {
		for _, it := range items {
			switch it.ItemKey {
			case "R2H":
				tpl.R2HJob = it.ItemValue
			case "R2R":
				tpl.R2RJob = it.ItemValue
			}
		}
	} else if s.logger != nil {
		s.logger.Printf("WARN: load job templates (dict %d) failed: %v", store.DictCodeJobTemplate, err)
	}
	if items, err := s.store.ListSysItems(ctx, store.DictCodePluginMod); err == nil {
		for _, it := range items {
			switch it.ItemKey {
			case "rR":
				tpl.RdbmsReader = it.ItemValue
			case "wH":
				tpl.HdfsWriter = it.ItemValue
			case "wR":
				tpl.RdbmsWriter = it.ItemValue
			case "wD":
				tpl.DorisWriter = it.ItemValue
			}
		}
	} else if s.logger != nil {
		s.logger.Printf("WARN: load module templates (dict %d) failed: %v", store.DictCodePluginMod, err)
	}
	return tpl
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
// (YYYY-MM-DD) and now. Prefer ResolvePartitionValuesWithContext when a
// calendar-derived RunDateContext is available.
func ResolvePartitionValues(bindings []store.PartitionBinding, bizDate string, now time.Time) ([]struct{ Name, Value string }, map[string]string, error) {
	bizTime, err := time.Parse("2006-01-02", strings.TrimSpace(bizDate))
	if err != nil {
		bizTime = now.AddDate(0, 0, -1)
	}
	eff := bizTime.Format("2006-01-02")
	wd := latestWeekday(bizTime).Format("2006-01-02")
	return ResolvePartitionValuesWithContext(bindings, RunDateContext{
		Effective: eff,
		Natural:   eff,
		Work:      wd,
		Trade:     wd,
	})
}

// ResolvePartitionValuesWithContext evaluates ordered PartitionBindings solely
// against the anchored RunDateContext (ADR-0024), never reading wall clock.
func ResolvePartitionValuesWithContext(bindings []store.PartitionBinding, rdc RunDateContext) ([]struct{ Name, Value string }, map[string]string, error) {
	if len(bindings) == 0 {
		return nil, nil, nil
	}
	parseDate := func(s string) time.Time {
		if t, err := time.Parse("2006-01-02", strings.TrimSpace(s)); err == nil {
			return t
		}
		return time.Time{}
	}
	effTime := parseDate(rdc.Effective)
	natTime := parseDate(rdc.Natural)
	if natTime.IsZero() {
		natTime = effTime
	}
	workTime := parseDate(rdc.Work)
	if workTime.IsZero() {
		workTime = latestWeekday(effTime)
	}
	tradeTime := parseDate(rdc.Trade)
	if tradeTime.IsZero() {
		tradeTime = latestWeekday(effTime)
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
			val = formatDatePattern(natTime, b.DateFormat)
		case store.PartitionValueWorkDate:
			val = formatDatePattern(workTime, b.DateFormat)
		case store.PartitionValueTradeDate:
			val = formatDatePattern(tradeTime, b.DateFormat)
		case "", store.PartitionValueBizDate:
			val = formatDatePattern(effTime, b.DateFormat)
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
	now := time.Now()
	eff := strings.TrimSpace(bizDate)
	if eff == "" {
		eff = now.AddDate(0, 0, -1).Format("2006-01-02")
	}
	wd := eff
	if t, err := time.Parse("2006-01-02", eff); err == nil {
		wd = latestWeekday(t).Format("2006-01-02")
	}
	rdc := RunDateContext{Effective: eff, Natural: eff, Work: wd, Trade: wd}
	return RenderCollectionJobWithContext(col, src, dst, mappings, partitions, triggerType, rdc, now, extraVars)
}

// RenderCollectionJobWithContext renders an immutable Addax job JSON and frozen
// DefinitionSnapshot using an explicit RunDateContext and generation timestamp.
func RenderCollectionJobWithContext(
	col *store.Collection,
	src *store.DataSource,
	dst *store.DataSource,
	mappings []store.ColumnMapping,
	partitions []store.PartitionBinding,
	triggerType string,
	rdc RunDateContext,
	now time.Time,
	extraVars map[string]string,
) (json.RawMessage, json.RawMessage, error) {
	return RenderCollectionJobWithOptions(col, src, dst, mappings, partitions, triggerType, rdc, now, extraVars, RenderOptions{})
}

// RenderCollectionJobWithOptions renders an immutable Addax job JSON and frozen
// DefinitionSnapshot using an explicit RunDateContext, generation timestamp,
// and optional runtime RenderOptions (e.g., resolved __max__<col> values).
func RenderCollectionJobWithOptions(
	col *store.Collection,
	src *store.DataSource,
	dst *store.DataSource,
	mappings []store.ColumnMapping,
	partitions []store.PartitionBinding,
	triggerType string,
	rdc RunDateContext,
	now time.Time,
	extraVars map[string]string,
	opts RenderOptions,
) (json.RawMessage, json.RawMessage, error) {
	if col == nil {
		return nil, nil, fmt.Errorf("collection is required")
	}
	if src == nil {
		return nil, nil, fmt.Errorf("source datasource %q not found", col.SourceID)
	}

	if now.IsZero() {
		now = time.Now()
	}
	if strings.TrimSpace(rdc.Effective) == "" {
		eff := now.AddDate(0, 0, -1).Format("2006-01-02")
		rdc = RunDateContext{Effective: eff, Natural: eff, Work: eff, Trade: eff}
	}
	if strings.TrimSpace(rdc.Natural) == "" {
		rdc.Natural = rdc.Effective
	}
	if strings.TrimSpace(rdc.Work) == "" {
		rdc.Work = rdc.Effective
	}
	if strings.TrimSpace(rdc.Trade) == "" {
		rdc.Trade = rdc.Effective
	}
	bizDate := rdc.Effective

	orderedParts, resolvedParts, err := ResolvePartitionValuesWithContext(partitions, rdc)
	if err != nil {
		return nil, nil, err
	}

	vars := buildTemplateVars(rdc, now, extraVars)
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

	readerParam := map[string]any{}
	if opts.Templates != nil && isRDBMSReader(src.Plugin) && strings.TrimSpace(opts.Templates.RdbmsReader) != "" {
		if err := applyModuleTemplate(readerParam, opts.Templates.RdbmsReader); err != nil {
			return nil, nil, fmt.Errorf("apply reader template rR: %w", err)
		}
	}
	mergeJSONMap(readerParam, src.Config)
	if isElasticsearchPlugin(src.Plugin) {
		normalizeESReaderParam(readerParam)
	}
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

	if isElasticsearchPlugin(src.Plugin) {
		// One collection maps to one index or alias; the reader takes the bare
		// index name, never the logical "indices" namespace prefix.
		if indexName := strings.TrimSpace(expandVars(col.SourceTable, vars)); indexName != "" {
			readerParam["index"] = indexName
		}
	} else if sourceTableRef != "" {
		if isMongoPlugin(src.Plugin) {
			setMongoCollectionParam(readerParam, col.SourceSchema, col.SourceTable)
		} else if conns, ok := readerParam["connection"].([]any); ok && len(conns) > 0 {
			if c0, ok := conns[0].(map[string]any); ok {
				c0["table"] = []string{sourceTableRef}
			}
		}
	}
	if pk := strings.TrimSpace(col.SplitPK); pk != "" {
		readerParam["splitPk"] = pk
	}
	var incFilter, incCol, incResolved, incWarning string
	var incFallback bool
	if flt := strings.TrimSpace(expandVars(col.Filter, vars)); flt != "" {
		if IsIncrementalFilter(flt) {
			incFilter = flt
			incCol = IncrementalColumn(flt)
			incWarning = opts.IncrementalWarning
			switch {
			case opts.HasMaxValue:
				pred, predErr := FormatIncrementalPredicate(src.Plugin, activeMappings, incCol, opts.MaxValue)
				if predErr != nil {
					incFallback = true
					incWarning = predErr.Error()
					incResolved = DefaultFilterForPlugin(src.Plugin)
				} else {
					incResolved = pred
				}
			case opts.MaxValueFallback:
				incFallback = true
				incResolved = DefaultFilterForPlugin(src.Plugin)
			default:
				// First collection run (no previous watermark): run without lower bound.
				incResolved = DefaultFilterForPlugin(src.Plugin)
			}
			if err := applyFilterParam(readerParam, src.Plugin, incResolved); err != nil {
				return nil, nil, err
			}
		} else {
			if err := applyFilterParam(readerParam, src.Plugin, flt); err != nil {
				return nil, nil, err
			}
		}
	}

	writerPlugin := "streamwriter"
	writerParam := map[string]any{"print": true}
	if dst != nil {
		writerPlugin = dst.Plugin
		writerParam = map[string]any{}
		if opts.Templates != nil {
			if err := applyWriterModuleTemplate(writerParam, dst.Plugin, dst.TargetFamily, opts.Templates); err != nil {
				return nil, nil, err
			}
		}
		mergeJSONMap(writerParam, dst.Config)
		applyOverrides(writerParam, col.WriterOverrides)

		targetTable := strings.TrimSpace(expandVars(col.TargetTable, vars))
		if targetTable == "" {
			targetTable = col.SourceTable
		}
		targetTableRef := qualifyTable(dst.Plugin, col.TargetSchema, targetTable)
		if targetTableRef != "" {
			if isMongoPlugin(dst.Plugin) {
				setMongoCollectionParam(writerParam, col.TargetSchema, targetTable)
			} else if conns, ok := writerParam["connection"].([]any); ok && len(conns) > 0 {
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
		var bizDateCol string
		if !isHDFSWriter(dst.Plugin, dst.TargetFamily) {
			rdbmsOpts := store.ParseRDBMSTableOptions(col.TargetOptions)
			if rdbmsOpts.BusinessDateColumn != "" {
				alreadyMapped := false
				for _, m := range activeMappings {
					if strings.EqualFold(strings.TrimSpace(m.TargetColumn), rdbmsOpts.BusinessDateColumn) ||
						strings.EqualFold(strings.TrimSpace(m.SourceColumn), rdbmsOpts.BusinessDateColumn) {
						alreadyMapped = true
						break
					}
				}
				if !alreadyMapped {
					bizDateCol = rdbmsOpts.BusinessDateColumn
				}
			}
		}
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
				if bizDateCol != "" {
					dstCols = append(dstCols, bizDateCol)
					if srcCols, ok := readerParam["column"].([]string); ok {
						expr := fmt.Sprintf("'%s'", vars["biz_date_short"])
						if isRDBMSReader(src.Plugin) {
							// RDBMS readers need an explicit SQL alias so the literal is
							// not quoted as a column identifier (matching addax-admin RdbmsSourceAdapter).
							expr = fmt.Sprintf("'%s' as %s", vars["biz_date_short"], formatSQLOutputAlias(src.Plugin, bizDateCol))
						}
						readerParam["column"] = append(srcCols, expr)
					}
				}
				writerParam["column"] = dstCols
			}
		}

		// Apply target-scoped HDFS/Hive settings and path contract aligned with
		// addax-admin ADR-0006 and HdfsTargetAdapter.buildWriterJobForDate.
		if isHDFSWriter(dst.Plugin, dst.TargetFamily) {
			applyHDFSTargetSettings(writerParam, dst.Config, col.WriterOverrides, col.TargetSchema, targetTable, orderedParts, vars)
		}
	}

	setting := map[string]any{}
	if opts.Templates != nil && dst != nil {
		jobTmpl := opts.Templates.R2RJob
		defaultTmpl := store.DefaultRdbms2RdbmsJobTemplate
		if isHDFSWriter(dst.Plugin, dst.TargetFamily) {
			jobTmpl = opts.Templates.R2HJob
			defaultTmpl = store.DefaultRdbms2HdfsJobTemplate
		}
		// Skip the untouched built-in seed so speed.byte=-1 does not shadow core.json rate limits.
		if trimmed := strings.TrimSpace(jobTmpl); trimmed != "" && trimmed != strings.TrimSpace(defaultTmpl) {
			if err := applyJobTemplateSettings(setting, trimmed); err != nil {
				return nil, nil, fmt.Errorf("apply job template settings: %w", err)
			}
		}
	}
	if col.Parallelism > 0 {
		setting["parallelism"] = col.Parallelism
	}

	jobObj := map[string]any{
		"job": map[string]any{
			"setting": setting,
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

	rdcCopy := rdc
	snap := CollectionRuntimeSnapshot{
		SnapshotVersion: 2,
		FrozenAt:        now.UnixMilli(),
		TriggerType:     triggerType,
		BizDate:         bizDate,
		DateContext:     &rdcCopy,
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
		ColumnMappings:      activeMappings,
		PartitionBindings:   partitions,
		ResolvedPartitions:  resolvedParts,
		IncrementalFilter:   incFilter,
		IncrementalColumn:   incCol,
		IncrementalResolved: incResolved,
		IncrementalFallback: incFallback,
		IncrementalWarning:  incWarning,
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
		if isHDFSWriter(dst.Plugin, dst.TargetFamily) {
			if hdfsOpts, err := store.ParseHDFSTableOptions(col.TargetOptions); err == nil {
				snap.PartitionCreationMode = hdfsOpts.PartitionCreationMode
			}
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

const (
	defaultHDFSPrefix   = "/ods"
	defaultHDFSFileType = "orc"
	defaultHDFSCompress = "snappy"
)

// applyHDFSTargetSettings enforces addax-admin's ADR-0006 and HdfsTargetAdapter
// contract on hdfswriter.parameter:
//   - Maps target-scoped config fields (enableKerberos -> haveKerberos,
//     storageFormat -> fileType with textfile -> text, compressFormat -> compress).
//   - Strips target-management/HiveServer2 keys so credentials never leak into job JSON.
//   - Builds path from <hdfsPrefix>/<targetSchema>/<targetTable> (default /ods)
//     for both partitioned and non-partitioned tables, appending /<k>=<v> partitions.
//   - Preserves explicit path overrides when provided in config or WriterOverrides.
func applyHDFSTargetSettings(
	writerParam map[string]any,
	targetConfig json.RawMessage,
	writerOverrides json.RawMessage,
	targetSchema string,
	targetTable string,
	orderedParts []struct{ Name, Value string },
	vars map[string]string,
) {
	cfg := cloneJSONMap(targetConfig)
	ovr := cloneJSONMap(writerOverrides)

	// Extract hdfsPrefix (allowing table-level override if supplied) before stripping.
	hdfsPrefix, _ := cfg["hdfsPrefix"].(string)
	if v, ok := ovr["hdfsPrefix"].(string); ok && strings.TrimSpace(v) != "" {
		hdfsPrefix = v
	}
	hdfsPrefix = normalizeHDFSPrefix(hdfsPrefix)

	// Authoritative target-endpoint fields (ADR-0006).
	if dfs, ok := cfg["defaultFS"].(string); ok && strings.TrimSpace(dfs) != "" {
		writerParam["defaultFS"] = strings.TrimSpace(dfs)
	}
	if site, ok := cfg["hdfsSitePath"].(string); ok && strings.TrimSpace(site) != "" {
		writerParam["hdfsSitePath"] = strings.TrimSpace(site)
	}
	if hk, ok := cfg["enableKerberos"].(bool); ok {
		writerParam["haveKerberos"] = hk
	} else if hk, ok := cfg["haveKerberos"].(bool); ok {
		writerParam["haveKerberos"] = hk
	}
	if hc, ok := cfg["hadoopConfig"].(map[string]any); ok {
		writerParam["hadoopConfig"] = hc
	}

	// storageFormat -> fileType (textfile -> text).
	fileType, _ := writerParam["fileType"].(string)
	if strings.TrimSpace(fileType) == "" {
		if sf, ok := cfg["storageFormat"].(string); ok && strings.TrimSpace(sf) != "" {
			fileType = sf
		}
	}
	if sf, ok := ovr["storageFormat"].(string); ok && strings.TrimSpace(sf) != "" {
		fileType = sf
	}
	if ft, ok := ovr["fileType"].(string); ok && strings.TrimSpace(ft) != "" {
		fileType = ft
	}
	writerParam["fileType"] = hdfsWriterFileType(fileType)

	// compressFormat -> compress.
	compress, _ := writerParam["compress"].(string)
	if strings.TrimSpace(compress) == "" {
		if cf, ok := cfg["compressFormat"].(string); ok && strings.TrimSpace(cf) != "" {
			compress = cf
		}
	}
	if cf, ok := ovr["compressFormat"].(string); ok && strings.TrimSpace(cf) != "" {
		compress = cf
	}
	if c, ok := ovr["compress"].(string); ok && strings.TrimSpace(c) != "" {
		compress = c
	}
	if strings.TrimSpace(compress) == "" {
		compress = defaultHDFSCompress
	}
	writerParam["compress"] = strings.ToLower(strings.TrimSpace(compress))

	// Table-level kerberos override if explicitly provided as enableKerberos.
	if hk, ok := ovr["enableKerberos"].(bool); ok {
		writerParam["haveKerberos"] = hk
	}

	// Remove target-management / HiveServer2 connection keys from writer JSON.
	for _, key := range []string{
		"url", "jdbcUrl", "username", "password",
		"driverClassName", "driverPath",
		"hdfsPrefix", "storageFormat", "compressFormat", "enableKerberos",
	} {
		delete(writerParam, key)
	}

	// Build HDFS target path for both partitioned and non-partitioned tables.
	basePath, _ := writerParam["path"].(string)
	basePath = strings.TrimRight(expandVars(strings.TrimSpace(basePath), vars), "/")
	if basePath == "" {
		schema := strings.TrimSpace(targetSchema)
		if schema != "" {
			basePath = fmt.Sprintf("%s/%s/%s", hdfsPrefix, schema, targetTable)
		} else {
			basePath = fmt.Sprintf("%s/%s", hdfsPrefix, targetTable)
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

// normalizeHDFSPrefix mirrors HdfsTargetSettings.normalizePrefix: trims whitespace,
// defaults to /ods when empty, ensures a leading slash, and removes trailing slashes.
func normalizeHDFSPrefix(prefix string) string {
	v := strings.TrimSpace(prefix)
	if v == "" {
		return defaultHDFSPrefix
	}
	if !strings.HasPrefix(v, "/") {
		v = "/" + v
	}
	for len(v) > 1 && strings.HasSuffix(v, "/") {
		v = strings.TrimSuffix(v, "/")
	}
	return v
}

// hdfsWriterFileType mirrors HdfsTargetAdapter.writerFileType: lowercases storageFormat,
// defaults to orc, and translates Hive's textfile to hdfswriter's text.
func hdfsWriterFileType(storageFormat string) string {
	v := strings.ToLower(strings.TrimSpace(storageFormat))
	if v == "" {
		return defaultHDFSFileType
	}
	if v == "textfile" {
		return "text"
	}
	return v
}

func buildTemplateVars(rdc RunDateContext, now time.Time, extra map[string]string) map[string]string {
	vars := make(map[string]string, 48)
	addDateGroup := func(prefix, dateStr string) {
		t, err := time.Parse("2006-01-02", strings.TrimSpace(dateStr))
		if err != nil {
			return
		}
		short := t.Format("20060102")
		dash := t.Format("2006-01-02")
		vars[prefix+"_date_short"] = short
		vars[prefix+"_date_dash"] = dash
		vars[prefix+"_year"] = t.Format("2006")
		vars[prefix+"_month"] = t.Format("01")
		vars[prefix+"_short_month"] = fmt.Sprintf("%d", int(t.Month()))
		vars[prefix+"_day"] = t.Format("02")
		vars[prefix+"_short_day"] = fmt.Sprintf("%d", t.Day())
		vars[prefix+"_ym"] = t.Format("200601")
		vars[prefix+"_short_ym"] = fmt.Sprintf("%04d%d", t.Year(), int(t.Month()))
		vars[prefix+"_datetime_short"] = short + now.Format("150405")
		vars[prefix+"_datetime_dash"] = dash + " " + now.Format("15:04:05")
		vars[prefix+"_datetime_0_short"] = short + "000000"
		vars[prefix+"_datetime_0_dash"] = dash + " 00:00:00"
	}

	addDateGroup("biz", rdc.Effective)
	addDateGroup("nature", rdc.Natural)
	addDateGroup("work", rdc.Work)
	addDateGroup("trade", rdc.Trade)

	// Generation-time variables (curr_*) always use the frozen rendering clock.
	currShort := now.Format("20060102")
	currDash := now.Format("2006-01-02")
	vars["curr_date_short"] = currShort
	vars["curr_date_dash"] = currDash
	vars["curr_datetime_short"] = now.Format("20060102150405")
	vars["curr_datetime_dash"] = now.Format("2006-01-02 15:04:05")
	vars["curr_datetime_0_short"] = currShort + "000000"
	vars["curr_datetime_0_dash"] = currDash + " 00:00:00"

	// Legacy Addax Go variable aliases kept for backwards compatibility.
	compact := strings.ReplaceAll(rdc.Effective, "-", "")
	vars["biz_date"] = rdc.Effective
	vars["biz_date_compact"] = compact
	vars["natural_date"] = rdc.Natural
	vars["logdate"] = compact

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

func mergeJSONMap(dst map[string]any, raw json.RawMessage) {
	if len(raw) == 0 {
		return
	}
	src := map[string]any{}
	if err := json.Unmarshal(raw, &src); err != nil {
		return
	}
	for k, v := range src {
		dst[k] = v
	}
}

const templateSlotPrefix = "__ADDAX_SLOT_"

// MaskTemplatePlaceholders replaces unquoted ${...} placeholders with quoted
// sentinel strings so templates with tokens like [${column}] or ${fetchSize}
// remain valid JSON for validation and structured merging.
func MaskTemplatePlaceholders(text string) string {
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
				fmt.Fprintf(&out, `"%s%d__"`, templateSlotPrefix, slot)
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

func isTemplatePlaceholderValue(v any) bool {
	switch val := v.(type) {
	case string:
		return strings.Contains(val, templateSlotPrefix) || strings.Contains(val, "${")
	case []any:
		for _, item := range val {
			if isTemplatePlaceholderValue(item) {
				return true
			}
		}
	case map[string]any:
		for _, item := range val {
			if isTemplatePlaceholderValue(item) {
				return true
			}
		}
	}
	return false
}

func applyModuleTemplate(dst map[string]any, rawTmpl string) error {
	trimmed := strings.TrimSpace(rawTmpl)
	if trimmed == "" {
		return nil
	}
	var doc map[string]any
	if err := json.Unmarshal([]byte(MaskTemplatePlaceholders(trimmed)), &doc); err != nil {
		return err
	}
	param, ok := doc["parameter"].(map[string]any)
	if !ok {
		return nil
	}
	for k, v := range param {
		// connection is always supplied by datasource config plus collection table refs.
		if strings.EqualFold(k, "connection") {
			continue
		}
		if isTemplatePlaceholderValue(v) {
			continue
		}
		dst[k] = v
	}
	return nil
}

func applyJobTemplateSettings(dst map[string]any, rawTmpl string) error {
	trimmed := strings.TrimSpace(rawTmpl)
	if trimmed == "" {
		return nil
	}
	var doc map[string]any
	if err := json.Unmarshal([]byte(MaskTemplatePlaceholders(trimmed)), &doc); err != nil {
		return err
	}
	jobObj, ok := doc["job"].(map[string]any)
	if !ok {
		return nil
	}
	settings, ok := jobObj["setting"].(map[string]any)
	if !ok {
		return nil
	}
	for k, v := range settings {
		if isTemplatePlaceholderValue(v) {
			continue
		}
		dst[k] = v
	}
	return nil
}

func applyWriterModuleTemplate(dst map[string]any, plugin, targetFamily string, tpl *JobTemplates) error {
	if tpl == nil {
		return nil
	}
	switch {
	case isHDFSWriter(plugin, targetFamily):
		raw := strings.TrimSpace(tpl.HdfsWriter)
		// Skip the untouched built-in wH seed because it hardcodes fileName="addax"
		// and hdfsSitePath, which would override per-table defaults when unset in dst.Config.
		if raw == "" || raw == strings.TrimSpace(store.DefaultHdfsWriterTemplate) {
			return nil
		}
		if err := applyModuleTemplate(dst, raw); err != nil {
			return fmt.Errorf("apply writer template wH: %w", err)
		}
	case isDorisWriter(plugin):
		if strings.TrimSpace(tpl.DorisWriter) == "" {
			return nil
		}
		if err := applyModuleTemplate(dst, tpl.DorisWriter); err != nil {
			return fmt.Errorf("apply writer template wD: %w", err)
		}
	case isRDBMSWriter(plugin, targetFamily):
		if strings.TrimSpace(tpl.RdbmsWriter) == "" {
			return nil
		}
		if err := applyModuleTemplate(dst, tpl.RdbmsWriter); err != nil {
			return fmt.Errorf("apply writer template wR: %w", err)
		}
	}
	return nil
}

func isDorisWriter(plugin string) bool {
	return strings.Contains(strings.ToLower(strings.TrimSpace(plugin)), "doris")
}

func isNonRDBMSPlugin(plugin string) bool {
	p := strings.ToLower(strings.TrimSpace(plugin))
	return p == "" ||
		isMongoPlugin(p) ||
		isElasticsearchPlugin(p) ||
		strings.Contains(p, "hdfs") ||
		strings.Contains(p, "hive") ||
		strings.Contains(p, "stream") ||
		strings.Contains(p, "txtfile") ||
		strings.Contains(p, "csv") ||
		strings.Contains(p, "http") ||
		strings.Contains(p, "ftp") ||
		strings.Contains(p, "oss") ||
		strings.Contains(p, "s3") ||
		strings.Contains(p, "kafka") ||
		strings.Contains(p, "excel") ||
		strings.Contains(p, "json") ||
		strings.Contains(p, "influx") ||
		strings.Contains(p, "iotdb") ||
		strings.Contains(p, "tdengine") ||
		strings.Contains(p, "bigquery") ||
		strings.Contains(p, "redis") ||
		strings.Contains(p, "hbase") ||
		strings.Contains(p, "kudu") ||
		strings.Contains(p, "cassandra") ||
		strings.Contains(p, "neo4j") ||
		strings.Contains(p, "ldap")
}

func isRDBMSReader(plugin string) bool {
	return !isNonRDBMSPlugin(plugin)
}

func formatSQLOutputAlias(plugin, name string) string {
	trimmed := strings.TrimSpace(name)
	if isSimpleIdent(trimmed) {
		return trimmed
	}
	return quoteIncrementalIdent(plugin, trimmed)
}

func isRDBMSWriter(plugin, targetFamily string) bool {
	return !isHDFSWriter(plugin, targetFamily) && !isDorisWriter(plugin) && !isNonRDBMSPlugin(plugin)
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

func isMongoPlugin(plugin string) bool {
	return strings.Contains(strings.ToLower(strings.TrimSpace(plugin)), "mongo")
}

func setMongoCollectionParam(param map[string]any, dbName, collName string) {
	collName = strings.TrimSpace(collName)
	dbName = strings.TrimSpace(dbName)
	if conns, ok := param["connection"].([]any); ok && len(conns) > 0 {
		if c0, ok := conns[0].(map[string]any); ok {
			if collName != "" {
				c0["collection"] = collName
			}
			if dbName != "" {
				if _, hasTopDB := param["database"]; hasTopDB {
					param["database"] = dbName
				} else {
					c0["database"] = dbName
				}
			}
			return
		}
	}
	if collName != "" {
		param["collection"] = collName
	}
	if dbName != "" {
		param["database"] = dbName
	}
}

func applyFilterParam(param map[string]any, plugin, filter string) error {
	if isMongoPlugin(plugin) {
		param["query"] = filter
		return nil
	}
	if isElasticsearchPlugin(plugin) {
		// The search body is sent verbatim to Elasticsearch, so query must be a
		// JSON object rather than the serialized filter string.
		var query map[string]any
		trimmed := strings.TrimSpace(filter)
		if trimmed != "" {
			var parsed any
			if err := json.Unmarshal([]byte(trimmed), &parsed); err != nil {
				return fmt.Errorf("elasticsearch filter must be valid JSON: %w", err)
			}
			obj, ok := parsed.(map[string]any)
			if !ok {
				return fmt.Errorf("elasticsearch filter must be a JSON object")
			}
			query = obj
		}
		if searchArr, ok := param["search"].([]any); ok && len(searchArr) > 0 {
			if s0, ok := searchArr[0].(map[string]any); ok {
				if query != nil {
					s0["query"] = query
				}
				return nil
			}
		}
		if query == nil {
			query = map[string]any{"match_all": map[string]any{}}
		}
		param["search"] = []any{map[string]any{"query": query}}
		return nil
	}
	param["where"] = filter
	return nil
}

// normalizeESReaderParam rewrites a stored Elasticsearch datasource config into
// the flat parameter contract of the elasticsearchreader plugin documented in
// addax-docs. Migrated addax-admin configs carry endpoints/options with
// millisecond timeouts and insecureSkipVerify, while the reader expects a single
// endpoint plus flat scroll/batchSize/searchType/timeout/sslVerify params.
func normalizeESReaderParam(param map[string]any) {
	endpoint := collectESEndpoints(param["endpoint"])
	if endpoint == "" {
		endpoint = collectESEndpoints(param["endpoints"])
	}
	if endpoint == "" {
		endpoint = paramValueString(param["url"])
	}
	delete(param, "endpoints")
	delete(param, "url")
	if endpoint != "" {
		param["endpoint"] = endpoint
	}

	candidates := map[string]any{}
	if opts, ok := param["options"].(map[string]any); ok {
		for key, raw := range opts {
			if target, val, ok := translateESReaderOption(key, raw); ok {
				if _, exists := candidates[target]; !exists {
					candidates[target] = val
				}
			}
		}
	}
	delete(param, "options")

	// Legacy admin option names may also have been written at the top level by
	// older configs; translate them in place so they take precedence over options.
	for _, key := range []string{"insecureSkipVerify", "connectTimeoutMs", "readTimeoutMs"} {
		if raw, exists := param[key]; exists {
			delete(param, key)
			if target, val, ok := translateESReaderOption(key, raw); ok {
				candidates[target] = val
			}
		}
	}

	for _, key := range []string{"batchSize", "timeout", "connectTimeout"} {
		if raw, exists := param[key]; exists {
			if n, ok := paramValueInt(raw); ok && n > 0 {
				param[key] = n
			}
		}
	}
	for _, key := range []string{"compression", "sslVerify", "multiThread", "discovery"} {
		if raw, exists := param[key]; exists {
			if b, ok := paramValueBool(raw); ok {
				param[key] = b
			}
		}
	}
	if raw, exists := param["searchType"]; exists {
		if s := strings.ToLower(strings.TrimSpace(paramValueString(raw))); s != "" {
			param["searchType"] = s
		}
	}
	for key, val := range candidates {
		if _, exists := param[key]; !exists {
			param[key] = val
		}
	}

	// addax-admin always generated reader jobs with scroll, defaulting to 5m.
	// Keep that extraction behavior unless scroll or pit was explicitly set.
	if _, hasScroll := param["scroll"]; !hasScroll {
		pit := strings.TrimSpace(paramValueString(param["pit"]))
		if pit == "" {
			param["scroll"] = "5m"
		}
	}
	if searchArr, ok := param["search"].([]any); !ok || len(searchArr) == 0 {
		param["search"] = []any{map[string]any{"query": map[string]any{"match_all": map[string]any{}}}}
	}
}

func collectESEndpoints(raw any) string {
	switch v := raw.(type) {
	case string:
		return strings.TrimSpace(v)
	case []any:
		parts := make([]string, 0, len(v))
		for _, item := range v {
			if s := strings.TrimSpace(paramValueString(item)); s != "" {
				parts = append(parts, s)
			}
		}
		return strings.Join(parts, ",")
	case []string:
		parts := make([]string, 0, len(v))
		for _, item := range v {
			if s := strings.TrimSpace(item); s != "" {
				parts = append(parts, s)
			}
		}
		return strings.Join(parts, ",")
	default:
		return ""
	}
}

func translateESReaderOption(key string, raw any) (string, any, bool) {
	switch strings.ToLower(strings.TrimSpace(key)) {
	case "insecureskipverify":
		if b, ok := paramValueBool(raw); ok {
			return "sslVerify", !b, true
		}
	case "connecttimeoutms":
		if sec, ok := paramMillisToSeconds(raw); ok {
			return "connectTimeout", sec, true
		}
	case "readtimeoutms":
		if sec, ok := paramMillisToSeconds(raw); ok {
			return "timeout", sec, true
		}
	case "scroll":
		return "scroll", strings.TrimSpace(paramValueString(raw)), true
	case "batchsize":
		if n, ok := paramValueInt(raw); ok && n > 0 {
			return "batchSize", n, true
		}
	case "searchtype":
		if s := strings.ToLower(strings.TrimSpace(paramValueString(raw))); s != "" {
			return "searchType", s, true
		}
	case "multithread":
		if b, ok := paramValueBool(raw); ok {
			return "multiThread", b, true
		}
	case "compression":
		if b, ok := paramValueBool(raw); ok {
			return "compression", b, true
		}
	case "discovery":
		if b, ok := paramValueBool(raw); ok {
			return "discovery", b, true
		}
	}
	return "", nil, false
}

func paramMillisToSeconds(raw any) (int64, bool) {
	n, ok := paramValueInt(raw)
	if !ok || n <= 0 {
		return 0, false
	}
	sec := (n + 999) / 1000
	if sec < 1 {
		sec = 1
	}
	return sec, true
}

func paramValueString(raw any) string {
	switch v := raw.(type) {
	case string:
		return strings.TrimSpace(v)
	case json.Number:
		return v.String()
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	case int:
		return strconv.Itoa(v)
	case int64:
		return strconv.FormatInt(v, 10)
	case bool:
		return strconv.FormatBool(v)
	default:
		return ""
	}
}

func paramValueInt(raw any) (int64, bool) {
	switch v := raw.(type) {
	case int:
		return int64(v), true
	case int64:
		return v, true
	case float64:
		n := int64(v)
		if float64(n) == v {
			return n, true
		}
	case json.Number:
		if n, err := v.Int64(); err == nil {
			return n, true
		}
	case string:
		if n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil {
			return n, true
		}
	}
	return 0, false
}

func paramValueBool(raw any) (bool, bool) {
	switch v := raw.(type) {
	case bool:
		return v, true
	case string:
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "true":
			return true, true
		case "false":
			return false, true
		}
	}
	return false, false
}
