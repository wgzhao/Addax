package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/spi"
	"github.com/wgzhao/addax/internal/workerproto"
)

// --- Column Mappings ---

func (s *Server) handleListColumnMappings(w http.ResponseWriter, r *http.Request) {
	colID := r.PathValue("id")
	if _, err := s.store.GetCollection(r.Context(), colID); errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "collection not found")
		return
	} else if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	items, err := s.store.ListColumnMappings(r.Context(), colID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"mappings": items})
}

func (s *Server) handleSaveColumnMappings(w http.ResponseWriter, r *http.Request) {
	colID := r.PathValue("id")
	col, err := s.store.GetCollection(r.Context(), colID)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "collection not found")
		return
	} else if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if !s.requireSourceOperate(w, r, col.SourceID) {
		return
	}

	var req struct {
		Mappings []store.ColumnMapping `json:"mappings"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	now := time.Now().UnixMilli()
	prevMappings, _ := s.store.ListColumnMappings(r.Context(), colID)
	prevActive := make(map[string]bool, len(prevMappings))
	for _, m := range prevMappings {
		prevActive[strings.ToLower(strings.TrimSpace(m.SourceColumn))] = m.SourceActive
	}
	seenSrc := make(map[string]bool, len(req.Mappings))
	seenDst := make(map[string]bool, len(req.Mappings))
	cleaned := make([]store.ColumnMapping, 0, len(req.Mappings))

	for i, m := range req.Mappings {
		srcCol := strings.TrimSpace(m.SourceColumn)
		dstCol := strings.TrimSpace(m.TargetColumn)
		if srcCol == "" || dstCol == "" {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("mapping[%d]: sourceColumn and targetColumn are required", i))
			return
		}
		srcKey := strings.ToLower(srcCol)
		dstKey := strings.ToLower(dstCol)
		if seenSrc[srcKey] {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("duplicate sourceColumn %q", srcCol))
			return
		}
		if seenDst[dstKey] {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("duplicate targetColumn %q", dstCol))
			return
		}
		seenSrc[srcKey] = true
		seenDst[dstKey] = true

		m.CollectionID = colID
		m.SourceColumn = srcCol
		m.TargetColumn = dstCol
		if m.OrdinalNo <= 0 {
			m.OrdinalNo = i + 1
		}
		// Preserve a previously detected "source column removed" state so a
		// mapping save does not silently revive deleted source columns.
		if active, ok := prevActive[srcKey]; ok {
			m.SourceActive = active
		} else {
			m.SourceActive = true
		}
		m.UpdatedAt = now
		cleaned = append(cleaned, m)
	}

	if err := s.store.ReplaceColumnMappings(r.Context(), colID, cleaned); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	saved, err := s.store.ListColumnMappings(r.Context(), colID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"mappings": saved})
}

// handleAddCollectionColumn appends a manually declared source column mapping
// (used by schemaless sources such as MongoDB/Elasticsearch where the source
// introspector cannot see every field).
func (s *Server) handleAddCollectionColumn(w http.ResponseWriter, r *http.Request) {
	colID := r.PathValue("id")
	col, err := s.store.GetCollection(r.Context(), colID)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "collection not found")
		return
	} else if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if !s.requireSourceOperate(w, r, col.SourceID) {
		return
	}

	var req struct {
		SourceName string `json:"sourceName"`
		SourceType string `json:"sourceType"`
		TargetName string `json:"targetName"`
		Comment    string `json:"comment"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	srcName := strings.TrimSpace(req.SourceName)
	if srcName == "" {
		writeError(w, http.StatusBadRequest, "sourceName is required")
		return
	}
	if len(srcName) > 255 {
		writeError(w, http.StatusBadRequest, "sourceName is too long")
		return
	}
	srcType := strings.TrimSpace(req.SourceType)
	if srcType == "" {
		srcType = "string"
	}
	targetName := strings.TrimSpace(req.TargetName)
	if targetName == "" {
		targetName = srcName
	}

	existing, err := s.store.ListColumnMappings(r.Context(), colID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	seenSrc := make(map[string]bool, len(existing))
	seenDst := make(map[string]bool, len(existing))
	maxOrdinal := 0
	for _, m := range existing {
		seenSrc[strings.ToLower(strings.TrimSpace(m.SourceColumn))] = true
		seenDst[strings.ToLower(strings.TrimSpace(m.TargetColumn))] = true
		if m.OrdinalNo > maxOrdinal {
			maxOrdinal = m.OrdinalNo
		}
	}
	if seenSrc[strings.ToLower(srcName)] {
		writeError(w, http.StatusConflict, fmt.Sprintf("source column %q already exists", srcName))
		return
	}
	if seenDst[strings.ToLower(targetName)] {
		writeError(w, http.StatusConflict, fmt.Sprintf("target column %q already exists", targetName))
		return
	}

	now := time.Now().UnixMilli()
	existing = append(existing, store.ColumnMapping{
		CollectionID: colID,
		OrdinalNo:    maxOrdinal + 1,
		SourceColumn: srcName,
		TargetColumn: targetName,
		SourceType:   srcType,
		TargetType:   srcType,
		Nullable:     true,
		Comment:      strings.TrimSpace(req.Comment),
		SourceActive: true,
		UpdatedAt:    now,
	})
	if err := s.store.ReplaceColumnMappings(r.Context(), colID, existing); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	saved, err := s.store.ListColumnMappings(r.Context(), colID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"mappings": saved})
}

// --- Partition Bindings ---
func (s *Server) handleListPartitionBindings(w http.ResponseWriter, r *http.Request) {
	colID := r.PathValue("id")
	if _, err := s.store.GetCollection(r.Context(), colID); errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "collection not found")
		return
	} else if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	items, err := s.store.ListPartitionBindings(r.Context(), colID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"bindings": items})
}

func (s *Server) handleSavePartitionBindings(w http.ResponseWriter, r *http.Request) {
	colID := r.PathValue("id")
	col, err := s.store.GetCollection(r.Context(), colID)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "collection not found")
		return
	} else if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if !s.requireSourceOperate(w, r, col.SourceID) {
		return
	}

	var req struct {
		Bindings []store.PartitionBinding `json:"bindings"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	now := time.Now().UnixMilli()
	seen := make(map[string]bool, len(req.Bindings))
	cleaned := make([]store.PartitionBinding, 0, len(req.Bindings))

	for i, b := range req.Bindings {
		name := strings.TrimSpace(b.PartitionName)
		if name == "" {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("binding[%d]: partitionName is required", i))
			return
		}
		key := strings.ToLower(name)
		if seen[key] {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("duplicate partitionName %q", name))
			return
		}
		seen[key] = true

		vt := strings.ToUpper(strings.TrimSpace(b.ValueType))
		switch vt {
		case store.PartitionValueBizDate, store.PartitionValueNaturalDate,
			store.PartitionValueWorkDate, store.PartitionValueTradeDate, store.PartitionValueConstant:
		default:
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid valueType %q for partition %q", b.ValueType, name))
			return
		}
		if vt == store.PartitionValueConstant && strings.TrimSpace(b.ConstantValue) == "" {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("constantValue is required for CONSTANT partition %q", name))
			return
		}
		if b.PartitionType == "" {
			b.PartitionType = "string"
		}
		if vt != store.PartitionValueConstant && strings.TrimSpace(b.DateFormat) == "" {
			b.DateFormat = "yyyyMMdd"
		}
		b.CollectionID = colID
		b.PartitionName = name
		b.ValueType = vt
		if b.OrdinalNo <= 0 {
			b.OrdinalNo = i + 1
		}
		b.UpdatedAt = now
		cleaned = append(cleaned, b)
	}

	if err := s.store.ReplacePartitionBindings(r.Context(), colID, cleaned); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	saved, err := s.store.ListPartitionBindings(r.Context(), colID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"bindings": saved})
}

// --- Schema Refresh, Contract Check & Managed DDL Evolution ---

func (s *Server) refreshOneCollectionSchema(ctx context.Context, colID string) (*spi.TableMetadata, []store.ColumnMapping, []store.SchemaChange, error) {
	col, src, dst, err := s.loadCollectionEndpoints(ctx, colID)
	if err != nil {
		return nil, nil, nil, err
	}
	sourceMeta, err := s.describeTable(ctx, src, col.SourceSchema, col.SourceTable)
	if err != nil {
		s.recordStageFailure(ctx, col, store.FailureStageSourceSchema, fmt.Sprintf("describe source table: %v", err), err.Error())
		return nil, nil, nil, fmt.Errorf("describe source table: %w", err)
	}
	prevMappings, err := s.store.ListColumnMappings(ctx, col.ID)
	if err != nil {
		return nil, nil, nil, err
	}
	now := time.Now().UnixMilli()
	targetDialect := ResolveTargetDialect(dst)
	updatedMappings, changes := DiffSourceSchemaWithDict(col, prevMappings, sourceMeta, targetDialect, s.getHiveTypeMapping(ctx), now)

	if err := s.store.ReplaceColumnMappings(ctx, col.ID, updatedMappings); err != nil {
		return nil, nil, nil, err
	}
	if len(changes) > 0 {
		if err := s.store.InsertSchemaChanges(ctx, changes); err != nil {
			return nil, nil, nil, err
		}
	}
	_ = s.store.ClearCollectionWaitSchema(ctx, col.ID, now)
	return sourceMeta, updatedMappings, changes, nil
}

func (s *Server) handleRefreshCollectionSchema(w http.ResponseWriter, r *http.Request) {
	col, _, _, err := s.loadCollectionEndpoints(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "collection not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if !s.requireSourceOperate(w, r, col.SourceID) {
		return
	}

	sourceMeta, updatedMappings, changes, err := s.refreshOneCollectionSchema(r.Context(), col.ID)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"collectionId": col.ID,
		"sourceTable":  sourceMeta,
		"mappings":     updatedMappings,
		"changes":      changes,
	})
}

func (s *Server) handleBatchRefreshSchema(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Mode          string   `json:"mode"` // need | all
		CollectionIDs []string `json:"collectionIds"`
	}
	if r.Body != nil && r.ContentLength > 0 {
		if err := decodeJSON(r, &req); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	mode := strings.ToLower(strings.TrimSpace(req.Mode))
	if mode == "" {
		mode = "need"
	}
	if mode != "need" && mode != "all" {
		writeError(w, http.StatusBadRequest, "mode must be 'need' or 'all'")
		return
	}

	ids := dedupeIDs(req.CollectionIDs)
	var targets []*store.Collection
	var skipped int
	type refreshItemResult struct {
		CollectionID string `json:"collectionId"`
		Name         string `json:"name,omitempty"`
		Status       string `json:"status"` // refreshed | changed | skipped | failed
		Changes      int    `json:"changes,omitempty"`
		Error        string `json:"error,omitempty"`
	}
	items := []refreshItemResult{}

	if len(ids) > 0 {
		cols, missing, ok := s.loadAndAuthorizeCollections(w, r, ids)
		if !ok {
			return
		}
		skipped += len(missing)
		for _, id := range missing {
			items = append(items, refreshItemResult{CollectionID: id, Status: "skipped", Error: "collection not found"})
		}
		targets = cols
	} else {
		if !s.requireAdmin(w, r) {
			return
		}
		filter := store.CollectionFilter{Scope: store.ScopeActive}
		if mode == "need" {
			filter.Status = store.CollectionStatusWaitSchema
		}
		list, err := s.store.ListCollections(r.Context(), filter)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		targets = make([]*store.Collection, len(list))
		for i := range list {
			targets[i] = &list[i]
		}
	}

	var refreshed, changed, failed int
	for _, col := range targets {
		if col.RetiredAt > 0 {
			skipped++
			items = append(items, refreshItemResult{CollectionID: col.ID, Name: col.Name, Status: "skipped", Error: "collection is retired"})
			continue
		}
		_, _, changes, err := s.refreshOneCollectionSchema(r.Context(), col.ID)
		if err != nil {
			failed++
			items = append(items, refreshItemResult{CollectionID: col.ID, Name: col.Name, Status: "failed", Error: err.Error()})
			continue
		}
		refreshed++
		st := "refreshed"
		if len(changes) > 0 {
			changed++
			st = "changed"
		}
		items = append(items, refreshItemResult{CollectionID: col.ID, Name: col.Name, Status: st, Changes: len(changes)})
	}
	s.recordAudit(r, "collection.batch_schema_refresh", "collection", "", "", store.AuditOutcomeSuccess, map[string]any{
		"mode": mode, "total": len(targets), "refreshed": refreshed, "changed": changed, "failed": failed, "skipped": skipped,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"mode":      mode,
		"total":     len(targets),
		"refreshed": refreshed,
		"changed":   changed,
		"failed":    failed,
		"skipped":   skipped,
		"items":     items,
	})
}

func (s *Server) handleCheckTargetContract(w http.ResponseWriter, r *http.Request) {
	col, _, dst, err := s.loadCollectionEndpoints(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "collection not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if dst == nil {
		writeError(w, http.StatusBadRequest, "collection has no target datasource configured")
		return
	}

	mappings, err := s.store.ListColumnMappings(r.Context(), col.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	partitions, err := s.store.ListPartitionBindings(r.Context(), col.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	targetMeta, _ := s.describeTable(r.Context(), dst, col.TargetSchema, col.TargetTable)
	targetDialect := ResolveTargetDialect(dst)
	report := ValidateTargetContract(col, mappings, partitions, targetMeta, targetDialect, dst.TargetFamily)

	if report.Fingerprint != "" {
		_ = s.store.UpdateCollectionSchemaFingerprint(r.Context(), col.ID, report.Fingerprint, report.CheckedAt)
	}
	writeJSON(w, http.StatusOK, report)
}

func (s *Server) handlePreviewSchemaPlan(w http.ResponseWriter, r *http.Request) {
	col, src, dst, err := s.loadCollectionEndpoints(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "collection not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	mappings, err := s.store.ListColumnMappings(r.Context(), col.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	partitions, err := s.store.ListPartitionBindings(r.Context(), col.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	targetDialect := ResolveTargetDialect(dst)
	var sourceMeta *spi.TableMetadata
	if len(mappings) == 0 {
		sourceMeta, err = s.describeTable(r.Context(), src, col.SourceSchema, col.SourceTable)
		if err != nil {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("describe source table: %v", err))
			return
		}
		mappings, _ = DiffSourceSchemaWithDict(col, nil, sourceMeta, targetDialect, s.getHiveTypeMapping(r.Context()), time.Now().UnixMilli())
	}

	var targetMeta *spi.TableMetadata
	targetFamily := ""
	var dstConfig json.RawMessage
	if dst != nil {
		targetFamily = dst.TargetFamily
		dstConfig = dst.Config
		targetMeta, _ = s.describeTable(r.Context(), dst, col.TargetSchema, col.TargetTable)
	}

	contract := ValidateTargetContract(col, mappings, partitions, targetMeta, targetDialect, targetFamily)
	ddlPlan := BuildEvolutionDDL(col, mappings, partitions, targetMeta, targetDialect, targetFamily, dstConfig)

	writeJSON(w, http.StatusOK, map[string]any{
		"collectionId": col.ID,
		"schemaMode":   col.SchemaMode,
		"sourceTable":  sourceMeta,
		"mappings":     mappings,
		"partitions":   partitions,
		"contract":     contract,
		"ddlPlan":      ddlPlan,
	})
}

func (s *Server) handleApplySchemaPlan(w http.ResponseWriter, r *http.Request) {
	col, src, dst, err := s.loadCollectionEndpoints(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "collection not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if !s.requireSourceOperate(w, r, col.SourceID) {
		return
	}
	if strings.EqualFold(col.SchemaMode, store.SchemaModeExternal) {
		writeError(w, http.StatusConflict, "external-managed collections never execute DDL")
		return
	}
	if dst == nil {
		writeError(w, http.StatusBadRequest, "collection has no target datasource configured")
		return
	}

	mappings, err := s.store.ListColumnMappings(r.Context(), col.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	targetDialect := ResolveTargetDialect(dst)
	if len(mappings) == 0 {
		sourceMeta, err := s.describeTable(r.Context(), src, col.SourceSchema, col.SourceTable)
		if err != nil {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("describe source table: %v", err))
			return
		}
		mappings, _ = DiffSourceSchemaWithDict(col, nil, sourceMeta, targetDialect, s.getHiveTypeMapping(r.Context()), time.Now().UnixMilli())
		if err := s.store.ReplaceColumnMappings(r.Context(), col.ID, mappings); err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
	}

	partitions, err := s.store.ListPartitionBindings(r.Context(), col.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	targetMeta, _ := s.describeTable(r.Context(), dst, col.TargetSchema, col.TargetTable)
	ddlPlan := BuildEvolutionDDL(col, mappings, partitions, targetMeta, targetDialect, dst.TargetFamily, dst.Config)

	if len(ddlPlan.Statements) > 0 {
		if err := s.executeManagedDDL(r.Context(), dst, col.ID, ddlPlan.Statements); err != nil {
			detail := fmt.Sprintf("error: %v\nsql:\n%s", err, strings.Join(ddlPlan.Statements, ";\n"))
			s.recordStageFailure(r.Context(), col, store.FailureStageTargetSchema, fmt.Sprintf("execute ddl: %v", err), detail)
			writeError(w, http.StatusBadRequest, fmt.Sprintf("execute ddl: %v", err))
			return
		}
	}

	// Re-validate contract after applying DDL and persist updated fingerprint.
	afterMeta, _ := s.describeTable(r.Context(), dst, col.TargetSchema, col.TargetTable)
	contract := ValidateTargetContract(col, mappings, partitions, afterMeta, targetDialect, dst.TargetFamily)
	if contract.Fingerprint != "" {
		_ = s.store.UpdateCollectionSchemaFingerprint(r.Context(), col.ID, contract.Fingerprint, contract.CheckedAt)
	}
	if contract.Status == "ERROR" {
		var lines []string
		for _, f := range contract.Findings {
			if f.Severity == "ERROR" {
				lines = append(lines, fmt.Sprintf("[%s] %s", f.Code, f.Message))
			}
		}
		if len(lines) > 0 {
			s.recordStageFailure(r.Context(), col, store.FailureStageTargetSchema, lines[0], strings.Join(lines, "\n"))
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"collectionId": col.ID,
		"ddlPlan":      ddlPlan,
		"contract":     contract,
	})
}

func (s *Server) handleListSchemaChanges(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	paged, page, pageSize, err := s.parsePageParams(r, "schema-changes.list", defaultListPageSize, maxListPageSize)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if !paged {
		limit, _ := strconv.Atoi(q.Get("limit"))
		items, err := s.store.ListSchemaChanges(r.Context(), q.Get("collectionId"), q.Get("changeType"), limit)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"changes": items})
		return
	}
	items, total, err := s.store.ListSchemaChangesPage(r.Context(), q.Get("collectionId"), q.Get("changeType"), page, pageSize)
	if err != nil {
		s.logf("ERROR: schema-changes.list paged failed (page=%d pageSize=%d): %v", page, pageSize, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"changes":    items,
		"page":       page,
		"pageSize":   pageSize,
		"total":      total,
		"totalPages": calcTotalPages(total, pageSize),
	})
}

// --- Helpers ---

func (s *Server) recordStageFailure(ctx context.Context, col *store.Collection, stage, errMsg, detail string) {
	if col == nil {
		return
	}
	cf := ClassifyFailure(stage, errMsg, detail)
	fact := &store.FailureFact{
		ID:             "ff-" + randomHex(6),
		CollectionID:   col.ID,
		SourceID:       col.SourceID,
		SourceName:     col.SourceName,
		CollectionName: col.Name,
		Stage:          cf.Stage,
		Category:       cf.Category,
		Fingerprint:    cf.Fingerprint,
		Summary:        cf.Summary,
		Detail:         cf.Detail,
		CreatedAt:      time.Now().UnixMilli(),
	}
	if err := s.store.CreateFailureFact(ctx, fact); err != nil {
		s.logf("WARN: record failure_fact failed: collection=%s stage=%s err=%v", col.ID, stage, err)
		return
	}
	s.logf("WARN: failure_fact recorded: collection=%s stage=%s category=%s summary=%q", col.ID, fact.Stage, fact.Category, fact.Summary)
}

func (s *Server) loadCollectionEndpoints(ctx context.Context, colID string) (*store.Collection, *store.DataSource, *store.DataSource, error) {
	col, err := s.store.GetCollection(ctx, colID)
	if err != nil {
		return nil, nil, nil, err
	}
	src, err := s.store.GetDataSource(ctx, col.SourceID)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("source datasource %s: %w", col.SourceID, err)
	}
	var dst *store.DataSource
	if strings.TrimSpace(col.TargetID) != "" {
		dst, err = s.store.GetDataSource(ctx, col.TargetID)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("target datasource %s: %w", col.TargetID, err)
		}
	}
	return col, src, dst, nil
}

func (s *Server) resolveTargetInspect(ds *store.DataSource, action string) (string, json.RawMessage, error) {
	if ds == nil {
		return "", nil, errors.New("datasource is nil")
	}
	plugin, param, viaHive := scheduler.ResolveHiveInspectTarget(ds)
	if viaHive {
		return plugin, param, nil
	}
	if action == "exec-ddl" && scheduler.IsHDFSWriterTarget(ds.Plugin, ds.TargetFamily) {
		name := strings.TrimSpace(ds.Name)
		if name == "" {
			name = ds.Plugin
		}
		return "", nil, fmt.Errorf("HDFS/Hive target %q has no HiveServer2 JDBC URL configured (set 'url' or 'jdbcUrl' on the target datasource to execute Hive DDL via hive-go)", name)
	}
	return ds.Plugin, ds.Config, nil
}

func (s *Server) executeManagedDDL(ctx context.Context, dst *store.DataSource, collectionID string, statements []string) error {
	if len(statements) == 0 {
		return nil
	}
	plugin, param, err := s.resolveTargetInspect(dst, "exec-ddl")
	if err != nil {
		s.logf("ERROR: exec-ddl aborted: collection=%s target=%s(%s) err=%v", collectionID, dst.Name, dst.Plugin, err)
		return err
	}
	s.logf("INFO: exec-ddl start: collection=%s target=%s(%s->%s) statements=%d", collectionID, dst.Name, dst.Plugin, plugin, len(statements))
	res := s.scheduler.Inspect(ctx, workerproto.InspectRequestPayload{
		Action:     "exec-ddl",
		Plugin:     plugin,
		Param:      param,
		Statements: statements,
	}, dst.WorkerLabels)
	if !res.OK {
		s.logf("ERROR: exec-ddl failed: collection=%s target=%s(%s->%s) err=%s sql=%q", collectionID, dst.Name, dst.Plugin, plugin, res.Error, strings.Join(statements, "; "))
		return errors.New(res.Error)
	}
	s.logf("INFO: exec-ddl succeeded: collection=%s target=%s(%s->%s) statements=%d", collectionID, dst.Name, dst.Plugin, plugin, len(statements))
	return nil
}

func (s *Server) describeTable(ctx context.Context, ds *store.DataSource, schema, table string) (*spi.TableMetadata, error) {
	if ds == nil {
		return nil, errors.New("datasource is nil")
	}
	plugin, param, err := s.resolveTargetInspect(ds, "describe")
	if err != nil {
		s.logf("WARN: describeTable resolve failed: ds=%s(%s) schema=%s table=%s err=%v", ds.Name, ds.Plugin, schema, table, err)
		return nil, err
	}
	start := time.Now()
	res := s.scheduler.Inspect(ctx, workerproto.InspectRequestPayload{
		Action: "describe",
		Plugin: plugin,
		Param:  param,
		Schema: strings.TrimSpace(schema),
		Table:  strings.TrimSpace(table),
	}, ds.WorkerLabels)
	if !res.OK {
		lower := strings.ToLower(res.Error)
		if strings.Contains(lower, "not found") || strings.Contains(lower, "doesn't exist") || strings.Contains(lower, "does not exist") {
			s.logf("INFO: describeTable missing: ds=%s(%s->%s) schema=%s table=%s dur=%s err=%s",
				ds.Name, ds.Plugin, plugin, schema, table, time.Since(start).Round(time.Millisecond), res.Error)
		} else {
			s.logf("WARN: describeTable failed: ds=%s(%s->%s) schema=%s table=%s dur=%s err=%s",
				ds.Name, ds.Plugin, plugin, schema, table, time.Since(start).Round(time.Millisecond), res.Error)
		}
		return nil, errors.New(res.Error)
	}
	var meta spi.TableMetadata
	if err := json.Unmarshal(res.Data, &meta); err != nil {
		s.logf("WARN: describeTable decode failed: ds=%s(%s->%s) schema=%s table=%s err=%v",
			ds.Name, ds.Plugin, plugin, schema, table, err)
		return nil, fmt.Errorf("decode table metadata: %w", err)
	}
	return &meta, nil
}
