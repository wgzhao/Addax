package api

import (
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

// --- DataSource enable/disable & collectable-tables ---

func (s *Server) handleSetDataSourceEnabled(enabled bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.requireAdmin(w, r) {
			return
		}
		id := r.PathValue("id")
		ds, err := s.store.GetDataSource(r.Context(), id)
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "datasource not found")
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		ds.Enabled = enabled
		ds.UpdatedAt = time.Now().UnixMilli()
		if err := s.store.UpdateDataSource(r.Context(), ds); err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		action := "datasource.disable"
		if enabled {
			action = "datasource.enable"
		}
		s.recordAudit(r, action, "datasource", ds.ID, ds.ID, store.AuditOutcomeSuccess, map[string]any{"name": ds.Name})
		writeJSON(w, http.StatusOK, maskDataSource(*ds))
	}
}

func isCaseInsensitiveTarget(dst *store.DataSource) bool {
	if dst == nil {
		return false
	}
	if strings.EqualFold(dst.TargetFamily, store.TargetFamilyHDFS) {
		return true
	}
	return ResolveTargetDialect(dst) == "hive"
}

type collectableTableView struct {
	Name           string `json:"name"`
	Type           string `json:"type,omitempty"`
	Comment        string `json:"comment,omitempty"`
	ApproxRowCount *int64 `json:"approxRowCount,omitempty"`
	State          string `json:"state"` // AVAILABLE | RETIRED | COLLECTED
	CollectionID   string `json:"collectionId,omitempty"`
	Paused         bool   `json:"paused,omitempty"`
	RetiredAt      int64  `json:"retiredAt,omitempty"`
	RetiredBy      string `json:"retiredBy,omitempty"`
}

func (s *Server) handleCollectableTables(w http.ResponseWriter, r *http.Request) {
	sourceID := r.PathValue("id")
	src, err := s.store.GetDataSource(r.Context(), sourceID)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "datasource not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	var req struct {
		Schema       string `json:"schema"`
		TargetID     string `json:"targetId"`
		TargetSchema string `json:"targetSchema"`
		TimeoutSec   int    `json:"timeoutSec"`
	}
	if r.Body != nil && r.ContentLength > 0 {
		if err := decodeJSON(r, &req); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
	}

	reqSchema := strings.TrimSpace(req.Schema)
	reqTargetID := strings.TrimSpace(req.TargetID)
	reqTargetSchema := strings.TrimSpace(req.TargetSchema)

	start := time.Now()
	res := s.scheduler.Inspect(r.Context(), workerproto.InspectRequestPayload{
		Action:     "tables",
		Plugin:     src.Plugin,
		Param:      src.Config,
		Schema:     reqSchema,
		TimeoutSec: req.TimeoutSec,
	}, src.WorkerLabels)
	if !res.OK {
		s.logf("WARN: collectable-tables inspect failed: source=%s(%s) schema=%s dur=%s err=%s",
			src.Name, src.Plugin, reqSchema, time.Since(start).Round(time.Millisecond), res.Error)
		writeError(w, http.StatusBadRequest, res.Error)
		return
	}

	var inspectOut struct {
		Tables []spi.TableBrief `json:"tables"`
	}
	if err := json.Unmarshal(res.Data, &inspectOut); err != nil {
		s.logf("ERROR: collectable-tables decode failed: source=%s(%s) schema=%s err=%v", src.Name, src.Plugin, reqSchema, err)
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("decode inspect tables: %v", err))
		return
	}

	var dst *store.DataSource
	if reqTargetID != "" {
		var dstErr error
		dst, dstErr = s.store.GetDataSource(r.Context(), reqTargetID)
		if dstErr != nil && !errors.Is(dstErr, store.ErrNotFound) {
			s.logf("WARN: collectable-tables target lookup failed: targetId=%s err=%v", reqTargetID, dstErr)
		}
	}

	var existing []store.Collection
	if isCaseInsensitiveTarget(dst) {
		allCols, err := s.store.ListCollections(r.Context(), store.CollectionFilter{
			Scope:    store.ScopeAll,
			SourceID: sourceID,
			TargetID: reqTargetID,
		})
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		for _, c := range allCols {
			if c.SourceSchema == reqSchema && strings.EqualFold(c.TargetSchema, reqTargetSchema) {
				existing = append(existing, c)
			}
		}
	} else {
		existing, err = s.store.ListCollectionsByRoutePrefix(
			r.Context(),
			sourceID,
			reqSchema,
			reqTargetID,
			reqTargetSchema,
		)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
	}

	byTable := make(map[string]store.Collection, len(existing))
	for _, c := range existing {
		byTable[c.SourceTable] = c
	}

	out := make([]collectableTableView, 0, len(inspectOut.Tables))
	var approxRowsCount, collectedCount, retiredCount int
	for _, tbl := range inspectOut.Tables {
		item := collectableTableView{
			Name:           tbl.Name,
			Type:           tbl.Type,
			Comment:        tbl.Comment,
			ApproxRowCount: tbl.ApproxRowCount,
			State:          "AVAILABLE",
		}
		if tbl.ApproxRowCount != nil {
			approxRowsCount++
		}
		if col, ok := byTable[tbl.Name]; ok {
			item.CollectionID = col.ID
			item.Paused = col.Paused
			item.RetiredAt = col.RetiredAt
			item.RetiredBy = col.RetiredBy
			if col.RetiredAt > 0 {
				item.State = "RETIRED"
				retiredCount++
			} else {
				item.State = "COLLECTED"
				collectedCount++
			}
		}
		out = append(out, item)
	}

	s.logf("INFO: collectable-tables: source=%s(%s) schema=%s targetId=%s targetSchema=%s total=%d approxRows=%d collected=%d retired=%d dur=%s",
		src.Name, src.Plugin, reqSchema, reqTargetID, reqTargetSchema,
		len(out), approxRowsCount, collectedCount, retiredCount, time.Since(start).Round(time.Millisecond))

	writeJSON(w, http.StatusOK, map[string]any{"tables": out})
}

// --- Collections CRUD & Route Lifecycle ---

func (s *Server) handleListCollections(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	items, err := s.store.ListCollections(r.Context(), store.CollectionFilter{
		Scope:    q.Get("scope"),
		SourceID: q.Get("sourceId"),
		TargetID: q.Get("targetId"),
		Status:   q.Get("status"),
		Query:    q.Get("q"),
	})
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"collections": items})
}

func (s *Server) handleGetCollection(w http.ResponseWriter, r *http.Request) {
	col, err := s.store.GetCollection(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "collection not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, col)
}

func (s *Server) handleCreateCollection(w http.ResponseWriter, r *http.Request) {
	var req store.Collection
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	req.SourceID = strings.TrimSpace(req.SourceID)
	req.SourceSchema = strings.TrimSpace(req.SourceSchema)
	req.SourceTable = strings.TrimSpace(req.SourceTable)
	req.TargetID = strings.TrimSpace(req.TargetID)
	req.TargetSchema = strings.TrimSpace(req.TargetSchema)
	req.TargetTable = strings.TrimSpace(req.TargetTable)
	req.Name = strings.TrimSpace(req.Name)
	req.ScheduleCron = strings.TrimSpace(req.ScheduleCron)
	req.Calendar = strings.TrimSpace(req.Calendar)

	if req.SourceID == "" || req.SourceTable == "" {
		writeError(w, http.StatusBadRequest, "sourceId and sourceTable are required")
		return
	}
	if !s.requireSourceOperate(w, r, req.SourceID) {
		return
	}
	if _, err := s.store.GetDataSource(r.Context(), req.SourceID); errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusBadRequest, "source datasource not found")
		return
	} else if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	var (
		dst *store.DataSource
		err error
	)
	if req.TargetID != "" {
		dst, err = s.store.GetDataSource(r.Context(), req.TargetID)
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusBadRequest, "target datasource not found")
			return
		} else if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
	}
	if req.ScheduleCron != "" {
		if _, err := scheduler.ParseSchedule(req.ScheduleCron); err != nil {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid scheduleCron: %v", err))
			return
		}
	}

	if req.TargetTable == "" {
		req.TargetTable = req.SourceTable
	}
	if req.TargetID != "" {
		if conflict, err := s.store.FindActiveCollectionByTargetSlot(r.Context(), req.TargetID, req.TargetSchema, req.TargetTable, isCaseInsensitiveTarget(dst)); err == nil && conflict != nil {
			writeError(w, http.StatusConflict, fmt.Sprintf("target table %s.%s is already occupied by active collection %s (%s)", req.TargetSchema, req.TargetTable, conflict.ID, conflict.Name))
			return
		} else if err != nil && !errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
	}
	if req.Name == "" {
		if req.SourceSchema != "" {
			req.Name = req.SourceSchema + "." + req.SourceTable
		} else {
			req.Name = req.SourceTable
		}
	}
	if req.WriteMode == "" {
		req.WriteMode = "overwrite"
	}
	if req.SchemaMode == "" {
		req.SchemaMode = store.SchemaModeManaged
	} else {
		req.SchemaMode = strings.ToUpper(strings.TrimSpace(req.SchemaMode))
		if req.SchemaMode != store.SchemaModeManaged && req.SchemaMode != store.SchemaModeExternal {
			writeError(w, http.StatusBadRequest, "schemaMode must be MANAGED or EXTERNAL")
			return
		}
	}
	if req.Parallelism <= 0 {
		req.Parallelism = 1
	}

	for name, raw := range map[string]json.RawMessage{
		"targetOptions":   req.TargetOptions,
		"readerOverrides": req.ReaderOverrides,
		"writerOverrides": req.WriterOverrides,
	} {
		if len(raw) > 0 && !json.Valid(raw) {
			writeError(w, http.StatusBadRequest, name+" must be valid JSON")
			return
		}
	}

	now := time.Now().UnixMilli()
	req.ID = "col-" + randomHex(6)
	req.RetiredAt = 0
	req.RetiredBy = ""
	req.CreatedAt = now
	req.UpdatedAt = now

	if err := s.store.CreateCollection(r.Context(), &req); errors.Is(err, store.ErrRouteExists) {
		writeError(w, http.StatusConflict, err.Error())
		return
	} else if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	s.recordAudit(r, "collection.create", "collection", req.ID, req.SourceID, store.AuditOutcomeSuccess, map[string]any{"name": req.Name})
	created, err := s.store.GetCollection(r.Context(), req.ID)
	if err != nil {
		writeJSON(w, http.StatusCreated, req)
		return
	}
	writeJSON(w, http.StatusCreated, created)
}

func (s *Server) handleUpdateCollection(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	existing, err := s.store.GetCollection(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "collection not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if !s.requireSourceOperate(w, r, existing.SourceID) {
		return
	}

	var req store.Collection
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	// Route identity is immutable; preserve existing values.
	req.ID = id
	req.SourceID = existing.SourceID
	req.SourceSchema = existing.SourceSchema
	req.SourceTable = existing.SourceTable
	req.TargetID = existing.TargetID
	req.TargetSchema = existing.TargetSchema
	req.Paused = existing.Paused
	req.RetiredAt = existing.RetiredAt
	req.RetiredBy = existing.RetiredBy
	req.CreatedAt = existing.CreatedAt
	req.UpdatedAt = time.Now().UnixMilli()

	if strings.TrimSpace(req.Name) == "" {
		req.Name = existing.Name
	}
	if strings.TrimSpace(req.TargetTable) == "" {
		req.TargetTable = existing.TargetTable
	}
	if strings.TrimSpace(req.WriteMode) == "" {
		req.WriteMode = existing.WriteMode
	}
	if strings.TrimSpace(req.SchemaMode) == "" {
		req.SchemaMode = existing.SchemaMode
	} else {
		req.SchemaMode = strings.ToUpper(strings.TrimSpace(req.SchemaMode))
		if req.SchemaMode != store.SchemaModeManaged && req.SchemaMode != store.SchemaModeExternal {
			writeError(w, http.StatusBadRequest, "schemaMode must be MANAGED or EXTERNAL")
			return
		}
	}
	if req.Parallelism <= 0 {
		req.Parallelism = existing.Parallelism
		if req.Parallelism <= 0 {
			req.Parallelism = 1
		}
	}
	req.ScheduleCron = strings.TrimSpace(req.ScheduleCron)
	if req.ScheduleCron != "" {
		if _, err := scheduler.ParseSchedule(req.ScheduleCron); err != nil {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid scheduleCron: %v", err))
			return
		}
	}
	if len(req.TargetOptions) == 0 {
		req.TargetOptions = existing.TargetOptions
	}
	if len(req.ReaderOverrides) == 0 {
		req.ReaderOverrides = existing.ReaderOverrides
	}
	if len(req.WriterOverrides) == 0 {
		req.WriterOverrides = existing.WriterOverrides
	}
	if req.WorkerLabels == nil {
		req.WorkerLabels = existing.WorkerLabels
	}

	for name, raw := range map[string]json.RawMessage{
		"targetOptions":   req.TargetOptions,
		"readerOverrides": req.ReaderOverrides,
		"writerOverrides": req.WriterOverrides,
	} {
		if len(raw) > 0 && !json.Valid(raw) {
			writeError(w, http.StatusBadRequest, name+" must be valid JSON")
			return
		}
	}

	if existing.RetiredAt == 0 && req.TargetID != "" {
		dst, _ := s.store.GetDataSource(r.Context(), req.TargetID)
		if conflict, err := s.store.FindActiveCollectionByTargetSlot(r.Context(), req.TargetID, req.TargetSchema, req.TargetTable, isCaseInsensitiveTarget(dst)); err == nil && conflict != nil && conflict.ID != id {
			writeError(w, http.StatusConflict, fmt.Sprintf("target table %s.%s is already occupied by active collection %s (%s)", req.TargetSchema, req.TargetTable, conflict.ID, conflict.Name))
			return
		} else if err != nil && !errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
	}

	if err := s.store.UpdateCollection(r.Context(), &req); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	updated, err := s.store.GetCollection(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusOK, req)
		return
	}
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleRetireCollection(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	existing, err := s.store.GetCollection(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "collection not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if !s.requireSourceOperate(w, r, existing.SourceID) {
		return
	}
	var body struct {
		RetiredBy string `json:"retiredBy"`
	}
	if r.Body != nil && r.ContentLength > 0 {
		_ = decodeJSON(r, &body)
	}
	retiredBy := strings.TrimSpace(body.RetiredBy)
	if retiredBy == "" {
		if p := principalFromContext(r.Context()); p != nil {
			retiredBy = p.Username
		}
	}
	now := time.Now().UnixMilli()
	if err := s.store.SetCollectionRetired(r.Context(), id, now, retiredBy, now); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.recordAudit(r, "collection.retire", "collection", id, existing.SourceID, store.AuditOutcomeSuccess, nil)
	col, err := s.store.GetCollection(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, col)
}

func (s *Server) handleRestoreCollection(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	existing, err := s.store.GetCollection(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "collection not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if !s.requireSourceOperate(w, r, existing.SourceID) {
		return
	}
	if existing.TargetID != "" {
		dst, _ := s.store.GetDataSource(r.Context(), existing.TargetID)
		if conflict, err := s.store.FindActiveCollectionByTargetSlot(r.Context(), existing.TargetID, existing.TargetSchema, existing.TargetTable, isCaseInsensitiveTarget(dst)); err == nil && conflict != nil && conflict.ID != id {
			writeError(w, http.StatusConflict, fmt.Sprintf("cannot restore: target table %s.%s is already occupied by active collection %s (%s)", existing.TargetSchema, existing.TargetTable, conflict.ID, conflict.Name))
			return
		} else if err != nil && !errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
	}
	// Restore clears only the retired flag; table-level pause and source-level
	// disabled states remain untouched per domain invariants.
	now := time.Now().UnixMilli()
	if err := s.store.SetCollectionRetired(r.Context(), id, 0, "", now); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.recordAudit(r, "collection.restore", "collection", id, existing.SourceID, store.AuditOutcomeSuccess, nil)
	col, err := s.store.GetCollection(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, col)
}

func (s *Server) handleSetCollectionPaused(paused bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		col, err := s.store.GetCollection(r.Context(), id)
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "collection not found")
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		if !s.requireSourceOperate(w, r, col.SourceID) {
			return
		}
		if col.RetiredAt > 0 {
			writeError(w, http.StatusConflict, "retired collection must be restored before changing pause state")
			return
		}
		now := time.Now().UnixMilli()
		if err := s.store.SetCollectionPaused(r.Context(), id, paused, now); err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		updated, err := s.store.GetCollection(r.Context(), id)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, updated)
	}
}

func (s *Server) handlePreviewCollectionJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	col, err := s.store.GetCollection(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "collection not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	src, err := s.store.GetDataSource(r.Context(), col.SourceID)
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("source datasource not found: %v", err))
		return
	}
	var dst *store.DataSource
	if col.TargetID != "" {
		dst, err = s.store.GetDataSource(r.Context(), col.TargetID)
		if err != nil {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("target datasource not found: %v", err))
			return
		}
	}

	mappings, _ := s.store.ListColumnMappings(r.Context(), col.ID)
	partitions, _ := s.store.ListPartitionBindings(r.Context(), col.ID)

	cal := strings.TrimSpace(col.Calendar)
	if cal == "" {
		cal = src.Calendar
	}
	normCal := scheduler.NormalizeCalendar(cal)
	now := time.Now()
	bizDate := strings.TrimSpace(r.URL.Query().Get("bizDate"))
	var rdc scheduler.RunDateContext
	if bizDate == "" {
		rdc = s.scheduler.Calendar().ContextForTable(r.Context(), normCal, now)
		bizDate = rdc.Effective
	} else {
		rdc = s.scheduler.Calendar().ContextForRunWithCtx(r.Context(), bizDate)
	}
	var previewVars map[string]string
	if rm := strings.TrimSpace(r.URL.Query().Get("refreshMax")); strings.EqualFold(rm, "true") || rm == "1" {
		previewVars = map[string]string{"__refresh_max__": "true"}
	}
	renderOpts := s.scheduler.LookupIncrementalRenderOptions(r.Context(), col, dst, mappings, partitions, store.TriggerManual, bizDate, previewVars)
	jobCfg, defSnap, err := scheduler.RenderCollectionJobWithOptions(col, src, dst, mappings, partitions, store.TriggerManual, rdc, s.scheduler.Calendar().NowInLocation(r.Context(), now), nil, renderOpts)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	resp := map[string]any{
		"collectionId":       col.ID,
		"bizDate":            bizDate,
		"dateContext":        rdc,
		"jobConfig":          jobCfg,
		"definitionSnapshot": defSnap,
	}
	if renderOpts.IncrementalWarning != "" {
		resp["incrementalWarning"] = renderOpts.IncrementalWarning
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleRunCollection(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	col, err := s.store.GetCollection(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "collection not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if !s.requireSourceOperate(w, r, col.SourceID) {
		return
	}
	var body struct {
		BizDate string            `json:"bizDate"`
		Vars    map[string]string `json:"vars"`
	}
	if r.Body != nil && r.ContentLength > 0 {
		if err := decodeJSON(r, &body); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	if d := strings.TrimSpace(body.BizDate); d != "" {
		if _, err := time.Parse("2006-01-02", d); err != nil {
			writeError(w, http.StatusBadRequest, "invalid bizDate (expected YYYY-MM-DD)")
			return
		}
	}

	ex, err := s.scheduler.TriggerCollection(r.Context(), id, store.TriggerManual, body.BizDate, "", body.Vars)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "collection not found")
		return
	}
	if err != nil {
		if strings.Contains(err.Error(), "retired") {
			writeError(w, http.StatusConflict, err.Error())
			return
		}
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, ex)
}

func (s *Server) handleListCollectionExecutions(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	items, err := s.store.ListExecutionsByCollection(r.Context(), id, limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"executions": items})
}

func (s *Server) handleListCollectedDates(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	rawDates := strings.TrimSpace(r.URL.Query().Get("dates"))
	var dates []string
	if rawDates != "" {
		for _, part := range strings.Split(rawDates, ",") {
			if p := strings.TrimSpace(part); p != "" {
				dates = append(dates, p)
			}
		}
	}
	items, err := s.store.ListCollectedDates(r.Context(), id, dates)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"collectionId": id,
		"dates":        items,
	})
}
