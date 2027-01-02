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

func splitCSVParam(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if p := strings.TrimSpace(part); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func parseBoolPtrParam(raw string) (*bool, error) {
	v := strings.ToLower(strings.TrimSpace(raw))
	if v == "" || v == "any" {
		return nil, nil
	}
	switch v {
	case "true", "1":
		b := true
		return &b, nil
	case "false", "0":
		b := false
		return &b, nil
	default:
		return nil, fmt.Errorf("invalid boolean parameter %q", raw)
	}
}

func parseNonNegInt64PtrParam(name, raw string) (*int64, error) {
	v := strings.TrimSpace(raw)
	if v == "" {
		return nil, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid %s %q: must be an integer", name, raw)
	}
	if n < 0 {
		return nil, fmt.Errorf("invalid %s %q: must be non-negative", name, raw)
	}
	return &n, nil
}

func parseDateBoundMs(name, raw string, endOfDay bool) (*int64, error) {
	v := strings.TrimSpace(raw)
	if v == "" {
		return nil, nil
	}
	t, err := time.Parse("2006-01-02", v)
	if err != nil {
		return nil, fmt.Errorf("invalid %s %q (expected YYYY-MM-DD)", name, raw)
	}
	if endOfDay {
		t = t.Add(24*time.Hour - time.Millisecond)
	}
	ms := t.UTC().UnixMilli()
	return &ms, nil
}

const (
	defaultCollectionPageSize = 20
	maxCollectionPageSize     = 500
)

func (s *Server) handleListCollections(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	srcEnabled, err := parseBoolPtrParam(q.Get("sourceEnabled"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	dstEnabled, err := parseBoolPtrParam(q.Get("targetEnabled"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	durFrom, err := parseNonNegInt64PtrParam("durationFrom", q.Get("durationFrom"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	durTo, err := parseNonNegInt64PtrParam("durationTo", q.Get("durationTo"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if durFrom != nil && durTo != nil && *durFrom > *durTo {
		writeError(w, http.StatusBadRequest, "durationFrom cannot be greater than durationTo")
		return
	}
	endFrom, err := parseDateBoundMs("endFrom", q.Get("endFrom"), false)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	endTo, err := parseDateBoundMs("endTo", q.Get("endTo"), true)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	createdFrom, err := parseDateBoundMs("createdFrom", q.Get("createdFrom"), false)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	createdTo, err := parseDateBoundMs("createdTo", q.Get("createdTo"), true)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	updatedFrom, err := parseDateBoundMs("updatedFrom", q.Get("updatedFrom"), false)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	updatedTo, err := parseDateBoundMs("updatedTo", q.Get("updatedTo"), true)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	rawPage := strings.TrimSpace(q.Get("page"))
	rawPageSize := strings.TrimSpace(q.Get("pageSize"))
	paged := rawPage != "" || rawPageSize != ""
	page := 0
	pageSize := defaultCollectionPageSize
	if rawPage != "" {
		v, err := strconv.Atoi(rawPage)
		if err != nil || v < 0 {
			s.logf("WARN: collections.list invalid page=%q", rawPage)
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid page %q (expected non-negative integer)", rawPage))
			return
		}
		page = v
	}
	if rawPageSize != "" {
		v, err := strconv.Atoi(rawPageSize)
		if err != nil || v == 0 || v < -1 {
			s.logf("WARN: collections.list invalid pageSize=%q", rawPageSize)
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid pageSize %q (expected positive integer or -1)", rawPageSize))
			return
		}
		if v == -1 {
			// Match addax-admin semantics: pageSize=-1 returns all matching rows.
			paged = false
		} else if v > maxCollectionPageSize {
			s.logf("WARN: collections.list clamping pageSize=%d to max=%d", v, maxCollectionPageSize)
			pageSize = maxCollectionPageSize
		} else {
			pageSize = v
		}
	}

	filter := store.CollectionFilter{
		Scope:         q.Get("scope"),
		SourceID:      q.Get("sourceId"),
		SourceIDs:     splitCSVParam(q.Get("sourceIds")),
		TargetID:      q.Get("targetId"),
		TargetIDs:     splitCSVParam(q.Get("targetIds")),
		SourceEnabled: srcEnabled,
		TargetEnabled: dstEnabled,
		TargetDB:      q.Get("targetDb"),
		Status:        q.Get("status"),
		Statuses:      splitCSVParam(q.Get("statuses")),
		WriteModes:    splitCSVParam(q.Get("writeModes")),
		SchemaModes:   splitCSVParam(q.Get("schemaModes")),
		DurationFrom:  durFrom,
		DurationTo:    durTo,
		EndFromMs:     endFrom,
		EndToMs:       endTo,
		CreatedFromMs: createdFrom,
		CreatedToMs:   createdTo,
		UpdatedFromMs: updatedFrom,
		UpdatedToMs:   updatedTo,
		Query:         q.Get("q"),
		SortField:     q.Get("sortField"),
		SortOrder:     q.Get("sortOrder"),
	}

	if !paged {
		items, err := s.store.ListCollections(r.Context(), filter)
		if err != nil {
			s.logf("ERROR: collections.list failed (scope=%s): %v", filter.Scope, err)
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"collections": items,
			"total":       len(items),
		})
		return
	}

	items, total, err := s.store.ListCollectionsPage(r.Context(), filter, page, pageSize)
	if err != nil {
		s.logf("ERROR: collections.list paged failed (page=%d pageSize=%d scope=%s): %v", page, pageSize, filter.Scope, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	totalPages := int((total + int64(pageSize) - 1) / int64(pageSize))
	s.logf("INFO: collections.list: page=%d pageSize=%d returned=%d total=%d totalPages=%d scope=%s sort=%s",
		page, pageSize, len(items), total, totalPages, filter.Scope, filter.SortField)
	writeJSON(w, http.StatusOK, map[string]any{
		"collections": items,
		"page":        page,
		"pageSize":    pageSize,
		"total":       total,
		"totalPages":  totalPages,
	})
}

const (
	defaultCollectionOptionLimit = 200
	maxCollectionOptionLimit     = 1000
)

func (s *Server) handleListCollectionOptions(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit := defaultCollectionOptionLimit
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v <= 0 {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid limit %q (expected positive integer)", raw))
			return
		}
		if v > maxCollectionOptionLimit {
			v = maxCollectionOptionLimit
		}
		limit = v
	}

	filter := store.CollectionFilter{
		Scope:    strings.TrimSpace(q.Get("scope")),
		SourceID: strings.TrimSpace(q.Get("sourceId")),
		Query:    strings.TrimSpace(q.Get("q")),
	}
	options, hasMore, err := s.store.ListCollectionOptions(r.Context(), filter, limit)
	if err != nil {
		s.logf("ERROR: collections.options failed (scope=%s): %v", filter.Scope, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"options": options,
		"hasMore": hasMore,
	})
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
	if req.Parallelism < 0 {
		req.Parallelism = 0
	}
	if req.TimeoutSec < 0 {
		req.TimeoutSec = 0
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
	if req.Parallelism < 0 {
		req.Parallelism = 0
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
	if req.TimeoutSec < 0 {
		req.TimeoutSec = 0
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

// renderCollectionJobForPreview renders the job JSON a manual run would use for
// the given business date. Callers must redact the result before returning it:
// the rendered job embeds decrypted datasource credentials.
func (s *Server) renderCollectionJobForPreview(ctx context.Context, col *store.Collection, bizDate string, refreshMax bool) (jobCfg, defSnap json.RawMessage, rdc scheduler.RunDateContext, resolvedDate, warning string, err error) {
	src, err := s.store.GetDataSource(ctx, col.SourceID)
	if err != nil {
		return nil, nil, rdc, "", "", fmt.Errorf("source datasource not found: %w", err)
	}
	var dst *store.DataSource
	if col.TargetID != "" {
		dst, err = s.store.GetDataSource(ctx, col.TargetID)
		if err != nil {
			return nil, nil, rdc, "", "", fmt.Errorf("target datasource not found: %w", err)
		}
	}

	mappings, _ := s.store.ListColumnMappings(ctx, col.ID)
	partitions, _ := s.store.ListPartitionBindings(ctx, col.ID)

	cal := strings.TrimSpace(col.Calendar)
	if cal == "" {
		cal = src.Calendar
	}
	normCal := scheduler.NormalizeCalendar(cal)
	now := time.Now()
	resolvedDate = strings.TrimSpace(bizDate)
	if resolvedDate == "" {
		rdc = s.scheduler.Calendar().ContextForTable(ctx, normCal, now)
		resolvedDate = rdc.Effective
	} else {
		rdc = s.scheduler.Calendar().ContextForRunWithCtx(ctx, resolvedDate)
	}
	var previewVars map[string]string
	if refreshMax {
		previewVars = map[string]string{"__refresh_max__": "true"}
	}
	renderOpts := s.scheduler.LookupIncrementalRenderOptions(ctx, col, dst, mappings, partitions, store.TriggerManual, resolvedDate, previewVars)
	renderOpts.Templates = s.scheduler.LoadJobTemplates(ctx)
	jobCfg, defSnap, err = scheduler.RenderCollectionJobWithOptions(col, src, dst, mappings, partitions, store.TriggerManual, rdc, s.scheduler.Calendar().NowInLocation(ctx, now), nil, renderOpts)
	if err != nil {
		return nil, nil, rdc, resolvedDate, "", err
	}
	return jobCfg, defSnap, rdc, resolvedDate, renderOpts.IncrementalWarning, nil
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
	if !s.requireSourceOperate(w, r, col.SourceID) {
		return
	}

	rm := strings.TrimSpace(r.URL.Query().Get("refreshMax"))
	jobCfg, defSnap, rdc, bizDate, warning, err := s.renderCollectionJobForPreview(
		r.Context(), col, r.URL.Query().Get("bizDate"), strings.EqualFold(rm, "true") || rm == "1")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	redactedJob, err := scheduler.RedactJobJSON(jobCfg)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	redactedSnap, err := scheduler.RedactJobJSON(defSnap)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	resp := map[string]any{
		"collectionId":       col.ID,
		"bizDate":            bizDate,
		"dateContext":        rdc,
		"jobConfig":          redactedJob,
		"definitionSnapshot": redactedSnap,
	}
	if warning != "" {
		resp["incrementalWarning"] = warning
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleGetCollectionAddaxJob mirrors addax-admin's GET /tables/{id}/addax-job:
// it prefers the newest execution job snapshot (immutable, redacted) and falls
// back to a redacted template rendered on demand when no snapshot exists.
func (s *Server) handleGetCollectionAddaxJob(w http.ResponseWriter, r *http.Request) {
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

	execs, err := s.store.ListExecutionsByCollection(r.Context(), col.ID, 100)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	for _, summary := range execs {
		if !summary.HasJobSnapshot {
			continue
		}
		ex, err := s.store.GetExecution(r.Context(), summary.ID)
		if err != nil || ex == nil || !scheduler.HasJobSnapshot(ex.JobSnapshot) {
			continue
		}
		redacted, err := scheduler.RedactJobJSON(ex.JobSnapshot)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"kind":        "snapshot",
			"executionId": ex.ID,
			"job":         redacted,
		})
		return
	}

	jobCfg, _, _, bizDate, _, err := s.renderCollectionJobForPreview(r.Context(), col, "", false)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	redacted, err := scheduler.RedactJobJSON(jobCfg)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"kind":    "template",
		"bizDate": bizDate,
		"job":     redacted,
	})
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
	q := r.URL.Query()
	paged, page, pageSize, err := s.parsePageParams(r, "collection.executions", defaultListPageSize, maxListPageSize)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if !paged {
		limit, _ := strconv.Atoi(q.Get("limit"))
		items, err := s.store.ListExecutionsByCollection(r.Context(), id, limit)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		s.enrichExecutionsSourceID(r.Context(), items)
		writeJSON(w, http.StatusOK, map[string]any{"executions": items})
		return
	}

	rawHasLogs := strings.TrimSpace(q.Get("hasLogs"))
	hasLogs := strings.EqualFold(rawHasLogs, "true") || rawHasLogs == "1"
	filter := store.ExecutionFilter{
		CollectionID: id,
		Status:       strings.TrimSpace(q.Get("status")),
		HasLogs:      hasLogs,
	}
	items, total, err := s.store.ListExecutionsPage(r.Context(), filter, page, pageSize)
	if err != nil {
		s.logf("ERROR: collection.executions paged failed (collectionId=%s page=%d pageSize=%d): %v", id, page, pageSize, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.enrichExecutionsSourceID(r.Context(), items)
	writeJSON(w, http.StatusOK, map[string]any{
		"executions": items,
		"page":       page,
		"pageSize":   pageSize,
		"total":      total,
		"totalPages": calcTotalPages(total, pageSize),
	})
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

// --- Batch collection actions ---

func dedupeIDs(raw []string) []string {
	seen := make(map[string]bool, len(raw))
	out := make([]string, 0, len(raw))
	for _, id := range raw {
		v := strings.TrimSpace(id)
		if v == "" || seen[v] {
			continue
		}
		seen[v] = true
		out = append(out, v)
	}
	return out
}

// loadAndAuthorizeCollections resolves every requested ID and enforces
// source-level OPERATE permission across the entire batch before any mutation
// executes, preventing partial unauthorized writes.
func (s *Server) loadAndAuthorizeCollections(w http.ResponseWriter, r *http.Request, ids []string) ([]*store.Collection, []string, bool) {
	found := make([]*store.Collection, 0, len(ids))
	missing := []string{}
	checkedSources := make(map[string]bool)
	for _, id := range ids {
		col, err := s.store.GetCollection(r.Context(), id)
		if errors.Is(err, store.ErrNotFound) {
			missing = append(missing, id)
			continue
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return nil, nil, false
		}
		if !checkedSources[col.SourceID] {
			if !s.requireSourceOperate(w, r, col.SourceID) {
				return nil, nil, false
			}
			checkedSources[col.SourceID] = true
		}
		found = append(found, col)
	}
	return found, missing, true
}

func isValidCollectionStatus(st string) bool {
	switch strings.ToUpper(strings.TrimSpace(st)) {
	case store.CollectionStatusNotCollected,
		store.CollectionStatusWaiting,
		store.CollectionStatusRunning,
		store.CollectionStatusCollected,
		store.CollectionStatusFailed,
		store.CollectionStatusWaitSchema,
		store.CollectionStatusPaused:
		return true
	default:
		return false
	}
}

type batchItemOutcome struct {
	CollectionID string `json:"collectionId"`
	Name         string `json:"name,omitempty"`
	Status       string `json:"status"` // ok | submitted | skipped | failed
	ExecutionID  string `json:"executionId,omitempty"`
	Error        string `json:"error,omitempty"`
}

func (s *Server) handleBatchRunCollections(w http.ResponseWriter, r *http.Request) {
	var req struct {
		CollectionIDs []string          `json:"collectionIds"`
		BizDate       string            `json:"bizDate"`
		Vars          map[string]string `json:"vars"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	ids := dedupeIDs(req.CollectionIDs)
	if len(ids) == 0 {
		writeError(w, http.StatusBadRequest, "collectionIds is required")
		return
	}
	bizDate := strings.TrimSpace(req.BizDate)
	if bizDate != "" {
		if _, err := time.Parse("2006-01-02", bizDate); err != nil {
			writeError(w, http.StatusBadRequest, "invalid bizDate (expected YYYY-MM-DD)")
			return
		}
	}
	cols, missing, ok := s.loadAndAuthorizeCollections(w, r, ids)
	if !ok {
		return
	}

	items := make([]batchItemOutcome, 0, len(cols)+len(missing))
	var submitted, skipped, failed int
	for _, id := range missing {
		skipped++
		items = append(items, batchItemOutcome{CollectionID: id, Status: "skipped", Error: "collection not found"})
	}
	enqueuedAny := false
	for _, col := range cols {
		if col.RetiredAt > 0 {
			skipped++
			items = append(items, batchItemOutcome{CollectionID: col.ID, Name: col.Name, Status: "skipped", Error: "collection is retired"})
			continue
		}
		if len(req.Vars) > 0 {
			// Executions table does not persist arbitrary per-run vars; detach
			// context so client timeouts cannot cancel in-flight Hive max-value
			// queries or template lookups.
			ex, err := s.scheduler.TriggerCollection(context.WithoutCancel(r.Context()), col.ID, store.TriggerManual, bizDate, "", req.Vars)
			if err != nil {
				failed++
				items = append(items, batchItemOutcome{CollectionID: col.ID, Name: col.Name, Status: "failed", Error: err.Error()})
				continue
			}
			submitted++
			items = append(items, batchItemOutcome{CollectionID: col.ID, Name: col.Name, Status: "submitted", ExecutionID: ex.ID})
			continue
		}
		ex, created, err := s.scheduler.EnqueueManualExecution(r.Context(), col, bizDate)
		if err != nil {
			failed++
			items = append(items, batchItemOutcome{CollectionID: col.ID, Name: col.Name, Status: "failed", Error: err.Error()})
			continue
		}
		if !created {
			skipped++
			items = append(items, batchItemOutcome{CollectionID: col.ID, Name: col.Name, Status: "skipped", Error: "execution already pending"})
			continue
		}
		enqueuedAny = true
		submitted++
		items = append(items, batchItemOutcome{CollectionID: col.ID, Name: col.Name, Status: "submitted", ExecutionID: ex.ID})
	}
	if enqueuedAny {
		s.scheduler.KickPendingExecutions()
	}
	s.recordAudit(r, "collection.batch_run", "collection", "", "", store.AuditOutcomeSuccess, map[string]any{
		"total": len(ids), "submitted": submitted, "skipped": skipped, "failed": failed, "bizDate": bizDate,
	})
	writeJSON(w, http.StatusAccepted, map[string]any{
		"total":     len(ids),
		"submitted": submitted,
		"skipped":   skipped,
		"failed":    failed,
		"items":     items,
	})
}

func (s *Server) handleBatchUpdateCollectionStatus(w http.ResponseWriter, r *http.Request) {
	var req struct {
		CollectionIDs []string `json:"collectionIds"`
		Status        *string  `json:"status"`
		RetryCount    *int     `json:"retryCount"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	ids := dedupeIDs(req.CollectionIDs)
	if len(ids) == 0 {
		writeError(w, http.StatusBadRequest, "collectionIds is required")
		return
	}
	if req.Status == nil && req.RetryCount == nil {
		writeError(w, http.StatusBadRequest, "at least one of status or retryCount is required")
		return
	}
	var statusPtr *string
	if req.Status != nil {
		st := strings.ToUpper(strings.TrimSpace(*req.Status))
		if !isValidCollectionStatus(st) {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid status %q", *req.Status))
			return
		}
		statusPtr = &st
	}
	if req.RetryCount != nil && (*req.RetryCount < 0 || *req.RetryCount > 99) {
		writeError(w, http.StatusBadRequest, "retryCount must be between 0 and 99")
		return
	}

	cols, missing, ok := s.loadAndAuthorizeCollections(w, r, ids)
	if !ok {
		return
	}
	activeIDs := make([]string, 0, len(cols))
	skipped := len(missing)
	for _, col := range cols {
		if col.RetiredAt > 0 {
			skipped++
			continue
		}
		activeIDs = append(activeIDs, col.ID)
	}
	updated, err := s.store.BatchUpdateCollectionStatus(r.Context(), activeIDs, statusPtr, req.RetryCount, time.Now().UnixMilli())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.recordAudit(r, "collection.batch_status", "collection", "", "", store.AuditOutcomeSuccess, map[string]any{
		"total": len(ids), "updated": updated, "skipped": skipped, "status": statusPtr, "retryCount": req.RetryCount,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"total":   len(ids),
		"updated": updated,
		"skipped": skipped,
	})
}

func (s *Server) handleBatchSetCollectionPaused(w http.ResponseWriter, r *http.Request) {
	var req struct {
		CollectionIDs []string `json:"collectionIds"`
		Paused        bool     `json:"paused"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	ids := dedupeIDs(req.CollectionIDs)
	if len(ids) == 0 {
		writeError(w, http.StatusBadRequest, "collectionIds is required")
		return
	}
	cols, missing, ok := s.loadAndAuthorizeCollections(w, r, ids)
	if !ok {
		return
	}

	now := time.Now().UnixMilli()
	var updated, skipped int
	skipped += len(missing)
	items := make([]batchItemOutcome, 0, len(cols))
	for _, col := range cols {
		if col.RetiredAt > 0 {
			skipped++
			items = append(items, batchItemOutcome{CollectionID: col.ID, Name: col.Name, Status: "skipped", Error: "collection is retired"})
			continue
		}
		if err := s.store.SetCollectionPaused(r.Context(), col.ID, req.Paused, now); err != nil {
			items = append(items, batchItemOutcome{CollectionID: col.ID, Name: col.Name, Status: "failed", Error: err.Error()})
			continue
		}
		updated++
		items = append(items, batchItemOutcome{CollectionID: col.ID, Name: col.Name, Status: "ok"})
	}
	action := "collection.batch_resume"
	if req.Paused {
		action = "collection.batch_pause"
	}
	s.recordAudit(r, action, "collection", "", "", store.AuditOutcomeSuccess, map[string]any{
		"total": len(ids), "updated": updated, "skipped": skipped,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"total":   len(ids),
		"updated": updated,
		"skipped": skipped,
		"items":   items,
	})
}

func (s *Server) handleBatchRetireCollections(w http.ResponseWriter, r *http.Request) {
	var req struct {
		CollectionIDs []string `json:"collectionIds"`
		RetiredBy     string   `json:"retiredBy"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	ids := dedupeIDs(req.CollectionIDs)
	if len(ids) == 0 {
		writeError(w, http.StatusBadRequest, "collectionIds is required")
		return
	}
	cols, missing, ok := s.loadAndAuthorizeCollections(w, r, ids)
	if !ok {
		return
	}
	retiredBy := strings.TrimSpace(req.RetiredBy)
	if retiredBy == "" {
		if p := principalFromContext(r.Context()); p != nil {
			retiredBy = p.Username
		}
	}
	now := time.Now().UnixMilli()
	var updated, skipped int
	skipped += len(missing)
	for _, col := range cols {
		if col.RetiredAt > 0 {
			skipped++
			continue
		}
		if err := s.store.SetCollectionRetired(r.Context(), col.ID, now, retiredBy, now); err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		updated++
	}
	s.recordAudit(r, "collection.batch_retire", "collection", "", "", store.AuditOutcomeSuccess, map[string]any{
		"total": len(ids), "updated": updated, "skipped": skipped,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"total":   len(ids),
		"updated": updated,
		"skipped": skipped,
	})
}

func (s *Server) handleBatchRestoreCollections(w http.ResponseWriter, r *http.Request) {
	var req struct {
		CollectionIDs []string `json:"collectionIds"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	ids := dedupeIDs(req.CollectionIDs)
	if len(ids) == 0 {
		writeError(w, http.StatusBadRequest, "collectionIds is required")
		return
	}
	cols, missing, ok := s.loadAndAuthorizeCollections(w, r, ids)
	if !ok {
		return
	}
	now := time.Now().UnixMilli()
	var restored, skipped, failed int
	skipped += len(missing)
	items := make([]batchItemOutcome, 0, len(cols))
	for _, col := range cols {
		if col.RetiredAt == 0 {
			skipped++
			items = append(items, batchItemOutcome{CollectionID: col.ID, Name: col.Name, Status: "skipped", Error: "collection is not retired"})
			continue
		}
		if col.TargetID != "" {
			dst, _ := s.store.GetDataSource(r.Context(), col.TargetID)
			if conflict, err := s.store.FindActiveCollectionByTargetSlot(r.Context(), col.TargetID, col.TargetSchema, col.TargetTable, isCaseInsensitiveTarget(dst)); err == nil && conflict != nil && conflict.ID != col.ID {
				failed++
				items = append(items, batchItemOutcome{
					CollectionID: col.ID,
					Name:         col.Name,
					Status:       "failed",
					Error:        fmt.Sprintf("target slot %s.%s occupied by %s", col.TargetSchema, col.TargetTable, conflict.Name),
				})
				continue
			} else if err != nil && !errors.Is(err, store.ErrNotFound) {
				failed++
				items = append(items, batchItemOutcome{CollectionID: col.ID, Name: col.Name, Status: "failed", Error: err.Error()})
				continue
			}
		}
		if err := s.store.SetCollectionRetired(r.Context(), col.ID, 0, "", now); err != nil {
			failed++
			items = append(items, batchItemOutcome{CollectionID: col.ID, Name: col.Name, Status: "failed", Error: err.Error()})
			continue
		}
		restored++
		items = append(items, batchItemOutcome{CollectionID: col.ID, Name: col.Name, Status: "ok"})
	}
	s.recordAudit(r, "collection.batch_restore", "collection", "", "", store.AuditOutcomeSuccess, map[string]any{
		"total": len(ids), "restored": restored, "skipped": skipped, "failed": failed,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"total":    len(ids),
		"restored": restored,
		"skipped":  skipped,
		"failed":   failed,
		"items":    items,
	})
}
