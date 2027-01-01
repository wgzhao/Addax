package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/spi"
)

// --- Recent Target Schemas ---

func (s *Server) handleRecentTargetSchemas(w http.ResponseWriter, r *http.Request) {
	sourceID := r.PathValue("id")
	if _, err := s.store.GetDataSource(r.Context(), sourceID); errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "datasource not found")
		return
	} else if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	targetID := strings.TrimSpace(r.URL.Query().Get("targetId"))
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	schemas, err := s.store.ListRecentTargetSchemas(r.Context(), sourceID, targetID, limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"schemas": schemas})
}

// --- Batch Collection Plan Preview & Commit ---

type collectionPlanItemRequest struct {
	SourceTable             string                   `json:"sourceTable"`
	TargetTable             string                   `json:"targetTable"`
	Name                    string                   `json:"name,omitempty"`
	Description             string                   `json:"description,omitempty"`
	WriteMode               string                   `json:"writeMode,omitempty"`
	SchemaMode              string                   `json:"schemaMode,omitempty"`
	SplitPK                 string                   `json:"splitPk,omitempty"`
	Filter                  string                   `json:"filter,omitempty"`
	Parallelism             int                      `json:"parallelism,omitempty"`
	ScheduleCron            string                   `json:"scheduleCron,omitempty"`
	Calendar                string                   `json:"calendar,omitempty"`
	TimeoutSec              int                      `json:"timeoutSec,omitempty"`
	TargetOptions           json.RawMessage          `json:"targetOptions,omitempty"`
	ReaderOverrides         json.RawMessage          `json:"readerOverrides,omitempty"`
	WriterOverrides         json.RawMessage          `json:"writerOverrides,omitempty"`
	WorkerLabels            map[string]string        `json:"workerLabels,omitempty"`
	ColumnMappings          []store.ColumnMapping    `json:"columnMappings,omitempty"`
	Partitions              []store.PartitionBinding `json:"partitions,omitempty"`
	TargetSchemaFingerprint string                   `json:"targetSchemaFingerprint,omitempty"`
}

type collectionPlanRequest struct {
	SourceID        string                      `json:"sourceId"`
	SourceSchema    string                      `json:"sourceSchema"`
	TargetID        string                      `json:"targetId"`
	TargetSchema    string                      `json:"targetSchema"`
	WriteMode       string                      `json:"writeMode,omitempty"`
	SchemaMode      string                      `json:"schemaMode,omitempty"`
	Parallelism     int                         `json:"parallelism,omitempty"`
	ScheduleCron    string                      `json:"scheduleCron,omitempty"`
	Calendar        string                      `json:"calendar,omitempty"`
	TimeoutSec      int                         `json:"timeoutSec,omitempty"`
	TargetOptions   json.RawMessage             `json:"targetOptions,omitempty"`
	ReaderOverrides json.RawMessage             `json:"readerOverrides,omitempty"`
	WriterOverrides json.RawMessage             `json:"writerOverrides,omitempty"`
	WorkerLabels    map[string]string           `json:"workerLabels,omitempty"`
	Partitions      []store.PartitionBinding    `json:"partitions,omitempty"`
	Items           []collectionPlanItemRequest `json:"items"`
}

type collectionPlanPreviewItem struct {
	SourceTable             string                   `json:"sourceTable"`
	TargetTable             string                   `json:"targetTable"`
	Name                    string                   `json:"name"`
	SchemaMode              string                   `json:"schemaMode"`
	WriteMode               string                   `json:"writeMode"`
	Status                  string                   `json:"status"` // READY | WARNING | ERROR
	CanCommit               bool                     `json:"canCommit"`
	ExistingCollectionID    string                   `json:"existingCollectionId,omitempty"`
	ConflictCollectionID    string                   `json:"conflictCollectionId,omitempty"`
	TargetExists            bool                     `json:"targetExists"`
	TargetSchemaFingerprint string                   `json:"targetSchemaFingerprint,omitempty"`
	SourceTableMeta         *spi.TableMetadata       `json:"sourceTableMeta,omitempty"`
	TargetTableMeta         *spi.TableMetadata       `json:"targetTableMeta,omitempty"`
	Mappings                []store.ColumnMapping    `json:"mappings,omitempty"`
	Partitions              []store.PartitionBinding `json:"partitions,omitempty"`
	DDLPlan                 *DDLPlan                 `json:"ddlPlan,omitempty"`
	Findings                []ContractFinding        `json:"findings"`
}

type collectionPlanCommitItem struct {
	SourceTable             string            `json:"sourceTable"`
	TargetTable             string            `json:"targetTable"`
	Name                    string            `json:"name,omitempty"`
	SchemaMode              string            `json:"schemaMode,omitempty"`
	Status                  string            `json:"status"` // CREATED | FAILED
	CollectionID            string            `json:"collectionId,omitempty"`
	CollectionStatus        string            `json:"collectionStatus,omitempty"`
	DDLExecuted             bool              `json:"ddlExecuted,omitempty"`
	TargetSchemaFingerprint string            `json:"targetSchemaFingerprint,omitempty"`
	Error                   string            `json:"error,omitempty"`
	Findings                []ContractFinding `json:"findings,omitempty"`
}

type evaluatedPlanItem struct {
	col        store.Collection
	mappings   []store.ColumnMapping
	partitions []store.PartitionBinding
	sourceMeta *spi.TableMetadata
	targetMeta *spi.TableMetadata
	contract   *TargetContractReport
	ddlPlan    *DDLPlan
	preview    collectionPlanPreviewItem
}

func isUnsupportedConstantColumnSource(plugin string) bool {
	p := strings.ToLower(strings.TrimSpace(plugin))
	return p == "esreader" || p == "elasticsearchreader" || strings.HasPrefix(p, "elasticsearch")
}

func (s *Server) validatePlanRequestHeader(w http.ResponseWriter, r *http.Request) (*collectionPlanRequest, *store.DataSource, *store.DataSource, bool) {
	var req collectionPlanRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return nil, nil, nil, false
	}

	req.SourceID = strings.TrimSpace(req.SourceID)
	req.SourceSchema = strings.TrimSpace(req.SourceSchema)
	req.TargetID = strings.TrimSpace(req.TargetID)
	req.TargetSchema = strings.TrimSpace(req.TargetSchema)
	req.WriteMode = strings.TrimSpace(req.WriteMode)
	req.SchemaMode = strings.ToUpper(strings.TrimSpace(req.SchemaMode))
	req.ScheduleCron = strings.TrimSpace(req.ScheduleCron)
	req.Calendar = strings.TrimSpace(req.Calendar)

	if req.SourceID == "" {
		writeError(w, http.StatusBadRequest, "sourceId is required")
		return nil, nil, nil, false
	}
	if !s.requireSourceOperate(w, r, req.SourceID) {
		return nil, nil, nil, false
	}
	if req.TargetID == "" {
		writeError(w, http.StatusBadRequest, "targetId is required")
		return nil, nil, nil, false
	}
	if len(req.Items) == 0 {
		writeError(w, http.StatusBadRequest, "items must not be empty")
		return nil, nil, nil, false
	}
	if req.SchemaMode != "" && req.SchemaMode != store.SchemaModeManaged && req.SchemaMode != store.SchemaModeExternal {
		writeError(w, http.StatusBadRequest, "schemaMode must be MANAGED or EXTERNAL")
		return nil, nil, nil, false
	}
	if req.ScheduleCron != "" {
		if _, err := scheduler.ParseSchedule(req.ScheduleCron); err != nil {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid scheduleCron: %v", err))
			return nil, nil, nil, false
		}
	}
	for name, raw := range map[string]json.RawMessage{
		"targetOptions":   req.TargetOptions,
		"readerOverrides": req.ReaderOverrides,
		"writerOverrides": req.WriterOverrides,
	} {
		if len(raw) > 0 && !json.Valid(raw) {
			writeError(w, http.StatusBadRequest, name+" must be valid JSON")
			return nil, nil, nil, false
		}
	}

	src, err := s.store.GetDataSource(r.Context(), req.SourceID)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "source datasource not found")
		return nil, nil, nil, false
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return nil, nil, nil, false
	}

	dst, err := s.store.GetDataSource(r.Context(), req.TargetID)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "target datasource not found")
		return nil, nil, nil, false
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return nil, nil, nil, false
	}

	return &req, src, dst, true
}

func (s *Server) handlePreviewCollectionPlans(w http.ResponseWriter, r *http.Request) {
	req, src, dst, ok := s.validatePlanRequestHeader(w, r)
	if !ok {
		return
	}

	evaluated := s.evaluateCollectionPlanItems(r.Context(), req, src, dst, false)
	items := make([]collectionPlanPreviewItem, len(evaluated))
	var readyCount, warningCount, errorCount, canCommitCount int
	for i, ev := range evaluated {
		items[i] = ev.preview
		switch ev.preview.Status {
		case "READY":
			readyCount++
		case "WARNING":
			warningCount++
		case "ERROR":
			errorCount++
		}
		if ev.preview.CanCommit {
			canCommitCount++
		}
	}

	targetDialect := ResolveTargetDialect(dst)
	s.logf("INFO: collection.plan.preview summary: source=%s.%s target=%s(%s/%s).%s total=%d ready=%d warning=%d error=%d canCommit=%d",
		src.Name, req.SourceSchema, dst.Name, dst.TargetFamily, targetDialect, req.TargetSchema,
		len(items), readyCount, warningCount, errorCount, canCommitCount)

	writeJSON(w, http.StatusOK, map[string]any{
		"sourceId":       req.SourceID,
		"sourceSchema":   req.SourceSchema,
		"targetId":       req.TargetID,
		"targetSchema":   req.TargetSchema,
		"targetFamily":   dst.TargetFamily,
		"targetDialect":  targetDialect,
		"total":          len(items),
		"readyCount":     readyCount,
		"warningCount":   warningCount,
		"errorCount":     errorCount,
		"canCommitCount": canCommitCount,
		"items":          items,
	})
}

func (s *Server) handleCommitCollectionPlans(w http.ResponseWriter, r *http.Request) {
	req, src, dst, ok := s.validatePlanRequestHeader(w, r)
	if !ok {
		return
	}

	evaluated := s.evaluateCollectionPlanItems(r.Context(), req, src, dst, true)
	results := make([]collectionPlanCommitItem, 0, len(evaluated))
	var createdCount, failedCount int

	for _, ev := range evaluated {
		resItem := collectionPlanCommitItem{
			SourceTable: ev.preview.SourceTable,
			TargetTable: ev.preview.TargetTable,
			Name:        ev.preview.Name,
			SchemaMode:  ev.preview.SchemaMode,
			Findings:    ev.preview.Findings,
		}

		if !ev.preview.CanCommit {
			resItem.Status = "FAILED"
			resItem.Error = firstErrorMessage(ev.preview.Findings, "plan item failed preflight validation")
			failedCount++
			s.recordAudit(r, "collection.plan.commit", "collection", ev.preview.SourceTable, req.SourceID, store.AuditOutcomeFailed, map[string]any{
				"sourceTable": ev.preview.SourceTable,
				"targetTable": ev.preview.TargetTable,
				"error":       resItem.Error,
			})
			results = append(results, resItem)
			continue
		}

		now := time.Now().UnixMilli()
		col := ev.col
		col.ID = "col-" + randomHex(6)
		col.RetiredAt = 0
		col.RetiredBy = ""
		col.CreatedAt = now
		col.UpdatedAt = now
		if col.SchemaMode == store.SchemaModeManaged {
			col.CollectionStatus = store.CollectionStatusWaitSchema
		} else {
			col.CollectionStatus = store.CollectionStatusNotCollected
		}

		if err := s.store.CreateCollection(r.Context(), &col); err != nil {
			resItem.Status = "FAILED"
			resItem.Error = err.Error()
			failedCount++
			s.logf("ERROR: collection.plan.commit create failed: %s.%s -> %s.%s: %v", req.SourceSchema, col.SourceTable, req.TargetSchema, col.TargetTable, err)
			s.recordAudit(r, "collection.plan.commit", "collection", col.ID, req.SourceID, store.AuditOutcomeFailed, map[string]any{
				"sourceTable": col.SourceTable,
				"targetTable": col.TargetTable,
				"error":       err.Error(),
			})
			results = append(results, resItem)
			continue
		}

		// Persist column mappings and partition bindings.
		mappings := make([]store.ColumnMapping, len(ev.mappings))
		for i, m := range ev.mappings {
			m.CollectionID = col.ID
			m.UpdatedAt = now
			mappings[i] = m
		}
		if err := s.store.ReplaceColumnMappings(r.Context(), col.ID, mappings); err != nil {
			resItem.Status = "FAILED"
			resItem.CollectionID = col.ID
			resItem.CollectionStatus = col.CollectionStatus
			resItem.Error = fmt.Sprintf("save column mappings: %v", err)
			failedCount++
			s.logf("ERROR: collection.plan.commit mappings failed: %s.%s -> %s.%s (col=%s): %v", req.SourceSchema, col.SourceTable, req.TargetSchema, col.TargetTable, col.ID, err)
			s.recordAudit(r, "collection.plan.commit", "collection", col.ID, req.SourceID, store.AuditOutcomeFailed, map[string]any{
				"sourceTable": col.SourceTable,
				"targetTable": col.TargetTable,
				"error":       resItem.Error,
			})
			results = append(results, resItem)
			continue
		}
		if len(ev.partitions) > 0 {
			parts := make([]store.PartitionBinding, len(ev.partitions))
			for i, p := range ev.partitions {
				p.CollectionID = col.ID
				p.UpdatedAt = now
				parts[i] = p
			}
			if err := s.store.ReplacePartitionBindings(r.Context(), col.ID, parts); err != nil {
				resItem.Status = "FAILED"
				resItem.CollectionID = col.ID
				resItem.CollectionStatus = col.CollectionStatus
				resItem.Error = fmt.Sprintf("save partition bindings: %v", err)
				failedCount++
				s.logf("ERROR: collection.plan.commit partitions failed: %s.%s -> %s.%s (col=%s): %v", req.SourceSchema, col.SourceTable, req.TargetSchema, col.TargetTable, col.ID, err)
				s.recordAudit(r, "collection.plan.commit", "collection", col.ID, req.SourceID, store.AuditOutcomeFailed, map[string]any{
					"sourceTable": col.SourceTable,
					"targetTable": col.TargetTable,
					"error":       resItem.Error,
				})
				results = append(results, resItem)
				continue
			}
		}

		if col.SchemaMode == store.SchemaModeManaged {
			ddlExecuted := false
			if ev.ddlPlan != nil && len(ev.ddlPlan.Statements) > 0 {
				if err := s.executeManagedDDL(r.Context(), dst, col.ID, ev.ddlPlan.Statements); err != nil {
					resItem.Status = "FAILED"
					resItem.CollectionID = col.ID
					resItem.CollectionStatus = store.CollectionStatusWaitSchema
					resItem.Error = fmt.Sprintf("execute managed DDL: %v", err)
					failedCount++
					s.logf("ERROR: collection.plan.commit failed: %s.%s -> %s.%s (col=%s): %s", req.SourceSchema, col.SourceTable, req.TargetSchema, col.TargetTable, col.ID, resItem.Error)
					s.recordAudit(r, "collection.plan.commit", "collection", col.ID, req.SourceID, store.AuditOutcomeFailed, map[string]any{
						"sourceTable": col.SourceTable,
						"targetTable": col.TargetTable,
						"error":       resItem.Error,
					})
					results = append(results, resItem)
					continue
				}
				ddlExecuted = true
			}

			doneAt := time.Now().UnixMilli()
			afterMeta, afterErr := s.describeTable(r.Context(), dst, col.TargetSchema, col.TargetTable)
			if afterErr != nil {
				s.logf("WARN: collection.plan.commit post-DDL describe failed: col=%s target=%s.%s err=%v", col.ID, col.TargetSchema, col.TargetTable, afterErr)
			}
			fp := ComputeSchemaFingerprint(afterMeta)
			if fp != "" {
				if err := s.store.UpdateCollectionSchemaFingerprint(r.Context(), col.ID, fp, doneAt); err != nil {
					s.logf("WARN: collection.plan.commit fingerprint update failed: col=%s err=%v", col.ID, err)
				}
			}
			if err := s.store.ClearCollectionWaitSchema(r.Context(), col.ID, doneAt); err != nil {
				s.logf("WARN: collection.plan.commit clear wait-schema failed: col=%s err=%v", col.ID, err)
			}

			resItem.Status = "CREATED"
			resItem.CollectionID = col.ID
			resItem.CollectionStatus = store.CollectionStatusNotCollected
			resItem.DDLExecuted = ddlExecuted
			resItem.TargetSchemaFingerprint = fp
			createdCount++
			s.recordAudit(r, "collection.plan.commit", "collection", col.ID, req.SourceID, store.AuditOutcomeSuccess, map[string]any{
				"sourceTable": col.SourceTable,
				"targetTable": col.TargetTable,
				"schemaMode":  col.SchemaMode,
				"ddlExecuted": ddlExecuted,
			})
			results = append(results, resItem)
			continue
		}

		// EXTERNAL mode: persist verified target schema fingerprint without DDL.
		fp := ""
		if ev.contract != nil {
			fp = ev.contract.Fingerprint
		}
		if fp != "" {
			if err := s.store.UpdateCollectionSchemaFingerprint(r.Context(), col.ID, fp, now); err != nil {
				s.logf("WARN: collection.plan.commit fingerprint update failed: col=%s err=%v", col.ID, err)
			}
		}

		resItem.Status = "CREATED"
		resItem.CollectionID = col.ID
		resItem.CollectionStatus = store.CollectionStatusNotCollected
		resItem.TargetSchemaFingerprint = fp
		createdCount++
		s.recordAudit(r, "collection.plan.commit", "collection", col.ID, req.SourceID, store.AuditOutcomeSuccess, map[string]any{
			"sourceTable": col.SourceTable,
			"targetTable": col.TargetTable,
			"schemaMode":  col.SchemaMode,
		})
		results = append(results, resItem)
	}

	s.logf("INFO: collection.plan.commit summary: source=%s.%s target=%s.%s total=%d created=%d failed=%d",
		src.Name, req.SourceSchema, dst.Name, req.TargetSchema, len(results), createdCount, failedCount)

	writeJSON(w, http.StatusOK, map[string]any{
		"sourceId":     req.SourceID,
		"sourceSchema": req.SourceSchema,
		"targetId":     req.TargetID,
		"targetSchema": req.TargetSchema,
		"total":        len(results),
		"createdCount": createdCount,
		"failedCount":  failedCount,
		"items":        results,
	})
}

const maxCollectionPlanConcurrency = 6

type planItemDupFlags struct {
	dupSource bool
	dupTarget bool
}

func (s *Server) evaluateCollectionPlanItems(
	ctx context.Context,
	req *collectionPlanRequest,
	src *store.DataSource,
	dst *store.DataSource,
	isCommit bool,
) []evaluatedPlanItem {
	caseInsensitive := isCaseInsensitiveTarget(dst)
	targetDialect := ResolveTargetDialect(dst)
	isHive := targetDialect == "hive" || strings.EqualFold(dst.TargetFamily, store.TargetFamilyHDFS)

	// Preload existing routes for this (sourceId, sourceSchema, targetId, targetSchema).
	existingRoutes := make(map[string]store.Collection)
	if caseInsensitive {
		if allCols, err := s.store.ListCollections(ctx, store.CollectionFilter{
			Scope:    store.ScopeAll,
			SourceID: req.SourceID,
			TargetID: req.TargetID,
		}); err != nil {
			s.logf("WARN: collection.plan preload routes failed: sourceId=%s targetId=%s err=%v", req.SourceID, req.TargetID, err)
		} else {
			for _, c := range allCols {
				if c.SourceSchema == req.SourceSchema && strings.EqualFold(c.TargetSchema, req.TargetSchema) {
					existingRoutes[c.SourceTable] = c
				}
			}
		}
	} else {
		if cols, err := s.store.ListCollectionsByRoutePrefix(ctx, req.SourceID, req.SourceSchema, req.TargetID, req.TargetSchema); err != nil {
			s.logf("WARN: collection.plan preload routes failed: source=%s.%s target=%s.%s err=%v", req.SourceID, req.SourceSchema, req.TargetID, req.TargetSchema, err)
		} else {
			for _, c := range cols {
				existingRoutes[c.SourceTable] = c
			}
		}
	}

	// Precompute in-batch duplicate flags sequentially so parallel workers stay
	// race-free and duplicate findings remain deterministic in request order.
	seenSourceTables := make(map[string]bool, len(req.Items))
	seenTargetSlots := make(map[string]bool, len(req.Items))
	dupFlags := make([]planItemDupFlags, len(req.Items))
	for i, itemReq := range req.Items {
		srcTable := strings.TrimSpace(itemReq.SourceTable)
		dstTable := strings.TrimSpace(itemReq.TargetTable)
		if dstTable == "" {
			dstTable = srcTable
		}
		if srcTable != "" {
			if seenSourceTables[srcTable] {
				dupFlags[i].dupSource = true
			} else {
				seenSourceTables[srcTable] = true
			}
		}
		if dstTable != "" {
			slotKey := dstTable
			if caseInsensitive {
				slotKey = strings.ToLower(dstTable)
			}
			if seenTargetSlots[slotKey] {
				dupFlags[i].dupTarget = true
			} else {
				seenTargetSlots[slotKey] = true
			}
		}
	}

	out := make([]evaluatedPlanItem, len(req.Items))
	workers := len(req.Items)
	if workers > maxCollectionPlanConcurrency {
		workers = maxCollectionPlanConcurrency
	}
	if workers <= 1 {
		for i, itemReq := range req.Items {
			out[i] = s.evaluateSinglePlanItem(
				ctx, req, itemReq, src, dst,
				caseInsensitive, targetDialect, isHive,
				existingRoutes, dupFlags[i],
				isCommit,
			)
		}
		return out
	}

	jobs := make(chan int, len(req.Items))
	for i := range req.Items {
		jobs <- i
	}
	close(jobs)

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if ctx.Err() != nil {
					itemReq := req.Items[idx]
					srcTable := strings.TrimSpace(itemReq.SourceTable)
					dstTable := strings.TrimSpace(itemReq.TargetTable)
					if dstTable == "" {
						dstTable = srcTable
					}
					out[idx] = evaluatedPlanItem{
						preview: collectionPlanPreviewItem{
							SourceTable: srcTable,
							TargetTable: dstTable,
							Status:      "ERROR",
							CanCommit:   false,
							Findings: []ContractFinding{{
								Severity: "ERROR",
								Code:     "CONTEXT_CANCELLED",
								Message:  ctx.Err().Error(),
							}},
						},
					}
					continue
				}
				out[idx] = s.evaluateSinglePlanItem(
					ctx, req, req.Items[idx], src, dst,
					caseInsensitive, targetDialect, isHive,
					existingRoutes, dupFlags[idx],
					isCommit,
				)
			}
		}()
	}
	wg.Wait()
	return out
}

func (s *Server) evaluateSinglePlanItem(
	ctx context.Context,
	req *collectionPlanRequest,
	itemReq collectionPlanItemRequest,
	src *store.DataSource,
	dst *store.DataSource,
	caseInsensitive bool,
	targetDialect string,
	isHive bool,
	existingRoutes map[string]store.Collection,
	dups planItemDupFlags,
	isCommit bool,
) evaluatedPlanItem {
	findings := []ContractFinding{}

	srcTable := strings.TrimSpace(itemReq.SourceTable)
	dstTable := strings.TrimSpace(itemReq.TargetTable)
	if dstTable == "" {
		dstTable = srcTable
	}

	schemaMode := strings.ToUpper(strings.TrimSpace(itemReq.SchemaMode))
	if schemaMode == "" {
		schemaMode = req.SchemaMode
	}
	if schemaMode == "" {
		schemaMode = store.SchemaModeManaged
	}

	writeMode := strings.TrimSpace(itemReq.WriteMode)
	if writeMode == "" {
		writeMode = req.WriteMode
	}
	if writeMode == "" {
		writeMode = "overwrite"
	}

	name := strings.TrimSpace(itemReq.Name)
	if name == "" {
		if req.SourceSchema != "" {
			name = req.SourceSchema + "." + srcTable
		} else {
			name = srcTable
		}
	}

	parallelism := itemReq.Parallelism
	if parallelism <= 0 {
		parallelism = req.Parallelism
	}
	if parallelism < 0 {
		parallelism = 0
	}

	scheduleCron := strings.TrimSpace(itemReq.ScheduleCron)
	if scheduleCron == "" {
		scheduleCron = req.ScheduleCron
	}
	calendar := strings.TrimSpace(itemReq.Calendar)
	if calendar == "" {
		calendar = req.Calendar
	}
	timeoutSec := itemReq.TimeoutSec
	if timeoutSec <= 0 {
		timeoutSec = req.TimeoutSec
	}
	if timeoutSec < 0 {
		timeoutSec = 0
	}

	targetOpts := itemReq.TargetOptions
	if len(targetOpts) == 0 {
		targetOpts = req.TargetOptions
	}
	readerOvr := itemReq.ReaderOverrides
	if len(readerOvr) == 0 {
		readerOvr = req.ReaderOverrides
	}
	writerOvr := itemReq.WriterOverrides
	if len(writerOvr) == 0 {
		writerOvr = req.WriterOverrides
	}
	workerLabels := itemReq.WorkerLabels
	if workerLabels == nil {
		workerLabels = req.WorkerLabels
	}

	col := store.Collection{
		Name:            name,
		Description:     strings.TrimSpace(itemReq.Description),
		SourceID:        req.SourceID,
		SourceSchema:    req.SourceSchema,
		SourceTable:     srcTable,
		TargetID:        req.TargetID,
		TargetSchema:    req.TargetSchema,
		TargetTable:     dstTable,
		WriteMode:       writeMode,
		SchemaMode:      schemaMode,
		SplitPK:         strings.TrimSpace(itemReq.SplitPK),
		Filter:          strings.TrimSpace(itemReq.Filter),
		Parallelism:     parallelism,
		ScheduleCron:    scheduleCron,
		Calendar:        calendar,
		TimeoutSec:      timeoutSec,
		TargetOptions:   targetOpts,
		ReaderOverrides: readerOvr,
		WriterOverrides: writerOvr,
		WorkerLabels:    workerLabels,
	}

	ev := evaluatedPlanItem{
		col: col,
		preview: collectionPlanPreviewItem{
			SourceTable: srcTable,
			TargetTable: dstTable,
			Name:        name,
			SchemaMode:  schemaMode,
			WriteMode:   writeMode,
			Findings:    findings,
		},
	}

	// Basic per-item field validation.
	if srcTable == "" {
		findings = append(findings, ContractFinding{
			Severity: "ERROR",
			Code:     "INVALID_SOURCE_TABLE",
			Message:  "sourceTable is required",
		})
	}
	if schemaMode != store.SchemaModeManaged && schemaMode != store.SchemaModeExternal {
		findings = append(findings, ContractFinding{
			Severity: "ERROR",
			Code:     "INVALID_SCHEMA_MODE",
			Message:  fmt.Sprintf("schemaMode %q must be MANAGED or EXTERNAL", schemaMode),
		})
	}
	if scheduleCron != "" {
		if _, err := scheduler.ParseSchedule(scheduleCron); err != nil {
			findings = append(findings, ContractFinding{
				Severity: "ERROR",
				Code:     "INVALID_SCHEDULE_CRON",
				Message:  fmt.Sprintf("invalid scheduleCron: %v", err),
			})
		}
	}
	for fieldName, raw := range map[string]json.RawMessage{
		"targetOptions":   targetOpts,
		"readerOverrides": readerOvr,
		"writerOverrides": writerOvr,
	} {
		if len(raw) > 0 && !json.Valid(raw) {
			findings = append(findings, ContractFinding{
				Severity: "ERROR",
				Code:     "INVALID_JSON_OPTION",
				Message:  fieldName + " must be valid JSON",
			})
		}
	}

	// In-batch duplicate source route / target slot checks (precomputed sequentially).
	if dups.dupSource {
		findings = append(findings, ContractFinding{
			Severity: "ERROR",
			Code:     "DUPLICATE_ROUTE_IN_BATCH",
			Message:  fmt.Sprintf("source table %q appears more than once in this batch", srcTable),
		})
	}
	if dups.dupTarget {
		findings = append(findings, ContractFinding{
			Severity: "ERROR",
			Code:     "DUPLICATE_TARGET_IN_BATCH",
			Message:  fmt.Sprintf("target table %q is targeted by multiple items in this batch", dstTable),
		})
	}

	// Existing route check (active or retired).
	if existing, ok := existingRoutes[srcTable]; ok {
		ev.preview.ExistingCollectionID = existing.ID
		if existing.RetiredAt > 0 {
			findings = append(findings, ContractFinding{
				Severity: "ERROR",
				Code:     "ROUTE_RETIRED",
				Message:  fmt.Sprintf("route already exists as retired collection %s (%s); restore it instead of recreating", existing.ID, existing.Name),
			})
		} else {
			findings = append(findings, ContractFinding{
				Severity: "ERROR",
				Code:     "ROUTE_ALREADY_ACTIVE",
				Message:  fmt.Sprintf("route is already active as collection %s (%s)", existing.ID, existing.Name),
			})
		}
	}

	// Active target-slot conflict check.
	if dstTable != "" {
		if conflict, err := s.store.FindActiveCollectionByTargetSlot(ctx, req.TargetID, req.TargetSchema, dstTable, caseInsensitive); err == nil && conflict != nil {
			if conflict.ID != ev.preview.ExistingCollectionID {
				ev.preview.ConflictCollectionID = conflict.ID
				findings = append(findings, ContractFinding{
					Severity: "ERROR",
					Code:     "TARGET_SLOT_CONFLICT",
					Message:  fmt.Sprintf("target table %s.%s is already occupied by active collection %s (%s)", req.TargetSchema, dstTable, conflict.ID, conflict.Name),
				})
			}
		} else if err != nil && !errors.Is(err, store.ErrNotFound) {
			findings = append(findings, ContractFinding{
				Severity: "ERROR",
				Code:     "TARGET_SLOT_CHECK_FAILED",
				Message:  err.Error(),
			})
		}
	}

	// Validate RDBMS businessDateColumn compatibility with source plugin.
	if !isHive {
		rdbmsOpts := store.ParseRDBMSTableOptions(col.TargetOptions)
		if rdbmsOpts.BusinessDateColumn != "" && isUnsupportedConstantColumnSource(src.Plugin) {
			findings = append(findings, ContractFinding{
				Severity: "ERROR",
				Code:     "BUSINESS_DATE_UNSUPPORTED_FOR_SOURCE",
				Column:   rdbmsOpts.BusinessDateColumn,
				Message:  fmt.Sprintf("source plugin %q does not support injecting constant businessDateColumn %q", src.Plugin, rdbmsOpts.BusinessDateColumn),
			})
		}
	}

	// Normalize & validate partition bindings.
	rawParts := req.Partitions
	if itemReq.Partitions != nil {
		rawParts = itemReq.Partitions
	}
	partitions, partFindings := normalizePlanPartitions(rawParts)
	findings = append(findings, partFindings...)
	ev.partitions = partitions
	ev.preview.Partitions = partitions

	// Introspect source table metadata.
	var sourceMeta *spi.TableMetadata
	if srcTable != "" {
		var err error
		sourceMeta, err = s.describeTable(ctx, src, req.SourceSchema, srcTable)
		if err != nil || sourceMeta == nil || len(sourceMeta.Columns) == 0 {
			msg := "source table has no columns"
			if err != nil {
				msg = fmt.Sprintf("describe source table: %v", err)
			}
			findings = append(findings, ContractFinding{
				Severity: "ERROR",
				Code:     "SOURCE_INTROSPECT_FAILED",
				Message:  msg,
			})
		} else {
			ev.sourceMeta = sourceMeta
			ev.preview.SourceTableMeta = sourceMeta
		}
	}

	// Introspect target table metadata (optional: target may not exist yet).
	var targetMeta *spi.TableMetadata
	if dstTable != "" {
		targetMeta, _ = s.describeTable(ctx, dst, req.TargetSchema, dstTable)
		if targetMeta != nil && len(targetMeta.Columns) > 0 {
			ev.targetMeta = targetMeta
			ev.preview.TargetExists = true
			ev.preview.TargetTableMeta = targetMeta
			if len(targetMeta.Partitions) > 0 {
				s.logf("INFO: collection.plan target partitions detected: %s.%s partitions=%d", req.TargetSchema, dstTable, len(targetMeta.Partitions))
			}
		}
	}

	// Build or validate 1-to-1 active source column mappings.
	if sourceMeta != nil && len(sourceMeta.Columns) > 0 {
		// Propagate discovered source table comment when no explicit description was provided
		// so generated CREATE TABLE DDL and persisted collection metadata retain it.
		if strings.TrimSpace(col.Description) == "" && strings.TrimSpace(sourceMeta.Comment) != "" {
			col.Description = strings.TrimSpace(sourceMeta.Comment)
			ev.col.Description = col.Description
		}
		mappings, mapFindings := buildOrValidatePlanMappings(sourceMeta, targetMeta, itemReq.ColumnMappings, targetDialect, schemaMode, s.getHiveTypeMapping(ctx))
		findings = append(findings, mapFindings...)
		ev.mappings = mappings
		ev.preview.Mappings = mappings

		// Validate target contract and build DDL plan.
		contract := ValidateTargetContract(&col, mappings, partitions, targetMeta, targetDialect, dst.TargetFamily)
		ev.contract = &contract
		ev.preview.TargetSchemaFingerprint = contract.Fingerprint

		ddlPlan := BuildEvolutionDDL(&col, mappings, partitions, targetMeta, targetDialect, dst.TargetFamily, dst.Config)
		ev.ddlPlan = &ddlPlan
		ev.preview.DDLPlan = &ddlPlan

		if schemaMode == store.SchemaModeManaged {
			if ev.preview.TargetExists {
				findings = append(findings, ContractFinding{
					Severity: "WARNING",
					Code:     "MANAGED_TARGET_EXISTS",
					Message:  fmt.Sprintf("target table %q already exists; managed mode will reuse or alter it instead of creating a new table", dstTable),
				})
			}
			if ddlPlan.Action == "ERROR" {
				findings = append(findings, ContractFinding{
					Severity: "ERROR",
					Code:     "DDL_GENERATION_FAILED",
					Message:  ddlPlan.Summary,
				})
			}
			for _, f := range contract.Findings {
				if f.Code == "TARGET_TABLE_MISSING" || f.Code == "TARGET_COLUMN_MISSING" {
					continue
				}
				findings = append(findings, f)
			}
		} else {
			findings = append(findings, contract.Findings...)
			if isCommit {
				reqFP := strings.TrimSpace(itemReq.TargetSchemaFingerprint)
				if reqFP != "" && contract.Fingerprint != "" && reqFP != contract.Fingerprint {
					findings = append(findings, ContractFinding{
						Severity: "ERROR",
						Code:     "TARGET_SCHEMA_DRIFT",
						Expected: reqFP,
						Actual:   contract.Fingerprint,
						Message:  "target table schema changed since preview; re-preview before committing",
					})
				}
			}
		}
	}

	ev.preview.Findings = findings
	ev.preview.Status = summarizeFindings(findings)
	ev.preview.CanCommit = ev.preview.Status != "ERROR"
	if ev.preview.Status == "ERROR" {
		phase := "preview"
		if isCommit {
			phase = "commit"
		}
		code, msg := firstErrorCodeAndMessage(findings)
		s.logf("WARN: collection.plan.%s blocked: %s.%s -> %s.%s mode=%s code=%s msg=%s",
			phase, req.SourceSchema, srcTable, req.TargetSchema, dstTable, schemaMode, code, msg)
	}
	return ev
}

func normalizePlanPartitions(raw []store.PartitionBinding) ([]store.PartitionBinding, []ContractFinding) {
	if len(raw) == 0 {
		return nil, nil
	}
	var findings []ContractFinding
	seen := make(map[string]bool, len(raw))
	cleaned := make([]store.PartitionBinding, 0, len(raw))
	for i, b := range raw {
		name := strings.TrimSpace(b.PartitionName)
		if name == "" {
			findings = append(findings, ContractFinding{
				Severity: "ERROR",
				Code:     "INVALID_PARTITION_BINDING",
				Message:  fmt.Sprintf("partition[%d]: partitionName is required", i),
			})
			continue
		}
		key := strings.ToLower(name)
		if seen[key] {
			findings = append(findings, ContractFinding{
				Severity: "ERROR",
				Code:     "DUPLICATE_PARTITION_NAME",
				Column:   name,
				Message:  fmt.Sprintf("duplicate partitionName %q", name),
			})
			continue
		}
		seen[key] = true

		vt := strings.ToUpper(strings.TrimSpace(b.ValueType))
		switch vt {
		case store.PartitionValueBizDate, store.PartitionValueNaturalDate,
			store.PartitionValueWorkDate, store.PartitionValueTradeDate, store.PartitionValueConstant:
		default:
			findings = append(findings, ContractFinding{
				Severity: "ERROR",
				Code:     "INVALID_PARTITION_VALUE_TYPE",
				Column:   name,
				Message:  fmt.Sprintf("invalid valueType %q for partition %q", b.ValueType, name),
			})
			continue
		}
		if vt == store.PartitionValueConstant && strings.TrimSpace(b.ConstantValue) == "" {
			findings = append(findings, ContractFinding{
				Severity: "ERROR",
				Code:     "MISSING_PARTITION_CONSTANT_VALUE",
				Column:   name,
				Message:  fmt.Sprintf("constantValue is required for CONSTANT partition %q", name),
			})
			continue
		}
		if strings.TrimSpace(b.PartitionType) == "" {
			b.PartitionType = "string"
		}
		if vt != store.PartitionValueConstant && strings.TrimSpace(b.DateFormat) == "" {
			b.DateFormat = "yyyyMMdd"
		}
		b.PartitionName = name
		b.ValueType = vt
		if b.OrdinalNo <= 0 {
			b.OrdinalNo = i + 1
		}
		cleaned = append(cleaned, b)
	}
	return cleaned, findings
}

func buildOrValidatePlanMappings(
	sourceMeta *spi.TableMetadata,
	targetMeta *spi.TableMetadata,
	requested []store.ColumnMapping,
	targetDialect string,
	schemaMode string,
	hiveTypeMap map[string]string,
) ([]store.ColumnMapping, []ContractFinding) {
	srcByKey := make(map[string]spi.ColumnMetadata, len(sourceMeta.Columns))
	for _, sc := range sourceMeta.Columns {
		srcByKey[strings.ToLower(strings.TrimSpace(sc.Name))] = sc
	}

	targetByKey := make(map[string]spi.ColumnMetadata)
	if targetMeta != nil {
		for _, tc := range targetMeta.Columns {
			targetByKey[strings.ToLower(strings.TrimSpace(tc.Name))] = tc
		}
	}

	// No explicit mappings provided -> build default 1-to-1 mappings from source columns.
	if len(requested) == 0 {
		mappings := make([]store.ColumnMapping, 0, len(sourceMeta.Columns))
		for i, sc := range sourceMeta.Columns {
			targetCol := sc.Name
			targetType := MapTargetTypeWithDict(sc, targetDialect, hiveTypeMap)
			if schemaMode == store.SchemaModeExternal {
				if tc, ok := targetByKey[strings.ToLower(strings.TrimSpace(sc.Name))]; ok {
					targetCol = tc.Name
					if strings.TrimSpace(tc.RawType) != "" {
						targetType = tc.RawType
					}
				}
			}
			mappings = append(mappings, store.ColumnMapping{
				OrdinalNo:     i + 1,
				SourceColumn:  sc.Name,
				TargetColumn:  targetCol,
				SourceType:    sc.RawType,
				CanonicalType: sc.CanonicalType,
				TargetType:    targetType,
				Nullable:      sc.Nullable,
				PrimaryKey:    sc.PrimaryKey,
				Length:        sc.Length,
				Precision:     sc.Precision,
				Scale:         sc.Scale,
				Comment:       sc.Comment,
				SourceActive:  true,
			})
		}
		return mappings, nil
	}

	// Explicit mappings provided -> validate strict 1-to-1 coverage of active source columns.
	var findings []ContractFinding
	seenSrc := make(map[string]bool, len(requested))
	seenDst := make(map[string]bool, len(requested))
	cleaned := make([]store.ColumnMapping, 0, len(requested))

	for i, m := range requested {
		srcName := strings.TrimSpace(m.SourceColumn)
		dstName := strings.TrimSpace(m.TargetColumn)
		if srcName == "" || dstName == "" {
			findings = append(findings, ContractFinding{
				Severity: "ERROR",
				Code:     "INVALID_COLUMN_MAPPING",
				Message:  fmt.Sprintf("mapping[%d]: sourceColumn and targetColumn are required", i),
			})
			continue
		}
		srcKey := strings.ToLower(srcName)
		dstKey := strings.ToLower(dstName)
		sc, exists := srcByKey[srcKey]
		if !exists {
			findings = append(findings, ContractFinding{
				Severity: "ERROR",
				Code:     "UNKNOWN_SOURCE_COLUMN",
				Column:   srcName,
				Message:  fmt.Sprintf("source column %q does not exist in source table", srcName),
			})
			continue
		}
		if seenSrc[srcKey] {
			findings = append(findings, ContractFinding{
				Severity: "ERROR",
				Code:     "DUPLICATE_SOURCE_COLUMN",
				Column:   srcName,
				Message:  fmt.Sprintf("source column %q is mapped more than once", srcName),
			})
			continue
		}
		if seenDst[dstKey] {
			findings = append(findings, ContractFinding{
				Severity: "ERROR",
				Code:     "DUPLICATE_TARGET_COLUMN",
				Column:   dstName,
				Message:  fmt.Sprintf("target column %q is mapped more than once", dstName),
			})
			continue
		}
		seenSrc[srcKey] = true
		seenDst[dstKey] = true

		targetType := strings.TrimSpace(m.TargetType)
		if targetType == "" {
			targetType = MapTargetTypeWithDict(sc, targetDialect, hiveTypeMap)
		}
		ord := m.OrdinalNo
		if ord <= 0 {
			ord = i + 1
		}
		cleaned = append(cleaned, store.ColumnMapping{
			OrdinalNo:     ord,
			SourceColumn:  sc.Name,
			TargetColumn:  dstName,
			SourceType:    sc.RawType,
			CanonicalType: sc.CanonicalType,
			TargetType:    targetType,
			Nullable:      sc.Nullable,
			PrimaryKey:    sc.PrimaryKey,
			Length:        sc.Length,
			Precision:     sc.Precision,
			Scale:         sc.Scale,
			Comment:       sc.Comment,
			SourceActive:  true,
		})
	}

	for _, sc := range sourceMeta.Columns {
		if !seenSrc[strings.ToLower(strings.TrimSpace(sc.Name))] {
			findings = append(findings, ContractFinding{
				Severity: "ERROR",
				Code:     "UNMAPPED_SOURCE_COLUMN",
				Column:   sc.Name,
				Message:  fmt.Sprintf("active source column %q must be mapped 1-to-1 to a target column", sc.Name),
			})
		}
	}

	return cleaned, findings
}

func firstErrorCodeAndMessage(findings []ContractFinding) (string, string) {
	for _, f := range findings {
		if f.Severity == "ERROR" {
			return f.Code, f.Message
		}
	}
	return "", ""
}

func firstErrorMessage(findings []ContractFinding, fallback string) string {
	for _, f := range findings {
		if f.Severity == "ERROR" && strings.TrimSpace(f.Message) != "" {
			return f.Message
		}
	}
	return fallback
}
