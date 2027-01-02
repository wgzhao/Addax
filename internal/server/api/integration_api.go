package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/workerproto"
)

const (
	maxIntegrationTables = 200

	integrationStatusCompleted  = "COMPLETED"
	integrationStatusRunning    = "RUNNING"
	integrationStatusFailed     = "FAILED"
	integrationStatusPending    = "PENDING"
	integrationStatusWaitSchema = "WAIT_SCHEMA"
	integrationStatusPaused     = "PAUSED"
	integrationStatusRetired    = "RETIRED"
	integrationStatusNotFound   = "NOT_FOUND"
	integrationStatusAmbiguous  = "AMBIGUOUS"
)

type integrationStatusRequest struct {
	Tables   []string `json:"tables"`
	BizDate  string   `json:"bizDate,omitempty"`
	MatchBy  string   `json:"matchBy,omitempty"`
	TargetID string   `json:"targetId,omitempty"`
	SourceID string   `json:"sourceId,omitempty"`
}

type integrationStatusCandidate struct {
	CollectionID string `json:"collectionId"`
	Name         string `json:"name"`
	SourceTable  string `json:"sourceTable"`
	TargetTable  string `json:"targetTable"`
}

type integrationStatusItem struct {
	Input        string                       `json:"input"`
	CollectionID string                       `json:"collectionId,omitempty"`
	TargetTable  string                       `json:"targetTable,omitempty"`
	SourceTable  string                       `json:"sourceTable,omitempty"`
	BizDate      string                       `json:"bizDate"`
	Ready        bool                         `json:"ready"`
	Status       string                       `json:"status"`
	RawStatus    string                       `json:"rawStatus,omitempty"`
	FinishedAt   int64                        `json:"finishedAt"`
	Candidates   []integrationStatusCandidate `json:"candidates,omitempty"`
}

type integrationStatusSummary struct {
	Total      int `json:"total"`
	Completed  int `json:"completed"`
	Pending    int `json:"pending"`
	Running    int `json:"running"`
	Failed     int `json:"failed"`
	WaitSchema int `json:"waitSchema,omitempty"`
	Paused     int `json:"paused,omitempty"`
	Retired    int `json:"retired,omitempty"`
	NotFound   int `json:"notFound"`
	Ambiguous  int `json:"ambiguous"`
}

type integrationStatusResponse struct {
	BizDate   string                   `json:"bizDate"`
	CheckedAt int64                    `json:"checkedAt"`
	AllReady  bool                     `json:"allReady"`
	Summary   integrationStatusSummary `json:"summary"`
	Items     []integrationStatusItem  `json:"items"`
}

func (s *Server) handleIntegrationCollectionStatusGet(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var tables []string
	for _, raw := range q["tables"] {
		for _, part := range strings.Split(raw, ",") {
			if t := strings.TrimSpace(part); t != "" {
				tables = append(tables, t)
			}
		}
	}
	req := integrationStatusRequest{
		Tables:   tables,
		BizDate:  strings.TrimSpace(q.Get("bizDate")),
		MatchBy:  strings.TrimSpace(q.Get("matchBy")),
		TargetID: strings.TrimSpace(q.Get("targetId")),
		SourceID: strings.TrimSpace(q.Get("sourceId")),
	}
	s.serveIntegrationCollectionStatus(w, r, req)
}

func (s *Server) handleIntegrationCollectionStatusPost(w http.ResponseWriter, r *http.Request) {
	var req integrationStatusRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	s.serveIntegrationCollectionStatus(w, r, req)
}

func (s *Server) serveIntegrationCollectionStatus(w http.ResponseWriter, r *http.Request, req integrationStatusRequest) {
	tables := dedupeTrimmed(req.Tables)
	if len(tables) == 0 {
		writeError(w, http.StatusBadRequest, "tables must contain at least one entry")
		return
	}
	if len(tables) > maxIntegrationTables {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("tables exceeds maximum batch size of %d", maxIntegrationTables))
		return
	}

	matchBy := strings.ToLower(strings.TrimSpace(req.MatchBy))
	if matchBy == "" {
		matchBy = "target"
	}
	switch matchBy {
	case "target", "source", "id", "auto":
	default:
		writeError(w, http.StatusBadRequest, "matchBy must be one of: target, source, id, auto")
		return
	}

	ctx := r.Context()
	now := time.Now()
	explicitBizDate := strings.TrimSpace(req.BizDate)
	bizDate := explicitBizDate
	if bizDate != "" {
		if _, err := time.Parse("2006-01-02", bizDate); err != nil {
			writeError(w, http.StatusBadRequest, "bizDate must use YYYY-MM-DD format")
			return
		}
	} else {
		bizDate = s.scheduler.Calendar().GlobalBizDate(ctx, now)
	}

	cols, err := s.store.ListCollections(ctx, store.CollectionFilter{
		Scope:    "all",
		TargetID: strings.TrimSpace(req.TargetID),
		SourceID: strings.TrimSpace(req.SourceID),
	})
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("list collections: %v", err))
		return
	}

	matched := make([][]store.Collection, len(tables))
	colIDSet := make(map[string]struct{})
	var colIDs []string
	for i, input := range tables {
		hits := matchIntegrationCollections(cols, input, matchBy)
		matched[i] = hits
		if len(hits) == 1 {
			id := hits[0].ID
			if _, seen := colIDSet[id]; !seen {
				colIDSet[id] = struct{}{}
				colIDs = append(colIDs, id)
			}
		}
	}

	execsByCol := make(map[string][]store.Execution)
	if len(colIDs) > 0 {
		execs, err := s.store.ListExecutionsByCollectionsAndBizDate(ctx, colIDs, bizDate)
		if err != nil {
			writeError(w, http.StatusInternalServerError, fmt.Sprintf("list executions: %v", err))
			return
		}
		for _, ex := range execs {
			execsByCol[ex.CollectionID] = append(execsByCol[ex.CollectionID], ex)
		}
	}

	items := make([]integrationStatusItem, 0, len(tables))
	summary := integrationStatusSummary{Total: len(tables)}
	allReady := true

	for i, input := range tables {
		hits := matched[i]
		if len(hits) == 0 {
			summary.NotFound++
			allReady = false
			items = append(items, integrationStatusItem{
				Input:   input,
				BizDate: bizDate,
				Ready:   false,
				Status:  integrationStatusNotFound,
			})
			continue
		}
		if len(hits) > 1 {
			summary.Ambiguous++
			allReady = false
			cands := make([]integrationStatusCandidate, 0, len(hits))
			for _, h := range hits {
				cands = append(cands, integrationStatusCandidate{
					CollectionID: h.ID,
					Name:         h.Name,
					SourceTable:  qualifyTable(h.SourceSchema, h.SourceTable),
					TargetTable:  qualifyTable(h.TargetSchema, h.TargetTable),
				})
			}
			items = append(items, integrationStatusItem{
				Input:      input,
				BizDate:    bizDate,
				Ready:      false,
				Status:     integrationStatusAmbiguous,
				Candidates: cands,
			})
			continue
		}

		col := hits[0]
		item := evaluateIntegrationStatus(col, execsByCol[col.ID], bizDate, explicitBizDate != "")
		item.Input = input
		items = append(items, item)
		if !item.Ready {
			allReady = false
		}
		switch item.Status {
		case integrationStatusCompleted:
			summary.Completed++
		case integrationStatusRunning:
			summary.Running++
		case integrationStatusFailed:
			summary.Failed++
		case integrationStatusWaitSchema:
			summary.WaitSchema++
		case integrationStatusPaused:
			summary.Paused++
		case integrationStatusRetired:
			summary.Retired++
		default:
			summary.Pending++
		}
	}

	writeJSON(w, http.StatusOK, integrationStatusResponse{
		BizDate:   bizDate,
		CheckedAt: now.UnixMilli(),
		AllReady:  allReady,
		Summary:   summary,
		Items:     items,
	})
}

func evaluateIntegrationStatus(col store.Collection, execs []store.Execution, bizDate string, explicitBizDate bool) integrationStatusItem {
	item := integrationStatusItem{
		CollectionID: col.ID,
		TargetTable:  qualifyTable(col.TargetSchema, col.TargetTable),
		SourceTable:  qualifyTable(col.SourceSchema, col.SourceTable),
		BizDate:      bizDate,
		RawStatus:    col.CollectionStatus,
	}

	if col.RetiredAt > 0 {
		item.Status = integrationStatusRetired
		return item
	}
	if col.Paused {
		item.Status = integrationStatusPaused
		return item
	}

	if explicitBizDate {
		var hasActive bool
		var latestFailedAt int64
		for _, ex := range execs {
			switch ex.Status {
			case workerproto.StatusSucceeded:
				item.Status = integrationStatusCompleted
				item.Ready = true
				item.FinishedAt = ex.FinishedAt
				return item
			case workerproto.StatusPending, workerproto.StatusDispatched, workerproto.StatusRunning:
				hasActive = true
			case workerproto.StatusFailed:
				if latestFailedAt == 0 {
					latestFailedAt = ex.FinishedAt
				}
			}
		}
		if hasActive {
			item.Status = integrationStatusRunning
			return item
		}
		if len(execs) > 0 && execs[0].Status == workerproto.StatusFailed {
			item.Status = integrationStatusFailed
			item.FinishedAt = latestFailedAt
			return item
		}
		item.Status = integrationStatusPending
		return item
	}

	// Current cycle mode: combine live collection_status with active/finished
	// executions for the resolved bizDate.
	switch strings.ToUpper(strings.TrimSpace(col.CollectionStatus)) {
	case store.CollectionStatusCollected:
		item.Status = integrationStatusCompleted
		item.Ready = true
		item.FinishedAt = col.LastFinishedAt
		if item.FinishedAt == 0 {
			for _, ex := range execs {
				if ex.Status == workerproto.StatusSucceeded {
					item.FinishedAt = ex.FinishedAt
					break
				}
			}
		}
		return item
	case store.CollectionStatusWaitSchema:
		item.Status = integrationStatusWaitSchema
		return item
	case store.CollectionStatusRunning:
		item.Status = integrationStatusRunning
		return item
	case store.CollectionStatusFailed:
		item.Status = integrationStatusFailed
		item.FinishedAt = col.LastFinishedAt
		if item.FinishedAt == 0 {
			for _, ex := range execs {
				if ex.Status == workerproto.StatusFailed {
					item.FinishedAt = ex.FinishedAt
					break
				}
			}
		}
		return item
	}

	for _, ex := range execs {
		switch ex.Status {
		case workerproto.StatusPending, workerproto.StatusDispatched, workerproto.StatusRunning:
			item.Status = integrationStatusRunning
			return item
		}
	}
	item.Status = integrationStatusPending
	return item
}

func matchIntegrationCollections(cols []store.Collection, input, matchBy string) []store.Collection {
	needle := strings.ToLower(strings.TrimSpace(input))
	if needle == "" {
		return nil
	}
	hasDot := strings.Contains(needle, ".")

	matchID := func() []store.Collection {
		var out []store.Collection
		for _, c := range cols {
			if strings.ToLower(c.ID) == needle {
				out = append(out, c)
			}
		}
		return out
	}
	matchQualified := func(schemaFn, tableFn func(store.Collection) string) []store.Collection {
		var out []store.Collection
		for _, c := range cols {
			s := strings.ToLower(strings.TrimSpace(schemaFn(c)))
			t := strings.ToLower(strings.TrimSpace(tableFn(c)))
			if hasDot {
				if s != "" && s+"."+t == needle {
					out = append(out, c)
				}
			} else if t == needle {
				out = append(out, c)
			}
		}
		return out
	}
	matchTarget := func() []store.Collection {
		return matchQualified(
			func(c store.Collection) string { return c.TargetSchema },
			func(c store.Collection) string { return c.TargetTable },
		)
	}
	matchSource := func() []store.Collection {
		return matchQualified(
			func(c store.Collection) string { return c.SourceSchema },
			func(c store.Collection) string { return c.SourceTable },
		)
	}
	matchName := func() []store.Collection {
		var out []store.Collection
		for _, c := range cols {
			if strings.ToLower(strings.TrimSpace(c.Name)) == needle {
				out = append(out, c)
			}
		}
		return out
	}

	switch matchBy {
	case "id":
		return matchID()
	case "source":
		return matchSource()
	case "auto":
		if hits := matchID(); len(hits) > 0 {
			return hits
		}
		if hits := matchTarget(); len(hits) > 0 {
			return hits
		}
		if hits := matchSource(); len(hits) > 0 {
			return hits
		}
		return matchName()
	default: // "target"
		return matchTarget()
	}
}

func qualifyTable(schema, table string) string {
	s := strings.TrimSpace(schema)
	t := strings.TrimSpace(table)
	if s == "" {
		return t
	}
	return s + "." + t
}

func dedupeTrimmed(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, raw := range in {
		v := strings.TrimSpace(raw)
		if v == "" {
			continue
		}
		key := strings.ToLower(v)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, v)
	}
	return out
}
