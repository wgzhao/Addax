package api

import (
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
)

func (s *Server) handleSubmitFillback(w http.ResponseWriter, r *http.Request) {
	var req scheduler.FillbackRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if s.opts.AuthEnabled {
		checked := make(map[string]bool)
		for _, colID := range req.CollectionIDs {
			col, err := s.store.GetCollection(r.Context(), strings.TrimSpace(colID))
			if err != nil {
				continue
			}
			if !checked[col.SourceID] {
				if !s.requireSourceOperate(w, r, col.SourceID) {
					return
				}
				checked[col.SourceID] = true
			}
		}
	}
	if strings.TrimSpace(req.Submitter) == "" {
		if p := principalFromContext(r.Context()); p != nil {
			req.Submitter = p.Username
		}
	}
	detail, err := s.scheduler.SubmitFillback(r.Context(), req)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	s.recordAudit(r, "fillback.submit", "fillback", detail.Batch.ID, "", store.AuditOutcomeSuccess, map[string]any{"collectionIds": req.CollectionIDs})
	writeJSON(w, http.StatusAccepted, detail)
}

func (s *Server) handleListFillbacks(w http.ResponseWriter, r *http.Request) {
	colID := strings.TrimSpace(r.URL.Query().Get("collectionId"))
	paged, page, pageSize, err := s.parsePageParams(r, "fillbacks.list", defaultListPageSize, maxListPageSize)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if !paged {
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		batches, err := s.store.ListFillbackBatches(r.Context(), colID, limit)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"batches": batches})
		return
	}
	batches, total, err := s.store.ListFillbackBatchesPage(r.Context(), colID, page, pageSize)
	if err != nil {
		s.logf("ERROR: fillbacks.list paged failed (page=%d pageSize=%d): %v", page, pageSize, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"batches":    batches,
		"page":       page,
		"pageSize":   pageSize,
		"total":      total,
		"totalPages": calcTotalPages(total, pageSize),
	})
}

func (s *Server) handleGetFillback(w http.ResponseWriter, r *http.Request) {
	detail, err := s.scheduler.GetFillbackDetail(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "fillback batch not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

func (s *Server) handleCancelFillback(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if s.opts.AuthEnabled {
		if batch, err := s.store.GetFillbackBatch(r.Context(), id); err == nil {
			checked := make(map[string]bool)
			for _, colID := range batch.CollectionIDs {
				col, cerr := s.store.GetCollection(r.Context(), colID)
				if cerr != nil {
					continue
				}
				if !checked[col.SourceID] {
					if !s.requireSourceOperate(w, r, col.SourceID) {
						return
					}
					checked[col.SourceID] = true
				}
			}
		}
	}
	detail, err := s.scheduler.CancelFillbackBatch(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "fillback batch not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.recordAudit(r, "fillback.cancel", "fillback", id, "", store.AuditOutcomeSuccess, nil)
	writeJSON(w, http.StatusOK, detail)
}
