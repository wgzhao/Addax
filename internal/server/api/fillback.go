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
	detail, err := s.scheduler.SubmitFillback(r.Context(), req)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, detail)
}

func (s *Server) handleListFillbacks(w http.ResponseWriter, r *http.Request) {
	colID := strings.TrimSpace(r.URL.Query().Get("collectionId"))
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	batches, err := s.store.ListFillbackBatches(r.Context(), colID, limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"batches": batches})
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
	detail, err := s.scheduler.CancelFillbackBatch(r.Context(), r.PathValue("id"))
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
