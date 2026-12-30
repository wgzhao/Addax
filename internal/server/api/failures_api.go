package api

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/wgzhao/addax/internal/server/store"
)

func parseFailureFilter(r *http.Request) store.FailureFilter {
	q := r.URL.Query()
	sinceMs, _ := strconv.ParseInt(q.Get("sinceMs"), 10, 64)
	untilMs, _ := strconv.ParseInt(q.Get("untilMs"), 10, 64)
	limit, _ := strconv.Atoi(q.Get("limit"))
	return store.FailureFilter{
		SourceID:     q.Get("sourceId"),
		CollectionID: q.Get("collectionId"),
		Stage:        q.Get("stage"),
		Category:     q.Get("category"),
		Fingerprint:  q.Get("fingerprint"),
		Query:        q.Get("q"),
		SinceMs:      sinceMs,
		UntilMs:      untilMs,
		Limit:        limit,
	}
}

func (s *Server) handleListFailures(w http.ResponseWriter, r *http.Request) {
	items, err := s.store.ListFailureFacts(r.Context(), parseFailureFilter(r))
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"failures": items})
}

func (s *Server) handleAggregateFailures(w http.ResponseWriter, r *http.Request) {
	items, err := s.store.AggregateFailureFacts(r.Context(), parseFailureFilter(r))
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"aggregates": items})
}

func (s *Server) handleGetFailure(w http.ResponseWriter, r *http.Request) {
	f, err := s.store.GetFailureFact(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "failure fact not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, f)
}
