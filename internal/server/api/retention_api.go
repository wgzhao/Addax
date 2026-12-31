package api

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
)

type cleanupResponse struct {
	Matched  int64  `json:"matched"`
	Deleted  int64  `json:"deleted"`
	DryRun   bool   `json:"dryRun"`
	Before   string `json:"before"`
	CutoffMs int64  `json:"cutoffMs"`
}

func (s *Server) businessLocation(r *http.Request) *time.Location {
	if s.scheduler != nil && s.scheduler.Calendar() != nil {
		return s.scheduler.Calendar().Location(r.Context())
	}
	return time.UTC
}

func parseCleanupBeforeDate(raw string, loc *time.Location) (string, int64, error) {
	dateStr := strings.TrimSpace(raw)
	if dateStr == "" {
		return "", 0, errors.New("before date is required (YYYY-MM-DD)")
	}
	t, err := time.ParseInLocation("2006-01-02", dateStr, loc)
	if err != nil {
		return "", 0, fmt.Errorf("invalid before date %q (expected YYYY-MM-DD)", dateStr)
	}
	cutoffMs := t.UnixMilli()
	if cutoffMs <= 0 {
		return "", 0, fmt.Errorf("before date %q must be after 1970-01-01", dateStr)
	}
	return dateStr, cutoffMs, nil
}

// handleCleanupExecutionLogs removes raw execution log chunks strictly before
// the given business-timezone date. Executions and failure facts are untouched.
func (s *Server) handleCleanupExecutionLogs(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	var req struct {
		Before string `json:"before"`
		DryRun bool   `json:"dryRun"`
	}
	if r.Body != nil {
		if err := decodeJSON(r, &req); err != nil && !errors.Is(err, io.EOF) {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	if strings.TrimSpace(req.Before) == "" {
		req.Before = r.URL.Query().Get("before")
	}
	if !req.DryRun {
		if raw := strings.TrimSpace(r.URL.Query().Get("dryRun")); raw != "" {
			parsed, err := strconv.ParseBool(raw)
			if err != nil {
				writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid dryRun value %q (expected boolean)", raw))
				return
			}
			req.DryRun = parsed
		}
	}

	beforeStr, cutoffMs, err := parseCleanupBeforeDate(req.Before, s.businessLocation(r))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	matched, deleted, err := s.store.CleanupExecutionLogs(r.Context(), cutoffMs, req.DryRun)
	if err != nil {
		s.logf("ERROR: execution log cleanup failed (before=%s, dryRun=%v, matched=%d, deleted=%d): %v",
			beforeStr, req.DryRun, matched, deleted, err)
		if !req.DryRun {
			s.recordAudit(r, "execution_logs.cleanup", "execution_log", beforeStr, "", store.AuditOutcomeFailed, map[string]any{
				"before":   beforeStr,
				"cutoffMs": cutoffMs,
				"matched":  matched,
				"deleted":  deleted,
				"error":    err.Error(),
			})
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	if req.DryRun {
		s.logf("INFO: execution log cleanup preview before=%s matched=%d", beforeStr, matched)
	} else {
		s.logf("INFO: execution log cleanup completed before=%s matched=%d deleted=%d actor=%s",
			beforeStr, matched, deleted, s.actorName(r))
		s.recordAudit(r, "execution_logs.cleanup", "execution_log", beforeStr, "", store.AuditOutcomeSuccess, map[string]any{
			"before":   beforeStr,
			"cutoffMs": cutoffMs,
			"matched":  matched,
			"deleted":  deleted,
		})
	}
	writeJSON(w, http.StatusOK, cleanupResponse{
		Matched:  matched,
		Deleted:  deleted,
		DryRun:   req.DryRun,
		Before:   beforeStr,
		CutoffMs: cutoffMs,
	})
}

// handleCleanupFailures removes failure facts strictly before the given
// business-timezone date (optionally filtered by collection, source, or stage).
// Raw execution logs and execution rows are untouched.
func (s *Server) handleCleanupFailures(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	var req struct {
		Before       string `json:"before"`
		CollectionID string `json:"collectionId"`
		SourceID     string `json:"sourceId"`
		Stage        string `json:"stage"`
		DryRun       bool   `json:"dryRun"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	beforeStr, cutoffMs, err := parseCleanupBeforeDate(req.Before, s.businessLocation(r))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	req.CollectionID = strings.TrimSpace(req.CollectionID)
	req.SourceID = strings.TrimSpace(req.SourceID)
	req.Stage = strings.ToUpper(strings.TrimSpace(req.Stage))

	filter := store.FailureCleanupFilter{
		BeforeMs:     cutoffMs,
		CollectionID: req.CollectionID,
		SourceID:     req.SourceID,
		Stage:        req.Stage,
	}
	matched, deleted, err := s.store.CleanupFailureFacts(r.Context(), filter, req.DryRun)
	if err != nil {
		s.logf("ERROR: failure fact cleanup failed (before=%s, sourceId=%s, collectionId=%s, stage=%s, dryRun=%v, matched=%d, deleted=%d): %v",
			beforeStr, req.SourceID, req.CollectionID, req.Stage, req.DryRun, matched, deleted, err)
		if !req.DryRun {
			s.recordAudit(r, "failure_facts.cleanup", "failure_fact", beforeStr, req.SourceID, store.AuditOutcomeFailed, map[string]any{
				"before":       beforeStr,
				"cutoffMs":     cutoffMs,
				"collectionId": req.CollectionID,
				"sourceId":     req.SourceID,
				"stage":        req.Stage,
				"matched":      matched,
				"deleted":      deleted,
				"error":        err.Error(),
			})
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	if req.DryRun {
		s.logf("INFO: failure fact cleanup preview before=%s sourceId=%s collectionId=%s stage=%s matched=%d",
			beforeStr, req.SourceID, req.CollectionID, req.Stage, matched)
	} else {
		s.logf("INFO: failure fact cleanup completed before=%s sourceId=%s collectionId=%s stage=%s matched=%d deleted=%d actor=%s",
			beforeStr, req.SourceID, req.CollectionID, req.Stage, matched, deleted, s.actorName(r))
		s.recordAudit(r, "failure_facts.cleanup", "failure_fact", beforeStr, req.SourceID, store.AuditOutcomeSuccess, map[string]any{
			"before":       beforeStr,
			"cutoffMs":     cutoffMs,
			"collectionId": req.CollectionID,
			"sourceId":     req.SourceID,
			"stage":        req.Stage,
			"matched":      matched,
			"deleted":      deleted,
		})
	}
	writeJSON(w, http.StatusOK, cleanupResponse{
		Matched:  matched,
		Deleted:  deleted,
		DryRun:   req.DryRun,
		Before:   beforeStr,
		CutoffMs: cutoffMs,
	})
}
