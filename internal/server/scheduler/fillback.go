package scheduler

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
)

// FillbackRequest submits a backfill batch for one or more collections across
// explicit dates or an inclusive [StartDate, EndDate] range (YYYY-MM-DD).
type FillbackRequest struct {
	CollectionIDs []string `json:"collectionIds"`
	Dates         []string `json:"dates,omitempty"`
	StartDate     string   `json:"startDate,omitempty"`
	EndDate       string   `json:"endDate,omitempty"`
	Submitter     string   `json:"submitter,omitempty"`
}

// FillbackCounts aggregates item statuses within a batch.
type FillbackCounts struct {
	Total     int `json:"total"`
	Pending   int `json:"pending"`
	Running   int `json:"running"`
	Succeeded int `json:"succeeded"`
	Failed    int `json:"failed"`
	Cancelled int `json:"cancelled"`
	Skipped   int `json:"skipped"`
}

// FillbackDetail is the full status view of a FillbackBatch.
type FillbackDetail struct {
	Batch  store.FillbackBatch  `json:"batch"`
	State  string               `json:"state"`
	Counts FillbackCounts       `json:"counts"`
	Items  []store.FillbackItem `json:"items"`
}

// ExpandFillbackDates normalizes explicit dates or an inclusive date range into
// sorted, deduplicated YYYY-MM-DD strings.
func ExpandFillbackDates(dates []string, startDate, endDate string) ([]string, error) {
	seen := make(map[string]struct{})
	var out []string

	addDate := func(raw string) error {
		s := strings.TrimSpace(raw)
		if s == "" {
			return nil
		}
		t, err := time.Parse("2006-01-02", s)
		if err != nil {
			return fmt.Errorf("invalid date %q (expected YYYY-MM-DD)", s)
		}
		norm := t.Format("2006-01-02")
		if _, ok := seen[norm]; !ok {
			seen[norm] = struct{}{}
			out = append(out, norm)
		}
		return nil
	}

	if len(dates) > 0 {
		for _, d := range dates {
			if err := addDate(d); err != nil {
				return nil, err
			}
		}
	} else if strings.TrimSpace(startDate) != "" || strings.TrimSpace(endDate) != "" {
		st, err := time.Parse("2006-01-02", strings.TrimSpace(startDate))
		if err != nil {
			return nil, fmt.Errorf("invalid startDate %q (expected YYYY-MM-DD)", startDate)
		}
		et, err := time.Parse("2006-01-02", strings.TrimSpace(endDate))
		if err != nil {
			return nil, fmt.Errorf("invalid endDate %q (expected YYYY-MM-DD)", endDate)
		}
		if st.After(et) {
			return nil, errors.New("startDate must be on or before endDate")
		}
		days := int(et.Sub(st).Hours()/24) + 1
		if days > 366 {
			return nil, fmt.Errorf("date range too large (%d days; max 366)", days)
		}
		for cur := st; !cur.After(et); cur = cur.AddDate(0, 0, 1) {
			_ = addDate(cur.Format("2006-01-02"))
		}
	}

	if len(out) == 0 {
		return nil, errors.New("at least one date or startDate/endDate range is required")
	}
	sort.Strings(out)
	return out, nil
}

// SubmitFillback validates and persists a FillbackBatch and immediately attempts
// to dispatch pending items onto available workers.
func (s *Scheduler) SubmitFillback(ctx context.Context, req FillbackRequest) (*FillbackDetail, error) {
	if len(req.CollectionIDs) == 0 {
		return nil, errors.New("collectionIds is required")
	}
	dates, err := ExpandFillbackDates(req.Dates, req.StartDate, req.EndDate)
	if err != nil {
		return nil, err
	}

	// Deduplicate collectionIds while preserving order.
	seenCol := make(map[string]struct{})
	colIDs := make([]string, 0, len(req.CollectionIDs))
	for _, id := range req.CollectionIDs {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		if _, ok := seenCol[id]; !ok {
			seenCol[id] = struct{}{}
			colIDs = append(colIDs, id)
		}
	}
	if len(colIDs) == 0 {
		return nil, errors.New("collectionIds is required")
	}

	now := time.Now().UnixMilli()
	batchID := "fb-" + newID()
	items := make([]store.FillbackItem, 0, len(colIDs)*len(dates))
	skipped := 0

	for _, colID := range colIDs {
		col, err := s.store.GetCollection(ctx, colID)
		skipReason := ""
		colName := colID
		if errors.Is(err, store.ErrNotFound) {
			skipReason = "collection not found"
		} else if err != nil {
			return nil, err
		} else {
			colName = col.Name
			if col.RetiredAt > 0 {
				skipReason = "collection is retired"
			}
		}

		for _, d := range dates {
			it := store.FillbackItem{
				ID:             "fbi-" + newID(),
				BatchID:        batchID,
				CollectionID:   colID,
				CollectionName: colName,
				BizDate:        d,
				Status:         store.FillbackStatusPending,
				CreatedAt:      now,
			}
			if skipReason != "" {
				it.Status = store.FillbackStatusSkipped
				it.SkipReason = skipReason
				it.FinishedAt = now
				skipped++
			}
			items = append(items, it)
		}
	}

	batch := &store.FillbackBatch{
		ID:            batchID,
		Submitter:     strings.TrimSpace(req.Submitter),
		Dates:         dates,
		CollectionIDs: colIDs,
		TotalItems:    len(items),
		SkippedCount:  skipped,
		CreatedAt:     now,
	}
	if err := s.store.CreateFillbackBatch(ctx, batch, items); err != nil {
		return nil, err
	}

	// Dispatch as many items as worker slots and source concurrency allow.
	s.ProcessPendingFillbacks(ctx)
	return s.GetFillbackDetail(ctx, batchID)
}

// ProcessPendingFillbacks attempts to dispatch queued fillback items whenever
// worker capacity and per-source concurrency permit.
func (s *Scheduler) ProcessPendingFillbacks(ctx context.Context) int {
	s.fillbackMu.Lock()
	defer s.fillbackMu.Unlock()

	pending, err := s.store.ListPendingFillbackItems(ctx, 50)
	if err != nil || len(pending) == 0 {
		return 0
	}

	dispatched := 0
	for i := range pending {
		it := pending[i]
		ex, err := s.TriggerCollection(ctx, it.CollectionID, store.TriggerFillback, it.BizDate, it.BatchID, nil)
		if err != nil {
			// If workers are temporarily full or source concurrency cap is hit,
			// keep item pending for the next tick/completion.
			if isRetryableDispatchError(err) {
				continue
			}
			it.Status = store.FillbackStatusFailed
			it.ErrorMessage = err.Error()
			it.FinishedAt = time.Now().UnixMilli()
			_ = s.store.UpdateFillbackItem(ctx, &it)
			continue
		}

		it.Status = store.FillbackStatusRunning
		it.ExecutionID = ex.ID
		it.StartedAt = time.Now().UnixMilli()
		_ = s.store.UpdateFillbackItem(ctx, &it)
		if s.logger != nil {
			s.logger.Printf("INFO: fillback dispatched batch=%s collection=%s bizDate=%s exec=%s",
				it.BatchID, it.CollectionID, it.BizDate, ex.ID)
		}
		dispatched++
	}
	return dispatched
}

// GetFillbackDetail returns a batch together with its items and computed counts.
func (s *Scheduler) GetFillbackDetail(ctx context.Context, batchID string) (*FillbackDetail, error) {
	batch, err := s.store.GetFillbackBatch(ctx, batchID)
	if err != nil {
		return nil, err
	}
	items, err := s.store.ListFillbackItems(ctx, batchID)
	if err != nil {
		return nil, err
	}

	counts := FillbackCounts{Total: len(items)}
	for _, it := range items {
		switch it.Status {
		case store.FillbackStatusPending:
			counts.Pending++
		case store.FillbackStatusQueued, store.FillbackStatusRunning:
			counts.Running++
		case store.FillbackStatusSucceeded:
			counts.Succeeded++
		case store.FillbackStatusFailed:
			counts.Failed++
		case store.FillbackStatusCancelled:
			counts.Cancelled++
		case store.FillbackStatusSkipped:
			counts.Skipped++
		}
	}

	return &FillbackDetail{
		Batch:  *batch,
		State:  computeFillbackState(counts),
		Counts: counts,
		Items:  items,
	}, nil
}

// CancelFillbackBatch cancels all pending and running items in batchID.
func (s *Scheduler) CancelFillbackBatch(ctx context.Context, batchID string) (*FillbackDetail, error) {
	if _, err := s.store.GetFillbackBatch(ctx, batchID); err != nil {
		return nil, err
	}
	items, err := s.store.ListFillbackItems(ctx, batchID)
	if err != nil {
		return nil, err
	}

	now := time.Now().UnixMilli()
	for i := range items {
		it := items[i]
		switch it.Status {
		case store.FillbackStatusPending:
			it.Status = store.FillbackStatusCancelled
			it.FinishedAt = now
			_ = s.store.UpdateFillbackItem(ctx, &it)
		case store.FillbackStatusQueued, store.FillbackStatusRunning:
			if it.ExecutionID != "" {
				_, _ = s.CancelExecution(ctx, it.ExecutionID)
			}
		}
	}
	return s.GetFillbackDetail(ctx, batchID)
}

func computeFillbackState(c FillbackCounts) string {
	if c.Total == 0 || c.Skipped == c.Total {
		return "SKIPPED"
	}
	if c.Running > 0 {
		return "RUNNING"
	}
	if c.Pending > 0 {
		if c.Succeeded > 0 || c.Failed > 0 || c.Cancelled > 0 {
			return "RUNNING"
		}
		return "PENDING"
	}
	activeTotal := c.Total - c.Skipped
	if c.Succeeded == activeTotal {
		return "COMPLETED"
	}
	if c.Cancelled == activeTotal {
		return "CANCELLED"
	}
	if c.Succeeded > 0 {
		return "PARTIAL_SUCCESS"
	}
	if c.Failed > 0 {
		return "FAILED"
	}
	return "CANCELLED"
}

func isRetryableDispatchError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "no connected workers") ||
		strings.Contains(msg, "full capacity") ||
		strings.Contains(msg, "no available worker") ||
		strings.Contains(msg, "max concurrency")
}
