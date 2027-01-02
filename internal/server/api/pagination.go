package api

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/wgzhao/addax/internal/server/store"
)

const (
	defaultListPageSize = 20
	maxListPageSize     = 200
)

func (s *Server) parsePageParams(r *http.Request, scope string, defaultSize, maxSize int) (paged bool, page, pageSize int, err error) {
	q := r.URL.Query()
	rawPage := strings.TrimSpace(q.Get("page"))
	rawPageSize := strings.TrimSpace(q.Get("pageSize"))
	if rawPage == "" && rawPageSize == "" {
		return false, 0, defaultSize, nil
	}
	page = 0
	pageSize = defaultSize
	if rawPage != "" {
		v, convErr := strconv.Atoi(rawPage)
		if convErr != nil || v < 0 {
			s.logf("WARN: %s invalid page=%q", scope, rawPage)
			return true, 0, 0, fmt.Errorf("invalid page %q (expected non-negative integer)", rawPage)
		}
		page = v
	}
	if rawPageSize != "" {
		v, convErr := strconv.Atoi(rawPageSize)
		if convErr != nil || v <= 0 {
			s.logf("WARN: %s invalid pageSize=%q", scope, rawPageSize)
			return true, 0, 0, fmt.Errorf("invalid pageSize %q (expected positive integer)", rawPageSize)
		}
		if v > maxSize {
			s.logf("WARN: %s clamping pageSize=%d to max=%d", scope, v, maxSize)
			pageSize = maxSize
		} else {
			pageSize = v
		}
	}
	return true, page, pageSize, nil
}

func calcTotalPages(total int64, pageSize int) int {
	if pageSize <= 0 || total <= 0 {
		return 0
	}
	return int((total + int64(pageSize) - 1) / int64(pageSize))
}

func (s *Server) enrichExecutionsSourceID(ctx context.Context, items []store.Execution) {
	if len(items) == 0 {
		return
	}
	ids := make([]string, 0, len(items))
	for i := range items {
		if items[i].CollectionID != "" && items[i].SourceID == "" {
			ids = append(ids, items[i].CollectionID)
		}
	}
	if len(ids) == 0 {
		return
	}
	sourceMap, err := s.store.GetCollectionSourceIDs(ctx, ids)
	if err != nil {
		// Leave SourceID empty on lookup failure so RBAC fails closed.
		s.logf("WARN: execution sourceId lookup failed: %v", err)
		return
	}
	for i := range items {
		if items[i].SourceID == "" && items[i].CollectionID != "" {
			items[i].SourceID = sourceMap[items[i].CollectionID]
		}
	}
}
