package httpplugin

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

type collectSink struct {
	batches []*columnar.Batch
	rows    int
}

func (c *collectSink) Send(_ context.Context, batch *columnar.Batch) error {
	c.batches = append(c.batches, batch)
	c.rows += batch.NumRows
	return nil
}

func TestHTTPReaderPaginationAndHeaders(t *testing.T) {
	allItems := []map[string]any{
		{"id": 1, "info": map[string]any{"name": "alpha"}, "note": "n1"},
		{"id": 2, "info": map[string]any{"name": "beta"}, "note": nil},
		{"id": 3, "info": map[string]any{"name": "gamma"}, "note": "n3"},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Test-Client") != "addax-unit" {
			http.Error(w, "missing header", http.StatusBadRequest)
			return
		}
		if r.URL.Query().Get("env") != "test" {
			http.Error(w, "missing env", http.StatusBadRequest)
			return
		}
		pageIdx, _ := strconv.Atoi(r.URL.Query().Get("pageIndex"))
		pageSize, _ := strconv.Atoi(r.URL.Query().Get("pageSize"))
		start := (pageIdx - 1) * pageSize
		var slice []map[string]any
		if start < len(allItems) {
			end := min(start+pageSize, len(allItems))
			slice = allItems[start:end]
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{"items": slice},
		})
	}))
	defer srv.Close()

	param, _ := json.Marshal(map[string]any{
		"method":     "GET",
		"connection": map[string]any{"url": srv.URL + "/items"},
		"headers":    map[string]string{"X-Test-Client": "addax-unit"},
		"reqParams":  map[string]any{"env": "test"},
		"isPage":     true,
		"pageParams": map[string]any{
			"pageSize":  map[string]any{"key": "pageSize", "value": 2},
			"pageIndex": map[string]any{"key": "pageIndex", "value": 1},
		},
		"resultKey": "data.items",
		"column":    []string{"$.id", "$.info.name", "$.note"},
	})

	r := &Reader{}
	if err := r.Init(param); err != nil {
		t.Fatalf("Init: %v", err)
	}
	splits, err := r.Plan(1)
	if err != nil || len(splits) != 1 {
		t.Fatalf("Plan: %v", err)
	}
	pool := columnar.NewBoundedPool(r.Schema(), 2, 16)
	sink := &collectSink{}
	if err := r.ReadSplit(context.Background(), splits[0], pool, sink); err != nil {
		t.Fatalf("ReadSplit: %v", err)
	}
	if sink.rows != 3 {
		t.Fatalf("expected 3 rows, got %d", sink.rows)
	}
	b := sink.batches[0]
	if string(b.Columns[1].BytesAt(0)) != "alpha" || !b.Columns[2].IsNull(1) || string(b.Columns[1].BytesAt(2)) != "gamma" {
		t.Fatalf("unexpected row contents")
	}
}

func TestHTTPWriterBatchedPost(t *testing.T) {
	var (
		mu       sync.Mutex
		received []map[string]any
		requests int
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "bad method", http.StatusMethodNotAllowed)
			return
		}
		if r.Header.Get("Authorization") != "Bearer secret-tok" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		body, _ := io.ReadAll(r.Body)
		var rows []map[string]any
		if err := json.Unmarshal(body, &rows); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		requests++
		received = append(received, rows...)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	ctx := context.Background()
	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "id", Type: columnar.TypeLong},
			{Name: "name", Type: columnar.TypeString},
		},
	}
	b := columnar.NewBatch(schema, 4)
	for i := int64(1); i <= 3; i++ {
		b.Columns[0].AppendInt64(i)
		b.Columns[1].AppendString("u" + strconv.FormatInt(i, 10))
	}
	b.NumRows = 3

	param, _ := json.Marshal(map[string]any{
		"url":       srv.URL + "/ingest",
		"method":    "POST",
		"token":     "secret-tok",
		"batchSize": 2,
	})
	w := &Writer{}
	if err := w.Init(param, "job-http"); err != nil {
		t.Fatalf("Init: %v", err)
	}
	if err := w.Prepare(ctx, schema); err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	sw, err := w.OpenSplit(ctx, "split-0000")
	if err != nil {
		t.Fatalf("OpenSplit: %v", err)
	}
	if err := sw.WriteBatch(ctx, b); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if err := sw.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if requests != 2 || len(received) != 3 {
		t.Fatalf("expected 2 requests and 3 rows, got %d requests and %d rows", requests, len(received))
	}
}

var (
	_ spi.Reader = (*Reader)(nil)
	_ spi.Writer = (*Writer)(nil)
)
