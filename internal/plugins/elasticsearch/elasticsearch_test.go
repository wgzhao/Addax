package elasticsearch

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

type sliceSink struct {
	rows [][]string
}

func (s *sliceSink) Send(_ context.Context, batch *columnar.Batch) error {
	for r := range batch.NumRows {
		row := make([]string, len(batch.Columns))
		for c := range batch.Columns {
			if batch.Columns[c].IsNull(r) {
				row[c] = "<null>"
			} else {
				row[c] = columnStringValue(&batch.Columns[c], r)
			}
		}
		s.rows = append(s.rows, row)
	}
	return nil
}

func TestElasticsearchWriterAndReaderRoundtrip(t *testing.T) {
	var (
		mu         sync.Mutex
		indexExist bool
		docs       []esHit
		aliasSet   bool
		lastAuth   string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		lastAuth = r.Header.Get("Authorization")
		body, _ := io.ReadAll(r.Body)

		switch {
		case r.Method == http.MethodDelete && r.URL.Path == "/test_idx":
			indexExist = false
			docs = nil
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"acknowledged":true}`))

		case r.Method == http.MethodHead && r.URL.Path == "/test_idx":
			if indexExist {
				w.WriteHeader(http.StatusOK)
			} else {
				w.WriteHeader(http.StatusNotFound)
			}

		case r.Method == http.MethodPut && r.URL.Path == "/test_idx":
			indexExist = true
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"acknowledged":true}`))

		case r.Method == http.MethodPost && r.URL.Path == "/_bulk":
			sc := bufio.NewScanner(bytes.NewReader(body))
			for sc.Scan() {
				var action struct {
					Index struct {
						ID    string `json:"_id"`
						Index string `json:"_index"`
					} `json:"index"`
				}
				if err := json.Unmarshal(sc.Bytes(), &action); err != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if !sc.Scan() {
					break
				}
				var src map[string]any
				dec := json.NewDecoder(bytes.NewReader(sc.Bytes()))
				dec.UseNumber()
				_ = dec.Decode(&src)
				docs = append(docs, esHit{
					ID:     action.Index.ID,
					Index:  action.Index.Index,
					Source: src,
					Sort:   []any{len(docs)},
				})
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"errors":false,"items":[]}`))

		case r.Method == http.MethodPost && r.URL.Path == "/_aliases":
			aliasSet = true
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"acknowledged":true}`))

		case r.Method == http.MethodPost && r.URL.Path == "/test_idx/_refresh":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"_shards":{"total":1,"successful":1,"failed":0}}`))

		case r.Method == http.MethodPost && r.URL.Path == "/test_idx/_search":
			if got := r.URL.Query().Get("search_type"); got != "dfs_query_then_fetch" {
				t.Errorf("expected lowercase search_type=dfs_query_then_fetch, got %q", got)
			}
			resp := map[string]any{
				"_scroll_id": "scroll-1",
				"hits": map[string]any{
					"hits": docs[:1],
				},
			}
			_ = json.NewEncoder(w).Encode(resp)

		case r.Method == http.MethodPost && r.URL.Path == "/_search/scroll":
			var req struct {
				ScrollID string `json:"scroll_id"`
			}
			_ = json.Unmarshal(body, &req)
			var hits []esHit
			nextID := "scroll-done"
			if req.ScrollID == "scroll-1" {
				hits = docs[1:]
				nextID = "scroll-2"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"_scroll_id": nextID,
				"hits":       map[string]any{"hits": hits},
			})

		case r.Method == http.MethodDelete && r.URL.Path == "/_search/scroll":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"succeeded":true}`))

		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = fmt.Fprintf(w, "unhandled %s %s", r.Method, r.URL.Path)
		}
	}))
	defer srv.Close()

	// 1. Write 2 documents via elasticsearchwriter.
	wParam := fmt.Sprintf(`{
		"endpoint": %q,
		"username": "elastic",
		"password": "secret",
		"index": "test_idx",
		"cleanup": true,
		"compression": false,
		"batchSize": 2,
		"splitter": ";",
		"alias": "test_alias",
		"aliasMode": "exclusive",
		"column": [
			{"name": "pk", "type": "id"},
			{"name": "id", "type": "long"},
			{"name": "name", "type": "keyword"},
			{"name": "tags", "type": "keyword", "array": true},
			{"name": "meta", "type": "object"}
		]
	}`, srv.URL)

	writer := &Writer{}
	if err := writer.Init(json.RawMessage(wParam), "job-1"); err != nil {
		t.Fatalf("writer.Init: %v", err)
	}
	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "pk", Type: columnar.TypeString},
			{Name: "id", Type: columnar.TypeLong},
			{Name: "name", Type: columnar.TypeString},
			{Name: "tags", Type: columnar.TypeString},
			{Name: "meta", Type: columnar.TypeString},
		},
	}
	ctx := context.Background()
	if err := writer.Prepare(ctx, schema); err != nil {
		t.Fatalf("writer.Prepare: %v", err)
	}
	sw, err := writer.OpenSplit(ctx, "split-0")
	if err != nil {
		t.Fatalf("writer.OpenSplit: %v", err)
	}
	b := columnar.NewBatch(schema, 4)
	b.Columns[0].AppendString("doc-1")
	b.Columns[1].AppendInt64(101)
	b.Columns[2].AppendString("alice")
	b.Columns[3].AppendString("go;db")
	b.Columns[4].AppendString(`{"env":"prod"}`)
	b.Columns[0].AppendString("doc-2")
	b.Columns[1].AppendInt64(102)
	b.Columns[2].AppendString("bob")
	b.Columns[3].AppendString("ops")
	b.Columns[4].AppendNull()
	b.NumRows = 2

	if err := sw.WriteBatch(ctx, b); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if err := sw.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := writer.CommitJob(ctx, []string{"split-0"}); err != nil {
		t.Fatalf("CommitJob: %v", err)
	}
	if !aliasSet {
		t.Fatalf("expected alias to be set")
	}
	if !strings.HasPrefix(lastAuth, "Basic ") {
		t.Fatalf("expected Basic auth header, got %q", lastAuth)
	}

	// 2. Read back via elasticsearchreader with scroll pagination.
	rParam := fmt.Sprintf(`{
		"endpoint": %q,
		"apiKey": "myid:mysecret",
		"index": "test_idx",
		"compression": false,
		"searchType": "DFS_QUERY_THEN_FETCH",
		"scroll": "1m",
		"batchSize": 1,
		"search": [{"query": {"match_all": {}}}],
		"column": ["_id", "id", "name", "tags", "meta.env"]
	}`, srv.URL)

	reader := &Reader{}
	if err := reader.Init(json.RawMessage(rParam)); err != nil {
		t.Fatalf("reader.Init: %v", err)
	}
	splits, err := reader.Plan(1)
	if err != nil || len(splits) != 1 {
		t.Fatalf("reader.Plan: %v (len=%d)", err, len(splits))
	}
	pool := columnar.NewBoundedPool(reader.Schema(), 2, 16)
	sink := &sliceSink{}
	if err := reader.ReadSplit(ctx, splits[0], pool, sink); err != nil {
		t.Fatalf("reader.ReadSplit: %v", err)
	}
	if len(sink.rows) != 2 {
		t.Fatalf("expected 2 rows, got %d: %v", len(sink.rows), sink.rows)
	}
	if sink.rows[0][0] != "doc-1" || sink.rows[0][1] != "101" || sink.rows[0][2] != "alice" || sink.rows[0][4] != "prod" {
		t.Fatalf("unexpected row 0: %v", sink.rows[0])
	}
	if sink.rows[1][0] != "doc-2" || sink.rows[1][4] != "<null>" {
		t.Fatalf("unexpected row 1: %v", sink.rows[1])
	}
}

func TestElasticsearchValidation(t *testing.T) {
	r := &Reader{}
	if err := r.Init(json.RawMessage(`{"endpoint":"http://user:pass@localhost:9200","index":"i","column":["a"]}`)); err == nil {
		t.Fatal("expected error for embedded credentials in endpoint")
	}
	if err := r.Init(json.RawMessage(`{"endpoint":"http://localhost:9200","index":"i","scroll":"1m","pit":"1m","column":["a"]}`)); err == nil {
		t.Fatal("expected error when both scroll and pit are set")
	}
	var _ spi.Reader = (*Reader)(nil)
	var _ spi.Writer = (*Writer)(nil)
}
