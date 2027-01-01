package elasticsearch

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/wgzhao/addax/internal/spi"
)

func newESIntrospectTestServer(t *testing.T, routes map[string]func(w http.ResponseWriter, r *http.Request)) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if user, pass, ok := r.BasicAuth(); !ok || user != "elastic" || pass != "secret123" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if handler, ok := routes[r.URL.Path]; ok {
			handler(w, r)
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func staticJSON(body string) func(w http.ResponseWriter, r *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, body)
	}
}

func TestIntrospector(t *testing.T) {
	var searchBody map[string]any
	routes := map[string]func(w http.ResponseWriter, r *http.Request){
		"/": staticJSON(`{"name":"node-1","version":{"number":"8.12.0"}}`),
		"/_cat/indices": staticJSON(`[
			{"index":".kibana","docs.count":"1","health":"green"},
			{"index":"orders_2026","docs.count":"42","health":"green"},
			{"index":"events","docs.count":"10","health":"yellow"}
		]`),
		"/_alias": staticJSON(`{
			"orders_2026": {"aliases": {"orders": {"is_write_index": false}}},
			"events": {"aliases": {}}
		}`),
		"/orders_2026/_mapping": staticJSON(`{
			"orders_2026": {
				"mappings": {
					"properties": {
						"order_id": {"type": "long"},
						"amount": {"type": "double"},
						"paid": {"type": "boolean"},
						"active": {"type": "boolean"},
						"created_at": {"type": "date"},
						"customer": {"properties": {"name": {"type": "keyword"}}},
						"tags": {"type": "keyword"},
						"note": {"type": "text"},
						"meta": {"type": "flattened"},
						"items": {"type": "nested", "properties": {"sku": {"type": "keyword"}}},
						"unsigned": {"type": "unsigned_long"},
						"status_alias": {"type": "alias", "path": "tags"},
						"nested_alias": {"type": "alias", "path": "customer.name"},
						"int_unsampled": {"type": "integer"},
						"_id": {"type": "keyword"},
						"bad.field": {"type": "keyword"},
						"bad*field": {"type": "keyword"},
						"\u0007ctrl": {"type": "keyword"}
					}
				}
			}
		}`),
		"/orders_2026/_search": func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			if err := json.Unmarshal(raw, &searchBody); err != nil {
				t.Errorf("decode search body: %v", err)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"hits":{"hits":[
				{"_source":{
					"order_id":"abc","amount":12.5,"paid":"yes","active":true,
					"created_at":"2026-11-06T10:00:00Z",
					"customer":{"name":"alice"},"tags":"vip","note":"hello world",
					"meta":{"a":1},"items":[{"sku":"x"}],"unsigned":500,
					"status_alias":"vip","sample_only_num":7,"sample_only_str":"short",
					"long_str":"`+strings.Repeat("a", 300)+`","big_str":"`+strings.Repeat("b", 20000)+`",
					"_extra":1,"bad.field":"x"
				}},
				{"_source":{
					"order_id":"def","amount":3,"paid":true,"active":false,
					"created_at":"2026-11-07",
					"customer":"oops","tags":["a","b"],"note":"bye",
					"meta":"flat-string","items":{"sku":"y"},"unsigned":42,
					"status_alias":"vip","sample_only_num":9,"sample_only_str":"hi",
					"long_str":"short","big_str":"b","_extra":2
				}}
			]}}`)
		},
	}
	srv := newESIntrospectTestServer(t, routes)

	intro, ok := spi.GetIntrospector("elasticsearchreader")
	if !ok {
		t.Fatalf("expected elasticsearchreader introspector to be registered")
	}
	if _, ok := spi.GetIntrospector("elasticsearchwriter"); !ok {
		t.Fatalf("expected elasticsearchwriter introspector to be registered")
	}

	// Supports migrated addax-admin endpoints[] array format.
	rawCfg, _ := json.Marshal(map[string]any{
		"endpoints": []string{srv.URL},
		"username":  "elastic",
		"password":  "secret123",
	})
	ctx := context.Background()

	if err := intro.TestConnection(ctx, rawCfg); err != nil {
		t.Fatalf("TestConnection: %v", err)
	}
	badCfg, _ := json.Marshal(map[string]any{"endpoint": srv.URL, "username": "elastic", "password": "wrong"})
	if err := intro.TestConnection(ctx, badCfg); err == nil {
		t.Fatalf("expected auth error with wrong password")
	}

	tables, err := intro.ListTables(ctx, rawCfg, "")
	if err != nil {
		t.Fatalf("ListTables: %v", err)
	}
	if len(tables) != 3 {
		t.Fatalf("expected 3 tables (events, orders alias, orders_2026), got %+v", tables)
	}
	if tables[0].Name != "events" || tables[1].Name != "orders" || tables[2].Name != "orders_2026" {
		t.Fatalf("unexpected table names/order: %+v", tables)
	}
	if tables[0].ApproxRowCount == nil || *tables[0].ApproxRowCount != 10 {
		t.Fatalf("expected events approxRowCount=10, got %+v", tables[0].ApproxRowCount)
	}
	if tables[1].Type != "ALIAS" || tables[1].ApproxRowCount == nil || *tables[1].ApproxRowCount != 42 {
		t.Fatalf("expected orders alias with summed row count 42, got %+v", tables[1])
	}
	if tables[2].Type != "INDEX" || tables[2].ApproxRowCount == nil || *tables[2].ApproxRowCount != 42 {
		t.Fatalf("expected orders_2026 index approxRowCount=42, got %+v", tables[2])
	}

	meta, err := intro.DescribeTable(ctx, rawCfg, "", "orders_2026")
	if err != nil {
		t.Fatalf("DescribeTable: %v", err)
	}
	if searchBody["size"] != float64(defaultESSampleSize) {
		t.Fatalf("expected default sample size %d, got search body %+v", defaultESSampleSize, searchBody)
	}
	if sort, _ := searchBody["sort"].([]any); len(sort) != 1 || sort[0] != "_doc" {
		t.Fatalf("expected _doc sort in sample request, got %+v", searchBody)
	}

	byName := make(map[string]spi.ColumnMetadata, len(meta.Columns))
	for _, c := range meta.Columns {
		byName[c.Name] = c
	}

	// Top-level fields only: object/nested subfields must not become columns.
	if len(meta.Columns) != 18 {
		t.Fatalf("expected 18 top-level columns, got %d: %+v", len(meta.Columns), meta.Columns)
	}
	for _, absent := range []string{"customer.name", "items.sku", "nested_alias", "_id", "bad.field", "bad*field", "\u0007ctrl"} {
		if _, exists := byName[absent]; exists {
			t.Fatalf("field %q must not be a column", absent)
		}
	}

	type want struct {
		rawType   string
		canonical string
		length    int64
		precision int64
		scale     int64
		comment   string
	}
	cases := map[string]want{
		// mapping long but sampled strings -> string
		"order_id": {"string", "string", 255, 0, 0, "Elasticsearch long"},
		"amount":   {"double", "double", 0, 0, 0, "Elasticsearch double"},
		// mapping boolean but sampled string + boolean -> mixed -> text
		"paid": {"text", "string", 0, 0, 0, "Elasticsearch boolean"},
		// all samples boolean -> boolean
		"active": {"boolean", "bool", 0, 0, 0, "Elasticsearch boolean"},
		// date is a string: _source keeps the original text
		"created_at": {"string", "string", 255, 0, 0, "Elasticsearch date"},
		// object/nested/flattened are one JSON-text column
		"customer": {"text", "string", 0, 0, 0, "Elasticsearch object"},
		// keyword sampled with an array becomes text
		"tags":     {"text", "string", 0, 0, 0, "Elasticsearch keyword"},
		"note":     {"text", "string", 0, 0, 0, "Elasticsearch text"},
		"meta":     {"text", "string", 0, 0, 0, "Elasticsearch flattened"},
		"items":    {"text", "string", 0, 0, 0, "Elasticsearch nested"},
		"unsigned": {"decimal", "decimal", 0, 38, 10, "Elasticsearch unsigned_long"},
		// alias resolved to its top-level target type
		"status_alias": {"string", "string", 255, 0, 0, "Elasticsearch keyword"},
		// unsampled integer keeps int
		"int_unsampled": {"int", "int", 0, 0, 0, "Elasticsearch integer"},
		// fields only present in samples
		"sample_only_num": {"bigint", "long", 0, 0, 0, "Elasticsearch long"},
		"sample_only_str": {"string", "string", 255, 0, 0, "Elasticsearch string"},
		"long_str":        {"string", "string", 300, 0, 0, "Elasticsearch string"},
		"big_str":         {"string", "string", maxESStringLength, 0, 0, "Elasticsearch string"},
		"_extra":          {"bigint", "long", 0, 0, 0, "Elasticsearch long"},
	}
	for name, w := range cases {
		col, exists := byName[name]
		if !exists {
			t.Fatalf("missing column %q in %+v", name, meta.Columns)
		}
		if col.RawType != w.rawType || col.CanonicalType != w.canonical ||
			col.Length != w.length || col.Precision != w.precision || col.Scale != w.scale ||
			col.Comment != w.comment {
			t.Fatalf("column %q = %+v, want %+v", name, col, w)
		}
	}
}

func TestIntrospectorSourceAndSampleFailures(t *testing.T) {
	routes := map[string]func(w http.ResponseWriter, r *http.Request){
		"/disabled/_mapping": staticJSON(`{
			"disabled": {"mappings": {"_source": {"enabled": false}, "properties": {"a": {"type": "keyword"}}}}
		}`),
		"/nosrc/_mapping": staticJSON(`{
			"nosrc": {"mappings": {"properties": {"a": {"type": "keyword"}}}}
		}`),
		"/nosrc/_search":  staticJSON(`{"hits":{"hits":[{"_source":null},{"_ignored":true}]}}`),
		"/empty/_mapping": staticJSON(`{"empty":{"mappings":{}}}`),
		"/empty/_search":  staticJSON(`{"hits":{"hits":[]}}`),
	}
	srv := newESIntrospectTestServer(t, routes)
	intro := &Introspector{}
	ctx := context.Background()
	cfg, _ := json.Marshal(map[string]any{"endpoint": srv.URL, "username": "elastic", "password": "secret123"})

	if _, err := intro.DescribeTable(ctx, cfg, "", "disabled"); err == nil || !strings.Contains(err.Error(), "_source disabled") {
		t.Fatalf("expected _source disabled error, got %v", err)
	}
	if _, err := intro.DescribeTable(ctx, cfg, "", "nosrc"); err == nil || !strings.Contains(err.Error(), "no _source") {
		t.Fatalf("expected no _source error, got %v", err)
	}
	meta, err := intro.DescribeTable(ctx, cfg, "", "empty")
	if err != nil {
		t.Fatalf("empty index should not fail: %v", err)
	}
	if len(meta.Columns) != 0 {
		t.Fatalf("expected no columns for empty index, got %+v", meta.Columns)
	}
}

func TestIntrospectorMaxFieldsAndSampleSizeOptions(t *testing.T) {
	var gotSize float64
	routes := map[string]func(w http.ResponseWriter, r *http.Request){
		"/idx/_mapping": staticJSON(`{
			"idx": {"mappings": {"properties": {
				"c": {"type": "keyword"},
				"a": {"type": "keyword"},
				"b": {"type": "keyword"}
			}}}
		}`),
		"/idx/_search": func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			var body map[string]any
			_ = json.Unmarshal(raw, &body)
			gotSize, _ = body["size"].(float64)
			_, _ = io.WriteString(w, `{"hits":{"hits":[]}}`)
		},
	}
	srv := newESIntrospectTestServer(t, routes)
	intro := &Introspector{}
	cfg, _ := json.Marshal(map[string]any{
		"endpoint":   srv.URL,
		"username":   "elastic",
		"password":   "secret123",
		"sampleSize": "5",
		"maxFields":  "2",
	})
	meta, err := intro.DescribeTable(context.Background(), cfg, "", "idx")
	if err != nil {
		t.Fatalf("DescribeTable: %v", err)
	}
	if gotSize != 5 {
		t.Fatalf("expected sample size 5 from string option, got %v", gotSize)
	}
	if len(meta.Columns) != 2 || meta.Columns[0].Name != "a" || meta.Columns[1].Name != "b" {
		t.Fatalf("expected 2 truncated columns a,b, got %+v", meta.Columns)
	}
}

func TestIntrospectorAliasMergedMapping(t *testing.T) {
	routes := map[string]func(w http.ResponseWriter, r *http.Request){
		"/aliasidx/_mapping": staticJSON(`{
			"idx-a": {"mappings": {"properties": {
				"f": {"type": "text"},
				"g": {"type": "keyword"},
				"h": {"type": "object", "properties": {"x": {"type": "keyword"}}}
			}}},
			"idx-b": {"mappings": {"properties": {
				"f": {"type": "long"},
				"g": {"type": "object", "properties": {"y": {"type": "keyword"}}},
				"h": {"type": "keyword"}
			}}}
		}`),
		"/aliasidx/_search": staticJSON(`{"hits":{"hits":[]}}`),
	}
	srv := newESIntrospectTestServer(t, routes)
	intro := &Introspector{}
	cfg, _ := json.Marshal(map[string]any{"endpoint": srv.URL, "username": "elastic", "password": "secret123"})
	meta, err := intro.DescribeTable(context.Background(), cfg, "", "aliasidx")
	if err != nil {
		t.Fatalf("DescribeTable: %v", err)
	}
	if len(meta.Columns) != 3 {
		t.Fatalf("expected 3 merged top-level columns, got %+v", meta.Columns)
	}
	for _, c := range meta.Columns {
		if c.RawType != "text" || c.Length != 0 {
			t.Fatalf("conflicting/object-like field %q should be text without length, got %+v", c.Name, c)
		}
	}
}

func TestIntrospectorListTablesFallbackWithoutCatPrivileges(t *testing.T) {
	routes := map[string]func(w http.ResponseWriter, r *http.Request){
		"/_cat/indices": func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "forbidden", http.StatusForbidden)
		},
		"/_mapping": staticJSON(`{"logs-2026":{},"logs-2025":{},".security":{}}`),
		"/_alias": staticJSON(`{
			"logs-2026": {"aliases": {"logs": {}}},
			"logs-2025": {"aliases": {"logs": {}}},
			".security": {"aliases": {"sec": {}}}
		}`),
	}
	srv := newESIntrospectTestServer(t, routes)
	intro := &Introspector{}
	cfg, _ := json.Marshal(map[string]any{"endpoint": srv.URL, "username": "elastic", "password": "secret123"})
	tables, err := intro.ListTables(context.Background(), cfg, "")
	if err != nil {
		t.Fatalf("ListTables: %v", err)
	}
	if len(tables) != 3 {
		t.Fatalf("expected logs alias + 2 indices, got %+v", tables)
	}
	names := make([]string, 0, len(tables))
	for _, tb := range tables {
		names = append(names, tb.Name+"="+tb.Type)
	}
	got := strings.Join(names, ",")
	if got != "logs=ALIAS,logs-2025=INDEX,logs-2026=INDEX" {
		t.Fatalf("unexpected tables: %s", got)
	}
	for _, tb := range tables {
		if tb.ApproxRowCount != nil {
			t.Fatalf("expected no row counts without _cat, got %+v", tb)
		}
	}
}
