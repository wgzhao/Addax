package elasticsearch

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/wgzhao/addax/internal/spi"
)

func TestIntrospector(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, pass, ok := r.BasicAuth()
		if !ok || user != "elastic" || pass != "secret123" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/":
			_, _ = w.Write([]byte(`{"name":"node-1","version":{"number":"8.12.0"}}`))
		case "/_cat/indices":
			_, _ = w.Write([]byte(`[
				{"index":".kibana","docs.count":"1","health":"green"},
				{"index":"orders_2026","docs.count":"42","health":"green"},
				{"index":"events","docs.count":"10","health":"yellow"}
			]`))
		case "/orders_2026/_mapping":
			_, _ = w.Write([]byte(`{
				"orders_2026": {
					"mappings": {
						"properties": {
							"order_id": {"type": "long"},
							"amount": {"type": "double"},
							"paid": {"type": "boolean"},
							"created_at": {"type": "date"},
							"customer": {
								"properties": {
									"name": {"type": "keyword"}
								}
							}
						}
					}
				}
			}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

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
	if len(tables) != 2 || tables[0].Name != "events" || tables[1].Name != "orders_2026" {
		t.Fatalf("unexpected indices (system indices must be filtered): %+v", tables)
	}
	if tables[0].ApproxRowCount == nil || *tables[0].ApproxRowCount != 10 {
		t.Fatalf("expected events approxRowCount=10, got %+v", tables[0].ApproxRowCount)
	}
	if tables[1].ApproxRowCount == nil || *tables[1].ApproxRowCount != 42 {
		t.Fatalf("expected orders_2026 approxRowCount=42, got %+v", tables[1].ApproxRowCount)
	}

	meta, err := intro.DescribeTable(ctx, rawCfg, "", "orders_2026")
	if err != nil {
		t.Fatalf("DescribeTable: %v", err)
	}
	if len(meta.Columns) != 5 {
		t.Fatalf("expected 5 flattened columns, got %+v", meta.Columns)
	}
	byName := map[string]spi.ColumnMetadata{}
	for _, c := range meta.Columns {
		byName[c.Name] = c
	}
	if byName["order_id"].CanonicalType != "long" || byName["customer.name"].CanonicalType != "string" || byName["created_at"].CanonicalType != "timestamptz" {
		t.Fatalf("unexpected column type mapping: %+v", byName)
	}
}
