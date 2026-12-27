package jdbcbridge

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/wgzhao/addax/internal/spi"
)

func TestJDBCBridgeIntrospector(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			_, _ = w.Write([]byte(`{"status":"ok"}`))
			return
		}
		if r.URL.Path != "/v1/inspect" {
			http.NotFound(w, r)
			return
		}
		var req inspectRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		switch req.Action {
		case "test":
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "schemas":
			_, _ = w.Write([]byte(`{"schemas":["SYSDBA","APP"]}`))
		case "tables":
			_, _ = w.Write([]byte(`{"tables":[{"schema":"APP","name":"ORDERS","type":"TABLE","comment":"orders"}]}`))
		case "describe":
			_, _ = w.Write([]byte(`{"schema":"APP","name":"ORDERS","type":"TABLE","columns":[{"name":"ID","rawType":"BIGINT","canonicalType":"long","nullable":false,"primaryKey":true}],"primaryKeys":["ID"]}`))
		default:
			http.Error(w, "unknown action", http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	intro, ok := spi.GetIntrospector("dmreader")
	if !ok {
		t.Fatalf("expected dmreader introspector to be registered")
	}

	rawParam := json.RawMessage(`{"jdbcUrl":"jdbc:dm://127.0.0.1:5236","username":"SYSDBA","password":"secret","bridgeEndpoint":"` + srv.URL + `","autoStartBridge":false}`)
	ctx := context.Background()

	if err := intro.TestConnection(ctx, rawParam); err != nil {
		t.Fatalf("TestConnection: %v", err)
	}
	schemas, err := intro.ListSchemas(ctx, rawParam)
	if err != nil || len(schemas) != 2 || schemas[0] != "SYSDBA" {
		t.Fatalf("ListSchemas: got %v, err=%v", schemas, err)
	}
	tables, err := intro.ListTables(ctx, rawParam, "APP")
	if err != nil || len(tables) != 1 || tables[0].Name != "ORDERS" {
		t.Fatalf("ListTables: got %+v, err=%v", tables, err)
	}
	meta, err := intro.DescribeTable(ctx, rawParam, "APP", "ORDERS")
	if err != nil || len(meta.Columns) != 1 || meta.Columns[0].Name != "ID" || !meta.Columns[0].PrimaryKey {
		t.Fatalf("DescribeTable: got %+v, err=%v", meta, err)
	}
}
