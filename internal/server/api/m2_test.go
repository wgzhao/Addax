package api

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	_ "github.com/wgzhao/addax/internal/plugins/builtin"
	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
	_ "modernc.org/sqlite"
)

func doJSON(t *testing.T, srv http.Handler, method, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatalf("encode request: %v", err)
		}
	}
	req := httptest.NewRequest(method, path, &buf)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec
}

func TestM2CollectionLifecycleAndCollectableTables(t *testing.T) {
	tmp := t.TempDir()
	st, err := store.OpenSQLite(filepath.Join(tmp, "server.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test-m2"})

	// Create a real local SQLite DB to introspect via sqlitereader.
	srcDBPath := filepath.Join(tmp, "sample.sqlite")
	raw, err := sql.Open("sqlite", srcDBPath)
	if err != nil {
		t.Fatalf("open sample sqlite: %v", err)
	}
	_, err = raw.Exec(`CREATE TABLE orders (id INT PRIMARY KEY, dt TEXT); CREATE TABLE users (id INT PRIMARY KEY);`)
	if err != nil {
		t.Fatalf("seed sample sqlite: %v", err)
	}
	_ = raw.Close()

	// 1. Create reader datasource & writer target.
	rec := doJSON(t, srv, "POST", "/api/v1/datasources", map[string]any{
		"name":         "local-sqlite",
		"plugin":       "sqlitereader",
		"kind":         "reader",
		"scheduleCron": "02:00",
		"config": map[string]any{
			"connection": []map[string]any{{"jdbcUrl": []string{"jdbc:sqlite:" + srcDBPath}}},
		},
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create reader ds: %d %s", rec.Code, rec.Body.String())
	}
	var srcDS store.DataSource
	_ = json.Unmarshal(rec.Body.Bytes(), &srcDS)
	if !srcDS.Enabled {
		t.Fatalf("new datasource should default to enabled=true")
	}

	rec = doJSON(t, srv, "POST", "/api/v1/datasources", map[string]any{
		"name":   "hive-target",
		"plugin": "hdfswriter",
		"kind":   "writer",
		"config": map[string]any{"defaultFS": "hdfs://nn:8020"},
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create writer ds: %d %s", rec.Code, rec.Body.String())
	}
	var dstDS store.DataSource
	_ = json.Unmarshal(rec.Body.Bytes(), &dstDS)
	if dstDS.TargetFamily != store.TargetFamilyHDFS {
		t.Fatalf("expected inferred HDFS targetFamily, got %q", dstDS.TargetFamily)
	}

	// 2. Create collection for "orders".
	rec = doJSON(t, srv, "POST", "/api/v1/collections", map[string]any{
		"sourceId":     srcDS.ID,
		"sourceTable":  "orders",
		"targetId":     dstDS.ID,
		"targetSchema": "ods",
		"targetTable":  "ods_orders",
		"filter":       "dt = '${biz_date}'",
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create collection: %d %s", rec.Code, rec.Body.String())
	}
	var col store.Collection
	_ = json.Unmarshal(rec.Body.Bytes(), &col)

	// Duplicate route must return 409 Conflict.
	rec = doJSON(t, srv, "POST", "/api/v1/collections", map[string]any{
		"sourceId":     srcDS.ID,
		"sourceTable":  "orders",
		"targetId":     dstDS.ID,
		"targetSchema": "ods",
		"targetTable":  "ods_orders_v2",
	})
	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 on duplicate route, got %d %s", rec.Code, rec.Body.String())
	}

	// 3. Preview rendered job with bizDate template expansion.
	rec = doJSON(t, srv, "GET", "/api/v1/collections/"+col.ID+"/job-preview?bizDate=2026-12-29", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("job preview: %d %s", rec.Code, rec.Body.String())
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte(`dt = '2026-12-29'`)) {
		t.Fatalf("expected biz_date substitution in preview, got %s", rec.Body.String())
	}

	// 4. Retire orders, then check collectable-tables: orders=RETIRED, users=AVAILABLE.
	rec = doJSON(t, srv, "POST", "/api/v1/collections/"+col.ID+"/retire", map[string]any{"retiredBy": "tester"})
	if rec.Code != http.StatusOK {
		t.Fatalf("retire collection: %d %s", rec.Code, rec.Body.String())
	}

	rec = doJSON(t, srv, "POST", "/api/v1/datasources/"+srcDS.ID+"/collectable-tables", map[string]any{
		"targetId":     dstDS.ID,
		"targetSchema": "ods",
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("collectable-tables: %d %s", rec.Code, rec.Body.String())
	}
	var ctResp struct {
		Tables []collectableTableView `json:"tables"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &ctResp)
	states := map[string]string{}
	for _, item := range ctResp.Tables {
		states[item.Name] = item.State
	}
	if states["orders"] != "RETIRED" || states["users"] != "AVAILABLE" {
		t.Fatalf("unexpected collectable states: %+v", states)
	}

	// 5. Restore -> pause -> disable source -> verify scopes.
	rec = doJSON(t, srv, "POST", "/api/v1/collections/"+col.ID+"/restore", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("restore: %d %s", rec.Code, rec.Body.String())
	}
	rec = doJSON(t, srv, "POST", "/api/v1/collections/"+col.ID+"/pause", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("pause: %d %s", rec.Code, rec.Body.String())
	}
	rec = doJSON(t, srv, "POST", "/api/v1/datasources/"+srcDS.ID+"/disable", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("disable source: %d %s", rec.Code, rec.Body.String())
	}
	rec = doJSON(t, srv, "GET", "/api/v1/collections?scope=paused", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("list paused: %d %s", rec.Code, rec.Body.String())
	}
	var listResp struct {
		Collections []store.Collection `json:"collections"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &listResp)
	if len(listResp.Collections) != 1 || !listResp.Collections[0].Paused || listResp.Collections[0].SourceEnabled {
		t.Fatalf("unexpected paused collection view: %+v", listResp.Collections)
	}
}
