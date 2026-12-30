package api

import (
	"bytes"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"

	_ "github.com/wgzhao/addax/internal/plugins/sqlite"
	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
)

func TestAPIDataSourceInspectGenerateAndUI(t *testing.T) {
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "api.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	sched := scheduler.New(st, "", log.New(io.Discard, "", 0))
	defer sched.Close()

	mockFS := fstest.MapFS{
		"static/index.html": {Data: []byte("<html><body>Addax UI</body></html>")},
	}
	srv := NewServer(st, sched, Options{
		Version:    "test-v1",
		EmbeddedFS: mockFS,
	})

	// 1. Health check
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/health", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"test-v1"`) {
		t.Fatalf("health failed: code=%d body=%s", rec.Code, rec.Body.String())
	}

	// 2. Embedded UI served at /
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Addax UI") {
		t.Fatalf("ui failed: code=%d body=%s", rec.Code, rec.Body.String())
	}

	// 3. Create SQLite datasource pointing to a temp DB
	sampleDB := filepath.Join(t.TempDir(), "sample.db")
	dsBody := map[string]any{
		"name":   "sample-sqlite",
		"plugin": "sqlitereader",
		"config": map[string]any{
			"connection": []map[string]any{
				{"jdbcUrl": []string{"jdbc:sqlite:" + sampleDB}},
			},
		},
	}
	raw, _ := json.Marshal(dsBody)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/datasources", bytes.NewReader(raw)))
	if rec.Code != http.StatusCreated {
		t.Fatalf("create datasource failed: code=%d body=%s", rec.Code, rec.Body.String())
	}
	var createdDS store.DataSource
	_ = json.Unmarshal(rec.Body.Bytes(), &createdDS)

	// 4. Local in-process inspect test-conn via API
	inspReq, _ := json.Marshal(map[string]any{"datasourceId": createdDS.ID})
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/inspect/test-conn", bytes.NewReader(inspReq)))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"ok":true`) {
		t.Fatalf("inspect test-conn failed: code=%d body=%s", rec.Code, rec.Body.String())
	}

	// 5. Generate Job JSON from datasource + table
	genReq, _ := json.Marshal(map[string]any{
		"readerSourceId": createdDS.ID,
		"table":          "users",
		"columns":        []string{"id", "name"},
	})
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/jobs/generate", bytes.NewReader(genReq)))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"sqlitereader"`) || !strings.Contains(rec.Body.String(), `"users"`) {
		t.Fatalf("generate job failed: code=%d body=%s", rec.Code, rec.Body.String())
	}
}
