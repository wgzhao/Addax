package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
)

func TestDataSourceSecretMaskingAndMerge(t *testing.T) {
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "ds-mask.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer st.Close()
	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test"})

	doReq := func(method, path string, body any) *httptest.ResponseRecorder {
		var buf bytes.Buffer
		if body != nil {
			_ = json.NewEncoder(&buf).Encode(body)
		}
		req := httptest.NewRequest(method, path, &buf)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec
	}

	// 1. Create masks password in response while persisting plaintext internally.
	rec := doReq(http.MethodPost, "/api/v1/datasources", map[string]any{
		"name":   "pg-prod",
		"plugin": "postgresqlreader",
		"kind":   "reader",
		"config": map[string]any{"username": "etl", "password": "super-secret-value"},
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create failed: %d %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "super-secret-value") || !strings.Contains(rec.Body.String(), `"******"`) {
		t.Fatalf("expected masked password in create response, got: %s", rec.Body.String())
	}
	var created store.DataSource
	_ = json.Unmarshal(rec.Body.Bytes(), &created)

	// 2. List & Get must never expose plaintext password.
	for _, path := range []string{"/api/v1/datasources", "/api/v1/datasources/" + created.ID} {
		r := doReq(http.MethodGet, path, nil)
		if r.Code != http.StatusOK || strings.Contains(r.Body.String(), "super-secret-value") {
			t.Fatalf("GET %s leaked secret or failed: %d %s", path, r.Code, r.Body.String())
		}
	}

	// 3. Update echoing back "******" must preserve the original stored password.
	r := doReq(http.MethodPut, "/api/v1/datasources/"+created.ID, map[string]any{
		"name":   "pg-prod-renamed",
		"config": map[string]any{"username": "etl", "password": "******"},
	})
	if r.Code != http.StatusOK {
		t.Fatalf("update failed: %d %s", r.Code, r.Body.String())
	}
	persisted, err := st.GetDataSource(t.Context(), created.ID)
	if err != nil {
		t.Fatalf("GetDataSource: %v", err)
	}
	if !strings.Contains(string(persisted.Config), "super-secret-value") {
		t.Fatalf("expected original password preserved on masked update, got: %s", string(persisted.Config))
	}

	// 4. Update with a new password replaces it.
	r = doReq(http.MethodPut, "/api/v1/datasources/"+created.ID, map[string]any{
		"config": map[string]any{"username": "etl", "password": "rotated-password"},
	})
	if r.Code != http.StatusOK {
		t.Fatalf("rotate update failed: %d %s", r.Code, r.Body.String())
	}
	persisted, _ = st.GetDataSource(t.Context(), created.ID)
	if !strings.Contains(string(persisted.Config), "rotated-password") {
		t.Fatalf("expected rotated password saved, got: %s", string(persisted.Config))
	}
}

func TestDataSourceUpdateWorkerLabelsSemantics(t *testing.T) {
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "ds-labels.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer st.Close()
	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test"})

	doReq := func(method, path string, body any) *httptest.ResponseRecorder {
		var buf bytes.Buffer
		if body != nil {
			_ = json.NewEncoder(&buf).Encode(body)
		}
		req := httptest.NewRequest(method, path, &buf)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec
	}

	rec := doReq(http.MethodPost, "/api/v1/datasources", map[string]any{
		"name":         "mysql-src",
		"plugin":       "mysqlreader",
		"kind":         "reader",
		"config":       map[string]any{"username": "etl"},
		"workerLabels": map[string]string{"zone": "a"},
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create failed: %d %s", rec.Code, rec.Body.String())
	}
	var created store.DataSource
	_ = json.Unmarshal(rec.Body.Bytes(), &created)

	// Omitting workerLabels must preserve existing labels.
	r := doReq(http.MethodPut, "/api/v1/datasources/"+created.ID, map[string]any{
		"name": "mysql-src-renamed",
	})
	if r.Code != http.StatusOK {
		t.Fatalf("partial update failed: %d %s", r.Code, r.Body.String())
	}
	persisted, _ := st.GetDataSource(t.Context(), created.ID)
	if persisted.WorkerLabels["zone"] != "a" {
		t.Fatalf("expected workerLabels preserved on omitted field, got %#v", persisted.WorkerLabels)
	}

	// Explicit empty map must clear stale labels.
	r = doReq(http.MethodPut, "/api/v1/datasources/"+created.ID, map[string]any{
		"workerLabels": map[string]string{},
	})
	if r.Code != http.StatusOK {
		t.Fatalf("clear labels update failed: %d %s", r.Code, r.Body.String())
	}
	persisted, _ = st.GetDataSource(t.Context(), created.ID)
	if len(persisted.WorkerLabels) != 0 {
		t.Fatalf("expected workerLabels cleared on empty object, got %#v", persisted.WorkerLabels)
	}
}
