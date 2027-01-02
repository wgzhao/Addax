package api

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"path/filepath"
	"testing"

	_ "github.com/wgzhao/addax/internal/plugins/builtin"
	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
	_ "modernc.org/sqlite"
)

type detailTestEnv struct {
	t     *testing.T
	st    store.Store
	srv   *Server
	colID string
}

func newDetailTestEnv(t *testing.T) *detailTestEnv {
	t.Helper()
	tmp := t.TempDir()
	st, err := store.OpenSQLite(filepath.Join(tmp, "server.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	sched := scheduler.New(st, "", nil)
	t.Cleanup(sched.Close)
	srv := NewServer(st, sched, Options{Version: "test-detail"})

	srcDBPath := filepath.Join(tmp, "sample.sqlite")
	raw, err := sql.Open("sqlite", srcDBPath)
	if err != nil {
		t.Fatalf("open sample sqlite: %v", err)
	}
	if _, err := raw.Exec(`CREATE TABLE orders (id INT PRIMARY KEY, dt TEXT)`); err != nil {
		t.Fatalf("seed sample sqlite: %v", err)
	}
	_ = raw.Close()

	rec := doJSON(t, srv, "POST", "/api/v1/datasources", map[string]any{
		"name":   "local-sqlite",
		"plugin": "sqlitereader",
		"kind":   "reader",
		"config": map[string]any{
			"connection": []map[string]any{{
				"jdbcUrl":  []string{"jdbc:sqlite:" + srcDBPath},
				"password": "topsecret-source-password",
			}},
		},
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create reader ds: %d %s", rec.Code, rec.Body.String())
	}
	var srcDS store.DataSource
	_ = json.Unmarshal(rec.Body.Bytes(), &srcDS)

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

	rec = doJSON(t, srv, "POST", "/api/v1/collections", map[string]any{
		"sourceId":     srcDS.ID,
		"sourceTable":  "orders",
		"targetId":     dstDS.ID,
		"targetSchema": "ods",
		"targetTable":  "ods_orders",
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create collection: %d %s", rec.Code, rec.Body.String())
	}
	var col store.Collection
	_ = json.Unmarshal(rec.Body.Bytes(), &col)
	return &detailTestEnv{t: t, st: st, srv: srv, colID: col.ID}
}

func TestPreviewAndAddaxJobRedactSecrets(t *testing.T) {
	env := newDetailTestEnv(t)

	rec := doJSON(t, env.srv, "GET", "/api/v1/collections/"+env.colID+"/job-preview?bizDate=2027-01-01", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("job-preview: %d %s", rec.Code, rec.Body.String())
	}
	if bytes.Contains(rec.Body.Bytes(), []byte("topsecret-source-password")) {
		t.Fatalf("job-preview leaked plaintext password: %s", rec.Body.String())
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte("[REDACTED]")) {
		t.Fatalf("job-preview should redact sensitive fields: %s", rec.Body.String())
	}

	rec = doJSON(t, env.srv, "GET", "/api/v1/collections/"+env.colID+"/addax-job", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("addax-job template: %d %s", rec.Code, rec.Body.String())
	}
	var tmpl struct {
		Kind string `json:"kind"`
		Job  any    `json:"job"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &tmpl)
	if tmpl.Kind != "template" {
		t.Fatalf("expected template kind without executions, got %q", tmpl.Kind)
	}
	if bytes.Contains(rec.Body.Bytes(), []byte("topsecret-source-password")) {
		t.Fatalf("addax-job template leaked plaintext password")
	}

	ctx := context.Background()
	ex := &store.Execution{
		ID:           "exec-snap-1",
		JobID:        "job-1",
		JobName:      "ods_orders",
		CollectionID: env.colID,
		Status:       "succeeded",
		CreatedAt:    1000,
		JobSnapshot:  json.RawMessage(`{"job":{"content":[{"reader":{"parameter":{"password":"topsecret-snapshot-password"}}}]}}`),
	}
	if err := env.st.CreateExecution(ctx, ex); err != nil {
		t.Fatalf("CreateExecution: %v", err)
	}

	rec = doJSON(t, env.srv, "GET", "/api/v1/collections/"+env.colID+"/addax-job", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("addax-job snapshot: %d %s", rec.Code, rec.Body.String())
	}
	var snap struct {
		Kind        string `json:"kind"`
		ExecutionID string `json:"executionId"`
		Job         any    `json:"job"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &snap)
	if snap.Kind != "snapshot" || snap.ExecutionID != "exec-snap-1" {
		t.Fatalf("expected snapshot from exec-snap-1, got %+v", snap)
	}
	if bytes.Contains(rec.Body.Bytes(), []byte("topsecret-snapshot-password")) {
		t.Fatalf("addax-job snapshot leaked plaintext password")
	}
}

func TestManualColumnAndMappingSourceActivePreserved(t *testing.T) {
	env := newDetailTestEnv(t)

	rec := doJSON(t, env.srv, "POST", "/api/v1/collections/"+env.colID+"/columns", map[string]any{
		"sourceName": "manual_field",
		"sourceType": "string",
		"comment":    "manual",
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("add column: %d %s", rec.Code, rec.Body.String())
	}
	rec = doJSON(t, env.srv, "POST", "/api/v1/collections/"+env.colID+"/columns", map[string]any{
		"sourceName": "manual_field",
		"sourceType": "string",
	})
	if rec.Code != http.StatusConflict {
		t.Fatalf("duplicate column should be 409, got %d %s", rec.Code, rec.Body.String())
	}

	ctx := context.Background()
	mappings, err := env.st.ListColumnMappings(ctx, env.colID)
	if err != nil || len(mappings) != 1 {
		t.Fatalf("list mappings: %v %+v", err, mappings)
	}
	mappings[0].SourceActive = false
	if err := env.st.ReplaceColumnMappings(ctx, env.colID, mappings); err != nil {
		t.Fatalf("ReplaceColumnMappings: %v", err)
	}

	// A client saving mappings sends sourceActive=true; the server must keep the
	// previously detected "source column removed" state.
	mappings[0].SourceActive = true
	mappings[0].TargetColumn = "manual_field_renamed"
	rec = doJSON(t, env.srv, "PUT", "/api/v1/collections/"+env.colID+"/column-mappings", map[string]any{
		"mappings": mappings,
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("save mappings: %d %s", rec.Code, rec.Body.String())
	}
	var saved struct {
		Mappings []store.ColumnMapping `json:"mappings"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &saved)
	if len(saved.Mappings) != 1 || saved.Mappings[0].SourceActive {
		t.Fatalf("expected sourceActive=false preserved, got %+v", saved.Mappings)
	}
}

func TestFailuresPagination(t *testing.T) {
	env := newDetailTestEnv(t)
	ctx := context.Background()
	for _, id := range []string{"ff-1", "ff-2", "ff-3"} {
		f := &store.FailureFact{
			ID:           id,
			CollectionID: env.colID,
			Stage:        store.FailureStageExecution,
			Category:     store.FailureCategoryRuntime,
			Fingerprint:  "fp-" + id,
			Summary:      "failed " + id,
			CreatedAt:    int64(len(id)) * 1000,
		}
		if err := env.st.CreateFailureFact(ctx, f); err != nil {
			t.Fatalf("CreateFailureFact: %v", err)
		}
	}

	rec := doJSON(t, env.srv, "GET", "/api/v1/failures?collectionId="+env.colID+"&page=0&pageSize=2", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("failures page 0: %d %s", rec.Code, rec.Body.String())
	}
	var page0 struct {
		Failures []store.FailureFact `json:"failures"`
		Total    int                 `json:"total"`
		Page     int                 `json:"page"`
		PageSize int                 `json:"pageSize"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &page0)
	if page0.Total != 3 || len(page0.Failures) != 2 || page0.PageSize != 2 {
		t.Fatalf("unexpected page 0: %+v", page0)
	}

	rec = doJSON(t, env.srv, "GET", "/api/v1/failures?collectionId="+env.colID+"&page=1&pageSize=2", nil)
	_ = json.Unmarshal(rec.Body.Bytes(), &page0)
	if page0.Total != 3 || len(page0.Failures) != 1 {
		t.Fatalf("unexpected page 1: %+v", page0)
	}
}

func TestCollectionRuntimeDefaultsAndOverrides(t *testing.T) {
	env := newDetailTestEnv(t)

	rec := doJSON(t, env.srv, "GET", "/api/v1/collections/"+env.colID, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("get collection: %d %s", rec.Code, rec.Body.String())
	}
	var col map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &col)
	if got, _ := col["timeoutSec"].(float64); int(got) != 0 {
		t.Fatalf("unset timeoutSec should stay 0, got %v", col["timeoutSec"])
	}
	if got, _ := col["parallelism"].(float64); int(got) != 0 {
		t.Fatalf("unset parallelism should stay 0, got %v", col["parallelism"])
	}
	stored, err := env.st.GetCollection(context.Background(), env.colID)
	if err != nil {
		t.Fatalf("GetCollection: %v", err)
	}
	if stored.EffectiveTimeoutSec() != store.DefaultCollectionTimeoutSec {
		t.Fatalf("effective timeout = %d, want %d", stored.EffectiveTimeoutSec(), store.DefaultCollectionTimeoutSec)
	}

	// Unset parallelism must be omitted from the rendered job setting so the
	// worker falls back to conf/core.json parallelism.
	rec = doJSON(t, env.srv, "GET", "/api/v1/collections/"+env.colID+"/job-preview?bizDate=2027-01-01", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("job-preview: %d %s", rec.Code, rec.Body.String())
	}
	var preview struct {
		JobConfig struct {
			Job struct {
				Setting map[string]any `json:"setting"`
			} `json:"job"`
		} `json:"jobConfig"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &preview)
	if _, ok := preview.JobConfig.Job.Setting["parallelism"]; ok {
		t.Fatalf("unset parallelism must not be written to job.setting: %+v", preview.JobConfig.Job.Setting)
	}

	col["timeoutSec"] = 3600
	col["parallelism"] = 3
	rec = doJSON(t, env.srv, "PUT", "/api/v1/collections/"+env.colID, col)
	if rec.Code != http.StatusOK {
		t.Fatalf("update runtime: %d %s", rec.Code, rec.Body.String())
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &col)
	if got, _ := col["timeoutSec"].(float64); int(got) != 3600 {
		t.Fatalf("updated timeoutSec = %v, want 3600", col["timeoutSec"])
	}
	if got, _ := col["parallelism"].(float64); int(got) != 3 {
		t.Fatalf("updated parallelism = %v, want 3", col["parallelism"])
	}

	rec = doJSON(t, env.srv, "GET", "/api/v1/collections/"+env.colID+"/job-preview?bizDate=2027-01-01", nil)
	_ = json.Unmarshal(rec.Body.Bytes(), &preview)
	if got, _ := preview.JobConfig.Job.Setting["parallelism"].(float64); int(got) != 3 {
		t.Fatalf("rendered parallelism = %v, want 3", preview.JobConfig.Job.Setting["parallelism"])
	}

	col["timeoutSec"] = 0
	col["parallelism"] = 0
	rec = doJSON(t, env.srv, "PUT", "/api/v1/collections/"+env.colID, col)
	if rec.Code != http.StatusOK {
		t.Fatalf("clear runtime: %d %s", rec.Code, rec.Body.String())
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &col)
	if got, _ := col["timeoutSec"].(float64); int(got) != 0 {
		t.Fatalf("cleared timeoutSec = %v, want 0", col["timeoutSec"])
	}
	if got, _ := col["parallelism"].(float64); int(got) != 0 {
		t.Fatalf("cleared parallelism = %v, want 0", col["parallelism"])
	}
}

func TestDict5001WRTemplateReflectedInPreviewAndAddaxJob(t *testing.T) {
	env := newDetailTestEnv(t)
	ctx := context.Background()

	// Point the collection at an RDBMS writer target.
	dst := &store.DataSource{
		ID:           "ds-target-rdbms",
		Name:         "pg-target",
		Plugin:       "postgresqlwriter",
		Kind:         "writer",
		TargetFamily: store.TargetFamilyRDBMS,
		Enabled:      true,
		Config:       json.RawMessage(`{"username":"rw","password":"secret","connection":[{"jdbcUrl":"jdbc:postgresql://localhost/dw"}]}`),
	}
	if err := env.st.CreateDataSource(ctx, dst); err != nil {
		t.Fatalf("CreateDataSource: %v", err)
	}
	existing, err := env.st.GetCollection(ctx, env.colID)
	if err != nil {
		t.Fatalf("GetCollection: %v", err)
	}
	rdbmsCol := &store.Collection{
		ID:           "col-rdbms-wr-test",
		Name:         "orders-rdbms",
		SourceID:     existing.SourceID,
		SourceSchema: existing.SourceSchema,
		SourceTable:  existing.SourceTable,
		TargetID:     dst.ID,
		TargetSchema: "public",
		TargetTable:  "orders",
		WriteMode:    "overwrite",
		SchemaMode:   store.SchemaModeManaged,
	}
	if err := env.st.CreateCollection(ctx, rdbmsCol); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	// Update dict 5001 wR with preSql.
	updatedWR := `{
  "name": "${name}",
  "parameter": {
    "username": "${username}",
    "password": "${password}",
    "column": [${column}],
    "writeMode": "${writeMode}",
    "batchSize": 1024,
    "preSql": ["truncate table @table"],
    "postSql": [],
    "connection": {
      "table": ["${table}"],
      "jdbcUrl": "${jdbcUrl}"
    }
  }
}`
	rec := doJSON(t, env.srv, "PUT", "/api/v1/dicts/5001/items/wR", map[string]any{
		"itemValue": updatedWR,
		"remark":    "test preSql",
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("update dict 5001 wR: %d %s", rec.Code, rec.Body.String())
	}

	for _, endpoint := range []string{
		"/api/v1/collections/" + rdbmsCol.ID + "/job-preview?bizDate=2027-01-01",
		"/api/v1/collections/" + rdbmsCol.ID + "/addax-job",
	} {
		rec = doJSON(t, env.srv, "GET", endpoint, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s: %d %s", endpoint, rec.Code, rec.Body.String())
		}
		if !bytes.Contains(rec.Body.Bytes(), []byte("truncate table @table")) {
			t.Fatalf("GET %s missing preSql from dict 5001 wR: %s", endpoint, rec.Body.String())
		}
	}
}
