package api

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	_ "github.com/wgzhao/addax/internal/plugins/builtin"
	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
)

func TestCollectionListAdvancedFiltersAndSort(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	st, err := store.OpenSQLite(filepath.Join(tmp, "filter.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test"})

	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "src-a", Name: "alpha-src", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: 1, UpdatedAt: 1})
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "src-b", Name: "beta-src", Plugin: "postgresreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: false, CreatedAt: 1, UpdatedAt: 1})
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "dst-1", Name: "hive-prod", Plugin: "hdfswriter", Kind: "writer", TargetFamily: store.TargetFamilyHDFS, Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: 1, UpdatedAt: 1})
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "dst-2", Name: "doris-dw", Plugin: "doriswriter", Kind: "writer", TargetFamily: store.TargetFamilyRDBMS, Config: json.RawMessage(`{}`), Enabled: false, CreatedAt: 1, UpdatedAt: 1})

	baseTime := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC).UnixMilli()
	seedCol := func(id, srcID, dstID, dstSchema, tbl, writeMode, schemaMode, colStatus string, paused bool, retiredAt int64, execID string, durSec int64, finishedAt int64) {
		if err := st.CreateCollection(ctx, &store.Collection{
			ID: id, Name: tbl, SourceID: srcID, SourceSchema: "public", SourceTable: tbl,
			TargetID: dstID, TargetSchema: dstSchema, TargetTable: tbl,
			WriteMode: writeMode, SchemaMode: schemaMode, Paused: paused, RetiredAt: retiredAt,
			CollectionStatus: colStatus, RetryCount: 3, MaxRetries: 3,
			CreatedAt: finishedAt, UpdatedAt: finishedAt,
		}); err != nil {
			t.Fatalf("seed collection %s: %v", id, err)
		}
		if execID != "" {
			startedAt := finishedAt - durSec*1000
			if err := st.CreateExecution(ctx, &store.Execution{
				ID: execID, JobID: "job-" + id, JobName: tbl, CollectionID: id,
				Status: "succeeded", CreatedAt: startedAt, StartedAt: startedAt, FinishedAt: finishedAt,
			}); err != nil {
				t.Fatalf("seed exec %s: %v", execID, err)
			}
			_ = st.UpdateCollectionLastRun(ctx, id, "succeeded", execID, "2026-12-20", finishedAt)
		}
	}

	seedCol("c1", "src-a", "dst-1", "ods_app", "orders_100%", "overwrite", "MANAGED", "Y", false, 0, "e1", 90, baseTime)
	seedCol("c2", "src-a", "dst-2", "dwd_fin", "ledger", "append", "EXTERNAL", "E", false, 0, "e2", 180, baseTime+86_400_000)
	seedCol("c3", "src-b", "dst-1", "ods_app", "users", "insert", "MANAGED", "N", true, 0, "", 0, baseTime+2*86_400_000)
	seedCol("c4", "src-a", "dst-1", "ods_app", "old_tbl", "overwrite", "MANAGED", "Y", false, baseTime, "e4", 120, baseTime)

	listIDs := func(qs string) []string {
		t.Helper()
		rec := doJSON(t, srv, "GET", "/api/v1/collections"+qs, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /api/v1/collections%s -> %d %s", qs, rec.Code, rec.Body.String())
		}
		var out struct {
			Collections []store.Collection `json:"collections"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("decode: %v", err)
		}
		ids := make([]string, len(out.Collections))
		for i, c := range out.Collections {
			ids[i] = c.ID
		}
		return ids
	}

	// Negative duration rejected with 400 per ADR-0018.
	if rec := doJSON(t, srv, "GET", "/api/v1/collections?durationFrom=-1", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for negative durationFrom, got %d", rec.Code)
	}
	if rec := doJSON(t, srv, "GET", "/api/v1/collections?durationFrom=100&durationTo=10", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for durationFrom > durationTo, got %d", rec.Code)
	}

	// Literal '%' in keyword search must not act as wildcard.
	if got := listIDs("?q=%25"); len(got) != 1 || got[0] != "c1" {
		t.Fatalf("escaped %% search want [c1], got %v", got)
	}
	// Keyword matches target name ("doris").
	if got := listIDs("?q=doris"); len(got) != 1 || got[0] != "c2" {
		t.Fatalf("target name search want [c2], got %v", got)
	}
	// Multi-status mixing paused ('X') and failed ('E').
	if got := listIDs("?statuses=E,X&sortField=id&sortOrder=asc"); len(got) != 2 || got[0] != "c2" || got[1] != "c3" {
		t.Fatalf("statuses=E,X want [c2 c3], got %v", got)
	}
	// Duration range excludes unrun (0s) and includes retired only in scope=all.
	if got := listIDs("?durationFrom=60&durationTo=150"); len(got) != 1 || got[0] != "c1" {
		t.Fatalf("duration 60..150 active want [c1], got %v", got)
	}
	if got := listIDs("?scope=all&durationFrom=60&durationTo=150&sortField=duration&sortOrder=desc"); len(got) != 2 || got[0] != "c4" || got[1] != "c1" {
		t.Fatalf("duration 60..150 all sorted desc want [c4 c1], got %v", got)
	}
	// WriteMode & SchemaMode filters.
	if got := listIDs("?writeModes=append,insert&sortField=id&sortOrder=asc"); len(got) != 2 || got[0] != "c2" || got[1] != "c3" {
		t.Fatalf("writeModes want [c2 c3], got %v", got)
	}
	if got := listIDs("?schemaModes=EXTERNAL"); len(got) != 1 || got[0] != "c2" {
		t.Fatalf("schemaModes=EXTERNAL want [c2], got %v", got)
	}
	// Source/Target enabled tristates.
	if got := listIDs("?sourceEnabled=false"); len(got) != 1 || got[0] != "c3" {
		t.Fatalf("sourceEnabled=false want [c3], got %v", got)
	}
	if got := listIDs("?targetEnabled=false"); len(got) != 1 || got[0] != "c2" {
		t.Fatalf("targetEnabled=false want [c2], got %v", got)
	}
	// Date range (endFrom/endTo).
	if got := listIDs("?endFrom=2026-12-21&endTo=2026-12-21"); len(got) != 1 || got[0] != "c2" {
		t.Fatalf("endFrom/endTo 2026-12-21 want [c2], got %v", got)
	}
	// Unknown sortField falls back safely without 500.
	if got := listIDs("?sortField=drop_table_users&sortOrder=asc"); len(got) != 3 {
		t.Fatalf("invalid sortField should fall back cleanly, got %v", got)
	}
}

func TestCollectionBatchActionsAndAuthAtomicity(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	st, err := store.OpenSQLite(filepath.Join(tmp, "batch.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test", AuthEnabled: true, JWTSecret: "test-secret-key"})

	pwHash, _ := HashPassword("secret123!")
	_ = st.CreateUser(ctx, &store.User{ID: "u-op", Username: "op", PasswordHash: pwHash, Role: store.RoleUser, Enabled: true, CreatedAt: 1, UpdatedAt: 1})
	_ = st.ReplaceSourceGrants(ctx, "u-op", []string{"src-a"}, "admin", 1)
	token, _, err := srv.jwt.Sign("u-op", "op", store.RoleUser)
	if err != nil {
		t.Fatalf("sign token: %v", err)
	}

	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "src-a", Name: "src-a", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: 1, UpdatedAt: 1})
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "src-b", Name: "src-b", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: 1, UpdatedAt: 1})

	_ = st.CreateCollection(ctx, &store.Collection{ID: "ca1", Name: "ca1", SourceID: "src-a", SourceTable: "t1", TargetTable: "t1", CollectionStatus: "N", RetryCount: 3, MaxRetries: 3, CreatedAt: 1, UpdatedAt: 1})
	_ = st.CreateCollection(ctx, &store.Collection{ID: "ca2", Name: "ca2", SourceID: "src-a", SourceTable: "t2", TargetTable: "t2", CollectionStatus: "E", RetryCount: 1, MaxRetries: 3, CreatedAt: 1, UpdatedAt: 1})
	_ = st.CreateCollection(ctx, &store.Collection{ID: "cb1", Name: "cb1", SourceID: "src-b", SourceTable: "t3", TargetTable: "t3", CollectionStatus: "E", RetryCount: 1, MaxRetries: 3, CreatedAt: 1, UpdatedAt: 1})

	// Mixing authorized (src-a) and unauthorized (src-b) must return 403 and mutate NOTHING.
	rec := doJSONReq(t, srv, "POST", "/api/v1/collections/batch-status", token, map[string]any{
		"collectionIds": []string{"ca1", "cb1"},
		"status":        "Y",
		"retryCount":    5,
	})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on mixed-source batch-status, got %d %s", rec.Code, rec.Body.String())
	}
	ca1, _ := st.GetCollection(ctx, "ca1")
	if ca1.CollectionStatus != "N" || ca1.RetryCount != 3 {
		t.Fatalf("ca1 must not be partially mutated on 403: %+v", ca1)
	}

	// Authorized batch status update to 'X' sets paused=true without wiping collection_status.
	rec = doJSONReq(t, srv, "POST", "/api/v1/collections/batch-status", token, map[string]any{
		"collectionIds": []string{"ca1", "ca2"},
		"status":        "X",
		"retryCount":    2,
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("batch-status X: %d %s", rec.Code, rec.Body.String())
	}
	ca2, _ := st.GetCollection(ctx, "ca2")
	if !ca2.Paused || ca2.RetryCount != 2 {
		t.Fatalf("expected ca2 paused=true retry=2, got %+v", ca2)
	}

	// Updating to 'N' clears paused.
	rec = doJSONReq(t, srv, "POST", "/api/v1/collections/batch-status", token, map[string]any{
		"collectionIds": []string{"ca1", "ca2"},
		"status":        "N",
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("batch-status N: %d %s", rec.Code, rec.Body.String())
	}
	ca2, _ = st.GetCollection(ctx, "ca2")
	if ca2.Paused || ca2.CollectionStatus != "N" || ca2.RetryCount != 2 {
		t.Fatalf("expected ca2 unpaused status=N retry preserved=2, got %+v", ca2)
	}

	// Batch retire + batch restore.
	rec = doJSONReq(t, srv, "POST", "/api/v1/collections/batch-retire", token, map[string]any{
		"collectionIds": []string{"ca1", "ca2"},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("batch-retire: %d %s", rec.Code, rec.Body.String())
	}
	ca1, _ = st.GetCollection(ctx, "ca1")
	if ca1.RetiredAt == 0 {
		t.Fatalf("expected ca1 retired")
	}
	// Retired collections must not be mutated by batch-status.
	rec = doJSONReq(t, srv, "POST", "/api/v1/collections/batch-status", token, map[string]any{
		"collectionIds": []string{"ca1"},
		"status":        "Y",
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("batch-status on retired: %d %s", rec.Code, rec.Body.String())
	}
	ca1, _ = st.GetCollection(ctx, "ca1")
	if ca1.CollectionStatus == "Y" {
		t.Fatalf("retired collection ca1 must be skipped by batch-status")
	}

	rec = doJSONReq(t, srv, "POST", "/api/v1/collections/batch-restore", token, map[string]any{
		"collectionIds": []string{"ca1", "ca2"},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("batch-restore: %d %s", rec.Code, rec.Body.String())
	}
	ca1, _ = st.GetCollection(ctx, "ca1")
	if ca1.RetiredAt != 0 {
		t.Fatalf("expected ca1 restored")
	}

	// Global batch schema refresh without collectionIds requires admin.
	rec = doJSONReq(t, srv, "POST", "/api/v1/collections/schema/refresh-batch", token, map[string]any{"mode": "need"})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for non-admin global schema refresh, got %d", rec.Code)
	}
}
