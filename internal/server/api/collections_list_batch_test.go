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
	if err := st.ReplacePartitionBindings(ctx, "c1", []store.PartitionBinding{
		{CollectionID: "c1", OrdinalNo: 1, PartitionName: "logdate", PartitionType: "string", ValueType: store.PartitionValueBizDate, DateFormat: "yyyyMMdd", UpdatedAt: baseTime},
		{CollectionID: "c1", OrdinalNo: 2, PartitionName: "logregion", PartitionType: "string", ValueType: store.PartitionValueConstant, ConstantValue: "cn", UpdatedAt: baseTime},
	}); err != nil {
		t.Fatalf("seed partition bindings: %v", err)
	}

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
	// Keyword matches qualified target_schema.target_table (case-insensitive).
	if got := listIDs("?q=DWD_FIN.LEDGER"); len(got) != 1 || got[0] != "c2" {
		t.Fatalf("qualified target search want [c2], got %v", got)
	}
	// Keyword matches qualified source_schema.source_table with escaped '%'.
	if got := listIDs("?q=public.orders_100%25"); len(got) != 1 || got[0] != "c1" {
		t.Fatalf("qualified source search want [c1], got %v", got)
	}
	// Keyword matches target endpoint ID.
	if got := listIDs("?q=dst-2"); len(got) != 1 || got[0] != "c2" {
		t.Fatalf("target id search want [c2], got %v", got)
	}
	// Keyword matching multiple partition bindings on c1 returns c1 exactly once (both unpaged and paged total).
	if got := listIDs("?q=log"); len(got) != 1 || got[0] != "c1" {
		t.Fatalf("partition binding search want [c1] once, got %v", got)
	}
	if rec := doJSON(t, srv, "GET", "/api/v1/collections?q=log&page=0&pageSize=10", nil); rec.Code != http.StatusOK {
		t.Fatalf("paged partition search -> %d %s", rec.Code, rec.Body.String())
	} else {
		var out struct {
			Collections []store.Collection `json:"collections"`
			Total       int64              `json:"total"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("decode paged partition search: %v", err)
		}
		if len(out.Collections) != 1 || out.Total != 1 || out.Collections[0].ID != "c1" {
			t.Fatalf("paged partition search want len=1 total=1 [c1], got len=%d total=%d %+v", len(out.Collections), out.Total, out.Collections)
		}
	}
	// Multi-status filter operates purely on daily collection_status (independent of paused).
	if got := listIDs("?statuses=E,N&sortField=id&sortOrder=asc"); len(got) != 2 || got[0] != "c2" || got[1] != "c3" {
		t.Fatalf("statuses=E,N want [c2 c3], got %v", got)
	}
	// Legacy status 'X' is no longer matched as a collection_status.
	if got := listIDs("?statuses=X"); len(got) != 0 {
		t.Fatalf("statuses=X want [], got %v", got)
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

	// Legacy status 'X' is rejected by batch-status; pausing uses batch-pause.
	rec = doJSONReq(t, srv, "POST", "/api/v1/collections/batch-status", token, map[string]any{
		"collectionIds": []string{"ca1", "ca2"},
		"status":        "X",
		"retryCount":    2,
	})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for legacy batch-status X, got %d %s", rec.Code, rec.Body.String())
	}

	// Batch pause sets paused=true without altering collection_status.
	rec = doJSONReq(t, srv, "POST", "/api/v1/collections/batch-pause", token, map[string]any{
		"collectionIds": []string{"ca1", "ca2"},
		"paused":        true,
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("batch-pause true: %d %s", rec.Code, rec.Body.String())
	}
	ca2, _ := st.GetCollection(ctx, "ca2")
	if !ca2.Paused || ca2.CollectionStatus != "E" {
		t.Fatalf("expected ca2 paused=true status preserved=E, got %+v", ca2)
	}

	// Updating collection_status to 'N' and retryCount preserves paused=true (orthogonal lifecycle).
	rec = doJSONReq(t, srv, "POST", "/api/v1/collections/batch-status", token, map[string]any{
		"collectionIds": []string{"ca1", "ca2"},
		"status":        "N",
		"retryCount":    2,
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("batch-status N: %d %s", rec.Code, rec.Body.String())
	}
	ca2, _ = st.GetCollection(ctx, "ca2")
	if !ca2.Paused || ca2.CollectionStatus != "N" || ca2.RetryCount != 2 {
		t.Fatalf("expected ca2 paused preserved=true status=N retry=2, got %+v", ca2)
	}

	// Unpause explicitly via batch-pause.
	rec = doJSONReq(t, srv, "POST", "/api/v1/collections/batch-pause", token, map[string]any{
		"collectionIds": []string{"ca1", "ca2"},
		"paused":        false,
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("batch-pause false: %d %s", rec.Code, rec.Body.String())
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

func TestCollectionListServerPagination(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "page.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()
	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test"})

	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "src-1", Name: "src-1", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: 1, UpdatedAt: 1})
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "src-2", Name: "src-2", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: 1, UpdatedAt: 1})

	// Deliberately share identical UpdatedAt and Name so default tie-breaker (c.id DESC) is exercised.
	for i := 1; i <= 5; i++ {
		srcID := "src-1"
		if i > 3 {
			srcID = "src-2"
		}
		if err := st.CreateCollection(ctx, &store.Collection{
			ID: "c-" + string(rune('0'+i)), Name: "same", SourceID: srcID,
			SourceTable: "tbl_" + string(rune('0'+i)), TargetTable: "tbl_" + string(rune('0'+i)),
			CollectionStatus: "N", CreatedAt: 100, UpdatedAt: 100,
		}); err != nil {
			t.Fatalf("seed c-%d: %v", i, err)
		}
	}

	// 1. Validation errors.
	for _, qs := range []string{"?page=-1", "?page=abc", "?pageSize=0", "?pageSize=-2", "?pageSize=xyz"} {
		if rec := doJSON(t, srv, "GET", "/api/v1/collections"+qs, nil); rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for %s, got %d: %s", qs, rec.Code, rec.Body.String())
		}
	}

	// 2. Unpaged & pageSize=-1 return all 5 with total=5.
	for _, qs := range []string{"", "?pageSize=-1"} {
		rec := doJSON(t, srv, "GET", "/api/v1/collections"+qs, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s -> %d %s", qs, rec.Code, rec.Body.String())
		}
		var out struct {
			Collections []store.Collection `json:"collections"`
			Total       int64              `json:"total"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if len(out.Collections) != 5 || out.Total != 5 {
			t.Fatalf("GET %s want 5/5, got len=%d total=%d", qs, len(out.Collections), out.Total)
		}
	}

	// 3. Walk pages 0..2 with pageSize=2 (disjoint union covers all 5 deterministically).
	seen := map[string]bool{}
	wantLens := []int{2, 2, 1}
	for p, wantLen := range wantLens {
		rec := doJSON(t, srv, "GET", "/api/v1/collections?page="+string(rune('0'+p))+"&pageSize=2", nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("page %d -> %d %s", p, rec.Code, rec.Body.String())
		}
		var out struct {
			Collections []store.Collection `json:"collections"`
			Page        int                `json:"page"`
			PageSize    int                `json:"pageSize"`
			Total       int64              `json:"total"`
			TotalPages  int                `json:"totalPages"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("decode page %d: %v", p, err)
		}
		if out.Page != p || out.PageSize != 2 || out.Total != 5 || out.TotalPages != 3 || len(out.Collections) != wantLen {
			t.Fatalf("unexpected page %d response: page=%d size=%d total=%d totalPages=%d len=%d",
				p, out.Page, out.PageSize, out.Total, out.TotalPages, len(out.Collections))
		}
		for _, c := range out.Collections {
			if seen[c.ID] {
				t.Fatalf("duplicate collection %s across pages", c.ID)
			}
			seen[c.ID] = true
		}
	}
	if len(seen) != 5 {
		t.Fatalf("expected 5 unique items across pages, got %d", len(seen))
	}

	// 4. Out-of-range page returns empty slice while preserving total/totalPages.
	rec := doJSON(t, srv, "GET", "/api/v1/collections?page=9&pageSize=2", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("out-of-range page -> %d %s", rec.Code, rec.Body.String())
	}
	var oor struct {
		Collections []store.Collection `json:"collections"`
		Total       int64              `json:"total"`
		TotalPages  int                `json:"totalPages"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &oor); err != nil {
		t.Fatalf("decode oor: %v", err)
	}
	if len(oor.Collections) != 0 || oor.Total != 5 || oor.TotalPages != 3 {
		t.Fatalf("unexpected oor response: %+v", oor)
	}

	// 5. Filter + pagination reports filtered total (not global total).
	rec = doJSON(t, srv, "GET", "/api/v1/collections?sourceId=src-1&page=0&pageSize=2", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("filtered page -> %d %s", rec.Code, rec.Body.String())
	}
	var filtered struct {
		Collections []store.Collection `json:"collections"`
		Total       int64              `json:"total"`
		TotalPages  int                `json:"totalPages"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &filtered); err != nil {
		t.Fatalf("decode filtered: %v", err)
	}
	if len(filtered.Collections) != 2 || filtered.Total != 3 || filtered.TotalPages != 2 {
		t.Fatalf("unexpected filtered page response: len=%d total=%d totalPages=%d",
			len(filtered.Collections), filtered.Total, filtered.TotalPages)
	}

	// 6. Clamping pageSize > 500 to 500.
	rec = doJSON(t, srv, "GET", "/api/v1/collections?page=0&pageSize=9999", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("clamped pageSize -> %d %s", rec.Code, rec.Body.String())
	}
	var clamped struct {
		PageSize int `json:"pageSize"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &clamped); err != nil || clamped.PageSize != 500 {
		t.Fatalf("expected pageSize clamped to 500, got %d err=%v", clamped.PageSize, err)
	}
}

func TestBatchRunAsyncEnqueueDedupAndAuth(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "batch-run.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test", AuthEnabled: true, JWTSecret: "test-secret-key"})

	pwHash, _ := HashPassword("secret123!")
	_ = st.CreateUser(ctx, &store.User{ID: "u-op", Username: "op", PasswordHash: pwHash, Role: store.RoleUser, Enabled: true, CreatedAt: 1, UpdatedAt: 1})
	_ = st.ReplaceSourceGrants(ctx, "u-op", []string{"src-a", "src-disabled"}, "admin", 1)
	token, _, err := srv.jwt.Sign("u-op", "op", store.RoleUser)
	if err != nil {
		t.Fatalf("sign token: %v", err)
	}

	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "src-a", Name: "src-a", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: 1, UpdatedAt: 1})
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "src-disabled", Name: "src-disabled", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: false, CreatedAt: 1, UpdatedAt: 1})
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "src-b", Name: "src-b", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: 1, UpdatedAt: 1})

	_ = st.CreateCollection(ctx, &store.Collection{ID: "c1", Name: "c1", SourceID: "src-a", SourceTable: "t1", TargetTable: "t1", CollectionStatus: "N", CreatedAt: 1, UpdatedAt: 1})
	_ = st.CreateCollection(ctx, &store.Collection{ID: "c-ret", Name: "c-ret", SourceID: "src-a", SourceTable: "t2", TargetTable: "t2", CollectionStatus: "N", RetiredAt: 10, CreatedAt: 1, UpdatedAt: 1})
	_ = st.CreateCollection(ctx, &store.Collection{ID: "c-dis", Name: "c-dis", SourceID: "src-disabled", SourceTable: "t3", TargetTable: "t3", CollectionStatus: "N", CreatedAt: 1, UpdatedAt: 1})
	_ = st.CreateCollection(ctx, &store.Collection{ID: "c-unauth", Name: "c-unauth", SourceID: "src-b", SourceTable: "t4", TargetTable: "t4", CollectionStatus: "N", CreatedAt: 1, UpdatedAt: 1})

	// Mixing unauthorized source must return 403 and enqueue nothing.
	rec := doJSONReq(t, srv, "POST", "/api/v1/collections/batch-run", token, map[string]any{
		"collectionIds": []string{"c1", "c-unauth"},
	})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on unauthorized batch-run, got %d %s", rec.Code, rec.Body.String())
	}
	if pending, _ := st.ListPendingExecutions(ctx, time.Now().UnixMilli(), 10); len(pending) != 0 {
		t.Fatalf("expected 0 pending executions after 403, got %d", len(pending))
	}

	// Valid batch returns 202 immediately with pending execution IDs even with no worker connected.
	rec = doJSONReq(t, srv, "POST", "/api/v1/collections/batch-run", token, map[string]any{
		"collectionIds": []string{"c1", "c-ret", "c-dis", "missing-id"},
	})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted, got %d %s", rec.Code, rec.Body.String())
	}
	var res struct {
		Total     int                `json:"total"`
		Submitted int                `json:"submitted"`
		Skipped   int                `json:"skipped"`
		Failed    int                `json:"failed"`
		Items     []batchItemOutcome `json:"items"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if res.Total != 4 || res.Submitted != 1 || res.Skipped != 2 || res.Failed != 1 {
		t.Fatalf("unexpected batch-run counts: %+v", res)
	}
	c1, _ := st.GetCollection(ctx, "c1")
	if c1.CollectionStatus != store.CollectionStatusWaiting || c1.LastStatus != "pending" {
		t.Fatalf("expected c1 status=W lastStatus=pending, got status=%s lastStatus=%s", c1.CollectionStatus, c1.LastStatus)
	}

	// Submitting c1 again while still pending skips duplicate enqueue.
	rec = doJSONReq(t, srv, "POST", "/api/v1/collections/batch-run", token, map[string]any{
		"collectionIds": []string{"c1"},
	})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 on duplicate batch-run, got %d %s", rec.Code, rec.Body.String())
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
		t.Fatalf("decode dup response: %v", err)
	}
	if res.Submitted != 0 || res.Skipped != 1 {
		t.Fatalf("expected duplicate pending submission skipped, got %+v", res)
	}
}

func TestCollectionKeywordSearchEmptySchema(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "empty-schema.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test"})

	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "src-1", Name: "src-1", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: 1, UpdatedAt: 1})
	if err := st.CreateCollection(ctx, &store.Collection{
		ID: "c-noschema", Name: "noschema", SourceID: "src-1", SourceSchema: "", SourceTable: "all_datatypes_test",
		TargetID: "", TargetSchema: "", TargetTable: "all_datatypes_test",
		CollectionStatus: "N", CreatedAt: 1, UpdatedAt: 1,
	}); err != nil {
		t.Fatalf("seed c-noschema: %v", err)
	}
	if err := st.CreateCollection(ctx, &store.Collection{
		ID: "c-withschema", Name: "withschema", SourceID: "src-1", SourceSchema: "odswg", SourceTable: "all_datatypes_test",
		TargetID: "", TargetSchema: "odswg", TargetTable: "all_datatypes_test",
		CollectionStatus: "N", CreatedAt: 2, UpdatedAt: 2,
	}); err != nil {
		t.Fatalf("seed c-withschema: %v", err)
	}

	searchIDs := func(q string) []string {
		t.Helper()
		rec := doJSON(t, srv, "GET", "/api/v1/collections?q="+q, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET q=%s -> %d %s", q, rec.Code, rec.Body.String())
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

	if got := searchIDs("odswg.all_datatypes_test"); len(got) != 1 || got[0] != "c-withschema" {
		t.Fatalf("want [c-withschema], got %v", got)
	}
	// Leading dot matches "odswg.all_datatypes_test" as a substring, not the empty-schema row.
	if got := searchIDs(".all_datatypes_test"); len(got) != 1 || got[0] != "c-withschema" {
		t.Fatalf("want [c-withschema] for leading dot, got %v", got)
	}
	if got := searchIDs("all_datatypes_test"); len(got) != 2 {
		t.Fatalf("want both collections matching table name, got %v", got)
	}
}

func TestListCollectionOptions(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	st, err := store.OpenSQLite(filepath.Join(tmp, "options.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test"})

	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "src-1", Name: "mysql-alpha", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: 1, UpdatedAt: 1})
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "src-2", Name: "pg-beta", Plugin: "postgresreader", Kind: "reader", Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: 1, UpdatedAt: 1})

	seed := func(id, srcID, schema, tbl string, retiredAt int64) {
		if err := st.CreateCollection(ctx, &store.Collection{
			ID: id, Name: tbl, SourceID: srcID, SourceSchema: schema, SourceTable: tbl,
			TargetID: "dst-1", TargetSchema: "ods", TargetTable: tbl,
			WriteMode: "overwrite", SchemaMode: "MANAGED", RetiredAt: retiredAt,
			CollectionStatus: "Y", RetryCount: 3, MaxRetries: 3, CreatedAt: 1, UpdatedAt: 1,
		}); err != nil {
			t.Fatalf("seed %s: %v", id, err)
		}
	}
	seed("c1", "src-1", "sales", "orders_100%", 0)
	seed("c2", "src-1", "sales", "orders_ext", 0)
	seed("c3", "src-2", "core", "users", 0)
	seed("c4", "src-1", "sales", "orders_old", 123456)

	getOpts := func(qs string) ([]store.CollectionOption, bool) {
		t.Helper()
		rec := doJSON(t, srv, "GET", "/api/v1/collections/options"+qs, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /api/v1/collections/options%s -> %d %s", qs, rec.Code, rec.Body.String())
		}
		var out struct {
			Options []store.CollectionOption `json:"options"`
			HasMore bool                     `json:"hasMore"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("decode: %v", err)
		}
		return out.Options, out.HasMore
	}

	if rec := doJSON(t, srv, "GET", "/api/v1/collections/options?limit=0", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid limit, got %d", rec.Code)
	}

	all, hasMore := getOpts("?scope=all&limit=2")
	if len(all) != 2 || !hasMore {
		t.Fatalf("expected 2 items with hasMore=true, got len=%d hasMore=%v", len(all), hasMore)
	}

	active, hasMore := getOpts("?scope=active&sourceId=src-1")
	if len(active) != 2 || hasMore {
		t.Fatalf("expected 2 active items for src-1 with hasMore=false, got len=%d hasMore=%v", len(active), hasMore)
	}

	// Literal '%' must be escaped so it matches only orders_100%.
	escaped, _ := getOpts("?scope=active&q=100%25")
	if len(escaped) != 1 || escaped[0].ID != "c1" {
		t.Fatalf("expected [c1] for escaped LIKE query, got %+v", escaped)
	}

	// Match by source name and qualified schema.table.
	bySrc, _ := getOpts("?scope=active&q=pg-beta")
	if len(bySrc) != 1 || bySrc[0].ID != "c3" {
		t.Fatalf("expected [c3] for source name match, got %+v", bySrc)
	}
	byQual, _ := getOpts("?scope=all&q=sales.orders_old")
	if len(byQual) != 1 || byQual[0].ID != "c4" || byQual[0].RetiredAt != 123456 {
		t.Fatalf("expected [c4] for qualified retired match, got %+v", byQual)
	}
}
