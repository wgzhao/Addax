package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/workerproto"
)

func TestExecutionJobSnapshotRBACAndScoping(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "snap-api.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	sched := scheduler.New(st, "", nil)
	defer sched.Close()

	srv := NewServer(st, sched, Options{
		Version:     "test",
		AuthEnabled: true,
		JWTSecret:   "test-secret-key-for-snapshot-rbac",
	})

	nowMs := time.Now().UnixMilli()
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "src-a", Name: "src-a", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{"password":"p-a"}`), Enabled: true, CreatedAt: nowMs, UpdatedAt: nowMs})
	_ = st.CreateDataSource(ctx, &store.DataSource{ID: "src-b", Name: "src-b", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{"password":"p-b"}`), Enabled: true, CreatedAt: nowMs, UpdatedAt: nowMs})

	_ = st.CreateCollection(ctx, &store.Collection{ID: "col-a", Name: "col-a", SourceID: "src-a", SourceTable: "t1", TargetTable: "t1", CollectionStatus: store.CollectionStatusCollected, CreatedAt: nowMs, UpdatedAt: nowMs})
	_ = st.CreateCollection(ctx, &store.Collection{ID: "col-b", Name: "col-b", SourceID: "src-b", SourceTable: "t2", TargetTable: "t2", CollectionStatus: store.CollectionStatusCollected, CreatedAt: nowMs, UpdatedAt: nowMs})

	// Seed a legacy unredacted snapshot to verify defense-in-depth redaction on API read.
	legacySnap := json.RawMessage(`{"job":{"content":[{"reader":{"name":"mysqlreader","parameter":{"username":"u","password":"leaked-legacy-password"}},"writer":{"name":"streamwriter","parameter":{}}}]}}`)
	_ = st.CreateExecution(ctx, &store.Execution{
		ID:           "exec-a1",
		JobID:        "col-a",
		JobName:      "col-a",
		CollectionID: "col-a",
		TriggerType:  store.TriggerManual,
		BizDate:      "2026-12-30",
		Status:       workerproto.StatusSucceeded,
		JobSnapshot:  legacySnap,
		CreatedAt:    nowMs,
		StartedAt:    nowMs,
	})
	_ = st.CreateExecution(ctx, &store.Execution{
		ID:           "exec-a2-empty",
		JobID:        "col-a",
		JobName:      "col-a",
		CollectionID: "col-a",
		Status:       workerproto.StatusSucceeded,
		JobDigest:    "deadbeef",
		JobSnapshot:  json.RawMessage(`{}`),
		CreatedAt:    nowMs + 1,
		StartedAt:    nowMs + 1,
	})
	_ = st.CreateExecution(ctx, &store.Execution{
		ID:           "exec-b1",
		JobID:        "col-b",
		JobName:      "col-b",
		CollectionID: "col-b",
		Status:       workerproto.StatusSucceeded,
		JobSnapshot:  json.RawMessage(`{"job":{"content":[{"reader":{"name":"mysqlreader","parameter":{"password":"b-secret"}}}]}}`),
		CreatedAt:    nowMs,
		StartedAt:    nowMs,
	})

	hash, _ := HashPassword("pass1234")
	_ = st.CreateUser(ctx, &store.User{ID: "u-admin", Username: "admin", PasswordHash: hash, Role: store.RoleAdmin, Enabled: true, CreatedAt: nowMs, UpdatedAt: nowMs})
	_ = st.CreateUser(ctx, &store.User{ID: "u-op-a", Username: "op-a", PasswordHash: hash, Role: store.RoleUser, Enabled: true, CreatedAt: nowMs, UpdatedAt: nowMs})
	_ = st.CreateUser(ctx, &store.User{ID: "u-guest", Username: "guest", PasswordHash: hash, Role: store.RoleGuest, Enabled: true, CreatedAt: nowMs, UpdatedAt: nowMs})
	_ = st.ReplaceSourceGrants(ctx, "u-op-a", []string{"src-a"}, "u-admin", nowMs)

	adminTok, _, _ := srv.jwt.Sign("u-admin", "admin", store.RoleAdmin)
	opATok, _, _ := srv.jwt.Sign("u-op-a", "op-a", store.RoleUser)
	guestTok, _, _ := srv.jwt.Sign("u-guest", "guest", store.RoleGuest)

	doReq := func(method, path, token string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec
	}

	// 1. Execution list exposes hasJobSnapshot only and never leaks jobSnapshot JSON (even to guest).
	rec := doReq(http.MethodGet, "/api/v1/collections/col-a/executions", guestTok)
	if rec.Code != http.StatusOK {
		t.Fatalf("list executions expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "jobSnapshot") || strings.Contains(rec.Body.String(), "leaked-legacy-password") {
		t.Fatalf("execution list leaked job snapshot: %s", rec.Body.String())
	}
	var listBody struct {
		Executions []struct {
			ID             string `json:"id"`
			HasJobSnapshot bool   `json:"hasJobSnapshot"`
		} `json:"executions"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listBody); err != nil {
		t.Fatalf("unmarshal list: %v", err)
	}
	if len(listBody.Executions) != 2 {
		t.Fatalf("expected 2 executions, got %d", len(listBody.Executions))
	}
	hasMap := map[string]bool{}
	for _, it := range listBody.Executions {
		hasMap[it.ID] = it.HasJobSnapshot
	}
	if !hasMap["exec-a1"] || hasMap["exec-a2-empty"] {
		t.Fatalf("unexpected hasJobSnapshot flags: %+v", hasMap)
	}

	// 2. Single execution GET also hides jobSnapshot.
	rec = doReq(http.MethodGet, "/api/v1/executions/exec-a1", guestTok)
	if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), "leaked-legacy-password") || strings.Contains(rec.Body.String(), `"jobSnapshot"`) {
		t.Fatalf("GET /executions/{id} leaked snapshot: code=%d body=%s", rec.Code, rec.Body.String())
	}

	// 3. Guest gets 403 on both collection-scoped and generic snapshot endpoints.
	if rec := doReq(http.MethodGet, "/api/v1/collections/col-a/executions/exec-a1/job", guestTok); rec.Code != http.StatusForbidden {
		t.Fatalf("guest expected 403 on collection snapshot, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(http.MethodGet, "/api/v1/executions/exec-a1/job", guestTok); rec.Code != http.StatusForbidden {
		t.Fatalf("guest expected 403 on execution snapshot, got %d: %s", rec.Code, rec.Body.String())
	}

	// 4. Operator for src-a gets 403 on col-b even when passing a bogus execution ID (authz before lookup).
	if rec := doReq(http.MethodGet, "/api/v1/collections/col-b/executions/nonexistent/job", opATok); rec.Code != http.StatusForbidden {
		t.Fatalf("op-a expected 403 before lookup on col-b, got %d: %s", rec.Code, rec.Body.String())
	}

	// 5. Cross-collection ID probing on col-a returns 404.
	if rec := doReq(http.MethodGet, "/api/v1/collections/col-a/executions/exec-b1/job", opATok); rec.Code != http.StatusNotFound {
		t.Fatalf("cross-collection lookup expected 404, got %d: %s", rec.Code, rec.Body.String())
	}

	// 6. Empty/purged snapshot returns 404 with expected message.
	rec = doReq(http.MethodGet, "/api/v1/collections/col-a/executions/exec-a2-empty/job", opATok)
	if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), errNoJobSnapshot) {
		t.Fatalf("empty snapshot expected 404 %q, got %d: %s", errNoJobSnapshot, rec.Code, rec.Body.String())
	}

	// 7. Operator for src-a can read col-a snapshot and receives redacted JSON + SHA-256 digest.
	rec = doReq(http.MethodGet, "/api/v1/collections/col-a/executions/exec-a1/job", opATok)
	if rec.Code != http.StatusOK {
		t.Fatalf("op-a expected 200 on col-a snapshot, got %d: %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "leaked-legacy-password") || !strings.Contains(rec.Body.String(), scheduler.RedactedSnapshotValue) {
		t.Fatalf("snapshot response was not redacted: %s", rec.Body.String())
	}
	var snapResp struct {
		ExecutionID  string `json:"executionId"`
		CollectionID string `json:"collectionId"`
		JobDigest    string `json:"jobDigest"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &snapResp); err != nil {
		t.Fatalf("unmarshal snapshot: %v", err)
	}
	if snapResp.ExecutionID != "exec-a1" || snapResp.CollectionID != "col-a" || len(snapResp.JobDigest) != 64 {
		t.Fatalf("unexpected snapshot metadata: %+v", snapResp)
	}

	// 8. Admin can read col-b via generic endpoint and receives redacted JSON.
	rec = doReq(http.MethodGet, "/api/v1/executions/exec-b1/job", adminTok)
	if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), "b-secret") || !strings.Contains(rec.Body.String(), scheduler.RedactedSnapshotValue) {
		t.Fatalf("admin generic snapshot failed or leaked: code=%d body=%s", rec.Code, rec.Body.String())
	}

	// 9. Rerun of purged snapshot returns 409 Conflict instead of dispatching empty config.
	rec = doReq(http.MethodPost, "/api/v1/executions/exec-a2-empty/rerun", opATok)
	if rec.Code != http.StatusConflict {
		t.Fatalf("rerun purged snapshot expected 409, got %d: %s", rec.Code, rec.Body.String())
	}
}
