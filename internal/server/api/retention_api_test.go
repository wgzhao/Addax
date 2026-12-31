package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
)

func TestCleanupEndpointsRBACDryRunAndAudit(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "cleanup-api.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	sched := scheduler.New(st, "", nil)
	defer sched.Close()

	srv := NewServer(st, sched, Options{
		Version:     "test",
		AuthEnabled: true,
		JWTSecret:   "test-secret-for-retention-api",
	})

	nowMs := time.Now().UnixMilli()
	hash, _ := HashPassword("pass1234")
	_ = st.CreateUser(ctx, &store.User{ID: "u-admin", Username: "admin", PasswordHash: hash, Role: store.RoleAdmin, Enabled: true, CreatedAt: nowMs, UpdatedAt: nowMs})
	_ = st.CreateUser(ctx, &store.User{ID: "u-user", Username: "operator", PasswordHash: hash, Role: store.RoleUser, Enabled: true, CreatedAt: nowMs, UpdatedAt: nowMs})

	adminTok, _, _ := srv.jwt.Sign("u-admin", "admin", store.RoleAdmin)
	userTok, _, _ := srv.jwt.Sign("u-user", "operator", store.RoleUser)

	oldTs := time.Date(2025, 5, 1, 10, 0, 0, 0, time.UTC).UnixMilli()
	newTs := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC).UnixMilli()

	_ = st.CreateExecution(ctx, &store.Execution{ID: "exec-1", JobID: "j1", JobName: "j1", Status: "failed", CreatedAt: oldTs})
	_ = st.AppendLog(ctx, store.LogEntry{ExecutionID: "exec-1", Seq: 1, Stream: "stdout", Data: "old-log", Timestamp: oldTs})
	_ = st.AppendLog(ctx, store.LogEntry{ExecutionID: "exec-1", Seq: 2, Stream: "stdout", Data: "new-log", Timestamp: newTs})

	_ = st.CreateFailureFact(ctx, &store.FailureFact{ID: "f-old-exec", ExecutionID: "exec-1", CollectionID: "c1", SourceID: "s1", Stage: "EXECUTION", Category: "NETWORK", Fingerprint: "fp1", Summary: "old", CreatedAt: oldTs})
	_ = st.CreateFailureFact(ctx, &store.FailureFact{ID: "f-old-ddl", ExecutionID: "exec-1", CollectionID: "c1", SourceID: "s1", Stage: "TARGET_SCHEMA", Category: "CONTRACT", Fingerprint: "fp2", Summary: "ddl", CreatedAt: oldTs})
	_ = st.CreateFailureFact(ctx, &store.FailureFact{ID: "f-new-exec", ExecutionID: "exec-1", CollectionID: "c1", SourceID: "s1", Stage: "EXECUTION", Category: "NETWORK", Fingerprint: "fp1", Summary: "new", CreatedAt: newTs})

	doJSON := func(path, token, body string) *httptest.ResponseRecorder {
		var buf *bytes.Buffer
		if body == "" {
			buf = bytes.NewBuffer(nil)
		} else {
			buf = bytes.NewBufferString(body)
		}
		req := httptest.NewRequest(http.MethodPost, path, buf)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec
	}

	// Non-admin must receive 403 on both cleanup endpoints.
	if rec := doJSON("/api/v1/logs/cleanup?before=2026-01-01", userTok, ""); rec.Code != http.StatusForbidden {
		t.Fatalf("non-admin logs cleanup expected 403, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doJSON("/api/v1/failures/cleanup", userTok, `{"before":"2026-01-01"}`); rec.Code != http.StatusForbidden {
		t.Fatalf("non-admin failures cleanup expected 403, got %d: %s", rec.Code, rec.Body.String())
	}

	// Missing / invalid date must return 400.
	if rec := doJSON("/api/v1/logs/cleanup", adminTok, `{}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("missing before expected 400, got %d", rec.Code)
	}
	if rec := doJSON("/api/v1/failures/cleanup", adminTok, `{"before":"not-a-date"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid before expected 400, got %d", rec.Code)
	}
	if rec := doJSON("/api/v1/logs/cleanup?before=2026-01-01&dryRun=maybe", adminTok, ""); rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid dryRun expected 400, got %d", rec.Code)
	}

	// Dry-run log cleanup via query param + empty body.
	rec := doJSON("/api/v1/logs/cleanup?before=2026-01-01&dryRun=true", adminTok, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("logs dryRun expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var logDry cleanupResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &logDry); err != nil {
		t.Fatalf("decode dryRun resp: %v", err)
	}
	if !logDry.DryRun || logDry.Matched != 1 || logDry.Deleted != 0 {
		t.Fatalf("unexpected logs dryRun resp: %+v", logDry)
	}

	// Dry-run must not emit success cleanup audit events.
	audits, _ := st.ListAuditEvents(ctx, store.AuditFilter{Action: "execution_logs.cleanup", Limit: 10})
	if len(audits) != 0 {
		t.Fatalf("expected 0 audit events on dryRun, got %d", len(audits))
	}

	// Real log cleanup leaves failure facts and execution rows untouched.
	rec = doJSON("/api/v1/logs/cleanup?before=2026-01-01", adminTok, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("logs cleanup expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var logRes cleanupResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &logRes)
	if logRes.Matched != 1 || logRes.Deleted != 1 || logRes.DryRun {
		t.Fatalf("unexpected logs cleanup resp: %+v", logRes)
	}
	if logs, _ := st.ListLogs(ctx, "exec-1", 0, 10); len(logs) != 1 || logs[0].Data != "new-log" {
		t.Fatalf("expected only new-log to survive, got %+v", logs)
	}
	if facts, _ := st.ListFailureFacts(ctx, store.FailureFilter{Limit: 10}); len(facts) != 3 {
		t.Fatalf("log cleanup must not touch failure facts, got %d", len(facts))
	}

	// Filtered failure cleanup (EXECUTION only before 2026-01-01).
	rec = doJSON("/api/v1/failures/cleanup", adminTok, `{"before":"2026-01-01","sourceId":"s1","collectionId":"c1","stage":"execution","dryRun":true}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("failures dryRun expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var failDry cleanupResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &failDry)
	if failDry.Matched != 1 || failDry.Deleted != 0 || !failDry.DryRun {
		t.Fatalf("unexpected failures dryRun resp: %+v", failDry)
	}

	rec = doJSON("/api/v1/failures/cleanup", adminTok, `{"before":"2026-01-01","sourceId":"s1","collectionId":"c1","stage":"execution"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("failures cleanup expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var failRes cleanupResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &failRes)
	if failRes.Matched != 1 || failRes.Deleted != 1 || failRes.DryRun {
		t.Fatalf("unexpected failures cleanup resp: %+v", failRes)
	}

	// Verify DDL failure, new failure, remaining log, and execution row all survived.
	facts, _ := st.ListFailureFacts(ctx, store.FailureFilter{Limit: 10})
	if len(facts) != 2 {
		t.Fatalf("expected 2 remaining failures, got %d: %+v", len(facts), facts)
	}
	if logs, _ := st.ListLogs(ctx, "exec-1", 0, 10); len(logs) != 1 {
		t.Fatalf("failure cleanup must not touch logs, got %d", len(logs))
	}
	if _, err := st.GetExecution(ctx, "exec-1"); err != nil {
		t.Fatalf("failure cleanup must not touch executions: %v", err)
	}

	// Verify audit trail recorded both real cleanups.
	if aLogs, _ := st.ListAuditEvents(ctx, store.AuditFilter{Action: "execution_logs.cleanup", Limit: 10}); len(aLogs) != 1 {
		t.Fatalf("expected 1 execution_logs.cleanup audit event, got %d", len(aLogs))
	}
	if aFails, _ := st.ListAuditEvents(ctx, store.AuditFilter{Action: "failure_facts.cleanup", Limit: 10}); len(aFails) != 1 {
		t.Fatalf("expected 1 failure_facts.cleanup audit event, got %d", len(aFails))
	}
}
