package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/exitcode"
	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/workerproto"
)

func TestM3SecretBoxAndMasking(t *testing.T) {
	oldKey := "old-secret-key-for-rotation-test"
	newKey := "new-secret-key-for-rotation-test"

	boxOld := NewSecretBox(oldKey, "")
	ct, err := boxOld.Encrypt(`{"url":"https://hook.example/a","secret":"s3cr3t","timeout":5}`)
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	if !strings.HasPrefix(ct, "enc:v2:") {
		t.Fatalf("expected enc:v2: prefix, got %q", ct)
	}

	// Key rotation: new box with previousKey can decrypt old ciphertext.
	boxNew := NewSecretBox(newKey, oldKey)
	pt, err := boxNew.Decrypt(ct)
	if err != nil {
		t.Fatalf("Decrypt with previousKey: %v", err)
	}
	if !strings.Contains(pt, "s3cr3t") {
		t.Fatalf("unexpected decrypted plaintext: %s", pt)
	}

	masked := MaskConfigJSON(json.RawMessage(pt))
	var m map[string]any
	if err := json.Unmarshal(masked, &m); err != nil {
		t.Fatalf("unmarshal masked: %v", err)
	}
	if m["secret"] != maskLiteral {
		t.Fatalf("expected secret to be masked, got %v", m["secret"])
	}
	if m["url"] != "https://hook.example/a" {
		t.Fatalf("expected url preserved, got %v", m["url"])
	}

	// MergeMaskedConfig preserves existing secret when caller sends placeholder.
	merged := MergeMaskedConfig(json.RawMessage(pt), json.RawMessage(`{"url":"https://hook.example/b","secret":"******","timeout":10}`))
	var mm map[string]any
	_ = json.Unmarshal(merged, &mm)
	if mm["secret"] != "s3cr3t" {
		t.Fatalf("expected existing secret preserved, got %v", mm["secret"])
	}
	if mm["url"] != "https://hook.example/b" {
		t.Fatalf("expected updated url, got %v", mm["url"])
	}
}

func TestM3AuthJWTAndPassword(t *testing.T) {
	jm := NewJWTManager("unit-test-jwt-secret", time.Hour)
	tok, exp, err := jm.Sign("usr-1", "alice", store.RoleUser)
	if err != nil || tok == "" || exp <= time.Now().Unix() {
		t.Fatalf("Sign failed: tok=%q exp=%d err=%v", tok, exp, err)
	}
	claims, err := jm.Verify(tok)
	if err != nil {
		t.Fatalf("Verify failed: %v", err)
	}
	if claims.Subject != "usr-1" || claims.Username != "alice" || claims.Role != store.RoleUser {
		t.Fatalf("unexpected claims: %+v", claims)
	}
	if _, err := jm.Verify(tok + "tampered"); err == nil {
		t.Fatalf("expected tampered token to fail verification")
	}

	hash, err := HashPassword("Passw0rd!")
	if err != nil {
		t.Fatalf("HashPassword: %v", err)
	}
	if !VerifyPassword(hash, "Passw0rd!") {
		t.Fatalf("VerifyPassword failed for valid password")
	}
	if !VerifyPassword("{bcrypt}"+hash, "Passw0rd!") {
		t.Fatalf("VerifyPassword failed for Spring Security {bcrypt} prefix")
	}
	if VerifyPassword(hash, "wrong-pass") {
		t.Fatalf("VerifyPassword unexpectedly matched wrong password")
	}
}

func TestM3FailureClassificationAndFingerprint(t *testing.T) {
	c1 := ClassifyFailure("", "dial tcp 10.12.34.56:5432: connect: connection refused at 2026-12-29T10:11:12Z exec-a1b2c3", "")
	c2 := ClassifyFailure("", "dial tcp 192.168.1.99:5432: connect: connection refused at 2026-12-30T23:59:59Z exec-ff0099", "")
	if c1.Category != store.FailureCategoryNetwork {
		t.Fatalf("expected NETWORK category, got %s", c1.Category)
	}
	if c1.Fingerprint == "" || c1.Fingerprint != c2.Fingerprint {
		t.Fatalf("expected identical normalized fingerprints, got %q vs %q", c1.Fingerprint, c2.Fingerprint)
	}

	cAuth := ClassifyFailure("", "FATAL: password authentication failed for user \"etl\"", "")
	if cAuth.Category != store.FailureCategoryAuth || cAuth.Stage != store.FailureStageExecution {
		t.Fatalf("expected EXECUTION/AUTH, got stage=%s cat=%s", cAuth.Stage, cAuth.Category)
	}

	// Deterministic exit code wins over misleading text keywords.
	cCode := ClassifyFailureWithExitCode(exitcode.DataError, "", "password field failed to parse", "")
	if cCode.Stage != store.FailureStageExecution || cCode.Category != store.FailureCategoryData {
		t.Fatalf("expected EXECUTION/DATA from exit code 42, got stage=%s cat=%s", cCode.Stage, cCode.Category)
	}
	cSchema := ClassifyFailureWithExitCode(exitcode.SourceSchemaError, "", "missing column foo", "")
	if cSchema.Stage != store.FailureStageSourceSchema || cSchema.Category != store.FailureCategorySchema {
		t.Fatalf("expected SOURCE_SCHEMA/SCHEMA from exit code 30, got stage=%s cat=%s", cSchema.Stage, cSchema.Category)
	}
	// Legacy/general exit code 1 falls back to keyword inference.
	cFallback := ClassifyFailureWithExitCode(exitcode.GeneralError, "", "connection refused", "")
	if cFallback.Category != store.FailureCategoryNetwork {
		t.Fatalf("expected NETWORK fallback for exit code 1, got %s", cFallback.Category)
	}
}

func doJSONReq(t *testing.T, handler http.Handler, method, path, token string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var rBody io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		rBody = bytes.NewReader(b)
	}
	req := httptest.NewRequest(method, path, rBody)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func TestM3RBACSourceGrantsAndAuditE2E(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "m3-rbac.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	if created, err := BootstrapAdmin(context.Background(), st, "admin", "admin12345"); err != nil || !created {
		t.Fatalf("BootstrapAdmin: created=%v err=%v", created, err)
	}
	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{
		Version:     "test",
		AuthEnabled: true,
		JWTSecret:   "e2e-jwt-secret",
		SecretKey:   "e2e-aes-secret",
	})

	// 1. Health and auth/me probe are public; API endpoints require auth.
	if rec := doJSONReq(t, srv, http.MethodGet, "/api/v1/health", "", nil); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for health, got %d", rec.Code)
	}
	meRec := doJSONReq(t, srv, http.MethodGet, "/api/v1/auth/me", "", nil)
	if meRec.Code != http.StatusOK {
		t.Fatalf("expected 200 for unauthenticated auth/me probe, got %d", meRec.Code)
	}
	var meProbe struct {
		AuthEnabled   bool `json:"authEnabled"`
		Authenticated bool `json:"authenticated"`
	}
	if err := json.Unmarshal(meRec.Body.Bytes(), &meProbe); err != nil {
		t.Fatalf("decode auth/me probe: %v", err)
	}
	if !meProbe.AuthEnabled || meProbe.Authenticated {
		t.Fatalf("unexpected auth/me probe response: %+v", meProbe)
	}
	if rec := doJSONReq(t, srv, http.MethodGet, "/api/v1/datasources", "", nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated datasources, got %d", rec.Code)
	}

	// 2. Admin login.
	loginRec := doJSONReq(t, srv, http.MethodPost, "/api/v1/auth/login", "", map[string]any{
		"username": "admin", "password": "admin12345",
	})
	if loginRec.Code != http.StatusOK {
		t.Fatalf("admin login failed: %d %s", loginRec.Code, loginRec.Body.String())
	}
	var adminLogin struct {
		Token string `json:"token"`
	}
	_ = json.Unmarshal(loginRec.Body.Bytes(), &adminLogin)

	// 3. Admin creates datasource src1, user 'ops', and guest 'viewer'.
	dsRec := doJSONReq(t, srv, http.MethodPost, "/api/v1/datasources", adminLogin.Token, map[string]any{
		"name": "src_pg", "plugin": "postgresqlreader", "config": map[string]any{},
	})
	if dsRec.Code != http.StatusCreated {
		t.Fatalf("create datasource failed: %d %s", dsRec.Code, dsRec.Body.String())
	}
	var ds store.DataSource
	_ = json.Unmarshal(dsRec.Body.Bytes(), &ds)

	uRec := doJSONReq(t, srv, http.MethodPost, "/api/v1/users", adminLogin.Token, map[string]any{
		"username": "ops", "password": "ops12345", "role": "user",
	})
	if uRec.Code != http.StatusCreated {
		t.Fatalf("create user failed: %d %s", uRec.Code, uRec.Body.String())
	}
	var opsUser store.User
	_ = json.Unmarshal(uRec.Body.Bytes(), &opsUser)

	gRec := doJSONReq(t, srv, http.MethodPost, "/api/v1/users", adminLogin.Token, map[string]any{
		"username": "viewer", "password": "viewer123", "role": "guest",
	})
	if gRec.Code != http.StatusCreated {
		t.Fatalf("create guest failed: %d %s", gRec.Code, gRec.Body.String())
	}

	// 4. Guest login: read allowed, write forbidden.
	guestLoginRec := doJSONReq(t, srv, http.MethodPost, "/api/v1/auth/login", "", map[string]any{
		"username": "viewer", "password": "viewer123",
	})
	var guestLogin struct {
		Token string `json:"token"`
	}
	_ = json.Unmarshal(guestLoginRec.Body.Bytes(), &guestLogin)
	if rec := doJSONReq(t, srv, http.MethodGet, "/api/v1/datasources", guestLogin.Token, nil); rec.Code != http.StatusOK {
		t.Fatalf("guest read datasources expected 200, got %d", rec.Code)
	}
	if rec := doJSONReq(t, srv, http.MethodPost, "/api/v1/collections", guestLogin.Token, map[string]any{
		"sourceId": ds.ID, "sourceTable": "t1",
	}); rec.Code != http.StatusForbidden {
		t.Fatalf("guest create collection expected 403, got %d", rec.Code)
	}

	// 5. User 'ops' login: blocked before grant, allowed on src1 after grant.
	opsLoginRec := doJSONReq(t, srv, http.MethodPost, "/api/v1/auth/login", "", map[string]any{
		"username": "ops", "password": "ops12345",
	})
	var opsLogin struct {
		Token string `json:"token"`
	}
	_ = json.Unmarshal(opsLoginRec.Body.Bytes(), &opsLogin)

	if rec := doJSONReq(t, srv, http.MethodPost, "/api/v1/collections", opsLogin.Token, map[string]any{
		"sourceId": ds.ID, "sourceTable": "orders",
	}); rec.Code != http.StatusForbidden {
		t.Fatalf("ops without grant expected 403, got %d", rec.Code)
	}

	// Admin grants OPERATE on ds.ID to ops.
	grantRec := doJSONReq(t, srv, http.MethodPut, "/api/v1/users/"+opsUser.ID+"/grants", adminLogin.Token, map[string]any{
		"sourceIds": []string{ds.ID},
	})
	if grantRec.Code != http.StatusOK {
		t.Fatalf("grant failed: %d %s", grantRec.Code, grantRec.Body.String())
	}

	// Ops can now create & pause collection on ds.ID, but still cannot create datasources (admin-only).
	colRec := doJSONReq(t, srv, http.MethodPost, "/api/v1/collections", opsLogin.Token, map[string]any{
		"sourceId": ds.ID, "sourceTable": "orders",
	})
	if colRec.Code != http.StatusCreated {
		t.Fatalf("ops with grant create collection failed: %d %s", colRec.Code, colRec.Body.String())
	}
	var col store.Collection
	_ = json.Unmarshal(colRec.Body.Bytes(), &col)

	if rec := doJSONReq(t, srv, http.MethodPost, "/api/v1/datasources", opsLogin.Token, map[string]any{
		"name": "other", "plugin": "mysqlreader", "config": map[string]any{},
	}); rec.Code != http.StatusForbidden {
		t.Fatalf("ops create datasource expected 403, got %d", rec.Code)
	}

	// Audit trail recorded mutations & denied attempts.
	audRec := doJSONReq(t, srv, http.MethodGet, "/api/v1/audit-events", adminLogin.Token, nil)
	if audRec.Code != http.StatusOK {
		t.Fatalf("list audit events failed: %d", audRec.Code)
	}
	var audResp struct {
		AuditEvents []store.AuditEvent `json:"auditEvents"`
	}
	_ = json.Unmarshal(audRec.Body.Bytes(), &audResp)
	if len(audResp.AuditEvents) < 5 {
		t.Fatalf("expected >= 5 audit events, got %d", len(audResp.AuditEvents))
	}
}

func TestM3AlertingEndToEnd(t *testing.T) {
	var (
		mu       sync.Mutex
		received []map[string]any
		failHook atomic.Bool
	)
	webhookSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failHook.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("downstream error"))
			return
		}
		var payload map[string]any
		_ = json.NewDecoder(r.Body).Decode(&payload)
		mu.Lock()
		received = append(received, payload)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer webhookSrv.Close()

	st, err := store.Open(filepath.Join(t.TempDir(), "m3-alert-e2e.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{
		Version:   "test",
		SecretKey: "alert-e2e-secret-key",
	})

	// Seed datasource + collection.
	now := time.Now().UnixMilli()
	_ = st.CreateDataSource(context.Background(), &store.DataSource{
		ID: "ds-1", Name: "erp_pg", Kind: "reader", Plugin: "postgresqlreader", Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: now, UpdatedAt: now,
	})
	_ = st.CreateCollection(context.Background(), &store.Collection{
		ID: "col-1", Name: "erp.orders", SourceID: "ds-1", SourceTable: "orders", TargetTable: "orders", WriteMode: "overwrite", SchemaMode: store.SchemaModeManaged, Parallelism: 1, CreatedAt: now, UpdatedAt: now,
	})

	// 1. Create WEBHOOK channel; verify secret masked in response.
	chRec := doJSONReq(t, srv, http.MethodPost, "/api/v1/alerts/channels", "", map[string]any{
		"name":        "ops-hook",
		"channelType": "WEBHOOK",
		"config": map[string]any{
			"url":    webhookSrv.URL,
			"secret": "top-secret-hmac",
		},
	})
	if chRec.Code != http.StatusCreated {
		t.Fatalf("create alert channel failed: %d %s", chRec.Code, chRec.Body.String())
	}
	var chResp struct {
		ID         string         `json:"id"`
		Enabled    bool           `json:"enabled"`
		TestPassed bool           `json:"testPassed"`
		Config     map[string]any `json:"config"`
	}
	_ = json.Unmarshal(chRec.Body.Bytes(), &chResp)
	if chResp.Enabled || chResp.TestPassed {
		t.Fatalf("new channel must start disabled & untested: %+v", chResp)
	}
	if chResp.Config["secret"] != maskLiteral {
		t.Fatalf("expected secret masked, got %v", chResp.Config["secret"])
	}

	// 2. Enabling before test-send must fail with 409 Conflict.
	if rec := doJSONReq(t, srv, http.MethodPost, "/api/v1/alerts/channels/"+chResp.ID+"/enable", "", nil); rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 when enabling untested channel, got %d", rec.Code)
	}

	// 3. Test-send passes, then enable succeeds.
	if rec := doJSONReq(t, srv, http.MethodPost, "/api/v1/alerts/channels/"+chResp.ID+"/test", "", nil); rec.Code != http.StatusOK {
		t.Fatalf("test-send failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec := doJSONReq(t, srv, http.MethodPost, "/api/v1/alerts/channels/"+chResp.ID+"/enable", "", nil); rec.Code != http.StatusOK {
		t.Fatalf("enable failed: %d %s", rec.Code, rec.Body.String())
	}

	// 4. First failure -> creates FailureFact, opens COLLECTION_FAILED event, delivers to webhook.
	srv.Alerts().RecordExecutionOutcome(context.Background(), &store.Execution{
		ID:           "ex-fail-1",
		CollectionID: "col-1",
		JobName:      "erp.orders",
		BizDate:      "2026-12-29",
		Status:       workerproto.StatusFailed,
		ErrorMessage: "dial tcp 10.0.0.5:5432: connection refused",
	})

	// Second failure -> deduplicates onto the same OPEN event (occurrenceCount == 2).
	srv.Alerts().RecordExecutionOutcome(context.Background(), &store.Execution{
		ID:           "ex-fail-2",
		CollectionID: "col-1",
		JobName:      "erp.orders",
		BizDate:      "2026-12-29",
		Status:       workerproto.StatusFailed,
		ErrorMessage: "dial tcp 10.0.0.9:5432: connection refused",
	})

	aggRec := doJSONReq(t, srv, http.MethodGet, "/api/v1/failures/aggregate", "", nil)
	var aggResp struct {
		Aggregates []store.FailureAggregate `json:"aggregates"`
	}
	_ = json.Unmarshal(aggRec.Body.Bytes(), &aggResp)
	if len(aggResp.Aggregates) != 1 || aggResp.Aggregates[0].Count != 2 {
		t.Fatalf("expected 1 fingerprint aggregate with count=2, got %+v", aggResp.Aggregates)
	}

	evRec := doJSONReq(t, srv, http.MethodGet, "/api/v1/alerts/events?status=OPEN", "", nil)
	var evResp struct {
		Events []store.AlertEvent `json:"events"`
	}
	_ = json.Unmarshal(evRec.Body.Bytes(), &evResp)
	if len(evResp.Events) != 1 || evResp.Events[0].OccurrenceCount != 2 {
		t.Fatalf("expected 1 deduplicated OPEN event with occurrenceCount=2, got %+v", evResp.Events)
	}

	// 5. Silence window suppresses outbound webhook while recording SILENCED delivery.
	mu.Lock()
	beforeSilenceCount := len(received)
	mu.Unlock()

	silRec := doJSONReq(t, srv, http.MethodPost, "/api/v1/alerts/silences", "", map[string]any{
		"name":     "maint",
		"startsAt": time.Now().Add(-time.Minute).UnixMilli(),
		"endsAt":   time.Now().Add(time.Hour).UnixMilli(),
		"reason":   "planned maintenance",
	})
	if silRec.Code != http.StatusCreated {
		t.Fatalf("create silence failed: %d %s", silRec.Code, silRec.Body.String())
	}
	var sil store.AlertSilence
	_ = json.Unmarshal(silRec.Body.Bytes(), &sil)

	srv.Alerts().RecordExecutionOutcome(context.Background(), &store.Execution{
		ID:           "ex-fail-3",
		CollectionID: "col-1",
		JobName:      "erp.orders",
		BizDate:      "2026-12-29",
		Status:       workerproto.StatusFailed,
		ErrorMessage: "dial tcp 10.0.0.10:5432: connection refused",
	})
	mu.Lock()
	afterSilenceCount := len(received)
	mu.Unlock()
	if afterSilenceCount != beforeSilenceCount {
		t.Fatalf("expected silenced alert not to hit webhook, got %d -> %d", beforeSilenceCount, afterSilenceCount)
	}
	silDelRec := doJSONReq(t, srv, http.MethodGet, "/api/v1/alerts/deliveries?status=SILENCED", "", nil)
	var silDelResp struct {
		Deliveries []store.AlertDelivery `json:"deliveries"`
	}
	_ = json.Unmarshal(silDelRec.Body.Bytes(), &silDelResp)
	if len(silDelResp.Deliveries) != 1 {
		t.Fatalf("expected 1 SILENCED delivery, got %d", len(silDelResp.Deliveries))
	}

	// 6. Remove silence, simulate transient webhook 500 on recovery, then retry successfully.
	_ = doJSONReq(t, srv, http.MethodDelete, "/api/v1/alerts/silences/"+sil.ID, "", nil)
	failHook.Store(true)
	srv.Alerts().RecordExecutionOutcome(context.Background(), &store.Execution{
		ID:           "ex-ok-1",
		CollectionID: "col-1",
		JobName:      "erp.orders",
		BizDate:      "2026-12-29",
		Status:       workerproto.StatusSucceeded,
		TotalRows:    1200,
	})

	// Open event should now be resolved.
	openAfterRec := doJSONReq(t, srv, http.MethodGet, "/api/v1/alerts/events?status=OPEN", "", nil)
	var openAfter struct {
		Events []store.AlertEvent `json:"events"`
	}
	_ = json.Unmarshal(openAfterRec.Body.Bytes(), &openAfter)
	if len(openAfter.Events) != 0 {
		t.Fatalf("expected 0 OPEN events after recovery, got %d", len(openAfter.Events))
	}

	// Recovery delivery should be PENDING for retry.
	pendRec := doJSONReq(t, srv, http.MethodGet, "/api/v1/alerts/deliveries?status=PENDING", "", nil)
	var pendResp struct {
		Deliveries []store.AlertDelivery `json:"deliveries"`
	}
	_ = json.Unmarshal(pendRec.Body.Bytes(), &pendResp)
	if len(pendResp.Deliveries) != 1 {
		t.Fatalf("expected 1 PENDING delivery after webhook 500, got %d", len(pendResp.Deliveries))
	}

	// Restore webhook to 200 and manually retry.
	failHook.Store(false)
	retryRec := doJSONReq(t, srv, http.MethodPost, "/api/v1/alerts/deliveries/"+pendResp.Deliveries[0].ID+"/retry", "", nil)
	if retryRec.Code != http.StatusOK {
		t.Fatalf("retry delivery failed: %d %s", retryRec.Code, retryRec.Body.String())
	}
	var retried store.AlertDelivery
	_ = json.Unmarshal(retryRec.Body.Bytes(), &retried)
	if retried.Status != store.DeliveryStatusSent || retried.Attempts != 2 {
		t.Fatalf("expected SENT after 2 attempts, got %+v", retried)
	}
}
