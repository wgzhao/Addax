package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
)

func TestEncryptionStatusAPIAndDataSourceMaskedUpdateRoundtrip(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "enc-api.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{
		AuthEnabled: true,
		JWTSecret:   "jwt-test-secret",
		SecretKey:   "ds-secret-key-v1",
	})

	hash, err := HashPassword("StrongPass!123")
	if err != nil {
		t.Fatalf("HashPassword: %v", err)
	}
	_ = st.CreateUser(ctx, &store.User{ID: "u-admin", Username: "admin", PasswordHash: hash, Role: store.RoleAdmin, Enabled: true, CreatedAt: 1, UpdatedAt: 1})
	_ = st.CreateUser(ctx, &store.User{ID: "u-user", Username: "op", PasswordHash: hash, Role: store.RoleUser, Enabled: true, CreatedAt: 1, UpdatedAt: 1})
	adminTok, _, _ := srv.jwt.Sign("u-admin", "admin", store.RoleAdmin)
	userTok, _, _ := srv.jwt.Sign("u-user", "op", store.RoleUser)

	// Non-admin must be rejected.
	req := httptest.NewRequest(http.MethodGet, "/api/v1/system/encryption-status", nil)
	req.Header.Set("Authorization", "Bearer "+userTok)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for non-admin, got %d %s", rec.Code, rec.Body.String())
	}

	// Admin creates a datasource via API -> response is masked, DB holds ciphertext.
	createBody, _ := json.Marshal(map[string]any{
		"name":   "api-enc-mysql",
		"kind":   "reader",
		"plugin": "mysqlreader",
		"config": map[string]any{"username": "u", "password": "very-secret-password"},
	})
	req = httptest.NewRequest(http.MethodPost, "/api/v1/datasources", strings.NewReader(string(createBody)))
	req.Header.Set("Authorization", "Bearer "+adminTok)
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create ds: %d %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "very-secret-password") {
		t.Fatalf("create response leaked plaintext password: %s", rec.Body.String())
	}
	var created struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &created)

	// Admin updates echoing masked password -> secret must remain preserved and decryptable.
	updateBody, _ := json.Marshal(map[string]any{
		"name":   "api-enc-mysql",
		"kind":   "reader",
		"plugin": "mysqlreader",
		"config": map[string]any{"username": "u2", "password": "******"},
	})
	req = httptest.NewRequest(http.MethodPut, "/api/v1/datasources/"+created.ID, strings.NewReader(string(updateBody)))
	req.Header.Set("Authorization", "Bearer "+adminTok)
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("update ds: %d %s", rec.Code, rec.Body.String())
	}
	stored, err := st.GetDataSource(ctx, created.ID)
	if err != nil {
		t.Fatalf("GetDataSource: %v", err)
	}
	if !strings.Contains(string(stored.Config), "very-secret-password") {
		t.Fatalf("masked update lost original secret: %s", string(stored.Config))
	}

	// Admin checks encryption status endpoint.
	req = httptest.NewRequest(http.MethodGet, "/api/v1/system/encryption-status", nil)
	req.Header.Set("Authorization", "Bearer "+adminTok)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("encryption-status: %d %s", rec.Code, rec.Body.String())
	}
	var status store.EncryptionStatus
	if err := json.Unmarshal(rec.Body.Bytes(), &status); err != nil {
		t.Fatalf("unmarshal status: %v", err)
	}
	if !status.Enabled || status.EncryptedDataSources != 1 || status.PlaintextDataSources != 0 || status.DecryptErrorCount != 0 {
		t.Fatalf("unexpected encryption status: %+v", status)
	}
}
