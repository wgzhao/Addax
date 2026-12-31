package api

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
)

func TestMustChangePasswordFlowAndAuditThrottle(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "auth-must-change.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	created, err := BootstrapAdmin(ctx, st, "admin", "admin123")
	if err != nil || !created {
		t.Fatalf("bootstrap default admin failed: created=%v err=%v", created, err)
	}

	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{
		Version:     "test",
		AuthEnabled: true,
		JWTSecret:   "test-secret-must-change",
	})

	// 1. Login with default password reports mustChangePassword=true.
	loginRec := doJSONReq(t, srv, http.MethodPost, "/api/v1/auth/login", "", map[string]any{
		"username": "admin",
		"password": "admin123",
	})
	if loginRec.Code != http.StatusOK {
		t.Fatalf("login failed: %d %s", loginRec.Code, loginRec.Body.String())
	}
	var loginResp struct {
		Token              string     `json:"token"`
		MustChangePassword bool       `json:"mustChangePassword"`
		User               store.User `json:"user"`
	}
	if err := json.Unmarshal(loginRec.Body.Bytes(), &loginResp); err != nil {
		t.Fatalf("decode login response: %v", err)
	}
	if !loginResp.MustChangePassword || !loginResp.User.MustChangePassword {
		t.Fatalf("expected mustChangePassword=true, got %+v", loginResp)
	}

	// 2. Business endpoints (including profile update) are blocked with 403 PASSWORD_CHANGE_REQUIRED.
	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/api/v1/datasources"},
		{http.MethodPut, "/api/v1/auth/profile"},
		{http.MethodGet, "/api/v1/users"},
		{http.MethodGet, "/api/v1/audit-events"},
	} {
		rec := doJSONReq(t, srv, tc.method, tc.path, loginResp.Token, nil)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("%s %s expected 403, got %d (%s)", tc.method, tc.path, rec.Code, rec.Body.String())
		}
		var errResp struct {
			ErrorCode string `json:"errorCode"`
		}
		_ = json.Unmarshal(rec.Body.Bytes(), &errResp)
		if errResp.ErrorCode != errCodePasswordChangeRequired {
			t.Fatalf("%s %s expected errorCode=%s, got %q", tc.method, tc.path, errCodePasswordChangeRequired, errResp.ErrorCode)
		}
	}

	// Repeated denials for the same user within 60s emit only one audit record.
	audEvents, err := st.ListAuditEvents(ctx, store.AuditFilter{Action: "auth.password_change_required"})
	if err != nil {
		t.Fatalf("list audit events: %v", err)
	}
	if len(audEvents) != 1 {
		t.Fatalf("expected 1 throttled PASSWORD_CHANGE_REQUIRED audit event, got %d", len(audEvents))
	}

	// 3. Allowed endpoints remain accessible during forced password change.
	if rec := doJSONReq(t, srv, http.MethodGet, "/api/v1/health", loginResp.Token, nil); rec.Code != http.StatusOK {
		t.Fatalf("health expected 200, got %d", rec.Code)
	}
	meRec := doJSONReq(t, srv, http.MethodGet, "/api/v1/auth/me", loginResp.Token, nil)
	if meRec.Code != http.StatusOK {
		t.Fatalf("auth/me expected 200, got %d", meRec.Code)
	}
	var meResp struct {
		Authenticated      bool `json:"authenticated"`
		MustChangePassword bool `json:"mustChangePassword"`
	}
	_ = json.Unmarshal(meRec.Body.Bytes(), &meResp)
	if !meResp.Authenticated || !meResp.MustChangePassword {
		t.Fatalf("unexpected auth/me response: %+v", meResp)
	}

	// 4. Reject reusing current password or any reserved system default password.
	if rec := doJSONReq(t, srv, http.MethodPost, "/api/v1/auth/change-password", loginResp.Token, map[string]any{
		"oldPassword": "admin123",
		"newPassword": "admin123",
	}); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 when reusing current password, got %d", rec.Code)
	}
	if rec := doJSONReq(t, srv, http.MethodPost, "/api/v1/auth/change-password", loginResp.Token, map[string]any{
		"oldPassword": "admin123",
		"newPassword": "user123",
	}); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 when rotating to reserved default password, got %d", rec.Code)
	}

	// 5. Valid password rotation returns a fresh token and immediately invalidates the old token.
	chgRec := doJSONReq(t, srv, http.MethodPost, "/api/v1/auth/change-password", loginResp.Token, map[string]any{
		"oldPassword": "admin123",
		"newPassword": "strong-password-99",
	})
	if chgRec.Code != http.StatusOK {
		t.Fatalf("change-password failed: %d %s", chgRec.Code, chgRec.Body.String())
	}
	var chgResp struct {
		Updated            bool   `json:"updated"`
		Token              string `json:"token"`
		MustChangePassword bool   `json:"mustChangePassword"`
	}
	_ = json.Unmarshal(chgRec.Body.Bytes(), &chgResp)
	if !chgResp.Updated || chgResp.Token == "" || chgResp.MustChangePassword {
		t.Fatalf("unexpected change-password response: %+v", chgResp)
	}

	if rec := doJSONReq(t, srv, http.MethodGet, "/api/v1/datasources", loginResp.Token, nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("old token after password rotation expected 401, got %d", rec.Code)
	}
	if rec := doJSONReq(t, srv, http.MethodGet, "/api/v1/datasources", chgResp.Token, nil); rec.Code != http.StatusOK {
		t.Fatalf("new token after password rotation expected 200, got %d", rec.Code)
	}
}

func TestLogoutRevocationPersistsAndAccountMutationsRevokeSessions(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "auth-revoke.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	if _, err := BootstrapAdmin(ctx, st, "admin", "AdminPass!1"); err != nil {
		t.Fatalf("bootstrap admin: %v", err)
	}

	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{
		Version:     "test",
		AuthEnabled: true,
		JWTSecret:   "test-secret-revoke",
	})

	// Admin logs in.
	adminLoginRec := doJSONReq(t, srv, http.MethodPost, "/api/v1/auth/login", "", map[string]any{
		"username": "admin",
		"password": "AdminPass!1",
	})
	var adminLogin struct {
		Token              string `json:"token"`
		MustChangePassword bool   `json:"mustChangePassword"`
	}
	_ = json.Unmarshal(adminLoginRec.Body.Bytes(), &adminLogin)
	if adminLogin.MustChangePassword {
		t.Fatalf("custom bootstrap password must not require change")
	}

	// Logout revokes the token immediately and survives server restart.
	logoutRec := doJSONReq(t, srv, http.MethodPost, "/api/v1/auth/logout", adminLogin.Token, nil)
	if logoutRec.Code != http.StatusOK {
		t.Fatalf("logout failed: %d %s", logoutRec.Code, logoutRec.Body.String())
	}
	if rec := doJSONReq(t, srv, http.MethodGet, "/api/v1/datasources", adminLogin.Token, nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("revoked token expected 401, got %d", rec.Code)
	}
	meRec := doJSONReq(t, srv, http.MethodGet, "/api/v1/auth/me", adminLogin.Token, nil)
	var meResp struct {
		Authenticated bool `json:"authenticated"`
	}
	_ = json.Unmarshal(meRec.Body.Bytes(), &meResp)
	if meResp.Authenticated {
		t.Fatalf("revoked token must not report authenticated on /auth/me")
	}

	restartedSrv := NewServer(st, sched, Options{
		Version:     "test",
		AuthEnabled: true,
		JWTSecret:   "test-secret-revoke",
	})
	if rec := doJSONReq(t, restartedSrv, http.MethodGet, "/api/v1/datasources", adminLogin.Token, nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("revoked token must stay 401 after server restart, got %d", rec.Code)
	}

	// Revoked bearer token must not block fresh login.
	reloginRec := doJSONReq(t, restartedSrv, http.MethodPost, "/api/v1/auth/login", adminLogin.Token, map[string]any{
		"username": "admin",
		"password": "AdminPass!1",
	})
	if reloginRec.Code != http.StatusOK {
		t.Fatalf("login with stale bearer token expected 200, got %d %s", reloginRec.Code, reloginRec.Body.String())
	}
	_ = json.Unmarshal(reloginRec.Body.Bytes(), &adminLogin)

	// Last enabled admin cannot be disabled or demoted.
	self, err := st.GetUserByUsername(ctx, "admin")
	if err != nil {
		t.Fatalf("get admin: %v", err)
	}
	falseVal := false
	if rec := doJSONReq(t, restartedSrv, http.MethodPut, "/api/v1/users/"+self.ID, adminLogin.Token, map[string]any{
		"enabled": falseVal,
	}); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 when disabling self, got %d", rec.Code)
	}
	if rec := doJSONReq(t, restartedSrv, http.MethodPut, "/api/v1/users/"+self.ID, adminLogin.Token, map[string]any{
		"role": "user",
	}); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 when demoting last admin, got %d", rec.Code)
	}

	// Create user with non-default password, verify profile edit preserves session while role change revokes it.
	uRec := doJSONReq(t, restartedSrv, http.MethodPost, "/api/v1/users", adminLogin.Token, map[string]any{
		"username": "ops",
		"password": "OpsPassword!1",
		"role":     "user",
	})
	if uRec.Code != http.StatusCreated {
		t.Fatalf("create ops failed: %d %s", uRec.Code, uRec.Body.String())
	}
	var opsUser store.User
	_ = json.Unmarshal(uRec.Body.Bytes(), &opsUser)

	opsLoginRec := doJSONReq(t, restartedSrv, http.MethodPost, "/api/v1/auth/login", "", map[string]any{
		"username": "ops",
		"password": "OpsPassword!1",
	})
	var opsLogin struct {
		Token string `json:"token"`
	}
	_ = json.Unmarshal(opsLoginRec.Body.Bytes(), &opsLogin)

	if rec := doJSONReq(t, restartedSrv, http.MethodPut, "/api/v1/auth/profile", opsLogin.Token, map[string]any{
		"displayName": "Ops Operator",
	}); rec.Code != http.StatusOK {
		t.Fatalf("update profile failed: %d", rec.Code)
	}
	if rec := doJSONReq(t, restartedSrv, http.MethodGet, "/api/v1/datasources", opsLogin.Token, nil); rec.Code != http.StatusOK {
		t.Fatalf("profile edit must not revoke session, got %d", rec.Code)
	}

	// Role change bumps auth_version and revokes old session immediately.
	if rec := doJSONReq(t, restartedSrv, http.MethodPut, "/api/v1/users/"+opsUser.ID, adminLogin.Token, map[string]any{
		"role": "guest",
	}); rec.Code != http.StatusOK {
		t.Fatalf("change role failed: %d", rec.Code)
	}
	if rec := doJSONReq(t, restartedSrv, http.MethodGet, "/api/v1/datasources", opsLogin.Token, nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("role change must revoke old token, got %d", rec.Code)
	}

	// Resetting password to a built-in default forces mustChangePassword=true even if caller passes false.
	u2Rec := doJSONReq(t, restartedSrv, http.MethodPost, "/api/v1/users", adminLogin.Token, map[string]any{
		"username": "user",
		"password": "CustomUser!1",
		"role":     "user",
	})
	var seededUser store.User
	_ = json.Unmarshal(u2Rec.Body.Bytes(), &seededUser)
	rstRec := doJSONReq(t, restartedSrv, http.MethodPost, "/api/v1/users/"+seededUser.ID+"/reset-password", adminLogin.Token, map[string]any{
		"newPassword":        "user123",
		"mustChangePassword": false,
	})
	if rstRec.Code != http.StatusOK {
		t.Fatalf("reset password failed: %d %s", rstRec.Code, rstRec.Body.String())
	}
	var rstResp struct {
		MustChangePassword bool `json:"mustChangePassword"`
	}
	_ = json.Unmarshal(rstRec.Body.Bytes(), &rstResp)
	if !rstResp.MustChangePassword {
		t.Fatalf("resetting to built-in default password must force mustChangePassword=true")
	}

	// Login with legacy account carrying default password without pre-set flag auto-flags it.
	now := time.Now().UnixMilli()
	_ = st.SetUserMustChangePassword(ctx, seededUser.ID, false, now)
	defLoginRec := doJSONReq(t, restartedSrv, http.MethodPost, "/api/v1/auth/login", "", map[string]any{
		"username": "user",
		"password": "user123",
	})
	var defLogin struct {
		Token              string `json:"token"`
		MustChangePassword bool   `json:"mustChangePassword"`
	}
	_ = json.Unmarshal(defLoginRec.Body.Bytes(), &defLogin)
	if !defLogin.MustChangePassword {
		t.Fatalf("login with built-in default password must auto-flag mustChangePassword=true")
	}

	// Deleting user immediately invalidates their token.
	if rec := doJSONReq(t, restartedSrv, http.MethodDelete, "/api/v1/users/"+seededUser.ID, adminLogin.Token, nil); rec.Code != http.StatusOK {
		t.Fatalf("delete user failed: %d", rec.Code)
	}
	if rec := doJSONReq(t, restartedSrv, http.MethodGet, "/api/v1/auth/me", defLogin.Token, nil); rec.Code != http.StatusOK {
		t.Fatalf("auth/me expected 200, got %d", rec.Code)
	} else {
		var mr struct {
			Authenticated bool `json:"authenticated"`
		}
		_ = json.Unmarshal(rec.Body.Bytes(), &mr)
		if mr.Authenticated {
			t.Fatalf("deleted user token must not authenticate")
		}
	}
	if rec := doJSONReq(t, restartedSrv, http.MethodGet, "/api/v1/datasources", defLogin.Token, nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("deleted user token expected 401, got %d", rec.Code)
	}
}
