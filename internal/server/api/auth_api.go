package api

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
)

const (
	errCodePasswordChangeRequired = "PASSWORD_CHANGE_REQUIRED"
	passwordChangeAuditThrottleMs = 60_000
	maxPasswordChangeThrottleSize = 10_000
)

func (s *Server) loadRevokedTokens(ctx context.Context) {
	nowSec := time.Now().Unix()
	tokens, err := s.store.ListActiveRevokedTokens(ctx, nowSec)
	if err != nil {
		s.logf("WARN: failed to load revoked tokens: %v", err)
		return
	}
	s.revokedMu.Lock()
	for jti, exp := range tokens {
		s.revokedTokens[jti] = exp
	}
	s.revokedMu.Unlock()
	if removed, err := s.store.CleanupExpiredRevokedTokens(ctx, nowSec); err == nil && removed > 0 {
		s.logf("INFO: cleaned up %d expired revoked token entries on startup", removed)
	}
}

func (s *Server) isTokenRevoked(jti string) bool {
	if jti == "" {
		return false
	}
	nowSec := time.Now().Unix()
	s.revokedMu.RLock()
	exp, ok := s.revokedTokens[jti]
	s.revokedMu.RUnlock()
	if !ok {
		return false
	}
	if exp < nowSec {
		s.revokedMu.Lock()
		delete(s.revokedTokens, jti)
		s.revokedMu.Unlock()
		return false
	}
	return true
}

func (s *Server) revokeToken(ctx context.Context, jti string, expiresAtSec int64) error {
	if jti == "" {
		return nil
	}
	now := time.Now()
	nowSec := now.Unix()
	if expiresAtSec <= 0 {
		expiresAtSec = now.Add(24 * time.Hour).Unix()
	}
	if err := s.store.RevokeToken(ctx, jti, expiresAtSec, now.UnixMilli()); err != nil {
		return err
	}
	s.revokedMu.Lock()
	s.revokedTokens[jti] = expiresAtSec
	if len(s.revokedTokens) > 1024 {
		for id, exp := range s.revokedTokens {
			if exp < nowSec {
				delete(s.revokedTokens, id)
			}
		}
	}
	s.revokedMu.Unlock()
	// Opportunistically purge expired rows without blocking logout on cleanup failure.
	if _, err := s.store.CleanupExpiredRevokedTokens(ctx, nowSec); err != nil {
		s.logf("WARN: failed to prune expired revoked tokens: %v", err)
	}
	return nil
}

func (s *Server) shouldLogPasswordChangeDenied(userID string) bool {
	now := time.Now().UnixMilli()
	s.deniedAuditMu.Lock()
	defer s.deniedAuditMu.Unlock()
	if len(s.deniedAuditLast) > maxPasswordChangeThrottleSize {
		for id, last := range s.deniedAuditLast {
			if now-last >= passwordChangeAuditThrottleMs {
				delete(s.deniedAuditLast, id)
			}
		}
	}
	if last, ok := s.deniedAuditLast[userID]; ok && now-last < passwordChangeAuditThrottleMs {
		return false
	}
	s.deniedAuditLast[userID] = now
	return true
}

func normalizeAuthPath(raw string) string {
	p := raw
	for len(p) > 1 && strings.HasSuffix(p, "/") {
		p = strings.TrimSuffix(p, "/")
	}
	return p
}

func isAllowedDuringPasswordChange(r *http.Request) bool {
	if r.Method == http.MethodOptions {
		return true
	}
	path := normalizeAuthPath(r.URL.Path)
	if r.Method == http.MethodGet && (path == "/api/v1/health" || path == "/api/v1/auth/me" || path == "/api/v1/integration/collection-status") {
		return true
	}
	if r.Method == http.MethodPost && (path == "/api/v1/auth/login" || path == "/api/v1/auth/logout" || path == "/api/v1/auth/change-password" || path == "/api/v1/integration/collection-status") {
		return true
	}
	return false
}

// serveWithAuth wraps the router with optional JWT authentication, live user
// state/revocation checks, forced password rotation enforcement, and RBAC checks
// when AuthEnabled is true.
func (s *Server) serveWithAuth(w http.ResponseWriter, r *http.Request) {
	if !s.opts.AuthEnabled || !strings.HasPrefix(r.URL.Path, "/api/") {
		s.mux.ServeHTTP(w, r)
		return
	}

	normPath := normalizeAuthPath(r.URL.Path)
	// Health check, login, and unauthenticated integration status probe must never
	// be blocked by a stale or revoked bearer token.
	if normPath == "/api/v1/health" || normPath == "/api/v1/auth/login" || normPath == "/api/v1/integration/collection-status" {
		s.mux.ServeHTTP(w, r)
		return
	}

	isSoftAuthPath := normPath == "/api/v1/auth/me" || normPath == "/api/v1/auth/logout"
	token := extractBearerToken(r)
	if token == "" {
		if isSoftAuthPath {
			s.mux.ServeHTTP(w, r)
			return
		}
		writeError(w, http.StatusUnauthorized, "authentication required")
		return
	}

	if s.jwt == nil {
		if isSoftAuthPath {
			s.mux.ServeHTTP(w, r)
			return
		}
		writeError(w, http.StatusUnauthorized, "authentication required")
		return
	}

	claims, err := s.jwt.Verify(token)
	if err != nil {
		s.logf("WARN: rejected JWT for %s %s: %v", r.Method, r.URL.Path, err)
		if isSoftAuthPath {
			s.mux.ServeHTTP(w, r)
			return
		}
		writeError(w, http.StatusUnauthorized, "invalid or expired token")
		return
	}

	if s.isTokenRevoked(claims.ID) {
		s.logf("WARN: rejected revoked JWT user=%s path=%s", claims.Username, r.URL.Path)
		if isSoftAuthPath {
			s.mux.ServeHTTP(w, r)
			return
		}
		writeError(w, http.StatusUnauthorized, "login session has been revoked, please sign in again")
		return
	}

	u, err := s.store.GetUser(r.Context(), claims.Subject)
	if errors.Is(err, store.ErrNotFound) {
		s.logf("WARN: rejected JWT for deleted user id=%s path=%s", claims.Subject, r.URL.Path)
		if isSoftAuthPath {
			s.mux.ServeHTTP(w, r)
			return
		}
		writeError(w, http.StatusUnauthorized, "account not found")
		return
	}
	if err != nil {
		s.logf("ERROR: failed to load user state for %s: %v", claims.Subject, err)
		writeError(w, http.StatusInternalServerError, "failed to verify authentication state")
		return
	}
	if !u.Enabled {
		s.logf("WARN: rejected JWT for disabled user=%s path=%s", u.Username, r.URL.Path)
		if isSoftAuthPath {
			s.mux.ServeHTTP(w, r)
			return
		}
		writeError(w, http.StatusUnauthorized, "account has been disabled")
		return
	}
	if claims.AuthVersion != u.AuthVersion {
		s.logf("WARN: rejected stale JWT user=%s tokenVersion=%d currentVersion=%d path=%s", u.Username, claims.AuthVersion, u.AuthVersion, r.URL.Path)
		if isSoftAuthPath {
			s.mux.ServeHTTP(w, r)
			return
		}
		writeError(w, http.StatusUnauthorized, "login session expired, please sign in again")
		return
	}

	p := &Principal{
		UserID:             u.ID,
		Username:           u.Username,
		Role:               u.Role,
		TokenID:            claims.ID,
		TokenExpires:       claims.Expires,
		AuthVersion:        u.AuthVersion,
		MustChangePassword: u.MustChangePassword,
	}
	r = r.WithContext(withPrincipal(r.Context(), p))

	if p.MustChangePassword && !isAllowedDuringPasswordChange(r) {
		if s.shouldLogPasswordChangeDenied(p.UserID) {
			s.recordAudit(r, "auth.password_change_required", "api", r.URL.Path, "", store.AuditOutcomeDenied, map[string]any{
				"method": r.Method,
				"path":   r.URL.Path,
			})
		}
		writeJSON(w, http.StatusForbidden, map[string]any{
			"error":     "password change required before accessing business APIs",
			"errorCode": errCodePasswordChangeRequired,
		})
		return
	}

	if isMutatingMethod(r.Method) && !strings.HasPrefix(r.URL.Path, "/api/v1/auth/") {
		if p.Role == store.RoleGuest {
			s.recordAudit(r, "http."+strings.ToLower(r.Method), "api", r.URL.Path, "", store.AuditOutcomeDenied, map[string]any{"reason": "guest role is read-only"})
			writeError(w, http.StatusForbidden, "guest role is read-only")
			return
		}
	}

	s.mux.ServeHTTP(w, r)
}

func extractBearerToken(r *http.Request) string {
	hdr := strings.TrimSpace(r.Header.Get("Authorization"))
	if strings.HasPrefix(strings.ToLower(hdr), "bearer ") {
		return strings.TrimSpace(hdr[7:])
	}
	if q := strings.TrimSpace(r.URL.Query().Get("token")); q != "" {
		return q
	}
	return ""
}

func isMutatingMethod(m string) bool {
	return m == http.MethodPost || m == http.MethodPut || m == http.MethodPatch || m == http.MethodDelete
}

func (s *Server) requireAdmin(w http.ResponseWriter, r *http.Request) bool {
	if !s.opts.AuthEnabled {
		return true
	}
	p := principalFromContext(r.Context())
	if p != nil && p.IsAdmin() {
		return true
	}
	s.recordAudit(r, "rbac.admin_required", "api", r.URL.Path, "", store.AuditOutcomeDenied, nil)
	writeError(w, http.StatusForbidden, "admin role required")
	return false
}

func (s *Server) requireSourceOperate(w http.ResponseWriter, r *http.Request, sourceID string) bool {
	if !s.opts.AuthEnabled {
		return true
	}
	p := principalFromContext(r.Context())
	ok, err := CanOperateSource(r.Context(), s.store, p, sourceID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return false
	}
	if !ok {
		s.recordAudit(r, "rbac.source_operate_denied", "datasource", sourceID, sourceID, store.AuditOutcomeDenied, map[string]any{"path": r.URL.Path})
		writeError(w, http.StatusForbidden, "OPERATE permission required on source "+sourceID)
		return false
	}
	return true
}

func (s *Server) recordAudit(r *http.Request, action, resourceType, resourceID, sourceID, outcome string, detail map[string]any) {
	actor := "anonymous"
	actorRole := ""
	if p := principalFromContext(r.Context()); p != nil {
		actor = p.Username
		actorRole = p.Role
	} else if !s.opts.AuthEnabled {
		actor = "system"
		actorRole = store.RoleAdmin
	}
	var detailJSON json.RawMessage
	if len(detail) > 0 {
		detailJSON, _ = json.Marshal(detail)
	}
	ip := r.RemoteAddr
	if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		ip = host
	}
	if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
		ip = strings.TrimSpace(strings.Split(xff, ",")[0])
	}
	_ = s.store.CreateAuditEvent(r.Context(), &store.AuditEvent{
		ID:           "aud-" + randomHex(6),
		Actor:        actor,
		ActorRole:    actorRole,
		Action:       action,
		ResourceType: resourceType,
		ResourceID:   resourceID,
		SourceID:     sourceID,
		Outcome:      outcome,
		IP:           ip,
		Detail:       detailJSON,
		CreatedAt:    time.Now().UnixMilli(),
	})
}

// --- Auth Endpoints ---

func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if err := decodeJSON(r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	username := strings.TrimSpace(body.Username)
	u, err := s.store.GetUserByUsername(r.Context(), username)
	if errors.Is(err, store.ErrNotFound) || err != nil || !u.Enabled || !VerifyPassword(u.PasswordHash, body.Password) {
		s.logf("WARN: login failed for user=%q", username)
		s.recordAudit(r, "auth.login", "user", username, "", store.AuditOutcomeFailed, map[string]any{"username": username})
		writeError(w, http.StatusUnauthorized, "invalid username or password")
		return
	}

	now := time.Now().UnixMilli()
	// Catch migrated or pre-seeded accounts still carrying a built-in default
	// password even when must_change_password was not flagged in advance.
	if !u.MustChangePassword && IsDefaultPassword(u.Username, body.Password) {
		if err := s.store.SetUserMustChangePassword(r.Context(), u.ID, true, now); err != nil {
			s.logf("ERROR: failed to flag mustChangePassword for user=%q: %v", u.Username, err)
			writeError(w, http.StatusInternalServerError, "failed to update account security state")
			return
		}
		u.MustChangePassword = true
		u.UpdatedAt = now
		s.logf("WARN: user=%q logged in with a default password; flagging mustChangePassword=true", u.Username)
	}

	token, exp, err := s.jwt.SignWithVersion(u.ID, u.Username, u.Role, u.AuthVersion)
	if err != nil {
		s.logf("ERROR: failed to sign JWT for user=%q: %v", u.Username, err)
		writeError(w, http.StatusInternalServerError, "failed to sign token")
		return
	}

	u.LastLoginAt = now
	if err := s.store.MarkUserLastLogin(r.Context(), u.ID, now); err != nil {
		s.logf("WARN: failed to record last_login_at for user=%q: %v", u.Username, err)
	}

	grants, _ := s.store.ListSourceGrants(r.Context(), u.ID)
	grantSourceIDs := make([]string, 0, len(grants))
	for _, g := range grants {
		grantSourceIDs = append(grantSourceIDs, g.SourceID)
	}

	r = r.WithContext(withPrincipal(r.Context(), &Principal{
		UserID:             u.ID,
		Username:           u.Username,
		Role:               u.Role,
		AuthVersion:        u.AuthVersion,
		MustChangePassword: u.MustChangePassword,
	}))
	s.recordAudit(r, "auth.login", "user", u.ID, "", store.AuditOutcomeSuccess, map[string]any{
		"mustChangePassword": u.MustChangePassword,
	})
	s.logf("INFO: user=%q logged in role=%s mustChangePassword=%v", u.Username, u.Role, u.MustChangePassword)

	writeJSON(w, http.StatusOK, map[string]any{
		"token":              token,
		"expiresAt":          exp,
		"user":               u,
		"operateSources":     grantSourceIDs,
		"mustChangePassword": u.MustChangePassword,
	})
}

func (s *Server) handleLogout(w http.ResponseWriter, r *http.Request) {
	p := principalFromContext(r.Context())
	if p != nil {
		if p.TokenID != "" {
			if err := s.revokeToken(r.Context(), p.TokenID, p.TokenExpires); err != nil {
				s.logf("ERROR: failed to revoke token on logout user=%q: %v", p.Username, err)
				writeError(w, http.StatusInternalServerError, "failed to revoke session token")
				return
			}
		}
		s.recordAudit(r, "auth.logout", "user", p.UserID, "", store.AuditOutcomeSuccess, nil)
		s.logf("INFO: user=%q logged out (token revoked=%v)", p.Username, p.TokenID != "")
	}
	writeJSON(w, http.StatusOK, map[string]any{"loggedOut": true})
}

func (s *Server) handleAuthMe(w http.ResponseWriter, r *http.Request) {
	p := principalFromContext(r.Context())
	if p == nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"authEnabled":   s.opts.AuthEnabled,
			"authenticated": false,
		})
		return
	}
	u, err := s.store.GetUser(r.Context(), p.UserID)
	if err != nil {
		writeError(w, http.StatusUnauthorized, "user not found")
		return
	}
	grants, _ := s.store.ListSourceGrants(r.Context(), u.ID)
	grantSourceIDs := make([]string, 0, len(grants))
	for _, g := range grants {
		grantSourceIDs = append(grantSourceIDs, g.SourceID)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"authEnabled":        s.opts.AuthEnabled,
		"authenticated":      true,
		"user":               u,
		"operateSources":     grantSourceIDs,
		"mustChangePassword": u.MustChangePassword,
	})
}

func (s *Server) handleChangePassword(w http.ResponseWriter, r *http.Request) {
	p := principalFromContext(r.Context())
	if p == nil {
		writeError(w, http.StatusUnauthorized, "authentication required")
		return
	}
	var body struct {
		OldPassword string `json:"oldPassword"`
		NewPassword string `json:"newPassword"`
	}
	if err := decodeJSON(r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	u, err := s.store.GetUser(r.Context(), p.UserID)
	if err != nil {
		writeError(w, http.StatusNotFound, "user not found")
		return
	}
	if !VerifyPassword(u.PasswordHash, body.OldPassword) {
		s.logf("WARN: password change rejected for user=%q: current password incorrect", u.Username)
		s.recordAudit(r, "auth.change_password", "user", u.ID, "", store.AuditOutcomeFailed, map[string]any{"reason": "current_password_incorrect"})
		writeError(w, http.StatusBadRequest, "current password is incorrect")
		return
	}
	if body.NewPassword == body.OldPassword {
		writeError(w, http.StatusBadRequest, "new password must be different from current password")
		return
	}
	if IsAnyDefaultPassword(body.NewPassword) {
		writeError(w, http.StatusBadRequest, "new password must not be a default system password")
		return
	}
	hash, err := HashPassword(body.NewPassword)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	now := time.Now().UnixMilli()
	nextVersion, err := s.store.RotateUserPassword(r.Context(), u.ID, hash, now, false)
	if err != nil {
		s.logf("ERROR: failed to rotate password for user=%q: %v", u.Username, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	u.PasswordHash = hash
	u.PasswordChangedAt = now
	u.MustChangePassword = false
	u.AuthVersion = nextVersion
	u.UpdatedAt = now

	nextToken, exp, err := s.jwt.SignWithVersion(u.ID, u.Username, u.Role, nextVersion)
	if err != nil {
		s.logf("ERROR: password rotated for user=%q but failed to issue new token: %v", u.Username, err)
		writeError(w, http.StatusInternalServerError, "password updated but failed to issue new token")
		return
	}

	s.recordAudit(r, "auth.change_password", "user", u.ID, "", store.AuditOutcomeSuccess, map[string]any{
		"authVersion": nextVersion,
	})
	s.logf("INFO: password rotated for user=%q authVersion=%d", u.Username, nextVersion)
	writeJSON(w, http.StatusOK, map[string]any{
		"updated":            true,
		"token":              nextToken,
		"expiresAt":          exp,
		"mustChangePassword": false,
		"user":               u,
	})
}

func (s *Server) handleUpdateProfile(w http.ResponseWriter, r *http.Request) {
	p := principalFromContext(r.Context())
	if p == nil {
		writeError(w, http.StatusUnauthorized, "authentication required")
		return
	}
	var body struct {
		DisplayName string `json:"displayName"`
		Email       string `json:"email"`
		Remark      string `json:"remark"`
	}
	if err := decodeJSON(r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	u, err := s.store.GetUser(r.Context(), p.UserID)
	if err != nil {
		writeError(w, http.StatusNotFound, "user not found")
		return
	}
	u.DisplayName = strings.TrimSpace(body.DisplayName)
	u.Email = strings.TrimSpace(body.Email)
	u.Remark = strings.TrimSpace(body.Remark)
	u.UpdatedAt = time.Now().UnixMilli()
	if err := s.store.UpdateUser(r.Context(), u); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.recordAudit(r, "auth.update_profile", "user", u.ID, "", store.AuditOutcomeSuccess, nil)
	writeJSON(w, http.StatusOK, u)
}

// --- User & Source Grant Management (admin only) ---

func (s *Server) handleListUsers(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	users, err := s.store.ListUsers(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"users": users})
}

func (s *Server) handleGetUser(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	u, err := s.store.GetUser(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "user not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	grants, _ := s.store.ListSourceGrants(r.Context(), u.ID)
	writeJSON(w, http.StatusOK, map[string]any{"user": u, "grants": grants})
}

func (s *Server) handleCreateUser(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	var body struct {
		Username    string `json:"username"`
		Password    string `json:"password"`
		Role        string `json:"role"`
		DisplayName string `json:"displayName"`
		Email       string `json:"email"`
		Remark      string `json:"remark"`
		Enabled     *bool  `json:"enabled"`
	}
	if err := decodeJSON(r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	username := strings.TrimSpace(body.Username)
	role := strings.ToLower(strings.TrimSpace(body.Role))
	if role == "" {
		role = store.RoleUser
	}
	if username == "" {
		writeError(w, http.StatusBadRequest, "username is required")
		return
	}
	if !ValidRole(role) {
		writeError(w, http.StatusBadRequest, "role must be admin, user, or guest")
		return
	}
	hash, err := HashPassword(body.Password)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	enabled := true
	if body.Enabled != nil {
		enabled = *body.Enabled
	}
	now := time.Now().UnixMilli()
	mustChange := IsDefaultPassword(username, body.Password)
	u := &store.User{
		ID:                 "usr-" + randomHex(6),
		Username:           username,
		PasswordHash:       hash,
		Role:               role,
		DisplayName:        strings.TrimSpace(body.DisplayName),
		Email:              strings.TrimSpace(body.Email),
		Remark:             strings.TrimSpace(body.Remark),
		Enabled:            enabled,
		MustChangePassword: mustChange,
		CreatedAt:          now,
		UpdatedAt:          now,
		PasswordChangedAt:  now,
	}
	if err := s.store.CreateUser(r.Context(), u); err != nil {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	s.recordAudit(r, "user.create", "user", u.ID, "", store.AuditOutcomeSuccess, map[string]any{
		"username":           u.Username,
		"role":               u.Role,
		"mustChangePassword": u.MustChangePassword,
	})
	s.logf("INFO: created user=%q role=%s enabled=%v mustChangePassword=%v", u.Username, u.Role, u.Enabled, u.MustChangePassword)
	writeJSON(w, http.StatusCreated, u)
}

func (s *Server) ensureNotLastEnabledAdmin(r *http.Request, targetUserID string) (bool, error) {
	users, err := s.store.ListUsers(r.Context())
	if err != nil {
		return false, err
	}
	for _, item := range users {
		if item.ID != targetUserID && item.Role == store.RoleAdmin && item.Enabled {
			return true, nil
		}
	}
	return false, nil
}

func (s *Server) handleUpdateUser(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	id := r.PathValue("id")
	u, err := s.store.GetUser(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "user not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	var body struct {
		Role        string `json:"role"`
		DisplayName string `json:"displayName"`
		Email       string `json:"email"`
		Remark      string `json:"remark"`
		Enabled     *bool  `json:"enabled"`
	}
	if err := decodeJSON(r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	prevRole := u.Role
	prevEnabled := u.Enabled
	if strings.TrimSpace(body.Role) != "" {
		role := strings.ToLower(strings.TrimSpace(body.Role))
		if !ValidRole(role) {
			writeError(w, http.StatusBadRequest, "role must be admin, user, or guest")
			return
		}
		if prevRole == store.RoleAdmin && prevEnabled && role != store.RoleAdmin {
			ok, err := s.ensureNotLastEnabledAdmin(r, u.ID)
			if err != nil {
				s.logf("ERROR: failed to check enabled admins while updating user=%q: %v", u.Username, err)
				writeError(w, http.StatusInternalServerError, err.Error())
				return
			}
			if !ok {
				writeError(w, http.StatusBadRequest, "cannot demote the last enabled admin account")
				return
			}
		}
		u.Role = role
	}
	if body.DisplayName != "" {
		u.DisplayName = strings.TrimSpace(body.DisplayName)
	}
	if body.Email != "" {
		u.Email = strings.TrimSpace(body.Email)
	}
	if body.Remark != "" {
		u.Remark = strings.TrimSpace(body.Remark)
	}
	if body.Enabled != nil {
		if !*body.Enabled {
			if p := principalFromContext(r.Context()); p != nil && p.UserID == u.ID {
				writeError(w, http.StatusBadRequest, "cannot disable currently authenticated user")
				return
			}
			if prevRole == store.RoleAdmin && prevEnabled {
				ok, err := s.ensureNotLastEnabledAdmin(r, u.ID)
				if err != nil {
					s.logf("ERROR: failed to check enabled admins while disabling user=%q: %v", u.Username, err)
					writeError(w, http.StatusInternalServerError, err.Error())
					return
				}
				if !ok {
					writeError(w, http.StatusBadRequest, "cannot disable the last enabled admin account")
					return
				}
			}
		}
		u.Enabled = *body.Enabled
	}
	u.UpdatedAt = time.Now().UnixMilli()
	if err := s.store.UpdateUser(r.Context(), u); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	sessionRevoked := prevRole != u.Role || prevEnabled != u.Enabled
	if sessionRevoked {
		nextVersion, err := s.store.BumpUserAuthVersion(r.Context(), u.ID)
		if err != nil {
			s.logf("ERROR: updated user=%q but failed to revoke existing sessions: %v", u.Username, err)
			writeError(w, http.StatusInternalServerError, "user updated but failed to revoke existing sessions")
			return
		}
		u.AuthVersion = nextVersion
	}
	s.recordAudit(r, "user.update", "user", u.ID, "", store.AuditOutcomeSuccess, map[string]any{
		"role":           u.Role,
		"enabled":        u.Enabled,
		"sessionRevoked": sessionRevoked,
	})
	s.logf("INFO: updated user=%q role=%s enabled=%v sessionRevoked=%v", u.Username, u.Role, u.Enabled, sessionRevoked)
	writeJSON(w, http.StatusOK, u)
}

func (s *Server) handleResetUserPassword(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	u, err := s.store.GetUser(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "user not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	var body struct {
		NewPassword        string `json:"newPassword"`
		MustChangePassword *bool  `json:"mustChangePassword"`
	}
	if err := decodeJSON(r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	hash, err := HashPassword(body.NewPassword)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	mustChange := IsDefaultPassword(u.Username, body.NewPassword)
	if body.MustChangePassword != nil && *body.MustChangePassword {
		mustChange = true
	}
	now := time.Now().UnixMilli()
	nextVersion, err := s.store.RotateUserPassword(r.Context(), u.ID, hash, now, mustChange)
	if err != nil {
		s.logf("ERROR: failed to reset password for user=%q: %v", u.Username, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.recordAudit(r, "user.reset_password", "user", u.ID, "", store.AuditOutcomeSuccess, map[string]any{
		"mustChangePassword": mustChange,
		"authVersion":        nextVersion,
	})
	s.logf("INFO: reset password for user=%q mustChangePassword=%v authVersion=%d", u.Username, mustChange, nextVersion)
	writeJSON(w, http.StatusOK, map[string]any{
		"reset":              true,
		"mustChangePassword": mustChange,
	})
}

func (s *Server) handleDeleteUser(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	id := r.PathValue("id")
	if p := principalFromContext(r.Context()); p != nil && p.UserID == id {
		writeError(w, http.StatusBadRequest, "cannot delete currently authenticated user")
		return
	}
	if err := s.store.DeleteUser(r.Context(), id); errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "user not found")
		return
	} else if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.recordAudit(r, "user.delete", "user", id, "", store.AuditOutcomeSuccess, nil)
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true})
}

func (s *Server) handleListUserGrants(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	grants, err := s.store.ListSourceGrants(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"grants": grants})
}

func (s *Server) handleReplaceUserGrants(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	userID := r.PathValue("id")
	if _, err := s.store.GetUser(r.Context(), userID); errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "user not found")
		return
	} else if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	var body struct {
		SourceIDs []string `json:"sourceIds"`
	}
	if err := decodeJSON(r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	grantedBy := "admin"
	if p := principalFromContext(r.Context()); p != nil {
		grantedBy = p.Username
	}
	if err := s.store.ReplaceSourceGrants(r.Context(), userID, body.SourceIDs, grantedBy, time.Now().UnixMilli()); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	grants, _ := s.store.ListSourceGrants(r.Context(), userID)
	s.recordAudit(r, "user.replace_grants", "user", userID, "", store.AuditOutcomeSuccess, map[string]any{"sourceIds": body.SourceIDs})
	writeJSON(w, http.StatusOK, map[string]any{"grants": grants})
}

// --- Audit Events ---

func (s *Server) handleListAuditEvents(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	q := r.URL.Query()
	sinceMs, _ := strconv.ParseInt(q.Get("sinceMs"), 10, 64)
	filter := store.AuditFilter{
		Actor:        q.Get("actor"),
		Action:       q.Get("action"),
		ResourceType: q.Get("resourceType"),
		Outcome:      q.Get("outcome"),
		SinceMs:      sinceMs,
	}
	paged, page, pageSize, err := s.parsePageParams(r, "audit-events.list", defaultListPageSize, maxListPageSize)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if !paged {
		filter.Limit, _ = strconv.Atoi(q.Get("limit"))
		items, err := s.store.ListAuditEvents(r.Context(), filter)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"auditEvents": items})
		return
	}
	items, total, err := s.store.ListAuditEventsPage(r.Context(), filter, page, pageSize)
	if err != nil {
		s.logf("ERROR: audit-events.list paged failed (page=%d pageSize=%d): %v", page, pageSize, err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"auditEvents": items,
		"page":        page,
		"pageSize":    pageSize,
		"total":       total,
		"totalPages":  calcTotalPages(total, pageSize),
	})
}
