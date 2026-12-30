package api

import (
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
)

// serveWithAuth wraps the router with optional JWT authentication, RBAC role
// checks, and source-level OPERATE authorization when AuthEnabled is true.
func (s *Server) serveWithAuth(w http.ResponseWriter, r *http.Request) {
	token := extractBearerToken(r)
	if token != "" && s.jwt != nil {
		if claims, err := s.jwt.Verify(token); err == nil {
			p := &Principal{
				UserID:   claims.Subject,
				Username: claims.Username,
				Role:     claims.Role,
			}
			r = r.WithContext(withPrincipal(r.Context(), p))
		}
	}

	if !s.opts.AuthEnabled || !strings.HasPrefix(r.URL.Path, "/api/") {
		s.mux.ServeHTTP(w, r)
		return
	}

	if r.URL.Path == "/api/v1/health" || r.URL.Path == "/api/v1/auth/login" || r.URL.Path == "/api/v1/auth/me" {
		s.mux.ServeHTTP(w, r)
		return
	}

	p := principalFromContext(r.Context())
	if p == nil {
		writeError(w, http.StatusUnauthorized, "authentication required")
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
		s.recordAudit(r, "auth.login", "user", username, "", store.AuditOutcomeFailed, map[string]any{"username": username})
		writeError(w, http.StatusUnauthorized, "invalid username or password")
		return
	}

	token, exp, err := s.jwt.Sign(u.ID, u.Username, u.Role)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to sign token")
		return
	}

	u.LastLoginAt = time.Now().UnixMilli()
	_ = s.store.UpdateUser(r.Context(), u)

	grants, _ := s.store.ListSourceGrants(r.Context(), u.ID)
	grantSourceIDs := make([]string, 0, len(grants))
	for _, g := range grants {
		grantSourceIDs = append(grantSourceIDs, g.SourceID)
	}

	r = r.WithContext(withPrincipal(r.Context(), &Principal{
		UserID:   u.ID,
		Username: u.Username,
		Role:     u.Role,
	}))
	s.recordAudit(r, "auth.login", "user", u.ID, "", store.AuditOutcomeSuccess, nil)

	writeJSON(w, http.StatusOK, map[string]any{
		"token":          token,
		"expiresAt":      exp,
		"user":           u,
		"operateSources": grantSourceIDs,
	})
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
		"authEnabled":    s.opts.AuthEnabled,
		"authenticated":  true,
		"user":           u,
		"operateSources": grantSourceIDs,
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
		writeError(w, http.StatusBadRequest, "current password is incorrect")
		return
	}
	hash, err := HashPassword(body.NewPassword)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	now := time.Now().UnixMilli()
	u.PasswordHash = hash
	u.PasswordChangedAt = now
	u.UpdatedAt = now
	if err := s.store.UpdateUser(r.Context(), u); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.recordAudit(r, "auth.change_password", "user", u.ID, "", store.AuditOutcomeSuccess, nil)
	writeJSON(w, http.StatusOK, map[string]any{"updated": true})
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
	u := &store.User{
		ID:                "usr-" + randomHex(6),
		Username:          username,
		PasswordHash:      hash,
		Role:              role,
		DisplayName:       strings.TrimSpace(body.DisplayName),
		Email:             strings.TrimSpace(body.Email),
		Remark:            strings.TrimSpace(body.Remark),
		Enabled:           enabled,
		CreatedAt:         now,
		UpdatedAt:         now,
		PasswordChangedAt: now,
	}
	if err := s.store.CreateUser(r.Context(), u); err != nil {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	s.recordAudit(r, "user.create", "user", u.ID, "", store.AuditOutcomeSuccess, map[string]any{"username": u.Username, "role": u.Role})
	writeJSON(w, http.StatusCreated, u)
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
	if strings.TrimSpace(body.Role) != "" {
		role := strings.ToLower(strings.TrimSpace(body.Role))
		if !ValidRole(role) {
			writeError(w, http.StatusBadRequest, "role must be admin, user, or guest")
			return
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
		u.Enabled = *body.Enabled
	}
	u.UpdatedAt = time.Now().UnixMilli()
	if err := s.store.UpdateUser(r.Context(), u); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.recordAudit(r, "user.update", "user", u.ID, "", store.AuditOutcomeSuccess, map[string]any{"role": u.Role, "enabled": u.Enabled})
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
		NewPassword string `json:"newPassword"`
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
	now := time.Now().UnixMilli()
	u.PasswordHash = hash
	u.PasswordChangedAt = now
	u.UpdatedAt = now
	if err := s.store.UpdateUser(r.Context(), u); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.recordAudit(r, "user.reset_password", "user", u.ID, "", store.AuditOutcomeSuccess, nil)
	writeJSON(w, http.StatusOK, map[string]any{"reset": true})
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
	limit, _ := strconv.Atoi(q.Get("limit"))
	items, err := s.store.ListAuditEvents(r.Context(), store.AuditFilter{
		Actor:        q.Get("actor"),
		Action:       q.Get("action"),
		ResourceType: q.Get("resourceType"),
		Outcome:      q.Get("outcome"),
		SinceMs:      sinceMs,
		Limit:        limit,
	})
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"auditEvents": items})
}
