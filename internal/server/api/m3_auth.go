package api

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"golang.org/x/crypto/bcrypt"

	"github.com/wgzhao/addax/internal/server/store"
)

// JWTClaims is the JWT payload signed with HS256 for authenticated API requests.
type JWTClaims struct {
	ID          string `json:"jti,omitempty"`
	Subject     string `json:"sub"`
	Username    string `json:"username"`
	Role        string `json:"role"`
	AuthVersion int    `json:"av"`
	IssuedAt    int64  `json:"iat"`
	Expires     int64  `json:"exp"`
}

// JWTManager signs and verifies HS256 JSON Web Tokens without third-party
// dependencies.
type JWTManager struct {
	secret []byte
	ttl    time.Duration
}

// NewJWTManager creates a JWTManager. If secret is empty, a random ephemeral
// 32-byte key is generated for the lifetime of the process.
func NewJWTManager(secret string, ttl time.Duration) *JWTManager {
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	key := []byte(strings.TrimSpace(secret))
	if len(key) == 0 {
		key = make([]byte, 32)
		_, _ = rand.Read(key)
	}
	return &JWTManager{
		secret: key,
		ttl:    ttl,
	}
}

var jwtHeaderB64 = base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))

// Sign generates a compact HS256 JWT token with authVersion 0 and returns the
// token and expiration timestamp (Unix seconds).
func (m *JWTManager) Sign(userID, username, role string) (string, int64, error) {
	return m.SignWithVersion(userID, username, role, 0)
}

// SignWithVersion generates a compact HS256 JWT token bound to authVersion and
// carrying a unique jti so logout and account mutations can revoke it.
func (m *JWTManager) SignWithVersion(userID, username, role string, authVersion int) (string, int64, error) {
	now := time.Now()
	exp := now.Add(m.ttl).Unix()
	var jtiBytes [16]byte
	_, _ = rand.Read(jtiBytes[:])
	claims := JWTClaims{
		ID:          hex.EncodeToString(jtiBytes[:]),
		Subject:     userID,
		Username:    username,
		Role:        role,
		AuthVersion: authVersion,
		IssuedAt:    now.Unix(),
		Expires:     exp,
	}
	payloadBytes, err := json.Marshal(claims)
	if err != nil {
		return "", 0, err
	}
	signingInput := jwtHeaderB64 + "." + base64.RawURLEncoding.EncodeToString(payloadBytes)
	sig := m.signBytes(signingInput)
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), exp, nil
}

// Verify parses and validates an HS256 JWT token.
func (m *JWTManager) Verify(token string) (*JWTClaims, error) {
	parts := strings.Split(strings.TrimSpace(token), ".")
	if len(parts) != 3 {
		return nil, errors.New("malformed JWT")
	}
	if parts[0] != jwtHeaderB64 {
		hdrBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
		if err != nil {
			return nil, errors.New("invalid JWT header encoding")
		}
		var hdr struct {
			Alg string `json:"alg"`
		}
		if err := json.Unmarshal(hdrBytes, &hdr); err != nil || hdr.Alg != "HS256" {
			return nil, fmt.Errorf("unsupported JWT alg %q", hdr.Alg)
		}
	}

	gotSig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return nil, errors.New("invalid JWT signature encoding")
	}
	expectedSig := m.signBytes(parts[0] + "." + parts[1])
	if !hmac.Equal(gotSig, expectedSig) {
		return nil, errors.New("invalid JWT signature")
	}

	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, errors.New("invalid JWT payload encoding")
	}
	var claims JWTClaims
	if err := json.Unmarshal(payloadBytes, &claims); err != nil {
		return nil, errors.New("invalid JWT claims")
	}
	if claims.Expires > 0 && time.Now().Unix() > claims.Expires {
		return nil, errors.New("JWT token expired")
	}
	if claims.Subject == "" || claims.Username == "" {
		return nil, errors.New("JWT missing subject or username")
	}
	return &claims, nil
}

func (m *JWTManager) signBytes(input string) []byte {
	mac := hmac.New(sha256.New, m.secret)
	mac.Write([]byte(input))
	return mac.Sum(nil)
}

// HashPassword computes a bcrypt hash for a plaintext password.
func HashPassword(plain string) (string, error) {
	if len(plain) < 6 {
		return "", errors.New("password must be at least 6 characters")
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(plain), bcrypt.DefaultCost)
	if err != nil {
		return "", err
	}
	return string(hash), nil
}

// VerifyPassword compares a stored bcrypt hash (supporting Spring Security's
// optional "{bcrypt}" prefix from migrated addax-admin accounts) with plain.
func VerifyPassword(storedHash, plain string) bool {
	h := strings.TrimPrefix(strings.TrimSpace(storedHash), "{bcrypt}")
	if h == "" || plain == "" {
		return false
	}
	return bcrypt.CompareHashAndPassword([]byte(h), []byte(plain)) == nil
}

type principalCtxKey struct{}

// defaultPasswords lists built-in seeded credentials aligned with addax-admin's
// DefaultPasswordPolicy that must be rotated before accessing business APIs.
var defaultPasswords = map[string]string{
	"admin": "admin123",
	"user":  "user123",
}

// IsDefaultPassword reports whether rawPassword matches the built-in default
// credential for username.
func IsDefaultPassword(username, rawPassword string) bool {
	if rawPassword == "" {
		return false
	}
	def, ok := defaultPasswords[strings.TrimSpace(username)]
	return ok && def == rawPassword
}

// IsAnyDefaultPassword reports whether rawPassword matches any built-in default
// credential regardless of account name.
func IsAnyDefaultPassword(rawPassword string) bool {
	if rawPassword == "" {
		return false
	}
	for _, def := range defaultPasswords {
		if def == rawPassword {
			return true
		}
	}
	return false
}

// Principal represents the authenticated caller attached to a request context.
type Principal struct {
	UserID             string
	Username           string
	Role               string // admin | user | guest
	TokenID            string
	TokenExpires       int64
	AuthVersion        int
	MustChangePassword bool
}

// IsAdmin reports whether the principal has full platform privileges.
func (p *Principal) IsAdmin() bool {
	return p != nil && p.Role == store.RoleAdmin
}

func withPrincipal(ctx context.Context, p *Principal) context.Context {
	return context.WithValue(ctx, principalCtxKey{}, p)
}

func principalFromContext(ctx context.Context) *Principal {
	p, _ := ctx.Value(principalCtxKey{}).(*Principal)
	return p
}

// ValidRole checks whether role is one of admin, user, or guest.
func ValidRole(role string) bool {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case store.RoleAdmin, store.RoleUser, store.RoleGuest:
		return true
	default:
		return false
	}
}

// CanOperateSource checks whether p has OPERATE permission on sourceID.
func CanOperateSource(ctx context.Context, st store.Store, p *Principal, sourceID string) (bool, error) {
	if p == nil {
		return false, nil
	}
	if p.Role == store.RoleAdmin {
		return true, nil
	}
	if p.Role != store.RoleUser || strings.TrimSpace(sourceID) == "" {
		return false, nil
	}
	return st.HasSourceGrant(ctx, p.UserID, sourceID, store.PermissionOperate)
}

// BootstrapAdmin ensures at least one admin account exists when the users table
// is empty. It is a no-op if any user already exists.
func BootstrapAdmin(ctx context.Context, st store.Store, username, password string) (bool, error) {
	cnt, err := st.CountUsers(ctx)
	if err != nil {
		return false, err
	}
	if cnt > 0 {
		return false, nil
	}
	username = strings.TrimSpace(username)
	if username == "" {
		username = "admin"
	}
	if strings.TrimSpace(password) == "" {
		return false, errors.New("bootstrap admin password must not be empty")
	}
	hash, err := HashPassword(password)
	if err != nil {
		return false, fmt.Errorf("hash bootstrap admin password: %w", err)
	}
	now := time.Now().UnixMilli()
	var idBytes [6]byte
	_, _ = rand.Read(idBytes[:])
	u := &store.User{
		ID:                 "usr-" + hex.EncodeToString(idBytes[:]),
		Username:           username,
		PasswordHash:       hash,
		Role:               store.RoleAdmin,
		DisplayName:        "Administrator",
		Enabled:            true,
		MustChangePassword: IsDefaultPassword(username, password),
		CreatedAt:          now,
		UpdatedAt:          now,
		PasswordChangedAt:  now,
	}
	if err := st.CreateUser(ctx, u); err != nil {
		return false, err
	}
	return true, nil
}
