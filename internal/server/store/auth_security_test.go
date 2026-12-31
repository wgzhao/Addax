package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"
)

func TestUserAuthMigrationAndRotationAtomicity(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "legacy-users.db")
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open raw sqlite: %v", err)
	}
	// Create a pre-#17 users table without auth_version or must_change_password.
	if _, err := rawDB.Exec(`
		CREATE TABLE users (
			id TEXT PRIMARY KEY,
			username TEXT NOT NULL UNIQUE,
			password_hash TEXT NOT NULL,
			role TEXT NOT NULL DEFAULT 'user',
			display_name TEXT NOT NULL DEFAULT '',
			email TEXT NOT NULL DEFAULT '',
			remark TEXT NOT NULL DEFAULT '',
			enabled INTEGER NOT NULL DEFAULT 1,
			created_at BIGINT NOT NULL,
			updated_at BIGINT NOT NULL,
			last_login_at BIGINT NOT NULL DEFAULT 0,
			password_changed_at BIGINT NOT NULL DEFAULT 0
		);
		INSERT INTO users (id, username, password_hash, role, enabled, created_at, updated_at)
		VALUES ('u-1', 'legacy', 'old-hash', 'admin', 1, 100, 100);
	`); err != nil {
		t.Fatalf("seed legacy users table: %v", err)
	}
	_ = rawDB.Close()

	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("open migrated store: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	u, err := st.GetUser(ctx, "u-1")
	if err != nil {
		t.Fatalf("get migrated user: %v", err)
	}
	if u.AuthVersion != 0 || u.MustChangePassword {
		t.Fatalf("expected defaults authVersion=0 mustChange=false, got %+v", u)
	}

	nextV, err := st.RotateUserPassword(ctx, u.ID, "new-hash", 200, true)
	if err != nil {
		t.Fatalf("rotate password: %v", err)
	}
	if nextV != 1 {
		t.Fatalf("expected authVersion=1, got %d", nextV)
	}

	// Simulate a stale UpdateUser call (e.g. concurrent profile edit carrying AuthVersion=0).
	u.DisplayName = "Legacy Admin"
	u.AuthVersion = 0
	if err := st.UpdateUser(ctx, u); err != nil {
		t.Fatalf("update user: %v", err)
	}
	reloaded, err := st.GetUser(ctx, u.ID)
	if err != nil {
		t.Fatalf("reload user: %v", err)
	}
	if reloaded.AuthVersion != 1 {
		t.Fatalf("UpdateUser must not roll back auth_version, got %d", reloaded.AuthVersion)
	}

	// MarkUserLastLogin must not overwrite password_hash or must_change_password.
	if err := st.MarkUserLastLogin(ctx, u.ID, 300); err != nil {
		t.Fatalf("mark last login: %v", err)
	}
	reloaded, err = st.GetUser(ctx, u.ID)
	if err != nil {
		t.Fatalf("reload user after login: %v", err)
	}
	if reloaded.LastLoginAt != 300 || reloaded.PasswordHash != "new-hash" || !reloaded.MustChangePassword {
		t.Fatalf("unexpected user state after MarkUserLastLogin: %+v", reloaded)
	}
}

func TestRevokedTokensPersistenceAndCleanup(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "revoked.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	nowSec := time.Now().Unix()
	if err := st.RevokeToken(ctx, "jti-expired", nowSec-10, 100); err != nil {
		t.Fatalf("revoke expired token: %v", err)
	}
	if err := st.RevokeToken(ctx, "jti-active", nowSec+600, 100); err != nil {
		t.Fatalf("revoke active token: %v", err)
	}
	// Idempotent upsert.
	if err := st.RevokeToken(ctx, "jti-active", nowSec+900, 200); err != nil {
		t.Fatalf("re-revoke active token: %v", err)
	}

	active, err := st.ListActiveRevokedTokens(ctx, nowSec)
	if err != nil {
		t.Fatalf("list active revoked tokens: %v", err)
	}
	if len(active) != 1 || active["jti-active"] != nowSec+900 {
		t.Fatalf("unexpected active revoked tokens: %+v", active)
	}

	removed, err := st.CleanupExpiredRevokedTokens(ctx, nowSec)
	if err != nil {
		t.Fatalf("cleanup expired revoked tokens: %v", err)
	}
	if removed != 1 {
		t.Fatalf("expected 1 expired token removed, got %d", removed)
	}
}
