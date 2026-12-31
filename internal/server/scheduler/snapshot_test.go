package scheduler

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wgzhao/addax/internal/server/store"
)

func TestIsSensitiveKey(t *testing.T) {
	positives := []string{
		"password", "Password", "db_password", "passwd", "pass", "pwd",
		"accessKey", "access_key", "secretKey", "secret-key", "apiToken",
		"credential", "private_key", "authorization", "cookie",
	}
	for _, k := range positives {
		if !IsSensitiveKey(k) {
			t.Errorf("expected IsSensitiveKey(%q)=true", k)
		}
	}
	negatives := []string{"hasStoredPassword", "username", "jdbcUrl", "table", "column", "maxRetries"}
	for _, k := range negatives {
		if IsSensitiveKey(k) {
			t.Errorf("expected IsSensitiveKey(%q)=false", k)
		}
	}
}

func TestRedactAndRestoreJobSnapshot(t *testing.T) {
	raw := json.RawMessage(`{
		"job": {
			"content": [{
				"reader": {
					"name": "mysqlreader",
					"parameter": {
						"username": "etl",
						"password": "super-secret-password",
						"hasStoredPassword": true,
						"where": "auth_token = 'keep-me-literal'",
						"connection": [{
							"jdbcUrl": ["jdbc:mysql://u:urlpass@127.0.0.1:3306/app"],
							"table": ["orders"]
						}]
					}
				},
				"writer": {
					"name": "doriswriter",
					"parameter": {
						"username": "root",
						"password": "target-secret-password",
						"token": "api-tok-123"
					}
				}
			}]
		}
	}`)

	redacted, err := RedactJobJSON(raw)
	if err != nil {
		t.Fatalf("RedactJobJSON: %v", err)
	}
	txt := string(redacted)
	for _, secret := range []string{"super-secret-password", "target-secret-password", "urlpass", "api-tok-123"} {
		if strings.Contains(txt, secret) {
			t.Fatalf("redacted snapshot leaked %q: %s", secret, txt)
		}
	}
	if !strings.Contains(txt, `"hasStoredPassword":true`) {
		t.Fatalf("hasStoredPassword flag should be preserved: %s", txt)
	}
	if !strings.Contains(txt, "auth_token = 'keep-me-literal'") {
		t.Fatalf("SQL WHERE filter must not be corrupted: %s", txt)
	}
	if HasUnredactedSecrets(redacted) {
		t.Fatalf("expected HasUnredactedSecrets=false after redaction")
	}

	digest := JobSnapshotDigest(redacted)
	if len(digest) != 64 {
		t.Fatalf("expected 64-char sha256 hex digest, got %q", digest)
	}

	// Restore redacted credentials from live source/target configs.
	readerCfg := json.RawMessage(`{"password":"new-source-password","connection":[{"jdbcUrl":["jdbc:mysql://u:new-urlpass@127.0.0.1:3306/app"]}]}`)
	writerCfg := json.RawMessage(`{"password":"new-target-password","token":"new-tok-456"}`)
	restored, err := RestoreRedactedCredentials(redacted, readerCfg, writerCfg, nil)
	if err != nil {
		t.Fatalf("RestoreRedactedCredentials: %v", err)
	}
	rTxt := string(restored)
	for _, want := range []string{"new-source-password", "new-urlpass", "new-target-password", "new-tok-456", "orders"} {
		if !strings.Contains(rTxt, want) {
			t.Fatalf("restored job config missing %q: %s", want, rTxt)
		}
	}
}

func TestRedactJobJSONRejectsMalformed(t *testing.T) {
	if _, err := RedactJobJSON(json.RawMessage(`{"password":"secret"`)); err == nil {
		t.Fatal("expected error for malformed JSON snapshot")
	}
}

func TestSchedulerPurgeOldSnapshotsGuard(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "sched-ret.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()
	sched := New(st, "", nil)
	defer sched.Close()

	sched.SetSnapshotRetentionCount(0)
	cleared, err := sched.PurgeOldSnapshots(ctx)
	if err != nil || cleared != 0 {
		t.Fatalf("expected guard to refuse purge with 0, nil; got %d, %v", cleared, err)
	}
}
