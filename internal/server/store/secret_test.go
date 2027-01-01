package store

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
)

func TestDataSourceEncryptionPassthroughByDefault(t *testing.T) {
	ctx := context.Background()
	st, err := OpenSQLite(filepath.Join(t.TempDir(), "plain.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	ds := &DataSource{
		ID:        "ds-plain",
		Name:      "mysql-plain",
		Plugin:    "mysqlreader",
		Kind:      "reader",
		Enabled:   true,
		Config:    json.RawMessage(`{"username":"root","password":"raw-secret","connection":[{"jdbcUrl":["jdbc:mysql://localhost/db"]}]}`),
		CreatedAt: 1,
		UpdatedAt: 1,
	}
	if err := st.CreateDataSource(ctx, ds); err != nil {
		t.Fatalf("CreateDataSource: %v", err)
	}

	var rawCfg string
	if err := st.db.QueryRow(`SELECT config_json FROM datasources WHERE id = ?`, ds.ID).Scan(&rawCfg); err != nil {
		t.Fatalf("raw query: %v", err)
	}
	if !strings.Contains(rawCfg, `"raw-secret"`) || strings.Contains(rawCfg, encV2Prefix) {
		t.Fatalf("expected plaintext stored in passthrough mode, got %s", rawCfg)
	}

	status, err := st.GetEncryptionStatus(ctx)
	if err != nil {
		t.Fatalf("GetEncryptionStatus: %v", err)
	}
	if status.Enabled || status.PlaintextDataSources != 1 || status.EncryptedDataSources != 0 || status.DecryptErrorCount != 0 {
		t.Fatalf("unexpected passthrough status: %+v", status)
	}
}

func TestDataSourceEncryptionAtRestRotationAndFailFast(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "enc.db")
	st, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	// Seed a legacy plaintext datasource before enabling encryption.
	legacy := &DataSource{
		ID:        "ds-legacy",
		Name:      "legacy-mysql",
		Plugin:    "mysqlreader",
		Kind:      "reader",
		Enabled:   true,
		Config:    json.RawMessage(`{"username":"u","password":"legacy-password"}`),
		CreatedAt: 1,
		UpdatedAt: 1,
	}
	if err := st.CreateDataSource(ctx, legacy); err != nil {
		t.Fatalf("CreateDataSource legacy: %v", err)
	}

	// Enable active key v1.
	box1 := NewSecretBox("key-v1-super-secret", "")
	st.SetSecretBox(box1)

	origCfg := json.RawMessage(`{"username":"admin","password":"top-secret","nested":{"apiKey":"ak-123"},"connection":[{"token":"tok-9","jdbcUrl":["jdbc:mysql://localhost/db"]}]}`)
	origCopy := append([]byte(nil), origCfg...)
	encDS := &DataSource{
		ID:        "ds-enc",
		Name:      "enc-mysql",
		Plugin:    "mysqlreader",
		Kind:      "reader",
		Enabled:   true,
		Config:    origCfg,
		CreatedAt: 2,
		UpdatedAt: 2,
	}
	if err := st.CreateDataSource(ctx, encDS); err != nil {
		t.Fatalf("CreateDataSource enc: %v", err)
	}
	// Ensure caller's slice was not mutated in-place.
	if string(encDS.Config) != string(origCopy) {
		t.Fatalf("CreateDataSource mutated caller Config slice")
	}

	// Verify ciphertext at rest in raw DB row.
	var rawCfg string
	if err := st.db.QueryRow(`SELECT config_json FROM datasources WHERE id = ?`, encDS.ID).Scan(&rawCfg); err != nil {
		t.Fatalf("raw query enc: %v", err)
	}
	for _, secret := range []string{"top-secret", "ak-123", "tok-9"} {
		if strings.Contains(rawCfg, secret) {
			t.Fatalf("plaintext secret %q leaked into config_json: %s", secret, rawCfg)
		}
	}
	if !strings.Contains(rawCfg, encV2Prefix+box1.ActiveKeyFingerprint()+":") {
		t.Fatalf("expected enc:v2 envelope with fp %s, got %s", box1.ActiveKeyFingerprint(), rawCfg)
	}

	// GetDataSource and ListDataSources transparently decrypt both encrypted and legacy plaintext rows.
	got, err := st.GetDataSource(ctx, encDS.ID)
	if err != nil {
		t.Fatalf("GetDataSource enc: %v", err)
	}
	for _, secret := range []string{"top-secret", "ak-123", "tok-9"} {
		if !strings.Contains(string(got.Config), secret) {
			t.Fatalf("expected decrypted secret %q, got %s", secret, string(got.Config))
		}
	}
	gotLegacy, err := st.GetDataSource(ctx, legacy.ID)
	if err != nil || !strings.Contains(string(gotLegacy.Config), "legacy-password") {
		t.Fatalf("expected legacy plaintext readable, got %+v err=%v", gotLegacy, err)
	}

	// Status reports 1 encrypted + 1 plaintext.
	status, err := st.GetEncryptionStatus(ctx)
	if err != nil {
		t.Fatalf("GetEncryptionStatus: %v", err)
	}
	if !status.Enabled || status.EncryptedDataSources != 1 || status.PlaintextDataSources != 1 || status.DecryptErrorCount != 0 {
		t.Fatalf("unexpected encryption status: %+v", status)
	}

	// Wrong key must fail fast on read (never returning ciphertext as plaintext)
	// while encryption-status still succeeds and reports decryptErrorCount=1.
	st.SetSecretBox(NewSecretBox("wrong-key", ""))
	if _, err := st.GetDataSource(ctx, encDS.ID); err == nil {
		t.Fatal("expected GetDataSource to fail fast with wrong key")
	}
	if _, err := st.ListDataSources(ctx); err == nil {
		t.Fatal("expected ListDataSources to fail fast with wrong key")
	}
	badStatus, err := st.GetEncryptionStatus(ctx)
	if err != nil {
		t.Fatalf("GetEncryptionStatus with wrong key: %v", err)
	}
	if badStatus.DecryptErrorCount != 1 {
		t.Fatalf("expected DecryptErrorCount=1 with wrong key, got %+v", badStatus)
	}

	// Rotate from key-v1 -> key-v2 via previousKey and upgrade legacy plaintext row.
	box2 := NewSecretBox("key-v2-brand-new", "key-v1-super-secret")
	st.SetSecretBox(box2)
	rep, err := st.ReencryptDataSources(ctx)
	if err != nil {
		t.Fatalf("ReencryptDataSources: %v", err)
	}
	if rep.TotalDataSources != 2 || rep.UpdatedDataSources != 2 || rep.FieldsReencrypted != 4 {
		t.Fatalf("unexpected rotation report: %+v", rep)
	}

	// Drop previousKey: both rows must now decrypt solely under key-v2.
	st.SetSecretBox(NewSecretBox("key-v2-brand-new", ""))
	list, err := st.ListDataSources(ctx)
	if err != nil || len(list) != 2 {
		t.Fatalf("ListDataSources after rotation failed: len=%d err=%v", len(list), err)
	}
	finalStatus, err := st.GetEncryptionStatus(ctx)
	if err != nil {
		t.Fatalf("final GetEncryptionStatus: %v", err)
	}
	if finalStatus.EncryptedDataSources != 2 || finalStatus.PlaintextDataSources != 0 || finalStatus.DecryptErrorCount != 0 {
		t.Fatalf("unexpected final status: %+v", finalStatus)
	}
}
