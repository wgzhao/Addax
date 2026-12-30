package store

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"path/filepath"
	"testing"
)

func encryptTestV2(t *testing.T, rawKey, plaintext string) string {
	t.Helper()
	dk, fp := deriveAdminV2Key(rawKey)
	block, err := aes.NewCipher(dk)
	if err != nil {
		t.Fatalf("aes.NewCipher: %v", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatalf("cipher.NewGCM: %v", err)
	}
	iv := []byte("0123456789ab")
	ct := gcm.Seal(nil, iv, []byte(plaintext), []byte(adminEncV2Prefix+fp))
	return adminEncV2Prefix + fp + ":" + base64.StdEncoding.EncodeToString(iv) + ":" + base64.StdEncoding.EncodeToString(ct)
}

func encryptTestV1(t *testing.T, rawKey, plaintext string) string {
	t.Helper()
	dk := deriveAdminLegacyV1Key(rawKey)
	block, err := aes.NewCipher(dk)
	if err != nil {
		t.Fatalf("aes.NewCipher: %v", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatalf("cipher.NewGCM: %v", err)
	}
	iv := []byte("abcdefghijkl")
	ct := gcm.Seal(nil, iv, []byte(plaintext), nil)
	return adminLegacyV1Prefix + base64.StdEncoding.EncodeToString(iv) + ":" + base64.StdEncoding.EncodeToString(ct)
}

func TestAdminSecretCipherRoundTrip(t *testing.T) {
	active := "26pDG6wqvIk9mXz+wNWUb4dMs5KFFS8WxJ6bCSHvNTI="
	prev := "99zXY1abcDefGhIjKlMnOpQrStUvWxYz0123456789=="
	alertKey := "21c7a1f3f82cb99d6fc8a9d5249c66b88ae563393f2a763c454a7389ac3e112e"

	c := NewAdminSecretCipher(active, prev, alertKey, "")
	if c.ActiveKeyFingerprint() != "2cd9f0ca" {
		t.Fatalf("expected active keyFp 2cd9f0ca, got %q", c.ActiveKeyFingerprint())
	}

	// Active v2 key
	ct1 := encryptTestV2(t, active, "s3cr3t@pass")
	got, dec, err := c.Decrypt(ct1)
	if err != nil || !dec || got != "s3cr3t@pass" {
		t.Fatalf("active decrypt failed: got=%q dec=%v err=%v", got, dec, err)
	}

	// Previous v2 key (rotation)
	ct2 := encryptTestV2(t, prev, "old-pass")
	got, dec, err = c.Decrypt(ct2)
	if err != nil || !dec || got != "old-pass" {
		t.Fatalf("previous key decrypt failed: got=%q dec=%v err=%v", got, dec, err)
	}

	// Legacy v1 alert config
	ctV1 := encryptTestV1(t, alertKey, `{"webhook":"https://example.invalid"}`)
	got, dec, err = c.DecryptAlertConfig(ctV1)
	if err != nil || !dec || got != `{"webhook":"https://example.invalid"}` {
		t.Fatalf("v1 alert decrypt failed: got=%q dec=%v err=%v", got, dec, err)
	}

	// Recursive JSON decryption
	rawJSON := []byte(`{"url":"jdbc:mysql://host/db","password":"` + ct1 + `"}`)
	decJSON, count, err := c.DecryptJSON(rawJSON)
	if err != nil || count != 1 {
		t.Fatalf("DecryptJSON: count=%d err=%v", count, err)
	}
	var parsed map[string]string
	_ = json.Unmarshal(decJSON, &parsed)
	if parsed["password"] != "s3cr3t@pass" {
		t.Fatalf("unexpected decrypted json password: %+v", parsed)
	}

	// Mismatched keyFp fails closed
	wrongCipher := NewAdminSecretCipher("AnotherStrongKeyValueThatDoesNotMatch1234567", "", "", "")
	if _, _, err := wrongCipher.Decrypt(ct1); err == nil {
		t.Fatalf("expected error on mismatched keyFp")
	}
}

func TestMigrateFromAdminFullCoverageAndIdempotency(t *testing.T) {
	tmp := t.TempDir()
	srcPath := filepath.Join(tmp, "fake_admin_pg.sqlite")
	dstPath := filepath.Join(tmp, "target_server.db")

	activeKey := "26pDG6wqvIk9mXz+wNWUb4dMs5KFFS8WxJ6bCSHvNTI="
	alertKey := "21c7a1f3f82cb99d6fc8a9d5249c66b88ae563393f2a763c454a7389ac3e112e"
	encSrcPass := encryptTestV2(t, activeKey, "mysql-plain-pw")
	encTgtPass := encryptTestV2(t, activeKey, "hive-plain-pw")
	encAlertCfg := encryptTestV1(t, alertKey, `{"token":"alert-secret"}`)

	srcDB, err := sql.Open("sqlite", srcPath)
	if err != nil {
		t.Fatalf("open fake source: %v", err)
	}
	defer srcDB.Close()

	seedStmts := []string{
		`CREATE TABLE etl_source (id INT, name TEXT, url TEXT, username TEXT, pass TEXT, start_at TEXT, remark TEXT, enabled INT, max_concurrency INT, db_type TEXT, calendar TEXT, connect_config TEXT)`,
		`CREATE TABLE etl_target (id INT, code TEXT, name TEXT, target_type TEXT, connect_config TEXT, enabled INT, remark TEXT)`,
		`CREATE TABLE etl_table (id INT, sid INT, source_db TEXT, source_table TEXT, target_id INT, target_db TEXT, target_table TEXT, filter TEXT, max_runtime INT, tbl_comment TEXT, status TEXT, split_pk TEXT, write_mode TEXT, start_at TEXT, created_at TEXT, updated_at TEXT, reader_plugin_config TEXT, writer_plugin_config TEXT, target_options TEXT, retired_at TEXT, retired_by TEXT, schema_management_mode TEXT, target_schema_fingerprint TEXT)`,
		`CREATE TABLE etl_column (tid INT, column_name TEXT, column_id INT, source_type TEXT, data_length INT, data_precision INT, data_scale INT, col_comment TEXT, target_type TEXT, target_type_full TEXT, update_at TEXT)`,
		`CREATE TABLE etl_column_mapping (id INT, tid INT, source_column_name TEXT, target_column_name TEXT, ordinal_no INT, updated_at TEXT)`,
		`CREATE TABLE schema_change_log (id INT, tid INT, source_db TEXT, source_table TEXT, column_name TEXT, change_type TEXT, old_source_type TEXT, new_source_type TEXT, old_col_comment TEXT, new_col_comment TEXT, change_at TEXT)`,
		`CREATE TABLE etl_execution (id INT, tid INT, biz_date TEXT, source_db TEXT, source_table TEXT, status TEXT, started_at TEXT, finished_at TEXT, config_snapshot TEXT, job_snapshot TEXT, error_message TEXT)`,
		`CREATE TABLE etl_statistic (id INT, tid INT, start_at TEXT, end_at TEXT, total_bytes INT, byte_speed REAL, rec_speed REAL, total_recs INT, total_errors INT, biz_date TEXT, execution_id INT)`,
		`CREATE TABLE addax_log (id INT, tid INT, run_at TEXT, run_date TEXT, log TEXT, execution_id INT)`,
		`CREATE TABLE alert_channel (id INT, name TEXT, type TEXT, config_ciphertext TEXT, enabled INT)`,
		`CREATE TABLE users (username TEXT, enabled INT)`,
		`CREATE TABLE audit_event (id INT, action TEXT, detail TEXT)`,
		`CREATE TABLE schema_migration_bak_20261130 (id INT)`,
	}
	for _, s := range seedStmts {
		if _, err := srcDB.Exec(s); err != nil {
			t.Fatalf("seed ddl %s: %v", s, err)
		}
	}

	if _, err := srcDB.Exec(`INSERT INTO etl_source VALUES (3, 'test-mysql', 'jdbc:mysql://db:3306/app', 'root', ?, '16:00:00', 'demo', 1, 8, 'mysql', 'TRADE_DAY', NULL)`, encSrcPass); err != nil {
		t.Fatalf("seed etl_source: %v", err)
	}
	if _, err := srcDB.Exec(`INSERT INTO etl_target VALUES (1, 'HIVE', 'HDFS Default', 'HDFS', ?, 1, 'default')`, `{"defaultFS":"hdfs://nn:8020","password":"`+encTgtPass+`"}`); err != nil {
		t.Fatalf("seed etl_target: %v", err)
	}
	if _, err := srcDB.Exec(`INSERT INTO etl_table VALUES (10, 3, 'app', 'orders', 1, 'ods', 'ods_orders', '1=1', 3600, 'orders', 'N', 'id', 'overwrite', '16:10:00', '2026-10-01 00:00:00', '2026-10-02 00:00:00', '{}', '{}', '{"hdfs":{"partName":"logdate","partFormat":"yyyyMMdd"}}', NULL, '', 'MANAGED', 'fp123456')`); err != nil {
		t.Fatalf("seed etl_table: %v", err)
	}
	if _, err := srcDB.Exec(`INSERT INTO etl_column VALUES (10, 'id', 1, 'bigint', 19, 19, 0, 'pk', 'bigint', 'bigint', '2026-10-01 00:00:00')`); err != nil {
		t.Fatalf("seed etl_column: %v", err)
	}
	if _, err := srcDB.Exec(`INSERT INTO etl_column_mapping VALUES (1, 10, 'id', 'order_id', 1, '2026-10-01 00:00:00')`); err != nil {
		t.Fatalf("seed etl_column_mapping: %v", err)
	}
	if _, err := srcDB.Exec(`INSERT INTO schema_change_log VALUES (1, 10, 'app', 'orders', 'extra', 'ADD', '', 'varchar', '', 'new col', '2026-10-02 00:00:00')`); err != nil {
		t.Fatalf("seed schema_change_log: %v", err)
	}
	if _, err := srcDB.Exec(`INSERT INTO etl_execution VALUES (100, 10, '20261229', 'app', 'orders', 'S', '2026-12-29 01:00:00', '2026-12-29 01:01:00', '{}', '{}', '')`); err != nil {
		t.Fatalf("seed etl_execution: %v", err)
	}
	if _, err := srcDB.Exec(`INSERT INTO etl_statistic VALUES (1, 10, '2026-12-29 01:00:00', '2026-12-29 01:01:00', 1048576, 1048576, 500, 30000, 0, '20261229', 100)`); err != nil {
		t.Fatalf("seed etl_statistic linked: %v", err)
	}
	if _, err := srcDB.Exec(`INSERT INTO etl_statistic VALUES (2, 10, '2026-12-28 01:00:00', '2026-12-28 01:00:30', 524288, 524288, 200, 10000, 0, '20261228', NULL)`); err != nil {
		t.Fatalf("seed etl_statistic standalone: %v", err)
	}
	if _, err := srcDB.Exec(`INSERT INTO addax_log VALUES (1, 10, '2026-12-29 01:01:00', '2026-12-29', 'linked run log', 100), (2, 10, '2026-12-27 01:01:00', '2026-12-27', 'legacy unlinked log', NULL)`); err != nil {
		t.Fatalf("seed addax_log: %v", err)
	}
	if _, err := srcDB.Exec(`INSERT INTO alert_channel VALUES (1, 'wecom', 'WECOM', ?, 1)`, encAlertCfg); err != nil {
		t.Fatalf("seed alert_channel: %v", err)
	}
	if _, err := srcDB.Exec(`INSERT INTO users VALUES ('admin', 1)`); err != nil {
		t.Fatalf("seed users: %v", err)
	}
	if _, err := srcDB.Exec(`INSERT INTO audit_event VALUES (1, 'LOGIN', 'ok'), (2, 'RUN', 'ok')`); err != nil {
		t.Fatalf("seed audit_event: %v", err)
	}
	if _, err := srcDB.Exec(`INSERT INTO schema_migration_bak_20261130 VALUES (1)`); err != nil {
		t.Fatalf("seed bak: %v", err)
	}

	ctx := context.Background()

	// 1. Dry-run check
	dryRep, err := migrateFromAdminDB(ctx, srcDB, "sqlite", nil, AdminMigrateOptions{
		SecretKey:   activeKey,
		DryRun:      true,
		SkipBackups: true,
	})
	if err != nil {
		t.Fatalf("dry run: %v", err)
	}
	if _, hasBak := dryRep.SourceTables["schema_migration_bak_20261130"]; hasBak {
		t.Fatalf("backup table should be skipped when SkipBackups=true")
	}
	if dryRep.SourceTables["addax_log"] != 2 || dryRep.SourceTables["audit_event"] != 2 {
		t.Fatalf("unexpected dry-run counts: %+v", dryRep.SourceTables)
	}

	// 2. Real migration with small batchSize=1 to exercise streaming batches
	dstStore, err := OpenSQLite(dstPath)
	if err != nil {
		t.Fatalf("OpenSQLite dst: %v", err)
	}
	defer dstStore.Close()
	sqlDst := dstStore.sqlStore

	opts := AdminMigrateOptions{
		SecretKey:      activeKey,
		AlertSecretKey: alertKey,
		BatchSize:      1,
		SkipBackups:    true,
	}
	rep, err := migrateFromAdminDB(ctx, srcDB, "sqlite", sqlDst, opts)
	if err != nil {
		t.Fatalf("migrateFromAdminDB: %v", err)
	}
	if rep.ReaderDataSources != 1 || rep.WriterDataSources != 1 || rep.Collections != 1 ||
		rep.ColumnMappings != 1 || rep.PartitionBindings != 1 || rep.SchemaChanges != 1 ||
		rep.Executions != 3 || rep.ExecutionLogs != 2 || rep.DecryptedSecrets != 3 || rep.UndecryptedSecrets != 0 {
		t.Fatalf("unexpected migration report: %+v", rep)
	}
	if rep.LegacyTables["users"] != 1 || rep.LegacyTables["audit_event"] != 2 || rep.LegacyTables["alert_channel"] != 1 || rep.LegacyTables["etl_statistic"] != 2 {
		t.Fatalf("unexpected legacy table counts: %+v", rep.LegacyTables)
	}

	// Verify decrypted source password & target password
	srcDS, err := dstStore.GetDataSource(ctx, "ds-src-3")
	if err != nil {
		t.Fatalf("GetDataSource ds-src-3: %v", err)
	}
	var srcCfg map[string]any
	_ = json.Unmarshal(srcDS.Config, &srcCfg)
	if srcCfg["password"] != "mysql-plain-pw" {
		t.Fatalf("expected decrypted source password, got %v", srcCfg["password"])
	}

	// Verify decrypted alert_channel in legacy_alert_channel
	var alertCfg string
	if err := sqlDst.db.QueryRow(`SELECT config_ciphertext FROM legacy_alert_channel WHERE id = '1'`).Scan(&alertCfg); err != nil {
		t.Fatalf("query legacy_alert_channel: %v", err)
	}
	if alertCfg != `{"token":"alert-secret"}` {
		t.Fatalf("expected decrypted alert config, got %q", alertCfg)
	}

	// Verify linked execution metrics + logs
	ex, err := dstStore.GetExecution(ctx, "exec-adm-100")
	if err != nil || ex.TotalRows != 30000 || ex.BizDate != "2026-12-29" {
		t.Fatalf("unexpected migrated execution: %+v (err=%v)", ex, err)
	}
	logs, err := dstStore.ListLogs(ctx, "exec-adm-100", 0, 10)
	if err != nil || len(logs) != 1 || logs[0].Data != "linked run log" {
		t.Fatalf("unexpected migrated logs: %+v (err=%v)", logs, err)
	}

	// 3. Re-run to verify idempotency (counts must stay identical)
	rep2, err := migrateFromAdminDB(ctx, srcDB, "sqlite", sqlDst, opts)
	if err != nil {
		t.Fatalf("second migrateFromAdminDB: %v", err)
	}
	if rep2.Executions != 3 || rep2.ExecutionLogs != 2 || rep2.LegacyTables["audit_event"] != 2 {
		t.Fatalf("second run not idempotent: %+v", rep2)
	}
}
