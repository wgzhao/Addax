package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

type sqlDialect int

const (
	dialectSQLite sqlDialect = iota
	dialectPostgres
)

// sqlStore implements Store using strictly portable standard SQL that works
// identically on SQLite (WAL) and PostgreSQL.
type sqlStore struct {
	db      *sql.DB
	dialect sqlDialect
	secrets *SecretBox
}

func (s *sqlStore) SetSecretBox(box *SecretBox) {
	if s == nil {
		return
	}
	s.secrets = box
}

func (s *sqlStore) encryptConfig(raw json.RawMessage) (string, error) {
	norm := json.RawMessage(normalizeJSON(raw))
	if s == nil || !s.secrets.Enabled() {
		return string(norm), nil
	}
	enc, err := s.secrets.EncryptSensitiveJSON(norm)
	if err != nil {
		return "", err
	}
	return string(enc), nil
}

func (s *sqlStore) decryptConfig(raw json.RawMessage) (json.RawMessage, error) {
	if s == nil || len(raw) == 0 {
		return raw, nil
	}
	return s.secrets.DecryptSensitiveJSON(raw)
}

func (s *sqlStore) GetEncryptionStatus(ctx context.Context) (*EncryptionStatus, error) {
	status := &EncryptionStatus{
		Enabled:              s.secrets.Enabled(),
		ActiveKeyFingerprint: s.secrets.ActiveKeyFingerprint(),
	}
	rows, err := s.query(ctx, `SELECT config_json FROM datasources`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var cfgText string
		if err := rows.Scan(&cfgText); err != nil {
			return nil, err
		}
		status.TotalDataSources++
		raw := json.RawMessage(cfgText)
		hasEnc, hasPlain := InspectSensitiveJSON(raw)
		if hasEnc {
			status.EncryptedDataSources++
			if _, err := s.secrets.DecryptSensitiveJSON(raw); err != nil {
				status.DecryptErrorCount++
			}
		}
		if hasPlain {
			status.PlaintextDataSources++
		}
	}
	return status, rows.Err()
}

func (s *sqlStore) ReencryptDataSources(ctx context.Context) (*ReencryptReport, error) {
	if !s.secrets.Enabled() {
		return nil, errors.New("secret key is not configured for re-encryption")
	}
	report := &ReencryptReport{
		ActiveKeyFingerprint: s.secrets.ActiveKeyFingerprint(),
	}

	type rowData struct {
		id  string
		cfg string
	}
	rows, err := s.query(ctx, `SELECT id, config_json FROM datasources ORDER BY id ASC`)
	if err != nil {
		return nil, err
	}
	var items []rowData
	for rows.Next() {
		var it rowData
		if err := rows.Scan(&it.id, &it.cfg); err != nil {
			_ = rows.Close()
			return nil, err
		}
		items = append(items, it)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	_ = rows.Close()

	type updateItem struct {
		id     string
		newCfg string
		fields int
	}
	var updates []updateItem
	for _, it := range items {
		report.TotalDataSources++
		newRaw, changed, err := s.secrets.ReencryptSensitiveJSON(json.RawMessage(it.cfg))
		if err != nil {
			return nil, fmt.Errorf("re-encrypt datasource %s: %w", it.id, err)
		}
		if changed == 0 {
			report.SkippedDataSources++
			continue
		}
		updates = append(updates, updateItem{id: it.id, newCfg: string(newRaw), fields: changed})
	}
	if len(updates) == 0 {
		return report, nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	for _, u := range updates {
		if _, err := tx.ExecContext(ctx, s.rebind(`UPDATE datasources SET config_json = ? WHERE id = ?`), u.newCfg, u.id); err != nil {
			return nil, err
		}
		report.UpdatedDataSources++
		report.FieldsReencrypted += u.fields
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return report, nil
}

func (s *sqlStore) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *sqlStore) rebind(query string) string {
	if s.dialect != dialectPostgres {
		return query
	}
	var b strings.Builder
	b.Grow(len(query) + 16)
	idx := 1
	for i := 0; i < len(query); i++ {
		if query[i] == '?' {
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(idx))
			idx++
		} else {
			b.WriteByte(query[i])
		}
	}
	return b.String()
}

func (s *sqlStore) exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return s.db.ExecContext(ctx, s.rebind(query), args...)
}

func (s *sqlStore) query(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return s.db.QueryContext(ctx, s.rebind(query), args...)
}

func (s *sqlStore) queryRow(ctx context.Context, query string, args ...any) *sql.Row {
	return s.db.QueryRowContext(ctx, s.rebind(query), args...)
}

func (s *sqlStore) migrate() error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS datasources (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL UNIQUE,
			plugin TEXT NOT NULL,
			kind TEXT NOT NULL,
			config_json TEXT NOT NULL,
			worker_labels_json TEXT NOT NULL DEFAULT '{}',
			description TEXT NOT NULL DEFAULT '',
			enabled INTEGER NOT NULL DEFAULT 1,
			is_default INTEGER NOT NULL DEFAULT 0,
			target_family TEXT NOT NULL DEFAULT '',
			schedule_cron TEXT NOT NULL DEFAULT '',
			calendar TEXT NOT NULL DEFAULT '',
			max_concurrency INTEGER NOT NULL DEFAULT 0,
			created_at BIGINT NOT NULL,
			updated_at BIGINT NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS collections (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL,
			description TEXT NOT NULL DEFAULT '',
			source_id TEXT NOT NULL,
			source_schema TEXT NOT NULL DEFAULT '',
			source_table TEXT NOT NULL,
			target_id TEXT NOT NULL DEFAULT '',
			target_schema TEXT NOT NULL DEFAULT '',
			target_table TEXT NOT NULL,
			paused INTEGER NOT NULL DEFAULT 0,
			retired_at BIGINT NOT NULL DEFAULT 0,
			retired_by TEXT NOT NULL DEFAULT '',
			write_mode TEXT NOT NULL DEFAULT 'overwrite',
			schema_mode TEXT NOT NULL DEFAULT 'MANAGED',
			split_pk TEXT NOT NULL DEFAULT '',
			filter TEXT NOT NULL DEFAULT '',
			parallelism INTEGER NOT NULL DEFAULT 1,
			schedule_cron TEXT NOT NULL DEFAULT '',
			calendar TEXT NOT NULL DEFAULT '',
			timeout_sec INTEGER NOT NULL DEFAULT 0,
			target_options_json TEXT NOT NULL DEFAULT '{}',
			reader_overrides_json TEXT NOT NULL DEFAULT '{}',
			writer_overrides_json TEXT NOT NULL DEFAULT '{}',
			worker_labels_json TEXT NOT NULL DEFAULT '{}',
			last_status TEXT NOT NULL DEFAULT '',
			last_exec_id TEXT NOT NULL DEFAULT '',
			last_biz_date TEXT NOT NULL DEFAULT '',
			last_run_at BIGINT NOT NULL DEFAULT 0,
			collection_status TEXT NOT NULL DEFAULT 'N',
			retry_count INTEGER NOT NULL DEFAULT 3,
			max_retries INTEGER NOT NULL DEFAULT 3,
			created_at BIGINT NOT NULL,
			updated_at BIGINT NOT NULL,
			UNIQUE(source_id, source_schema, source_table, target_id, target_schema)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_collections_source ON collections(source_id, retired_at);`,
		`CREATE INDEX IF NOT EXISTS idx_collections_target ON collections(target_id, retired_at);`,
		`CREATE TABLE IF NOT EXISTS jobs (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL UNIQUE,
			description TEXT NOT NULL DEFAULT '',
			reader_source_id TEXT NOT NULL DEFAULT '',
			writer_source_id TEXT NOT NULL DEFAULT '',
			reader_plugin TEXT NOT NULL DEFAULT '',
			writer_plugin TEXT NOT NULL DEFAULT '',
			config_json TEXT NOT NULL,
			worker_labels_json TEXT NOT NULL DEFAULT '{}',
			timeout_sec INTEGER NOT NULL DEFAULT 0,
			created_at BIGINT NOT NULL,
			updated_at BIGINT NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS executions (
			id TEXT PRIMARY KEY,
			job_id TEXT NOT NULL,
			job_name TEXT NOT NULL,
			collection_id TEXT NOT NULL DEFAULT '',
			trigger_type TEXT NOT NULL DEFAULT 'manual',
			biz_date TEXT NOT NULL DEFAULT '',
			fillback_batch_id TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL,
			worker_id TEXT NOT NULL DEFAULT '',
			job_digest TEXT NOT NULL DEFAULT '',
			job_snapshot_json TEXT NOT NULL DEFAULT '{}',
			definition_snapshot_json TEXT NOT NULL DEFAULT '{}',
			exit_code INTEGER NOT NULL DEFAULT 0,
			error_message TEXT NOT NULL DEFAULT '',
			total_rows BIGINT NOT NULL DEFAULT 0,
			failed_rows BIGINT NOT NULL DEFAULT 0,
			total_bytes BIGINT NOT NULL DEFAULT 0,
			splits_done BIGINT NOT NULL DEFAULT 0,
			splits_total BIGINT NOT NULL DEFAULT 0,
			rows_per_sec DOUBLE PRECISION NOT NULL DEFAULT 0,
			mb_per_sec DOUBLE PRECISION NOT NULL DEFAULT 0,
			last_log_seq BIGINT NOT NULL DEFAULT 0,
			next_attempt_at BIGINT NOT NULL DEFAULT 0,
			retry_attempt INTEGER NOT NULL DEFAULT 0,
			created_at BIGINT NOT NULL,
			started_at BIGINT NOT NULL DEFAULT 0,
			finished_at BIGINT NOT NULL DEFAULT 0
		);`,
		`CREATE INDEX IF NOT EXISTS idx_executions_job_created ON executions(job_id, created_at DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_executions_created ON executions(created_at DESC);`,
		`CREATE TABLE IF NOT EXISTS execution_logs (
			execution_id TEXT NOT NULL,
			seq BIGINT NOT NULL,
			stream TEXT NOT NULL,
			data TEXT NOT NULL,
			timestamp BIGINT NOT NULL,
			PRIMARY KEY (execution_id, seq)
		);`,
		`CREATE TABLE IF NOT EXISTS fillback_batches (
			id TEXT PRIMARY KEY,
			submitter TEXT NOT NULL DEFAULT '',
			dates_json TEXT NOT NULL DEFAULT '[]',
			collection_ids_json TEXT NOT NULL DEFAULT '[]',
			total_items INTEGER NOT NULL DEFAULT 0,
			skipped_count INTEGER NOT NULL DEFAULT 0,
			created_at BIGINT NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS fillback_items (
			id TEXT PRIMARY KEY,
			batch_id TEXT NOT NULL,
			collection_id TEXT NOT NULL,
			collection_name TEXT NOT NULL DEFAULT '',
			biz_date TEXT NOT NULL,
			status TEXT NOT NULL,
			execution_id TEXT NOT NULL DEFAULT '',
			skip_reason TEXT NOT NULL DEFAULT '',
			error_message TEXT NOT NULL DEFAULT '',
			created_at BIGINT NOT NULL,
			started_at BIGINT NOT NULL DEFAULT 0,
			finished_at BIGINT NOT NULL DEFAULT 0
		);`,
		`CREATE INDEX IF NOT EXISTS idx_fillback_items_batch ON fillback_items(batch_id, biz_date);`,
		`CREATE INDEX IF NOT EXISTS idx_fillback_items_exec ON fillback_items(execution_id);`,
		`CREATE INDEX IF NOT EXISTS idx_fillback_items_status ON fillback_items(status, created_at);`,
		`CREATE TABLE IF NOT EXISTS column_mappings (
			collection_id TEXT NOT NULL,
			ordinal_no INTEGER NOT NULL,
			source_column TEXT NOT NULL,
			target_column TEXT NOT NULL,
			source_type TEXT NOT NULL DEFAULT '',
			canonical_type TEXT NOT NULL DEFAULT '',
			target_type TEXT NOT NULL DEFAULT '',
			nullable INTEGER NOT NULL DEFAULT 1,
			primary_key INTEGER NOT NULL DEFAULT 0,
			length BIGINT NOT NULL DEFAULT 0,
			precision BIGINT NOT NULL DEFAULT 0,
			scale BIGINT NOT NULL DEFAULT 0,
			comment TEXT NOT NULL DEFAULT '',
			source_active INTEGER NOT NULL DEFAULT 1,
			updated_at BIGINT NOT NULL,
			PRIMARY KEY (collection_id, source_column)
		);`,
		`CREATE TABLE IF NOT EXISTS partition_bindings (
			collection_id TEXT NOT NULL,
			ordinal_no INTEGER NOT NULL,
			partition_name TEXT NOT NULL,
			partition_type TEXT NOT NULL DEFAULT 'string',
			value_type TEXT NOT NULL,
			constant_value TEXT NOT NULL DEFAULT '',
			date_format TEXT NOT NULL DEFAULT 'yyyyMMdd',
			updated_at BIGINT NOT NULL,
			PRIMARY KEY (collection_id, partition_name)
		);`,
		`CREATE TABLE IF NOT EXISTS schema_changes (
			id TEXT PRIMARY KEY,
			collection_id TEXT NOT NULL,
			source_schema TEXT NOT NULL DEFAULT '',
			source_table TEXT NOT NULL,
			column_name TEXT NOT NULL,
			change_type TEXT NOT NULL,
			old_source_type TEXT NOT NULL DEFAULT '',
			new_source_type TEXT NOT NULL DEFAULT '',
			old_comment TEXT NOT NULL DEFAULT '',
			new_comment TEXT NOT NULL DEFAULT '',
			detected_at BIGINT NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_schema_changes_col_time ON schema_changes(collection_id, detected_at DESC);`,
		`CREATE TABLE IF NOT EXISTS collection_watermarks (
			collection_id TEXT NOT NULL,
			column_name TEXT NOT NULL,
			max_value TEXT NOT NULL DEFAULT '',
			last_biz_date TEXT NOT NULL DEFAULT '',
			updated_at BIGINT NOT NULL,
			PRIMARY KEY (collection_id, column_name)
		);`,
	}
	for _, stmt := range stmts {
		if _, err := s.db.Exec(stmt); err != nil {
			return fmt.Errorf("migrate schema: %w", err)
		}
	}

	// Idempotent column upgrades for pre-existing M1/M2.1 databases.
	alterColumns := []struct {
		table string
		col   string
		def   string
	}{
		{"datasources", "enabled", "INTEGER NOT NULL DEFAULT 1"},
		{"datasources", "is_default", "INTEGER NOT NULL DEFAULT 0"},
		{"datasources", "target_family", "TEXT NOT NULL DEFAULT ''"},
		{"datasources", "schedule_cron", "TEXT NOT NULL DEFAULT ''"},
		{"datasources", "calendar", "TEXT NOT NULL DEFAULT ''"},
		{"datasources", "max_concurrency", "INTEGER NOT NULL DEFAULT 0"},
		{"collections", "target_schema_fingerprint", "TEXT NOT NULL DEFAULT ''"},
		{"collections", "collection_status", "TEXT NOT NULL DEFAULT 'N'"},
		{"collections", "retry_count", "INTEGER NOT NULL DEFAULT 3"},
		{"collections", "max_retries", "INTEGER NOT NULL DEFAULT 3"},
		{"executions", "collection_id", "TEXT NOT NULL DEFAULT ''"},
		{"executions", "trigger_type", "TEXT NOT NULL DEFAULT 'manual'"},
		{"executions", "biz_date", "TEXT NOT NULL DEFAULT ''"},
		{"executions", "fillback_batch_id", "TEXT NOT NULL DEFAULT ''"},
		{"executions", "job_digest", "TEXT NOT NULL DEFAULT ''"},
		{"executions", "definition_snapshot_json", "TEXT NOT NULL DEFAULT '{}'"},
		{"executions", "next_attempt_at", "BIGINT NOT NULL DEFAULT 0"},
		{"executions", "retry_attempt", "INTEGER NOT NULL DEFAULT 0"},
	}
	for _, ac := range alterColumns {
		has, err := s.hasColumn(ac.table, ac.col)
		if err != nil {
			return fmt.Errorf("check column %s.%s: %w", ac.table, ac.col, err)
		}
		if !has {
			q := fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s", ac.table, ac.col, ac.def)
			if _, err := s.db.Exec(q); err != nil {
				return fmt.Errorf("add column %s.%s: %w", ac.table, ac.col, err)
			}
		}
	}

	postIndexes := []string{
		`CREATE INDEX IF NOT EXISTS idx_executions_collection_created ON executions(collection_id, created_at DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_executions_collection_bizdate ON executions(collection_id, biz_date, status);`,
		`CREATE INDEX IF NOT EXISTS idx_executions_bizdate_stats ON executions(biz_date, collection_id, finished_at DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_executions_pending_next ON executions(status, next_attempt_at, created_at);`,
		`CREATE INDEX IF NOT EXISTS idx_executions_status_created ON executions(status, created_at DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_execution_logs_timestamp ON execution_logs(timestamp);`,
		`CREATE INDEX IF NOT EXISTS idx_schema_changes_detected ON schema_changes(detected_at DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_fillback_batches_created ON fillback_batches(created_at DESC);`,
	}
	for _, stmt := range postIndexes {
		if _, err := s.db.Exec(stmt); err != nil {
			return fmt.Errorf("create index: %w", err)
		}
	}
	if err := s.migrateM3(); err != nil {
		return err
	}
	if err := s.migrateInsight(); err != nil {
		return err
	}
	return s.migrateDict()
}

func (s *sqlStore) hasColumn(table, col string) (bool, error) {
	if s.dialect == dialectPostgres {
		var count int
		err := s.db.QueryRow(
			`SELECT COUNT(*) FROM information_schema.columns WHERE table_name = $1 AND column_name = $2`,
			table, col,
		).Scan(&count)
		return count > 0, err
	}
	rows, err := s.db.Query(fmt.Sprintf("PRAGMA table_info(%s)", table))
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull int
		var dflt sql.NullString
		var pk int
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			return false, err
		}
		if strings.EqualFold(name, col) {
			return true, nil
		}
	}
	return false, rows.Err()
}

// --- DataSources ---

const dataSourceSelectCols = `id, name, plugin, kind, config_json, worker_labels_json, description,
	enabled, is_default, target_family, schedule_cron, calendar, max_concurrency, created_at, updated_at`

func (s *sqlStore) ListDataSources(ctx context.Context) ([]DataSource, error) {
	rows, err := s.query(ctx, `SELECT `+dataSourceSelectCols+` FROM datasources ORDER BY updated_at DESC, name ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []DataSource{}
	for rows.Next() {
		ds, err := scanDataSource(rows)
		if err != nil {
			return nil, err
		}
		decCfg, err := s.decryptConfig(ds.Config)
		if err != nil {
			return nil, fmt.Errorf("decrypt datasource %s (%s): %w", ds.ID, ds.Name, err)
		}
		ds.Config = decCfg
		out = append(out, *ds)
	}
	return out, rows.Err()
}

func (s *sqlStore) GetDataSource(ctx context.Context, id string) (*DataSource, error) {
	row := s.queryRow(ctx, `SELECT `+dataSourceSelectCols+` FROM datasources WHERE id = ?`, id)
	ds, err := scanDataSource(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	decCfg, err := s.decryptConfig(ds.Config)
	if err != nil {
		return nil, fmt.Errorf("decrypt datasource %s (%s): %w", ds.ID, ds.Name, err)
	}
	ds.Config = decCfg
	return ds, nil
}

func (s *sqlStore) CreateDataSource(ctx context.Context, ds *DataSource) error {
	labelsJSON, err := marshalLabels(ds.WorkerLabels)
	if err != nil {
		return err
	}
	cfgJSON, err := s.encryptConfig(ds.Config)
	if err != nil {
		return fmt.Errorf("encrypt datasource %s: %w", ds.Name, err)
	}
	isDefault := ds.Kind == "writer" && ds.IsDefault
	ds.IsDefault = isDefault

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if isDefault {
		if _, err := tx.ExecContext(ctx, s.rebind(`UPDATE datasources SET is_default = 0 WHERE kind = 'writer' AND is_default = 1`)); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, s.rebind(`
		INSERT INTO datasources (
			id, name, plugin, kind, config_json, worker_labels_json, description,
			enabled, is_default, target_family, schedule_cron, calendar, max_concurrency, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`), ds.ID, ds.Name, ds.Plugin, ds.Kind, cfgJSON, labelsJSON, ds.Description,
		boolToInt(ds.Enabled), boolToInt(isDefault), ds.TargetFamily, ds.ScheduleCron, ds.Calendar, ds.MaxConcurrency,
		ds.CreatedAt, ds.UpdatedAt); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *sqlStore) UpdateDataSource(ctx context.Context, ds *DataSource) error {
	labelsJSON, err := marshalLabels(ds.WorkerLabels)
	if err != nil {
		return err
	}
	cfgJSON, err := s.encryptConfig(ds.Config)
	if err != nil {
		return fmt.Errorf("encrypt datasource %s: %w", ds.Name, err)
	}
	isDefault := ds.Kind == "writer" && ds.IsDefault
	ds.IsDefault = isDefault

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if isDefault {
		if _, err := tx.ExecContext(ctx, s.rebind(`UPDATE datasources SET is_default = 0 WHERE kind = 'writer' AND id <> ? AND is_default = 1`), ds.ID); err != nil {
			return err
		}
	}
	res, err := tx.ExecContext(ctx, s.rebind(`
		UPDATE datasources
		SET name = ?, plugin = ?, kind = ?, config_json = ?, worker_labels_json = ?, description = ?,
		    enabled = ?, is_default = ?, target_family = ?, schedule_cron = ?, calendar = ?, max_concurrency = ?, updated_at = ?
		WHERE id = ?
	`), ds.Name, ds.Plugin, ds.Kind, cfgJSON, labelsJSON, ds.Description,
		boolToInt(ds.Enabled), boolToInt(isDefault), ds.TargetFamily, ds.ScheduleCron, ds.Calendar, ds.MaxConcurrency,
		ds.UpdatedAt, ds.ID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return tx.Commit()
}

func (s *sqlStore) DeleteDataSource(ctx context.Context, id string) error {
	res, err := s.exec(ctx, `DELETE FROM datasources WHERE id = ?`, id)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// --- Collections ---

const lastDurationExpr = `CASE WHEN le.finished_at > 0 AND le.started_at > 0 AND le.finished_at >= le.started_at THEN (le.finished_at - le.started_at) / 1000 ELSE NULL END`

const collectionSelectJoined = `
	SELECT c.id, c.name, c.description, c.source_id, c.source_schema, c.source_table,
	       c.target_id, c.target_schema, c.target_table, c.paused, c.retired_at, c.retired_by,
	       c.write_mode, c.schema_mode, c.target_schema_fingerprint, c.split_pk, c.filter, c.parallelism,
	       c.schedule_cron, c.calendar, c.timeout_sec,
	       c.target_options_json, c.reader_overrides_json, c.writer_overrides_json, c.worker_labels_json,
	       c.last_status, c.last_exec_id, c.last_biz_date, c.last_run_at,
	       c.collection_status, c.retry_count, c.max_retries,
	       c.created_at, c.updated_at,
	       COALESCE(src.name, ''), COALESCE(src.plugin, ''), COALESCE(src.enabled, 1),
	       COALESCE(dst.name, ''), COALESCE(dst.plugin, ''), COALESCE(dst.target_family, ''), COALESCE(dst.enabled, 1),
	       ` + lastDurationExpr + `, COALESCE(le.finished_at, 0)
	FROM collections c
	LEFT JOIN datasources src ON src.id = c.source_id
	LEFT JOIN datasources dst ON dst.id = c.target_id
	LEFT JOIN executions le ON le.id = c.last_exec_id
`

func escapeLikePattern(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `%`, `\%`)
	s = strings.ReplaceAll(s, `_`, `\_`)
	return s
}

func uniqueNonEmpty(single string, many []string) []string {
	seen := make(map[string]bool)
	var out []string
	add := func(v string) {
		v = strings.TrimSpace(v)
		if v == "" || seen[v] {
			return
		}
		seen[v] = true
		out = append(out, v)
	}
	add(single)
	for _, v := range many {
		add(v)
	}
	return out
}

func makePlaceholders(n int) string {
	if n <= 0 {
		return ""
	}
	ph := make([]string, n)
	for i := range ph {
		ph[i] = "?"
	}
	return strings.Join(ph, ",")
}

func collectionOrderBy(sortField, sortOrder string) string {
	dir := "DESC"
	if strings.EqualFold(strings.TrimSpace(sortOrder), "asc") {
		dir = "ASC"
	}
	switch strings.TrimSpace(sortField) {
	case "id":
		return fmt.Sprintf("c.id %s", dir)
	case "sourceTable":
		return fmt.Sprintf("c.source_schema %s, c.source_table %s, c.id DESC", dir, dir)
	case "targetTable":
		return fmt.Sprintf("c.target_schema %s, c.target_table %s, c.id DESC", dir, dir)
	case "sourceName":
		return fmt.Sprintf("COALESCE(src.name, '') %s, c.source_schema ASC, c.source_table ASC, c.id DESC", dir)
	case "filter":
		return fmt.Sprintf("c.filter %s, c.id DESC", dir)
	case "status":
		return fmt.Sprintf("c.collection_status %s, c.id DESC", dir)
	case "duration":
		return fmt.Sprintf("CASE WHEN %s IS NULL THEN 1 ELSE 0 END ASC, %s %s, c.id DESC", lastDurationExpr, lastDurationExpr, dir)
	case "endTime":
		return fmt.Sprintf("COALESCE(NULLIF(le.finished_at, 0), c.last_run_at) %s, c.id DESC", dir)
	case "createdAt":
		return fmt.Sprintf("c.created_at %s, c.id DESC", dir)
	case "updatedAt":
		return fmt.Sprintf("c.updated_at %s, c.id DESC", dir)
	default:
		// Append c.id as a stable tie-breaker so pagination never skips or duplicates rows.
		return "c.updated_at DESC, c.name ASC, c.id DESC"
	}
}

const collectionCountJoined = `
	SELECT COUNT(*)
	FROM collections c
	LEFT JOIN datasources src ON src.id = c.source_id
	LEFT JOIN datasources dst ON dst.id = c.target_id
	LEFT JOIN executions le ON le.id = c.last_exec_id
`

func buildCollectionWhere(filter CollectionFilter) (string, []any) {
	scope := strings.ToLower(strings.TrimSpace(filter.Scope))
	if scope == "" {
		scope = ScopeActive
	}

	var conds []string
	var args []any

	switch scope {
	case ScopeActive:
		conds = append(conds, "c.retired_at = 0")
	case ScopePaused:
		conds = append(conds, "c.retired_at = 0 AND (c.paused = 1 OR COALESCE(src.enabled, 1) = 0 OR (c.target_id <> '' AND COALESCE(dst.enabled, 1) = 0))")
	case ScopeRetired:
		conds = append(conds, "c.retired_at > 0")
	case ScopeAll:
		// no retired filter
	default:
		conds = append(conds, "c.retired_at = 0")
	}

	if ids := uniqueNonEmpty(filter.SourceID, filter.SourceIDs); len(ids) > 0 {
		conds = append(conds, "c.source_id IN ("+makePlaceholders(len(ids))+")")
		for _, id := range ids {
			args = append(args, id)
		}
	}
	if ids := uniqueNonEmpty(filter.TargetID, filter.TargetIDs); len(ids) > 0 {
		conds = append(conds, "c.target_id IN ("+makePlaceholders(len(ids))+")")
		for _, id := range ids {
			args = append(args, id)
		}
	}
	if filter.SourceEnabled != nil {
		conds = append(conds, "COALESCE(src.enabled, 1) = ?")
		args = append(args, boolToInt(*filter.SourceEnabled))
	}
	if filter.TargetEnabled != nil {
		if *filter.TargetEnabled {
			conds = append(conds, "c.target_id <> '' AND COALESCE(dst.enabled, 1) = 1")
		} else {
			conds = append(conds, "(c.target_id = '' OR COALESCE(dst.enabled, 1) = 0)")
		}
	}
	if v := strings.ToLower(strings.TrimSpace(filter.TargetDB)); v != "" {
		like := "%" + escapeLikePattern(v) + "%"
		conds = append(conds, `LOWER(c.target_schema) LIKE ? ESCAPE '\'`)
		args = append(args, like)
	}

	rawStatuses := uniqueNonEmpty(filter.Status, filter.Statuses)
	if len(rawStatuses) > 0 {
		var normal []string
		seenSt := make(map[string]bool)
		for _, raw := range rawStatuses {
			st := strings.ToUpper(strings.TrimSpace(raw))
			if seenSt[st] {
				continue
			}
			seenSt[st] = true
			switch st {
			case CollectionStatusNotCollected, CollectionStatusWaiting, CollectionStatusRunning,
				CollectionStatusCollected, CollectionStatusFailed, CollectionStatusWaitSchema:
				normal = append(normal, st)
			}
		}
		if len(normal) > 0 {
			conds = append(conds, "c.collection_status IN ("+makePlaceholders(len(normal))+")")
			for _, st := range normal {
				args = append(args, st)
			}
		} else {
			// Explicit status filter with no valid values must match nothing
			// instead of silently widening to all collections.
			conds = append(conds, "1 = 0")
		}
	}

	if wms := uniqueNonEmpty("", filter.WriteModes); len(wms) > 0 {
		conds = append(conds, "LOWER(c.write_mode) IN ("+makePlaceholders(len(wms))+")")
		for _, wm := range wms {
			args = append(args, strings.ToLower(wm))
		}
	}
	if sms := uniqueNonEmpty("", filter.SchemaModes); len(sms) > 0 {
		conds = append(conds, "UPPER(c.schema_mode) IN ("+makePlaceholders(len(sms))+")")
		for _, sm := range sms {
			args = append(args, strings.ToUpper(sm))
		}
	}
	if filter.DurationFrom != nil {
		conds = append(conds, fmt.Sprintf("COALESCE(%s, 0) >= ?", lastDurationExpr))
		args = append(args, *filter.DurationFrom)
	}
	if filter.DurationTo != nil {
		conds = append(conds, fmt.Sprintf("COALESCE(%s, 0) <= ?", lastDurationExpr))
		args = append(args, *filter.DurationTo)
	}
	if filter.EndFromMs != nil {
		conds = append(conds, "COALESCE(NULLIF(le.finished_at, 0), c.last_run_at) >= ?")
		args = append(args, *filter.EndFromMs)
	}
	if filter.EndToMs != nil {
		conds = append(conds, "COALESCE(NULLIF(le.finished_at, 0), c.last_run_at) > 0 AND COALESCE(NULLIF(le.finished_at, 0), c.last_run_at) <= ?")
		args = append(args, *filter.EndToMs)
	}
	if filter.CreatedFromMs != nil {
		conds = append(conds, "c.created_at >= ?")
		args = append(args, *filter.CreatedFromMs)
	}
	if filter.CreatedToMs != nil {
		conds = append(conds, "c.created_at <= ?")
		args = append(args, *filter.CreatedToMs)
	}
	if filter.UpdatedFromMs != nil {
		conds = append(conds, "c.updated_at >= ?")
		args = append(args, *filter.UpdatedFromMs)
	}
	if filter.UpdatedToMs != nil {
		conds = append(conds, "c.updated_at <= ?")
		args = append(args, *filter.UpdatedToMs)
	}
	if q := strings.ToLower(strings.TrimSpace(filter.Query)); q != "" {
		like := "%" + escapeLikePattern(q) + "%"
		// Match addax-admin's filterColumn semantics using portable SQL: qualify
		// schema.table so queries like "ods.orders" match, omit the dot when a
		// schema is empty, and check partition_bindings via EXISTS to avoid
		// multiplying rows in list/count queries.
		conds = append(conds, `(LOWER(c.id) LIKE ? ESCAPE '\' OR LOWER(c.name) LIKE ? ESCAPE '\' OR LOWER(c.description) LIKE ? ESCAPE '\' OR LOWER(CASE WHEN c.source_schema <> '' THEN c.source_schema || '.' || c.source_table ELSE c.source_table END) LIKE ? ESCAPE '\' OR LOWER(CASE WHEN c.target_schema <> '' THEN c.target_schema || '.' || c.target_table ELSE c.target_table END) LIKE ? ESCAPE '\' OR LOWER(COALESCE(src.name, '')) LIKE ? ESCAPE '\' OR LOWER(COALESCE(dst.name, '')) LIKE ? ESCAPE '\' OR LOWER(c.target_id) LIKE ? ESCAPE '\' OR EXISTS (SELECT 1 FROM partition_bindings pb WHERE pb.collection_id = c.id AND LOWER(pb.partition_name) LIKE ? ESCAPE '\'))`)
		args = append(args, like, like, like, like, like, like, like, like, like)
	}

	if len(conds) == 0 {
		return "", nil
	}
	return " WHERE " + strings.Join(conds, " AND "), args
}

func (s *sqlStore) ListCollections(ctx context.Context, filter CollectionFilter) ([]Collection, error) {
	whereClause, args := buildCollectionWhere(filter)
	query := collectionSelectJoined + whereClause + " ORDER BY " + collectionOrderBy(filter.SortField, filter.SortOrder)

	rows, err := s.query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []Collection{}
	for rows.Next() {
		col, err := scanCollection(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *col)
	}
	return out, rows.Err()
}

// ListCollectionsPage returns one 0-based page of collections matching filter
// along with the total unpaged row count. When pageSize <= 0, all matching rows
// are returned.
func (s *sqlStore) ListCollectionsPage(ctx context.Context, filter CollectionFilter, page, pageSize int) ([]Collection, int64, error) {
	if pageSize <= 0 {
		items, err := s.ListCollections(ctx, filter)
		if err != nil {
			return nil, 0, err
		}
		return items, int64(len(items)), nil
	}
	if page < 0 {
		page = 0
	}

	whereClause, args := buildCollectionWhere(filter)
	var total int64
	if err := s.queryRow(ctx, collectionCountJoined+whereClause, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	if total == 0 {
		return []Collection{}, 0, nil
	}

	offset := int64(page) * int64(pageSize)
	if offset >= total {
		return []Collection{}, total, nil
	}

	pageArgs := append(append([]any(nil), args...), pageSize, offset)
	query := collectionSelectJoined + whereClause + " ORDER BY " + collectionOrderBy(filter.SortField, filter.SortOrder) + " LIMIT ? OFFSET ?"

	rows, err := s.query(ctx, query, pageArgs...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	out := make([]Collection, 0, pageSize)
	for rows.Next() {
		col, err := scanCollection(rows)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, *col)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return out, total, nil
}

// ListCollectionOptions returns lightweight collection summaries for pickers.
// It queries limit+1 rows to report hasMore without executing COUNT(*) or
// joining executions/partition_bindings/JSON override columns.
func (s *sqlStore) ListCollectionOptions(ctx context.Context, filter CollectionFilter, limit int) ([]CollectionOption, bool, error) {
	if limit <= 0 {
		limit = 200
	}
	scope := strings.ToLower(strings.TrimSpace(filter.Scope))
	if scope == "" {
		scope = ScopeAll
	}

	var conds []string
	var args []any
	switch scope {
	case ScopeActive:
		conds = append(conds, "c.retired_at = 0")
	case ScopeRetired:
		conds = append(conds, "c.retired_at > 0")
	case ScopeAll:
		// no retired filter
	default:
		conds = append(conds, "c.retired_at = 0")
	}

	if srcID := strings.TrimSpace(filter.SourceID); srcID != "" {
		conds = append(conds, "c.source_id = ?")
		args = append(args, srcID)
	}
	if q := strings.ToLower(strings.TrimSpace(filter.Query)); q != "" {
		like := "%" + escapeLikePattern(q) + "%"
		conds = append(conds, `(LOWER(c.id) LIKE ? ESCAPE '\' OR LOWER(c.name) LIKE ? ESCAPE '\' OR LOWER(CASE WHEN c.source_schema <> '' THEN c.source_schema || '.' || c.source_table ELSE c.source_table END) LIKE ? ESCAPE '\' OR LOWER(CASE WHEN c.target_schema <> '' THEN c.target_schema || '.' || c.target_table ELSE c.target_table END) LIKE ? ESCAPE '\' OR LOWER(COALESCE(src.name, '')) LIKE ? ESCAPE '\')`)
		args = append(args, like, like, like, like, like)
	}

	whereClause := ""
	if len(conds) > 0 {
		whereClause = " WHERE " + strings.Join(conds, " AND ")
	}
	args = append(args, limit+1)
	query := `
		SELECT c.id, c.name, c.source_id, COALESCE(src.name, ''),
		       c.source_schema, c.source_table, c.retired_at
		FROM collections c
		LEFT JOIN datasources src ON src.id = c.source_id
	` + whereClause + ` ORDER BY c.source_schema ASC, c.source_table ASC, c.id DESC LIMIT ?`

	rows, err := s.query(ctx, query, args...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()

	out := make([]CollectionOption, 0, min(limit, 64))
	hasMore := false
	for rows.Next() {
		var opt CollectionOption
		if err := rows.Scan(
			&opt.ID, &opt.Name, &opt.SourceID, &opt.SourceName,
			&opt.SourceSchema, &opt.SourceTable, &opt.RetiredAt,
		); err != nil {
			return nil, false, err
		}
		if len(out) >= limit {
			hasMore = true
			break
		}
		out = append(out, opt)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	return out, hasMore, nil
}

func (s *sqlStore) GetCollection(ctx context.Context, id string) (*Collection, error) {
	row := s.queryRow(ctx, collectionSelectJoined+` WHERE c.id = ?`, id)
	col, err := scanCollection(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return col, err
}

// GetCollectionSourceIDs returns a collectionID -> sourceID map for the given
// collection IDs in a single query.
func (s *sqlStore) GetCollectionSourceIDs(ctx context.Context, ids []string) (map[string]string, error) {
	uniq := uniqueNonEmpty("", ids)
	out := make(map[string]string, len(uniq))
	if len(uniq) == 0 {
		return out, nil
	}
	args := make([]any, len(uniq))
	for i, id := range uniq {
		args[i] = id
	}
	rows, err := s.query(ctx, `SELECT id, source_id FROM collections WHERE id IN (`+makePlaceholders(len(uniq))+`)`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id, sourceID string
		if err := rows.Scan(&id, &sourceID); err != nil {
			return nil, err
		}
		out[id] = sourceID
	}
	return out, rows.Err()
}

func (s *sqlStore) GetCollectionByRoute(ctx context.Context, sourceID, sourceSchema, sourceTable, targetID, targetSchema string) (*Collection, error) {
	row := s.queryRow(ctx, collectionSelectJoined+`
		WHERE c.source_id = ? AND c.source_schema = ? AND c.source_table = ? AND c.target_id = ? AND c.target_schema = ?
	`, sourceID, sourceSchema, sourceTable, targetID, targetSchema)
	col, err := scanCollection(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return col, err
}

func (s *sqlStore) ListCollectionsByRoutePrefix(ctx context.Context, sourceID, sourceSchema, targetID, targetSchema string) ([]Collection, error) {
	rows, err := s.query(ctx, collectionSelectJoined+`
		WHERE c.source_id = ? AND c.source_schema = ? AND c.target_id = ? AND c.target_schema = ?
		ORDER BY c.source_table ASC
	`, sourceID, sourceSchema, targetID, targetSchema)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []Collection{}
	for rows.Next() {
		col, err := scanCollection(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *col)
	}
	return out, rows.Err()
}

func (s *sqlStore) FindActiveCollectionByTargetSlot(ctx context.Context, targetID, targetSchema, targetTable string, caseInsensitive bool) (*Collection, error) {
	var query string
	if caseInsensitive {
		query = collectionSelectJoined + `
			WHERE c.retired_at = 0 AND c.target_id = ? AND LOWER(c.target_schema) = LOWER(?) AND LOWER(c.target_table) = LOWER(?)
			LIMIT 1
		`
	} else {
		query = collectionSelectJoined + `
			WHERE c.retired_at = 0 AND c.target_id = ? AND c.target_schema = ? AND c.target_table = ?
			LIMIT 1
		`
	}
	row := s.queryRow(ctx, query, strings.TrimSpace(targetID), strings.TrimSpace(targetSchema), strings.TrimSpace(targetTable))
	col, err := scanCollection(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return col, err
}

func (s *sqlStore) ListRecentTargetSchemas(ctx context.Context, sourceID, targetID string, limit int) ([]string, error) {
	if limit <= 0 || limit > 50 {
		limit = 10
	}
	conds := []string{"target_schema <> ''"}
	var args []any
	if v := strings.TrimSpace(sourceID); v != "" {
		conds = append(conds, "source_id = ?")
		args = append(args, v)
	}
	if v := strings.TrimSpace(targetID); v != "" {
		conds = append(conds, "target_id = ?")
		args = append(args, v)
	}
	args = append(args, limit)
	query := "SELECT target_schema FROM collections WHERE " + strings.Join(conds, " AND ") + " GROUP BY target_schema ORDER BY MAX(updated_at) DESC LIMIT ?"
	rows, err := s.query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var schema string
		if err := rows.Scan(&schema); err != nil {
			return nil, err
		}
		out = append(out, schema)
	}
	return out, rows.Err()
}

func (s *sqlStore) CreateCollection(ctx context.Context, col *Collection) error {
	if existing, err := s.GetCollectionByRoute(ctx, col.SourceID, col.SourceSchema, col.SourceTable, col.TargetID, col.TargetSchema); err == nil && existing != nil {
		return fmt.Errorf("%w: existing id=%s retired=%v", ErrRouteExists, existing.ID, existing.RetiredAt > 0)
	} else if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}

	labelsJSON, err := marshalLabels(col.WorkerLabels)
	if err != nil {
		return err
	}
	colStatus := strings.ToUpper(strings.TrimSpace(col.CollectionStatus))
	if colStatus == "" {
		colStatus = CollectionStatusNotCollected
	}
	maxRetries := col.MaxRetries
	if maxRetries <= 0 {
		maxRetries = DefaultMaxRetries
	}
	retryCount := col.RetryCount
	if retryCount == 0 && colStatus == CollectionStatusNotCollected {
		retryCount = maxRetries
	}
	_, err = s.exec(ctx, `
		INSERT INTO collections (
			id, name, description, source_id, source_schema, source_table,
			target_id, target_schema, target_table, paused, retired_at, retired_by,
			write_mode, schema_mode, split_pk, filter, parallelism,
			schedule_cron, calendar, timeout_sec,
			target_options_json, reader_overrides_json, writer_overrides_json, worker_labels_json,
			last_status, last_exec_id, last_biz_date, last_run_at,
			collection_status, retry_count, max_retries,
			created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, col.ID, col.Name, col.Description, col.SourceID, col.SourceSchema, col.SourceTable,
		col.TargetID, col.TargetSchema, col.TargetTable, boolToInt(col.Paused), col.RetiredAt, col.RetiredBy,
		col.WriteMode, col.SchemaMode, col.SplitPK, col.Filter, col.Parallelism,
		col.ScheduleCron, col.Calendar, col.TimeoutSec,
		normalizeJSON(col.TargetOptions), normalizeJSON(col.ReaderOverrides), normalizeJSON(col.WriterOverrides), labelsJSON,
		col.LastStatus, col.LastExecID, col.LastBizDate, col.LastRunAt,
		colStatus, retryCount, maxRetries,
		col.CreatedAt, col.UpdatedAt)
	if err != nil && isUniqueViolation(err) {
		return ErrRouteExists
	}
	return err
}

func (s *sqlStore) UpdateCollection(ctx context.Context, col *Collection) error {
	labelsJSON, err := marshalLabels(col.WorkerLabels)
	if err != nil {
		return err
	}
	res, err := s.exec(ctx, `
		UPDATE collections
		SET name = ?, description = ?, target_table = ?,
		    write_mode = ?, schema_mode = ?, split_pk = ?, filter = ?, parallelism = ?,
		    schedule_cron = ?, calendar = ?, timeout_sec = ?,
		    target_options_json = ?, reader_overrides_json = ?, writer_overrides_json = ?,
		    worker_labels_json = ?, updated_at = ?
		WHERE id = ?
	`, col.Name, col.Description, col.TargetTable,
		col.WriteMode, col.SchemaMode, col.SplitPK, col.Filter, col.Parallelism,
		col.ScheduleCron, col.Calendar, col.TimeoutSec,
		normalizeJSON(col.TargetOptions), normalizeJSON(col.ReaderOverrides), normalizeJSON(col.WriterOverrides),
		labelsJSON, col.UpdatedAt, col.ID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *sqlStore) SetCollectionRetired(ctx context.Context, id string, retiredAt int64, retiredBy string, updatedAt int64) error {
	res, err := s.exec(ctx, `
		UPDATE collections
		SET retired_at = ?, retired_by = ?, updated_at = ?
		WHERE id = ?
	`, retiredAt, retiredBy, updatedAt, id)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *sqlStore) SetCollectionPaused(ctx context.Context, id string, paused bool, updatedAt int64) error {
	res, err := s.exec(ctx, `
		UPDATE collections
		SET paused = ?, updated_at = ?
		WHERE id = ?
	`, boolToInt(paused), updatedAt, id)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *sqlStore) UpdateCollectionLastRun(ctx context.Context, id, status, execID, bizDate string, runAt int64) error {
	_, err := s.exec(ctx, `
		UPDATE collections
		SET last_status = ?, last_exec_id = ?, last_biz_date = ?, last_run_at = ?
		WHERE id = ?
	`, status, execID, bizDate, runAt, id)
	return err
}

// ResetCollectionsForCalendars resets collection_status to 'N' and retry_count
// to max_retries for active, non-paused, non-wait-schema collections whose
// effective calendar (collection override or source default) is in calendars.
// Rest-day calendars retain their last collection status (aligned with addax-admin).
func (s *sqlStore) ResetCollectionsForCalendars(ctx context.Context, calendars []string, updatedAt int64) (int64, error) {
	if len(calendars) == 0 {
		return 0, nil
	}
	placeholders := make([]string, len(calendars))
	args := make([]any, 0, len(calendars)+1)
	args = append(args, updatedAt)
	for i, c := range calendars {
		placeholders[i] = "?"
		args = append(args, strings.ToUpper(strings.TrimSpace(c)))
	}
	q := fmt.Sprintf(`
		UPDATE collections
		SET collection_status = 'N', retry_count = max_retries, updated_at = ?
		WHERE retired_at = 0
		  AND paused = 0
		  AND collection_status <> 'U'
		  AND UPPER(COALESCE(NULLIF(calendar, ''), NULLIF((SELECT s.calendar FROM datasources s WHERE s.id = collections.source_id), ''), 'NATURAL_DAY')) IN (%s)
	`, strings.Join(placeholders, ","))
	res, err := s.exec(ctx, q, args...)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return n, nil
}

// UpdateCollectionRunState updates last_* execution metadata and transitions
// collection_status/retry_count atomically. Paused collections never have their
// collection_status or retry_count mutated so manual/fillback runs cannot
// silently resume automatic scheduling.
func (s *sqlStore) UpdateCollectionRunState(ctx context.Context, id, execStatus, execID, bizDate string, runAt int64, isManual bool) error {
	st := strings.ToLower(strings.TrimSpace(execStatus))
	switch st {
	case "pending", "dispatched":
		_, err := s.exec(ctx, `
			UPDATE collections
			SET last_status = ?, last_exec_id = ?, last_biz_date = ?, last_run_at = ?,
			    collection_status = CASE WHEN paused = 1 OR collection_status = 'U' THEN collection_status ELSE 'W' END
			WHERE id = ?
		`, execStatus, execID, bizDate, runAt, id)
		return err
	case "running":
		_, err := s.exec(ctx, `
			UPDATE collections
			SET last_status = ?, last_exec_id = ?, last_biz_date = ?, last_run_at = ?,
			    collection_status = CASE WHEN paused = 1 OR collection_status = 'U' THEN collection_status ELSE 'R' END
			WHERE id = ?
		`, execStatus, execID, bizDate, runAt, id)
		return err
	case "succeeded":
		_, err := s.exec(ctx, `
			UPDATE collections
			SET last_status = ?, last_exec_id = ?, last_biz_date = ?, last_run_at = ?,
			    collection_status = CASE WHEN paused = 1 THEN collection_status ELSE 'Y' END,
			    retry_count = CASE WHEN paused = 1 THEN retry_count ELSE max_retries END
			WHERE id = ?
		`, execStatus, execID, bizDate, runAt, id)
		return err
	case "failed":
		if isManual {
			// Manual or fillback failures must not exhaust the auto-schedule retry budget
			// or downgrade an already collected ('Y') definition.
			_, err := s.exec(ctx, `
				UPDATE collections
				SET last_status = ?, last_exec_id = ?, last_biz_date = ?, last_run_at = ?,
				    collection_status = CASE WHEN paused = 1 OR collection_status IN ('Y', 'U') THEN collection_status ELSE 'E' END
				WHERE id = ?
			`, execStatus, execID, bizDate, runAt, id)
			return err
		}
		_, err := s.exec(ctx, `
			UPDATE collections
			SET last_status = ?, last_exec_id = ?, last_biz_date = ?, last_run_at = ?,
			    collection_status = CASE WHEN paused = 1 OR collection_status IN ('Y', 'U') THEN collection_status ELSE 'E' END,
			    retry_count = CASE
			        WHEN paused = 1 OR collection_status IN ('Y', 'U') THEN retry_count
			        WHEN retry_count > 0 THEN retry_count - 1
			        ELSE 0
			    END
			WHERE id = ?
		`, execStatus, execID, bizDate, runAt, id)
		return err
	case "cancelled":
		_, err := s.exec(ctx, `
			UPDATE collections
			SET last_status = ?, last_exec_id = ?, last_biz_date = ?, last_run_at = ?,
			    collection_status = CASE WHEN paused = 1 THEN collection_status
			                             WHEN collection_status IN ('W', 'R') THEN 'N'
			                             ELSE collection_status END
			WHERE id = ?
		`, execStatus, execID, bizDate, runAt, id)
		return err
	default:
		return s.UpdateCollectionLastRun(ctx, id, execStatus, execID, bizDate, runAt)
	}
}

// SetCollectionWaitSchema marks a non-paused collection as 'U' (waiting for
// schema synchronization), blocking scheduled triggers until refresh succeeds.
func (s *sqlStore) SetCollectionWaitSchema(ctx context.Context, id string, updatedAt int64) error {
	_, err := s.exec(ctx, `
		UPDATE collections
		SET collection_status = CASE WHEN paused = 1 THEN collection_status ELSE 'U' END,
		    updated_at = ?
		WHERE id = ?
	`, updatedAt, id)
	return err
}

// ClearCollectionWaitSchema returns a 'U' collection back to 'N' after schema
// refresh succeeds without touching other statuses or paused definitions.
func (s *sqlStore) ClearCollectionWaitSchema(ctx context.Context, id string, updatedAt int64) error {
	_, err := s.exec(ctx, `
		UPDATE collections
		SET collection_status = 'N', updated_at = ?
		WHERE id = ? AND paused = 0 AND collection_status = 'U'
	`, updatedAt, id)
	return err
}

// BatchUpdateCollectionStatus atomically updates daily collection_status and/or
// retry budget across active (non-retired) collections without altering paused.
func (s *sqlStore) BatchUpdateCollectionStatus(ctx context.Context, ids []string, status *string, retryCount *int, updatedAt int64) (int64, error) {
	cleaned := uniqueNonEmpty("", ids)
	if len(cleaned) == 0 || (status == nil && retryCount == nil) {
		return 0, nil
	}
	var setClauses []string
	var args []any
	if status != nil {
		st := strings.ToUpper(strings.TrimSpace(*status))
		setClauses = append(setClauses, "collection_status = ?")
		args = append(args, st)
	}
	if retryCount != nil {
		setClauses = append(setClauses, "retry_count = ?")
		args = append(args, *retryCount)
	}
	setClauses = append(setClauses, "updated_at = ?")
	args = append(args, updatedAt)
	for _, id := range cleaned {
		args = append(args, id)
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	query := fmt.Sprintf(
		"UPDATE collections SET %s WHERE retired_at = 0 AND id IN (%s)",
		strings.Join(setClauses, ", "),
		makePlaceholders(len(cleaned)),
	)
	res, err := tx.ExecContext(ctx, s.rebind(query), args...)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return n, nil
}

func (s *sqlStore) GetCollectionWatermark(ctx context.Context, collectionID, columnName string) (*CollectionWatermark, error) {
	var wm CollectionWatermark
	err := s.queryRow(ctx, `
		SELECT collection_id, column_name, max_value, last_biz_date, updated_at
		FROM collection_watermarks
		WHERE collection_id = ? AND column_name = ?
	`, collectionID, columnName).Scan(&wm.CollectionID, &wm.ColumnName, &wm.MaxValue, &wm.LastBizDate, &wm.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &wm, nil
}

func (s *sqlStore) UpsertCollectionWatermark(ctx context.Context, wm *CollectionWatermark) error {
	_, err := s.exec(ctx, `
		INSERT INTO collection_watermarks (collection_id, column_name, max_value, last_biz_date, updated_at)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT (collection_id, column_name) DO UPDATE SET
		    max_value = excluded.max_value,
		    last_biz_date = excluded.last_biz_date,
		    updated_at = excluded.updated_at
	`, wm.CollectionID, wm.ColumnName, wm.MaxValue, wm.LastBizDate, wm.UpdatedAt)
	return err
}

// --- Jobs ---

func (s *sqlStore) ListJobs(ctx context.Context) ([]Job, error) {
	rows, err := s.query(ctx, `
		SELECT id, name, description, reader_source_id, writer_source_id, reader_plugin, writer_plugin,
		       config_json, worker_labels_json, timeout_sec, created_at, updated_at
		FROM jobs
		ORDER BY updated_at DESC, name ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []Job{}
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *j)
	}
	return out, rows.Err()
}

func (s *sqlStore) GetJob(ctx context.Context, id string) (*Job, error) {
	row := s.queryRow(ctx, `
		SELECT id, name, description, reader_source_id, writer_source_id, reader_plugin, writer_plugin,
		       config_json, worker_labels_json, timeout_sec, created_at, updated_at
		FROM jobs WHERE id = ?
	`, id)
	j, err := scanJob(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return j, err
}

func (s *sqlStore) CreateJob(ctx context.Context, job *Job) error {
	labelsJSON, err := marshalLabels(job.WorkerLabels)
	if err != nil {
		return err
	}
	cfgJSON := normalizeJSON(job.Config)
	_, err = s.exec(ctx, `
		INSERT INTO jobs (id, name, description, reader_source_id, writer_source_id, reader_plugin, writer_plugin,
		                  config_json, worker_labels_json, timeout_sec, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, job.ID, job.Name, job.Description, job.ReaderSourceID, job.WriterSourceID, job.ReaderPlugin, job.WriterPlugin,
		cfgJSON, labelsJSON, job.TimeoutSec, job.CreatedAt, job.UpdatedAt)
	return err
}

func (s *sqlStore) UpdateJob(ctx context.Context, job *Job) error {
	labelsJSON, err := marshalLabels(job.WorkerLabels)
	if err != nil {
		return err
	}
	cfgJSON := normalizeJSON(job.Config)
	res, err := s.exec(ctx, `
		UPDATE jobs
		SET name = ?, description = ?, reader_source_id = ?, writer_source_id = ?,
		    reader_plugin = ?, writer_plugin = ?, config_json = ?, worker_labels_json = ?,
		    timeout_sec = ?, updated_at = ?
		WHERE id = ?
	`, job.Name, job.Description, job.ReaderSourceID, job.WriterSourceID,
		job.ReaderPlugin, job.WriterPlugin, cfgJSON, labelsJSON,
		job.TimeoutSec, job.UpdatedAt, job.ID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *sqlStore) DeleteJob(ctx context.Context, id string) error {
	res, err := s.exec(ctx, `DELETE FROM jobs WHERE id = ?`, id)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// --- Executions ---

const executionSelectCols = `
	id, job_id, job_name, collection_id, trigger_type, biz_date, fillback_batch_id,
	status, worker_id, job_digest, job_snapshot_json, definition_snapshot_json, exit_code, error_message,
	total_rows, failed_rows, total_bytes, splits_done, splits_total, rows_per_sec, mb_per_sec,
	last_log_seq, next_attempt_at, retry_attempt, created_at, started_at, finished_at
`

// executionListSelectCols omits the potentially large job_snapshot_json payload
// on list queries and returns only the has_job_snapshot flag.
const executionListSelectCols = `
	id, job_id, job_name, collection_id, trigger_type, biz_date, fillback_batch_id,
	status, worker_id, job_digest,
	CASE WHEN TRIM(job_snapshot_json) NOT IN ('', '{}', 'null') THEN 1 ELSE 0 END,
	definition_snapshot_json, exit_code, error_message,
	total_rows, failed_rows, total_bytes, splits_done, splits_total, rows_per_sec, mb_per_sec,
	last_log_seq, next_attempt_at, retry_attempt, created_at, started_at, finished_at
`

const snapshotClearBatchSize = 5000

// Var so unit tests can exercise multi-batch deletion with small datasets.
var executionLogCleanupBatchSize = 5000

// HasNonEmptyJobSnapshotText reports whether a stored job_snapshot_json value
// contains a real snapshot rather than an empty/placeholder sentinel.
func HasNonEmptyJobSnapshotText(s string) bool {
	trimmed := strings.TrimSpace(s)
	return trimmed != "" && trimmed != "{}" && trimmed != "null"
}

func (s *sqlStore) ListExecutions(ctx context.Context, jobID string, limit int) ([]Execution, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	var (
		rows *sql.Rows
		err  error
	)
	if strings.TrimSpace(jobID) != "" {
		rows, err = s.query(ctx, `SELECT `+executionListSelectCols+` FROM executions WHERE job_id = ? ORDER BY created_at DESC LIMIT ?`, jobID, limit)
	} else {
		rows, err = s.query(ctx, `SELECT `+executionListSelectCols+` FROM executions ORDER BY created_at DESC LIMIT ?`, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []Execution{}
	for rows.Next() {
		ex, err := scanExecutionSummary(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *ex)
	}
	return out, rows.Err()
}

func (s *sqlStore) ListExecutionsByCollection(ctx context.Context, collectionID string, limit int) ([]Execution, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := s.query(ctx, `SELECT `+executionListSelectCols+` FROM executions WHERE collection_id = ? ORDER BY created_at DESC, id DESC LIMIT ?`, collectionID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []Execution{}
	for rows.Next() {
		ex, err := scanExecutionSummary(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *ex)
	}
	return out, rows.Err()
}

// ListExecutionsByCollectionsAndBizDate returns execution summaries matching
// the given collection IDs and biz_date, ordered newest first.
func (s *sqlStore) ListExecutionsByCollectionsAndBizDate(ctx context.Context, collectionIDs []string, bizDate string) ([]Execution, error) {
	if len(collectionIDs) == 0 || strings.TrimSpace(bizDate) == "" {
		return []Execution{}, nil
	}
	placeholders := make([]string, len(collectionIDs))
	args := make([]any, 0, len(collectionIDs)+1)
	for i, id := range collectionIDs {
		placeholders[i] = "?"
		args = append(args, id)
	}
	args = append(args, bizDate)
	query := `SELECT ` + executionListSelectCols + ` FROM executions WHERE collection_id IN (` +
		strings.Join(placeholders, ",") + `) AND biz_date = ? ORDER BY created_at DESC, id DESC`
	rows, err := s.query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []Execution{}
	for rows.Next() {
		ex, err := scanExecutionSummary(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *ex)
	}
	return out, rows.Err()
}

// ListExecutionsByCollectionPage returns one 0-based page of execution summaries
// for collectionID ordered deterministically by (created_at DESC, id DESC),
// together with the total execution count for that collection.
func (s *sqlStore) ListExecutionsByCollectionPage(ctx context.Context, collectionID string, page, pageSize int) ([]Execution, int64, error) {
	return s.ListExecutionsPage(ctx, ExecutionFilter{CollectionID: collectionID}, page, pageSize)
}

func buildExecutionWhere(filter ExecutionFilter) (string, []any) {
	var conds []string
	var args []any
	if v := strings.TrimSpace(filter.CollectionID); v != "" {
		conds = append(conds, "collection_id = ?")
		args = append(args, v)
	}
	if v := strings.TrimSpace(filter.JobID); v != "" {
		conds = append(conds, "job_id = ?")
		args = append(args, v)
	}
	if v := strings.ToLower(strings.TrimSpace(filter.Status)); v != "" {
		conds = append(conds, "LOWER(status) = ?")
		args = append(args, v)
	}
	if v := strings.TrimSpace(filter.BizDate); v != "" {
		conds = append(conds, "biz_date = ?")
		args = append(args, v)
	}
	if filter.HasLogs {
		conds = append(conds, "last_log_seq > 0")
	}
	if len(conds) == 0 {
		return "", nil
	}
	return " WHERE " + strings.Join(conds, " AND "), args
}

// ListExecutionsPage returns one 0-based page of execution summaries matching
// filter ordered deterministically by (created_at DESC, id DESC), together
// with the total matching row count.
func (s *sqlStore) ListExecutionsPage(ctx context.Context, filter ExecutionFilter, page, pageSize int) ([]Execution, int64, error) {
	if page < 0 {
		page = 0
	}
	if pageSize <= 0 {
		pageSize = 20
	}
	if pageSize > 200 {
		pageSize = 200
	}

	where, args := buildExecutionWhere(filter)
	var total int64
	if err := s.queryRow(ctx, `SELECT COUNT(*) FROM executions`+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	if total == 0 {
		return []Execution{}, 0, nil
	}

	offset := int64(page) * int64(pageSize)
	if offset >= total {
		return []Execution{}, total, nil
	}

	pageArgs := append(append([]any(nil), args...), pageSize, offset)
	rows, err := s.query(ctx, `SELECT `+executionListSelectCols+` FROM executions`+where+` ORDER BY created_at DESC, id DESC LIMIT ? OFFSET ?`, pageArgs...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	out := make([]Execution, 0, pageSize)
	for rows.Next() {
		ex, err := scanExecutionSummary(rows)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, *ex)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return out, total, nil
}

func (s *sqlStore) ListExecutionStatsSince(ctx context.Context, sinceMs int64) ([]ExecutionStatRow, error) {
	rows, err := s.query(ctx, `
		SELECT id, collection_id, job_name, biz_date, status,
		       total_rows, failed_rows, total_bytes, created_at, started_at, finished_at
		FROM executions
		WHERE created_at >= ?
		ORDER BY created_at DESC
	`, sinceMs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []ExecutionStatRow{}
	for rows.Next() {
		var r ExecutionStatRow
		if err := rows.Scan(
			&r.ID, &r.CollectionID, &r.JobName, &r.BizDate, &r.Status,
			&r.TotalRows, &r.FailedRows, &r.TotalBytes, &r.CreatedAt, &r.StartedAt, &r.FinishedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// GetCumulativeExecutionStats aggregates all-time succeeded collection runs
// deduplicated by (collection_id, biz_date), keeping the latest finished run.
func (s *sqlStore) GetCumulativeExecutionStats(ctx context.Context) (CumulativeExecutionStats, error) {
	var stats CumulativeExecutionStats
	err := s.queryRow(ctx, `
		SELECT
			CAST(COALESCE(SUM(total_bytes), 0) AS BIGINT),
			CAST(COALESCE(SUM(total_rows), 0) AS BIGINT),
			CAST(COUNT(DISTINCT biz_date) AS BIGINT),
			CAST(COUNT(*) AS BIGINT)
		FROM (
			SELECT total_bytes, total_rows, biz_date,
			       ROW_NUMBER() OVER (
			           PARTITION BY collection_id, biz_date
			           ORDER BY finished_at DESC, created_at DESC, id DESC
			       ) AS rn
			FROM executions
			WHERE status = 'succeeded'
			  AND collection_id <> ''
			  AND biz_date <> ''
		) t
		WHERE rn = 1
	`).Scan(&stats.TotalBytes, &stats.TotalRows, &stats.TotalDays, &stats.TotalRuns)
	return stats, err
}

func (s *sqlStore) GetExecution(ctx context.Context, id string) (*Execution, error) {
	row := s.queryRow(ctx, `SELECT `+executionSelectCols+` FROM executions WHERE id = ?`, id)
	ex, err := scanExecution(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return ex, err
}

func (s *sqlStore) ListPendingExecutions(ctx context.Context, nowMs int64, limit int) ([]Execution, error) {
	if limit <= 0 || limit > 500 {
		limit = 50
	}
	rows, err := s.query(ctx, `
		SELECT `+executionListSelectCols+`
		FROM executions
		WHERE status = 'pending' AND collection_id <> '' AND (next_attempt_at = 0 OR next_attempt_at <= ?)
		ORDER BY next_attempt_at ASC, created_at ASC
		LIMIT ?
	`, nowMs, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []Execution{}
	for rows.Next() {
		ex, err := scanExecutionSummary(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *ex)
	}
	return out, rows.Err()
}

func (s *sqlStore) HasPendingExecution(ctx context.Context, collectionID, bizDate, triggerType string) (bool, error) {
	var count int
	err := s.queryRow(ctx, `
		SELECT COUNT(*)
		FROM executions
		WHERE collection_id = ? AND biz_date = ? AND trigger_type = ? AND status = 'pending'
	`, collectionID, bizDate, triggerType).Scan(&count)
	if err != nil {
		return false, err
	}
	return count > 0, nil
}

func (s *sqlStore) HasPendingScheduledExecution(ctx context.Context, collectionID, bizDate string) (bool, error) {
	return s.HasPendingExecution(ctx, collectionID, bizDate, TriggerSchedule)
}

func (s *sqlStore) CreateExecution(ctx context.Context, ex *Execution) error {
	snapJSON := normalizeJSON(ex.JobSnapshot)
	defSnapJSON := normalizeJSON(ex.DefinitionSnapshot)
	triggerType := strings.TrimSpace(ex.TriggerType)
	if triggerType == "" {
		triggerType = TriggerManual
	}
	ex.HasJobSnapshot = HasNonEmptyJobSnapshotText(snapJSON)
	_, err := s.exec(ctx, `
		INSERT INTO executions (
			id, job_id, job_name, collection_id, trigger_type, biz_date, fillback_batch_id,
			status, worker_id, job_digest, job_snapshot_json, definition_snapshot_json, exit_code, error_message,
			total_rows, failed_rows, total_bytes, splits_done, splits_total, rows_per_sec, mb_per_sec,
			last_log_seq, next_attempt_at, retry_attempt, created_at, started_at, finished_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, ex.ID, ex.JobID, ex.JobName, ex.CollectionID, triggerType, ex.BizDate, ex.FillbackBatchID,
		ex.Status, ex.WorkerID, ex.JobDigest, snapJSON, defSnapJSON, ex.ExitCode, ex.ErrorMessage,
		ex.TotalRows, ex.FailedRows, ex.TotalBytes, ex.SplitsDone, ex.SplitsTotal, ex.RowsPerSec, ex.MBPerSec,
		ex.LastLogSeq, ex.NextAttemptAt, ex.RetryAttempt, ex.CreatedAt, ex.StartedAt, ex.FinishedAt)
	return err
}

// PurgeOldJobSnapshots clears job_snapshot_json beyond the newest keepPerEntity
// snapshots per collection (or per standalone job when collection_id is empty).
// Execution rows and job_digest are preserved so history and audit links stay intact.
func (s *sqlStore) PurgeOldJobSnapshots(ctx context.Context, keepPerEntity int) (int64, error) {
	if keepPerEntity < 1 {
		return 0, fmt.Errorf("snapshot retention count must be >= 1, got %d", keepPerEntity)
	}
	// Run bounded autocommit batches so a large backlog never holds one long
	// write transaction/WAL lock. The window rank is recomputed per iteration
	// because cleared rows no longer match the WHERE filter.
	var cleared int64
	for {
		res, err := s.exec(ctx, `
			UPDATE executions
			SET job_snapshot_json = ''
			WHERE id IN (
				SELECT id FROM (
					SELECT id,
					       ROW_NUMBER() OVER (
					           PARTITION BY CASE WHEN collection_id <> '' THEN 'col:' || collection_id ELSE 'job:' || job_id END
					           ORDER BY CASE WHEN started_at > 0 THEN started_at ELSE created_at END DESC, created_at DESC, id DESC
					       ) AS rn
					FROM executions
					WHERE TRIM(job_snapshot_json) NOT IN ('', '{}', 'null')
				) ranked
				WHERE rn > ?
				LIMIT ?
			)
		`, keepPerEntity, snapshotClearBatchSize)
		if err != nil {
			return cleared, err
		}
		batch, err := res.RowsAffected()
		if err != nil {
			return cleared, err
		}
		cleared += batch
		if batch < snapshotClearBatchSize {
			break
		}
	}
	return cleared, nil
}

func (s *sqlStore) UpdateExecution(ctx context.Context, ex *Execution) error {
	res, err := s.exec(ctx, `
		UPDATE executions
		SET status = ?, worker_id = ?, exit_code = ?, error_message = ?,
		    total_rows = ?, failed_rows = ?, total_bytes = ?, splits_done = ?, splits_total = ?,
		    rows_per_sec = ?, mb_per_sec = ?, last_log_seq = ?, next_attempt_at = ?, retry_attempt = ?,
		    started_at = ?, finished_at = ?
		WHERE id = ?
	`, ex.Status, ex.WorkerID, ex.ExitCode, ex.ErrorMessage,
		ex.TotalRows, ex.FailedRows, ex.TotalBytes, ex.SplitsDone, ex.SplitsTotal,
		ex.RowsPerSec, ex.MBPerSec, ex.LastLogSeq, ex.NextAttemptAt, ex.RetryAttempt,
		ex.StartedAt, ex.FinishedAt, ex.ID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// PromotePendingExecution atomically transitions a pending execution row into
// dispatched state and persists its frozen snapshots. Returns ErrNotFound if
// the execution was concurrently cancelled or already promoted.
func (s *sqlStore) PromotePendingExecution(ctx context.Context, ex *Execution) error {
	snapJSON := normalizeJSON(ex.JobSnapshot)
	defSnapJSON := normalizeJSON(ex.DefinitionSnapshot)
	ex.HasJobSnapshot = HasNonEmptyJobSnapshotText(snapJSON)
	res, err := s.exec(ctx, `
		UPDATE executions
		SET status = ?, worker_id = ?, job_digest = ?, job_snapshot_json = ?, definition_snapshot_json = ?,
		    error_message = ?, next_attempt_at = 0, last_log_seq = ?
		WHERE id = ? AND status = 'pending'
	`, ex.Status, ex.WorkerID, ex.JobDigest, snapJSON, defSnapJSON, ex.ErrorMessage, ex.LastLogSeq, ex.ID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *sqlStore) ListCollectedDates(ctx context.Context, collectionID string, dates []string) ([]CollectedDate, error) {
	if len(dates) == 0 {
		rows, err := s.query(ctx, `
			SELECT biz_date, MAX(CASE WHEN finished_at > 0 THEN finished_at ELSE created_at END)
			FROM executions
			WHERE collection_id = ? AND status = 'succeeded' AND biz_date <> ''
			GROUP BY biz_date
			ORDER BY biz_date DESC
		`, collectionID)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		out := []CollectedDate{}
		for rows.Next() {
			var cd CollectedDate
			if err := rows.Scan(&cd.BizDate, &cd.LastSuccessAt); err != nil {
				return nil, err
			}
			out = append(out, cd)
		}
		return out, rows.Err()
	}

	placeholders := make([]string, len(dates))
	args := make([]any, 0, len(dates)+1)
	args = append(args, collectionID)
	for i, d := range dates {
		placeholders[i] = "?"
		args = append(args, d)
	}
	rows, err := s.query(ctx, `
		SELECT biz_date, MAX(CASE WHEN finished_at > 0 THEN finished_at ELSE created_at END)
		FROM executions
		WHERE collection_id = ? AND status = 'succeeded' AND biz_date IN (`+strings.Join(placeholders, ",")+`)
		GROUP BY biz_date
		ORDER BY biz_date ASC
	`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []CollectedDate{}
	for rows.Next() {
		var cd CollectedDate
		if err := rows.Scan(&cd.BizDate, &cd.LastSuccessAt); err != nil {
			return nil, err
		}
		out = append(out, cd)
	}
	return out, rows.Err()
}

// --- Execution Logs ---

func (s *sqlStore) AppendLog(ctx context.Context, entry LogEntry) error {
	_, err := s.exec(ctx, `
		INSERT INTO execution_logs (execution_id, seq, stream, data, timestamp)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT (execution_id, seq) DO NOTHING
	`, entry.ExecutionID, entry.Seq, entry.Stream, entry.Data, entry.Timestamp)
	if err != nil {
		return err
	}
	_, err = s.exec(ctx, `
		UPDATE executions
		SET last_log_seq = CASE WHEN last_log_seq < ? THEN ? ELSE last_log_seq END
		WHERE id = ?
	`, entry.Seq, entry.Seq, entry.ExecutionID)
	return err
}

func (s *sqlStore) ListLogs(ctx context.Context, executionID string, afterSeq int64, limit int) ([]LogEntry, error) {
	if limit <= 0 || limit > 5000 {
		limit = 1000
	}
	rows, err := s.query(ctx, `
		SELECT execution_id, seq, stream, data, timestamp
		FROM execution_logs
		WHERE execution_id = ? AND seq > ?
		ORDER BY seq ASC
		LIMIT ?
	`, executionID, afterSeq, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []LogEntry{}
	for rows.Next() {
		var e LogEntry
		if err := rows.Scan(&e.ExecutionID, &e.Seq, &e.Stream, &e.Data, &e.Timestamp); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// CleanupExecutionLogs removes raw execution log chunks strictly older than
// beforeMs in bounded autocommit batches so large backlogs do not hold long
// write transactions or WAL locks. Execution summary rows remain untouched.
func (s *sqlStore) CleanupExecutionLogs(ctx context.Context, beforeMs int64, dryRun bool) (matched, deleted int64, err error) {
	if beforeMs <= 0 {
		return 0, 0, fmt.Errorf("execution log cleanup cutoff must be > 0, got %d", beforeMs)
	}
	if err := s.queryRow(ctx, `SELECT COUNT(*) FROM execution_logs WHERE timestamp < ?`, beforeMs).Scan(&matched); err != nil {
		return 0, 0, err
	}
	if dryRun || matched == 0 {
		return matched, 0, nil
	}
	batchSize := executionLogCleanupBatchSize
	if batchSize < 1 {
		batchSize = 5000
	}
	for {
		res, err := s.exec(ctx, `
			DELETE FROM execution_logs
			WHERE (execution_id, seq) IN (
				SELECT execution_id, seq
				FROM execution_logs
				WHERE timestamp < ?
				ORDER BY timestamp ASC, execution_id ASC, seq ASC
				LIMIT ?
			)
		`, beforeMs, batchSize)
		if err != nil {
			return matched, deleted, err
		}
		batch, err := res.RowsAffected()
		if err != nil {
			return matched, deleted, err
		}
		deleted += batch
		if batch < int64(batchSize) {
			break
		}
	}
	return matched, deleted, nil
}

// --- Fillback ---

func (s *sqlStore) CreateFillbackBatch(ctx context.Context, batch *FillbackBatch, items []FillbackItem) error {
	datesJSON, err := marshalStringSlice(batch.Dates)
	if err != nil {
		return err
	}
	colIDsJSON, err := marshalStringSlice(batch.CollectionIDs)
	if err != nil {
		return err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, s.rebind(`
		INSERT INTO fillback_batches (id, submitter, dates_json, collection_ids_json, total_items, skipped_count, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)
	`), batch.ID, batch.Submitter, datesJSON, colIDsJSON, batch.TotalItems, batch.SkippedCount, batch.CreatedAt); err != nil {
		return err
	}

	insertItemSQL := s.rebind(`
		INSERT INTO fillback_items (
			id, batch_id, collection_id, collection_name, biz_date, status,
			execution_id, skip_reason, error_message, created_at, started_at, finished_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`)
	for _, it := range items {
		if _, err := tx.ExecContext(ctx, insertItemSQL,
			it.ID, it.BatchID, it.CollectionID, it.CollectionName, it.BizDate, it.Status,
			it.ExecutionID, it.SkipReason, it.ErrorMessage, it.CreatedAt, it.StartedAt, it.FinishedAt,
		); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *sqlStore) ListFillbackBatches(ctx context.Context, collectionID string, limit int) ([]FillbackBatch, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	items, _, err := s.listFillbackBatches(ctx, collectionID, limit, 0, false)
	return items, err
}

// ListFillbackBatchesPage returns one 0-based page of fillback batches ordered
// deterministically by (created_at DESC, id DESC) together with total count.
func (s *sqlStore) ListFillbackBatchesPage(ctx context.Context, collectionID string, page, pageSize int) ([]FillbackBatch, int64, error) {
	if page < 0 {
		page = 0
	}
	if pageSize <= 0 {
		pageSize = 20
	}
	if pageSize > 200 {
		pageSize = 200
	}
	return s.listFillbackBatches(ctx, collectionID, pageSize, int64(page)*int64(pageSize), true)
}

func (s *sqlStore) listFillbackBatches(ctx context.Context, collectionID string, limit int, offset int64, withCount bool) ([]FillbackBatch, int64, error) {
	colID := strings.TrimSpace(collectionID)
	var total int64
	if withCount {
		var err error
		if colID != "" {
			err = s.queryRow(ctx, `
				SELECT COUNT(DISTINCT b.id)
				FROM fillback_batches b
				JOIN fillback_items i ON i.batch_id = b.id
				WHERE i.collection_id = ?
			`, colID).Scan(&total)
		} else {
			err = s.queryRow(ctx, `SELECT COUNT(*) FROM fillback_batches`).Scan(&total)
		}
		if err != nil {
			return nil, 0, err
		}
		if total == 0 || offset >= total {
			return []FillbackBatch{}, total, nil
		}
	}

	var (
		rows *sql.Rows
		err  error
	)
	if colID != "" {
		rows, err = s.query(ctx, `
			SELECT DISTINCT b.id, b.submitter, b.dates_json, b.collection_ids_json, b.total_items, b.skipped_count, b.created_at
			FROM fillback_batches b
			JOIN fillback_items i ON i.batch_id = b.id
			WHERE i.collection_id = ?
			ORDER BY b.created_at DESC, b.id DESC
			LIMIT ? OFFSET ?
		`, colID, limit, offset)
	} else {
		rows, err = s.query(ctx, `
			SELECT id, submitter, dates_json, collection_ids_json, total_items, skipped_count, created_at
			FROM fillback_batches
			ORDER BY created_at DESC, id DESC
			LIMIT ? OFFSET ?
		`, limit, offset)
	}
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	out := []FillbackBatch{}
	for rows.Next() {
		b, err := scanFillbackBatch(rows)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, *b)
	}
	return out, total, rows.Err()
}

func (s *sqlStore) GetFillbackBatch(ctx context.Context, batchID string) (*FillbackBatch, error) {
	row := s.queryRow(ctx, `
		SELECT id, submitter, dates_json, collection_ids_json, total_items, skipped_count, created_at
		FROM fillback_batches
		WHERE id = ?
	`, batchID)
	b, err := scanFillbackBatch(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return b, err
}

func (s *sqlStore) ListFillbackItems(ctx context.Context, batchID string) ([]FillbackItem, error) {
	rows, err := s.query(ctx, `
		SELECT id, batch_id, collection_id, collection_name, biz_date, status,
		       execution_id, skip_reason, error_message, created_at, started_at, finished_at
		FROM fillback_items
		WHERE batch_id = ?
		ORDER BY collection_id ASC, biz_date ASC
	`, batchID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []FillbackItem{}
	for rows.Next() {
		it, err := scanFillbackItem(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *it)
	}
	return out, rows.Err()
}

func (s *sqlStore) ListPendingFillbackItems(ctx context.Context, limit int) ([]FillbackItem, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.query(ctx, `
		SELECT id, batch_id, collection_id, collection_name, biz_date, status,
		       execution_id, skip_reason, error_message, created_at, started_at, finished_at
		FROM fillback_items
		WHERE status = ?
		ORDER BY created_at ASC, biz_date ASC
		LIMIT ?
	`, FillbackStatusPending, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []FillbackItem{}
	for rows.Next() {
		it, err := scanFillbackItem(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *it)
	}
	return out, rows.Err()
}

func (s *sqlStore) UpdateFillbackItem(ctx context.Context, item *FillbackItem) error {
	res, err := s.exec(ctx, `
		UPDATE fillback_items
		SET status = ?, execution_id = ?, skip_reason = ?, error_message = ?, started_at = ?, finished_at = ?
		WHERE id = ?
	`, item.Status, item.ExecutionID, item.SkipReason, item.ErrorMessage, item.StartedAt, item.FinishedAt, item.ID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *sqlStore) UpdateFillbackItemByExecution(ctx context.Context, execID, status, errMsg string, startedAt, finishedAt int64) error {
	if strings.TrimSpace(execID) == "" {
		return nil
	}
	_, err := s.exec(ctx, `
		UPDATE fillback_items
		SET status = ?, error_message = ?,
		    started_at = CASE WHEN started_at = 0 AND ? > 0 THEN ? ELSE started_at END,
		    finished_at = CASE WHEN ? > 0 THEN ? ELSE finished_at END
		WHERE execution_id = ?
	`, status, errMsg, startedAt, startedAt, finishedAt, finishedAt, execID)
	return err
}

// --- Scan & encoding helpers ---

type rowScanner interface {
	Scan(dest ...any) error
}

func scanDataSource(r rowScanner) (*DataSource, error) {
	var (
		ds           DataSource
		cfgText      string
		labelsText   string
		enabledInt   int
		isDefaultInt int
	)
	if err := r.Scan(
		&ds.ID, &ds.Name, &ds.Plugin, &ds.Kind, &cfgText, &labelsText, &ds.Description,
		&enabledInt, &isDefaultInt, &ds.TargetFamily, &ds.ScheduleCron, &ds.Calendar, &ds.MaxConcurrency,
		&ds.CreatedAt, &ds.UpdatedAt,
	); err != nil {
		return nil, err
	}
	ds.Config = json.RawMessage(cfgText)
	ds.WorkerLabels = unmarshalLabels(labelsText)
	ds.Enabled = enabledInt != 0
	ds.IsDefault = isDefaultInt != 0
	return &ds, nil
}

func scanCollection(r rowScanner) (*Collection, error) {
	var (
		c              Collection
		pausedInt      int
		srcEnabledInt  int
		dstEnabledInt  int
		targetOptsText string
		readerOvrText  string
		writerOvrText  string
		labelsText     string
		lastDuration   sql.NullInt64
	)
	if err := r.Scan(
		&c.ID, &c.Name, &c.Description, &c.SourceID, &c.SourceSchema, &c.SourceTable,
		&c.TargetID, &c.TargetSchema, &c.TargetTable, &pausedInt, &c.RetiredAt, &c.RetiredBy,
		&c.WriteMode, &c.SchemaMode, &c.TargetSchemaFingerprint, &c.SplitPK, &c.Filter, &c.Parallelism,
		&c.ScheduleCron, &c.Calendar, &c.TimeoutSec,
		&targetOptsText, &readerOvrText, &writerOvrText, &labelsText,
		&c.LastStatus, &c.LastExecID, &c.LastBizDate, &c.LastRunAt,
		&c.CollectionStatus, &c.RetryCount, &c.MaxRetries,
		&c.CreatedAt, &c.UpdatedAt,
		&c.SourceName, &c.SourcePlugin, &srcEnabledInt,
		&c.TargetName, &c.TargetPlugin, &c.TargetFamily, &dstEnabledInt,
		&lastDuration, &c.LastFinishedAt,
	); err != nil {
		return nil, err
	}
	c.Paused = pausedInt != 0
	c.SourceEnabled = srcEnabledInt != 0
	c.TargetEnabled = dstEnabledInt != 0
	if lastDuration.Valid {
		v := lastDuration.Int64
		c.LastDurationSec = &v
	}
	c.TargetOptions = json.RawMessage(targetOptsText)
	c.ReaderOverrides = json.RawMessage(readerOvrText)
	c.WriterOverrides = json.RawMessage(writerOvrText)
	c.WorkerLabels = unmarshalLabels(labelsText)
	return &c, nil
}

func scanJob(r rowScanner) (*Job, error) {
	var (
		j          Job
		cfgText    string
		labelsText string
	)
	if err := r.Scan(&j.ID, &j.Name, &j.Description, &j.ReaderSourceID, &j.WriterSourceID, &j.ReaderPlugin, &j.WriterPlugin,
		&cfgText, &labelsText, &j.TimeoutSec, &j.CreatedAt, &j.UpdatedAt); err != nil {
		return nil, err
	}
	j.Config = json.RawMessage(cfgText)
	j.WorkerLabels = unmarshalLabels(labelsText)
	return &j, nil
}

func scanExecution(r rowScanner) (*Execution, error) {
	var (
		ex          Execution
		snapText    string
		defSnapText string
	)
	if err := r.Scan(
		&ex.ID, &ex.JobID, &ex.JobName, &ex.CollectionID, &ex.TriggerType, &ex.BizDate, &ex.FillbackBatchID,
		&ex.Status, &ex.WorkerID, &ex.JobDigest, &snapText, &defSnapText, &ex.ExitCode, &ex.ErrorMessage,
		&ex.TotalRows, &ex.FailedRows, &ex.TotalBytes, &ex.SplitsDone, &ex.SplitsTotal, &ex.RowsPerSec, &ex.MBPerSec,
		&ex.LastLogSeq, &ex.NextAttemptAt, &ex.RetryAttempt, &ex.CreatedAt, &ex.StartedAt, &ex.FinishedAt,
	); err != nil {
		return nil, err
	}
	ex.JobSnapshot = json.RawMessage(snapText)
	ex.HasJobSnapshot = HasNonEmptyJobSnapshotText(snapText)
	ex.DefinitionSnapshot = json.RawMessage(defSnapText)
	return &ex, nil
}

func scanExecutionSummary(r rowScanner) (*Execution, error) {
	var (
		ex          Execution
		hasSnap     int
		defSnapText string
	)
	if err := r.Scan(
		&ex.ID, &ex.JobID, &ex.JobName, &ex.CollectionID, &ex.TriggerType, &ex.BizDate, &ex.FillbackBatchID,
		&ex.Status, &ex.WorkerID, &ex.JobDigest, &hasSnap, &defSnapText, &ex.ExitCode, &ex.ErrorMessage,
		&ex.TotalRows, &ex.FailedRows, &ex.TotalBytes, &ex.SplitsDone, &ex.SplitsTotal, &ex.RowsPerSec, &ex.MBPerSec,
		&ex.LastLogSeq, &ex.NextAttemptAt, &ex.RetryAttempt, &ex.CreatedAt, &ex.StartedAt, &ex.FinishedAt,
	); err != nil {
		return nil, err
	}
	ex.HasJobSnapshot = hasSnap > 0
	ex.DefinitionSnapshot = json.RawMessage(defSnapText)
	return &ex, nil
}

func scanFillbackBatch(r rowScanner) (*FillbackBatch, error) {
	var (
		b          FillbackBatch
		datesText  string
		colIDsText string
	)
	if err := r.Scan(&b.ID, &b.Submitter, &datesText, &colIDsText, &b.TotalItems, &b.SkippedCount, &b.CreatedAt); err != nil {
		return nil, err
	}
	b.Dates = unmarshalStringSlice(datesText)
	b.CollectionIDs = unmarshalStringSlice(colIDsText)
	return &b, nil
}

func scanFillbackItem(r rowScanner) (*FillbackItem, error) {
	var it FillbackItem
	if err := r.Scan(
		&it.ID, &it.BatchID, &it.CollectionID, &it.CollectionName, &it.BizDate, &it.Status,
		&it.ExecutionID, &it.SkipReason, &it.ErrorMessage, &it.CreatedAt, &it.StartedAt, &it.FinishedAt,
	); err != nil {
		return nil, err
	}
	return &it, nil
}

func boolToInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

func normalizeJSON(raw json.RawMessage) string {
	s := strings.TrimSpace(string(raw))
	if s == "" {
		return "{}"
	}
	return s
}

func marshalLabels(m map[string]string) (string, error) {
	if len(m) == 0 {
		return "{}", nil
	}
	b, err := json.Marshal(m)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func unmarshalLabels(s string) map[string]string {
	if strings.TrimSpace(s) == "" || s == "{}" {
		return map[string]string{}
	}
	out := map[string]string{}
	_ = json.Unmarshal([]byte(s), &out)
	return out
}

func marshalStringSlice(items []string) (string, error) {
	if len(items) == 0 {
		return "[]", nil
	}
	b, err := json.Marshal(items)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func unmarshalStringSlice(s string) []string {
	if strings.TrimSpace(s) == "" || s == "[]" {
		return []string{}
	}
	out := []string{}
	_ = json.Unmarshal([]byte(s), &out)
	return out
}

func isUniqueViolation(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unique constraint") ||
		strings.Contains(msg, "duplicate key") ||
		strings.Contains(msg, "23505")
}
