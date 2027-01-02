package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/wgzhao/addax/internal/exitcode"
)

func (s *sqlStore) migrateM3() error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS failure_facts (
			id TEXT PRIMARY KEY,
			execution_id TEXT NOT NULL DEFAULT '',
			collection_id TEXT NOT NULL DEFAULT '',
			source_id TEXT NOT NULL DEFAULT '',
			source_name TEXT NOT NULL DEFAULT '',
			collection_name TEXT NOT NULL DEFAULT '',
			biz_date TEXT NOT NULL DEFAULT '',
			stage TEXT NOT NULL,
			category TEXT NOT NULL,
			exit_code INTEGER NOT NULL DEFAULT 0,
			fingerprint TEXT NOT NULL,
			summary TEXT NOT NULL,
			detail TEXT NOT NULL DEFAULT '',
			log_ref TEXT NOT NULL DEFAULT '',
			created_at BIGINT NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_failure_facts_created ON failure_facts(created_at DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_failure_facts_fp ON failure_facts(fingerprint, created_at DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_failure_facts_source ON failure_facts(source_id, created_at DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_failure_facts_collection ON failure_facts(collection_id, created_at DESC);`,

		`CREATE TABLE IF NOT EXISTS alert_channels (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL UNIQUE,
			channel_type TEXT NOT NULL,
			config_encrypted TEXT NOT NULL DEFAULT '{}',
			enabled INTEGER NOT NULL DEFAULT 0,
			test_passed INTEGER NOT NULL DEFAULT 0,
			last_tested_at BIGINT NOT NULL DEFAULT 0,
			last_test_error TEXT NOT NULL DEFAULT '',
			description TEXT NOT NULL DEFAULT '',
			created_at BIGINT NOT NULL,
			updated_at BIGINT NOT NULL
		);`,

		`CREATE TABLE IF NOT EXISTS alert_rules (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL UNIQUE,
			event_type TEXT NOT NULL DEFAULT '*',
			scope_type TEXT NOT NULL DEFAULT 'GLOBAL',
			scope_id TEXT NOT NULL DEFAULT '',
			channel_ids_json TEXT NOT NULL DEFAULT '[]',
			enabled INTEGER NOT NULL DEFAULT 1,
			description TEXT NOT NULL DEFAULT '',
			created_at BIGINT NOT NULL,
			updated_at BIGINT NOT NULL
		);`,

		`CREATE TABLE IF NOT EXISTS alert_silences (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL,
			event_type TEXT NOT NULL DEFAULT '*',
			scope_type TEXT NOT NULL DEFAULT 'GLOBAL',
			scope_id TEXT NOT NULL DEFAULT '',
			starts_at BIGINT NOT NULL,
			ends_at BIGINT NOT NULL,
			reason TEXT NOT NULL DEFAULT '',
			created_by TEXT NOT NULL DEFAULT '',
			created_at BIGINT NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_alert_silences_window ON alert_silences(starts_at, ends_at);`,

		`CREATE TABLE IF NOT EXISTS alert_events (
			id TEXT PRIMARY KEY,
			event_key TEXT NOT NULL,
			event_type TEXT NOT NULL,
			severity TEXT NOT NULL DEFAULT 'CRITICAL',
			status TEXT NOT NULL DEFAULT 'OPEN',
			source_id TEXT NOT NULL DEFAULT '',
			collection_id TEXT NOT NULL DEFAULT '',
			execution_id TEXT NOT NULL DEFAULT '',
			title TEXT NOT NULL,
			message TEXT NOT NULL,
			payload_json TEXT NOT NULL DEFAULT '{}',
			occurrence_count INTEGER NOT NULL DEFAULT 1,
			first_seen_at BIGINT NOT NULL,
			last_seen_at BIGINT NOT NULL,
			resolved_at BIGINT NOT NULL DEFAULT 0
		);`,
		`CREATE INDEX IF NOT EXISTS idx_alert_events_key_status ON alert_events(event_key, status);`,
		`CREATE INDEX IF NOT EXISTS idx_alert_events_last_seen ON alert_events(last_seen_at DESC);`,

		`CREATE TABLE IF NOT EXISTS alert_deliveries (
			id TEXT PRIMARY KEY,
			event_id TEXT NOT NULL,
			channel_id TEXT NOT NULL,
			channel_name TEXT NOT NULL DEFAULT '',
			channel_type TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL,
			attempts INTEGER NOT NULL DEFAULT 0,
			max_attempts INTEGER NOT NULL DEFAULT 3,
			next_retry_at BIGINT NOT NULL DEFAULT 0,
			response_code INTEGER NOT NULL DEFAULT 0,
			response_body TEXT NOT NULL DEFAULT '',
			error_message TEXT NOT NULL DEFAULT '',
			created_at BIGINT NOT NULL,
			updated_at BIGINT NOT NULL,
			sent_at BIGINT NOT NULL DEFAULT 0
		);`,
		`CREATE INDEX IF NOT EXISTS idx_alert_deliveries_event ON alert_deliveries(event_id, created_at DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_alert_deliveries_retry ON alert_deliveries(status, next_retry_at);`,

		`CREATE TABLE IF NOT EXISTS users (
			id TEXT PRIMARY KEY,
			username TEXT NOT NULL UNIQUE,
			password_hash TEXT NOT NULL,
			role TEXT NOT NULL DEFAULT 'user',
			display_name TEXT NOT NULL DEFAULT '',
			email TEXT NOT NULL DEFAULT '',
			remark TEXT NOT NULL DEFAULT '',
			enabled INTEGER NOT NULL DEFAULT 1,
			auth_version INTEGER NOT NULL DEFAULT 0,
			must_change_password INTEGER NOT NULL DEFAULT 0,
			created_at BIGINT NOT NULL,
			updated_at BIGINT NOT NULL,
			last_login_at BIGINT NOT NULL DEFAULT 0,
			password_changed_at BIGINT NOT NULL DEFAULT 0
		);`,

		`CREATE TABLE IF NOT EXISTS revoked_tokens (
			jti TEXT PRIMARY KEY,
			expires_at BIGINT NOT NULL,
			revoked_at BIGINT NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_revoked_tokens_expires ON revoked_tokens(expires_at);`,

		`CREATE TABLE IF NOT EXISTS source_grants (
			user_id TEXT NOT NULL,
			source_id TEXT NOT NULL,
			permission TEXT NOT NULL DEFAULT 'OPERATE',
			granted_by TEXT NOT NULL DEFAULT '',
			created_at BIGINT NOT NULL,
			PRIMARY KEY (user_id, source_id, permission)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_source_grants_source ON source_grants(source_id);`,

		`CREATE TABLE IF NOT EXISTS audit_events (
			id TEXT PRIMARY KEY,
			actor TEXT NOT NULL,
			actor_role TEXT NOT NULL DEFAULT '',
			action TEXT NOT NULL,
			resource_type TEXT NOT NULL DEFAULT '',
			resource_id TEXT NOT NULL DEFAULT '',
			source_id TEXT NOT NULL DEFAULT '',
			outcome TEXT NOT NULL DEFAULT 'SUCCESS',
			ip TEXT NOT NULL DEFAULT '',
			detail_json TEXT NOT NULL DEFAULT '{}',
			created_at BIGINT NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_audit_events_created ON audit_events(created_at DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_audit_events_actor ON audit_events(actor, created_at DESC);`,
	}
	for _, stmt := range stmts {
		if _, err := s.db.Exec(stmt); err != nil {
			return fmt.Errorf("migrate M3 schema: %w", err)
		}
	}

	userAlterCols := []struct {
		table string
		col   string
		def   string
	}{
		{"users", "auth_version", "INTEGER NOT NULL DEFAULT 0"},
		{"users", "must_change_password", "INTEGER NOT NULL DEFAULT 0"},
		{"failure_facts", "exit_code", "INTEGER NOT NULL DEFAULT 0"},
	}
	for _, ac := range userAlterCols {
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
	return nil
}

// --- Failure Facts & Error Center ---

func (s *sqlStore) CreateFailureFact(ctx context.Context, f *FailureFact) error {
	_, err := s.exec(ctx, `
		INSERT INTO failure_facts (
			id, execution_id, collection_id, source_id, source_name, collection_name,
			biz_date, stage, category, exit_code, fingerprint, summary, detail, log_ref, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, f.ID, f.ExecutionID, f.CollectionID, f.SourceID, f.SourceName, f.CollectionName,
		f.BizDate, f.Stage, f.Category, f.ExitCode, f.Fingerprint, f.Summary, f.Detail, f.LogRef, f.CreatedAt)
	return err
}

func (s *sqlStore) GetFailureFact(ctx context.Context, id string) (*FailureFact, error) {
	row := s.queryRow(ctx, `
		SELECT id, execution_id, collection_id, source_id, source_name, collection_name,
		       biz_date, stage, category, exit_code, fingerprint, summary, detail, log_ref, created_at
		FROM failure_facts WHERE id = ?
	`, id)
	f, err := scanFailureFact(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return f, err
}

func buildFailureWhere(filter FailureFilter) (string, []any) {
	var conds []string
	var args []any
	if v := strings.TrimSpace(filter.SourceID); v != "" {
		conds = append(conds, "source_id = ?")
		args = append(args, v)
	}
	if v := strings.TrimSpace(filter.CollectionID); v != "" {
		conds = append(conds, "collection_id = ?")
		args = append(args, v)
	}
	if v := strings.ToUpper(strings.TrimSpace(filter.Stage)); v != "" {
		conds = append(conds, "stage = ?")
		args = append(args, v)
	}
	if v := strings.ToUpper(strings.TrimSpace(filter.Category)); v != "" {
		conds = append(conds, "category = ?")
		args = append(args, v)
	}
	if v := strings.TrimSpace(filter.Fingerprint); v != "" {
		conds = append(conds, "fingerprint = ?")
		args = append(args, v)
	}
	if filter.SinceMs > 0 {
		conds = append(conds, "created_at >= ?")
		args = append(args, filter.SinceMs)
	}
	if filter.UntilMs > 0 {
		conds = append(conds, "created_at <= ?")
		args = append(args, filter.UntilMs)
	}
	if q := strings.ToLower(strings.TrimSpace(filter.Query)); q != "" {
		like := "%" + q + "%"
		conds = append(conds, "(LOWER(summary) LIKE ? OR LOWER(detail) LIKE ? OR LOWER(collection_name) LIKE ? OR LOWER(source_name) LIKE ?)")
		args = append(args, like, like, like, like)
	}
	if len(conds) == 0 {
		return "", nil
	}
	return " WHERE " + strings.Join(conds, " AND "), args
}

func (s *sqlStore) ListFailureFacts(ctx context.Context, filter FailureFilter) ([]FailureFact, error) {
	limit := filter.Limit
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	where, args := buildFailureWhere(filter)
	args = append(args, limit)
	query := `SELECT id, execution_id, collection_id, source_id, source_name, collection_name,
		       biz_date, stage, category, exit_code, fingerprint, summary, detail, log_ref, created_at
		FROM failure_facts` + where + ` ORDER BY created_at DESC LIMIT ?`
	if filter.Offset > 0 {
		query += ` OFFSET ?`
		args = append(args, filter.Offset)
	}
	rows, err := s.query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []FailureFact{}
	for rows.Next() {
		f, err := scanFailureFact(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *f)
	}
	return out, rows.Err()
}

func (s *sqlStore) CountFailureFacts(ctx context.Context, filter FailureFilter) (int, error) {
	where, args := buildFailureWhere(filter)
	var total int
	if err := s.queryRow(ctx, `SELECT COUNT(*) FROM failure_facts`+where, args...).Scan(&total); err != nil {
		return 0, err
	}
	return total, nil
}

func (s *sqlStore) AggregateFailureFacts(ctx context.Context, filter FailureFilter) ([]FailureAggregate, error) {
	limit := filter.Limit
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	where, args := buildFailureWhere(filter)
	args = append(args, limit)
	rows, err := s.query(ctx, `
		SELECT fingerprint,
		       MAX(stage),
		       MAX(category),
		       MAX(summary),
		       COUNT(*),
		       COUNT(DISTINCT CASE WHEN collection_id <> '' THEN collection_id ELSE execution_id END),
		       MIN(created_at),
		       MAX(created_at),
		       MAX(id)
		FROM failure_facts`+where+`
		GROUP BY fingerprint
		ORDER BY COUNT(*) DESC, MAX(created_at) DESC
		LIMIT ?`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []FailureAggregate{}
	for rows.Next() {
		var a FailureAggregate
		if err := rows.Scan(
			&a.Fingerprint, &a.Stage, &a.Category, &a.SampleSummary,
			&a.Count, &a.AffectedCollections, &a.FirstSeenAt, &a.LastSeenAt, &a.LatestFactID,
		); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// Var so unit tests can exercise multi-batch deletion with small datasets.
var failureCleanupBatchSize = 10000

func buildFailureCleanupWhere(filter FailureCleanupFilter) (string, []any) {
	conds := []string{"created_at < ?"}
	args := []any{filter.BeforeMs}
	if v := strings.TrimSpace(filter.CollectionID); v != "" {
		conds = append(conds, "collection_id = ?")
		args = append(args, v)
	}
	if v := strings.TrimSpace(filter.SourceID); v != "" {
		conds = append(conds, "source_id = ?")
		args = append(args, v)
	}
	if v := strings.ToUpper(strings.TrimSpace(filter.Stage)); v != "" {
		conds = append(conds, "stage = ?")
		args = append(args, v)
	}
	return " WHERE " + strings.Join(conds, " AND "), args
}

// CleanupFailureFacts removes failure facts strictly older than filter.BeforeMs
// (optionally scoped by collection, source, or stage) in bounded autocommit
// batches. Raw execution logs and execution rows remain untouched.
func (s *sqlStore) CleanupFailureFacts(ctx context.Context, filter FailureCleanupFilter, dryRun bool) (matched, deleted int64, err error) {
	if filter.BeforeMs <= 0 {
		return 0, 0, fmt.Errorf("failure fact cleanup cutoff must be > 0, got %d", filter.BeforeMs)
	}
	where, args := buildFailureCleanupWhere(filter)
	if err := s.queryRow(ctx, `SELECT COUNT(*) FROM failure_facts`+where, args...).Scan(&matched); err != nil {
		return 0, 0, err
	}
	if dryRun || matched == 0 {
		return matched, 0, nil
	}
	batchSize := failureCleanupBatchSize
	if batchSize < 1 {
		batchSize = 10000
	}
	delArgs := append(append([]any{}, args...), batchSize)
	delSQL := `
		DELETE FROM failure_facts
		WHERE id IN (
			SELECT id FROM failure_facts` + where + `
			ORDER BY id ASC
			LIMIT ?
		)`
	for {
		res, err := s.exec(ctx, delSQL, delArgs...)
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

func scanFailureFact(r rowScanner) (*FailureFact, error) {
	var f FailureFact
	if err := r.Scan(
		&f.ID, &f.ExecutionID, &f.CollectionID, &f.SourceID, &f.SourceName, &f.CollectionName,
		&f.BizDate, &f.Stage, &f.Category, &f.ExitCode, &f.Fingerprint, &f.Summary, &f.Detail, &f.LogRef, &f.CreatedAt,
	); err != nil {
		return nil, err
	}
	if f.ExitCode != 0 {
		f.ExitCodeName = exitcode.Name(f.ExitCode)
	}
	return &f, nil
}

// --- Alert Channels ---

func (s *sqlStore) ListAlertChannels(ctx context.Context) ([]AlertChannel, error) {
	rows, err := s.query(ctx, `
		SELECT id, name, channel_type, config_encrypted, enabled, test_passed,
		       last_tested_at, last_test_error, description, created_at, updated_at
		FROM alert_channels
		ORDER BY updated_at DESC, name ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []AlertChannel{}
	for rows.Next() {
		ch, err := scanAlertChannel(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *ch)
	}
	return out, rows.Err()
}

func (s *sqlStore) GetAlertChannel(ctx context.Context, id string) (*AlertChannel, error) {
	row := s.queryRow(ctx, `
		SELECT id, name, channel_type, config_encrypted, enabled, test_passed,
		       last_tested_at, last_test_error, description, created_at, updated_at
		FROM alert_channels WHERE id = ?
	`, id)
	ch, err := scanAlertChannel(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return ch, err
}

func (s *sqlStore) CreateAlertChannel(ctx context.Context, ch *AlertChannel) error {
	_, err := s.exec(ctx, `
		INSERT INTO alert_channels (
			id, name, channel_type, config_encrypted, enabled, test_passed,
			last_tested_at, last_test_error, description, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, ch.ID, ch.Name, ch.ChannelType, ch.ConfigEncrypted, boolToInt(ch.Enabled), boolToInt(ch.TestPassed),
		ch.LastTestedAt, ch.LastTestError, ch.Description, ch.CreatedAt, ch.UpdatedAt)
	return err
}

func (s *sqlStore) UpdateAlertChannel(ctx context.Context, ch *AlertChannel) error {
	res, err := s.exec(ctx, `
		UPDATE alert_channels
		SET name = ?, channel_type = ?, config_encrypted = ?, enabled = ?, test_passed = ?,
		    last_tested_at = ?, last_test_error = ?, description = ?, updated_at = ?
		WHERE id = ?
	`, ch.Name, ch.ChannelType, ch.ConfigEncrypted, boolToInt(ch.Enabled), boolToInt(ch.TestPassed),
		ch.LastTestedAt, ch.LastTestError, ch.Description, ch.UpdatedAt, ch.ID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *sqlStore) DeleteAlertChannel(ctx context.Context, id string) error {
	res, err := s.exec(ctx, `DELETE FROM alert_channels WHERE id = ?`, id)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func scanAlertChannel(r rowScanner) (*AlertChannel, error) {
	var ch AlertChannel
	var enabledInt, testPassedInt int
	if err := r.Scan(
		&ch.ID, &ch.Name, &ch.ChannelType, &ch.ConfigEncrypted, &enabledInt, &testPassedInt,
		&ch.LastTestedAt, &ch.LastTestError, &ch.Description, &ch.CreatedAt, &ch.UpdatedAt,
	); err != nil {
		return nil, err
	}
	ch.Enabled = enabledInt != 0
	ch.TestPassed = testPassedInt != 0
	return &ch, nil
}

// --- Alert Rules ---

func (s *sqlStore) ListAlertRules(ctx context.Context) ([]AlertRule, error) {
	rows, err := s.query(ctx, `
		SELECT id, name, event_type, scope_type, scope_id, channel_ids_json, enabled, description, created_at, updated_at
		FROM alert_rules
		ORDER BY updated_at DESC, name ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []AlertRule{}
	for rows.Next() {
		rule, err := scanAlertRule(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *rule)
	}
	return out, rows.Err()
}

func (s *sqlStore) GetAlertRule(ctx context.Context, id string) (*AlertRule, error) {
	row := s.queryRow(ctx, `
		SELECT id, name, event_type, scope_type, scope_id, channel_ids_json, enabled, description, created_at, updated_at
		FROM alert_rules WHERE id = ?
	`, id)
	rule, err := scanAlertRule(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return rule, err
}

func (s *sqlStore) CreateAlertRule(ctx context.Context, rule *AlertRule) error {
	chJSON, err := marshalStringSlice(rule.ChannelIDs)
	if err != nil {
		return err
	}
	_, err = s.exec(ctx, `
		INSERT INTO alert_rules (
			id, name, event_type, scope_type, scope_id, channel_ids_json, enabled, description, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, rule.ID, rule.Name, rule.EventType, rule.ScopeType, rule.ScopeID, chJSON, boolToInt(rule.Enabled),
		rule.Description, rule.CreatedAt, rule.UpdatedAt)
	return err
}

func (s *sqlStore) UpdateAlertRule(ctx context.Context, rule *AlertRule) error {
	chJSON, err := marshalStringSlice(rule.ChannelIDs)
	if err != nil {
		return err
	}
	res, err := s.exec(ctx, `
		UPDATE alert_rules
		SET name = ?, event_type = ?, scope_type = ?, scope_id = ?, channel_ids_json = ?,
		    enabled = ?, description = ?, updated_at = ?
		WHERE id = ?
	`, rule.Name, rule.EventType, rule.ScopeType, rule.ScopeID, chJSON,
		boolToInt(rule.Enabled), rule.Description, rule.UpdatedAt, rule.ID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *sqlStore) DeleteAlertRule(ctx context.Context, id string) error {
	res, err := s.exec(ctx, `DELETE FROM alert_rules WHERE id = ?`, id)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func scanAlertRule(r rowScanner) (*AlertRule, error) {
	var rule AlertRule
	var chText string
	var enabledInt int
	if err := r.Scan(
		&rule.ID, &rule.Name, &rule.EventType, &rule.ScopeType, &rule.ScopeID,
		&chText, &enabledInt, &rule.Description, &rule.CreatedAt, &rule.UpdatedAt,
	); err != nil {
		return nil, err
	}
	rule.ChannelIDs = unmarshalStringSlice(chText)
	rule.Enabled = enabledInt != 0
	return &rule, nil
}

// --- Alert Silences ---

func (s *sqlStore) ListAlertSilences(ctx context.Context, activeAtMs int64) ([]AlertSilence, error) {
	var (
		rows *sql.Rows
		err  error
	)
	if activeAtMs > 0 {
		rows, err = s.query(ctx, `
			SELECT id, name, event_type, scope_type, scope_id, starts_at, ends_at, reason, created_by, created_at
			FROM alert_silences
			WHERE starts_at <= ? AND ends_at >= ?
			ORDER BY ends_at ASC
		`, activeAtMs, activeAtMs)
	} else {
		rows, err = s.query(ctx, `
			SELECT id, name, event_type, scope_type, scope_id, starts_at, ends_at, reason, created_by, created_at
			FROM alert_silences
			ORDER BY created_at DESC
		`)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []AlertSilence{}
	for rows.Next() {
		var sil AlertSilence
		if err := rows.Scan(
			&sil.ID, &sil.Name, &sil.EventType, &sil.ScopeType, &sil.ScopeID,
			&sil.StartsAt, &sil.EndsAt, &sil.Reason, &sil.CreatedBy, &sil.CreatedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, sil)
	}
	return out, rows.Err()
}

func (s *sqlStore) CreateAlertSilence(ctx context.Context, sil *AlertSilence) error {
	_, err := s.exec(ctx, `
		INSERT INTO alert_silences (
			id, name, event_type, scope_type, scope_id, starts_at, ends_at, reason, created_by, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, sil.ID, sil.Name, sil.EventType, sil.ScopeType, sil.ScopeID,
		sil.StartsAt, sil.EndsAt, sil.Reason, sil.CreatedBy, sil.CreatedAt)
	return err
}

func (s *sqlStore) DeleteAlertSilence(ctx context.Context, id string) error {
	res, err := s.exec(ctx, `DELETE FROM alert_silences WHERE id = ?`, id)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// --- Alert Events ---

func (s *sqlStore) GetOpenAlertEventByKey(ctx context.Context, eventKey string) (*AlertEvent, error) {
	row := s.queryRow(ctx, `
		SELECT id, event_key, event_type, severity, status, source_id, collection_id, execution_id,
		       title, message, payload_json, occurrence_count, first_seen_at, last_seen_at, resolved_at
		FROM alert_events
		WHERE event_key = ? AND status = ?
		ORDER BY last_seen_at DESC
		LIMIT 1
	`, eventKey, AlertStatusOpen)
	ev, err := scanAlertEvent(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return ev, err
}

func (s *sqlStore) GetAlertEvent(ctx context.Context, id string) (*AlertEvent, error) {
	row := s.queryRow(ctx, `
		SELECT id, event_key, event_type, severity, status, source_id, collection_id, execution_id,
		       title, message, payload_json, occurrence_count, first_seen_at, last_seen_at, resolved_at
		FROM alert_events WHERE id = ?
	`, id)
	ev, err := scanAlertEvent(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return ev, err
}

func (s *sqlStore) CreateAlertEvent(ctx context.Context, ev *AlertEvent) error {
	_, err := s.exec(ctx, `
		INSERT INTO alert_events (
			id, event_key, event_type, severity, status, source_id, collection_id, execution_id,
			title, message, payload_json, occurrence_count, first_seen_at, last_seen_at, resolved_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, ev.ID, ev.EventKey, ev.EventType, ev.Severity, ev.Status, ev.SourceID, ev.CollectionID, ev.ExecutionID,
		ev.Title, ev.Message, normalizeJSON(ev.Payload), ev.OccurrenceCount, ev.FirstSeenAt, ev.LastSeenAt, ev.ResolvedAt)
	return err
}

func (s *sqlStore) UpdateAlertEvent(ctx context.Context, ev *AlertEvent) error {
	res, err := s.exec(ctx, `
		UPDATE alert_events
		SET severity = ?, status = ?, execution_id = ?, title = ?, message = ?,
		    payload_json = ?, occurrence_count = ?, last_seen_at = ?, resolved_at = ?
		WHERE id = ?
	`, ev.Severity, ev.Status, ev.ExecutionID, ev.Title, ev.Message,
		normalizeJSON(ev.Payload), ev.OccurrenceCount, ev.LastSeenAt, ev.ResolvedAt, ev.ID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *sqlStore) ListAlertEvents(ctx context.Context, status, eventType string, limit int) ([]AlertEvent, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	items, _, err := s.listAlertEvents(ctx, status, eventType, limit, 0, false)
	return items, err
}

// ListAlertEventsPage returns one 0-based page of alert events ordered
// deterministically by (last_seen_at DESC, id DESC) together with total count.
func (s *sqlStore) ListAlertEventsPage(ctx context.Context, status, eventType string, page, pageSize int) ([]AlertEvent, int64, error) {
	if page < 0 {
		page = 0
	}
	if pageSize <= 0 {
		pageSize = 20
	}
	if pageSize > 200 {
		pageSize = 200
	}
	return s.listAlertEvents(ctx, status, eventType, pageSize, int64(page)*int64(pageSize), true)
}

func (s *sqlStore) listAlertEvents(ctx context.Context, status, eventType string, limit int, offset int64, withCount bool) ([]AlertEvent, int64, error) {
	var conds []string
	var args []any
	if v := strings.ToUpper(strings.TrimSpace(status)); v != "" {
		conds = append(conds, "status = ?")
		args = append(args, v)
	}
	if v := strings.ToUpper(strings.TrimSpace(eventType)); v != "" {
		conds = append(conds, "event_type = ?")
		args = append(args, v)
	}
	where := ""
	if len(conds) > 0 {
		where = " WHERE " + strings.Join(conds, " AND ")
	}
	var total int64
	if withCount {
		if err := s.queryRow(ctx, `SELECT COUNT(*) FROM alert_events`+where, args...).Scan(&total); err != nil {
			return nil, 0, err
		}
		if total == 0 || offset >= total {
			return []AlertEvent{}, total, nil
		}
	}
	q := `
		SELECT id, event_key, event_type, severity, status, source_id, collection_id, execution_id,
		       title, message, payload_json, occurrence_count, first_seen_at, last_seen_at, resolved_at
		FROM alert_events` + where + ` ORDER BY last_seen_at DESC, id DESC LIMIT ? OFFSET ?`
	queryArgs := append(append([]any(nil), args...), limit, offset)
	rows, err := s.query(ctx, q, queryArgs...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	out := []AlertEvent{}
	for rows.Next() {
		ev, err := scanAlertEvent(rows)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, *ev)
	}
	return out, total, rows.Err()
}

func scanAlertEvent(r rowScanner) (*AlertEvent, error) {
	var ev AlertEvent
	var payloadText string
	if err := r.Scan(
		&ev.ID, &ev.EventKey, &ev.EventType, &ev.Severity, &ev.Status,
		&ev.SourceID, &ev.CollectionID, &ev.ExecutionID,
		&ev.Title, &ev.Message, &payloadText, &ev.OccurrenceCount,
		&ev.FirstSeenAt, &ev.LastSeenAt, &ev.ResolvedAt,
	); err != nil {
		return nil, err
	}
	ev.Payload = json.RawMessage(payloadText)
	return &ev, nil
}

// --- Alert Deliveries ---

func (s *sqlStore) CreateAlertDelivery(ctx context.Context, d *AlertDelivery) error {
	_, err := s.exec(ctx, `
		INSERT INTO alert_deliveries (
			id, event_id, channel_id, channel_name, channel_type, status,
			attempts, max_attempts, next_retry_at, response_code, response_body,
			error_message, created_at, updated_at, sent_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, d.ID, d.EventID, d.ChannelID, d.ChannelName, d.ChannelType, d.Status,
		d.Attempts, d.MaxAttempts, d.NextRetryAt, d.ResponseCode, d.ResponseBody,
		d.ErrorMessage, d.CreatedAt, d.UpdatedAt, d.SentAt)
	return err
}

func (s *sqlStore) UpdateAlertDelivery(ctx context.Context, d *AlertDelivery) error {
	res, err := s.exec(ctx, `
		UPDATE alert_deliveries
		SET status = ?, attempts = ?, next_retry_at = ?, response_code = ?,
		    response_body = ?, error_message = ?, updated_at = ?, sent_at = ?
		WHERE id = ?
	`, d.Status, d.Attempts, d.NextRetryAt, d.ResponseCode,
		d.ResponseBody, d.ErrorMessage, d.UpdatedAt, d.SentAt, d.ID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *sqlStore) GetAlertDelivery(ctx context.Context, id string) (*AlertDelivery, error) {
	row := s.queryRow(ctx, `
		SELECT id, event_id, channel_id, channel_name, channel_type, status,
		       attempts, max_attempts, next_retry_at, response_code, response_body,
		       error_message, created_at, updated_at, sent_at
		FROM alert_deliveries WHERE id = ?
	`, id)
	d, err := scanAlertDelivery(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return d, err
}

func (s *sqlStore) ListAlertDeliveries(ctx context.Context, eventID, status string, limit int) ([]AlertDelivery, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	items, _, err := s.listAlertDeliveries(ctx, eventID, status, limit, 0, false)
	return items, err
}

// ListAlertDeliveriesPage returns one 0-based page of alert deliveries ordered
// deterministically by (created_at DESC, id DESC) together with total count.
func (s *sqlStore) ListAlertDeliveriesPage(ctx context.Context, eventID, status string, page, pageSize int) ([]AlertDelivery, int64, error) {
	if page < 0 {
		page = 0
	}
	if pageSize <= 0 {
		pageSize = 20
	}
	if pageSize > 200 {
		pageSize = 200
	}
	return s.listAlertDeliveries(ctx, eventID, status, pageSize, int64(page)*int64(pageSize), true)
}

func (s *sqlStore) listAlertDeliveries(ctx context.Context, eventID, status string, limit int, offset int64, withCount bool) ([]AlertDelivery, int64, error) {
	var conds []string
	var args []any
	if v := strings.TrimSpace(eventID); v != "" {
		conds = append(conds, "event_id = ?")
		args = append(args, v)
	}
	if v := strings.ToUpper(strings.TrimSpace(status)); v != "" {
		conds = append(conds, "status = ?")
		args = append(args, v)
	}
	where := ""
	if len(conds) > 0 {
		where = " WHERE " + strings.Join(conds, " AND ")
	}
	var total int64
	if withCount {
		if err := s.queryRow(ctx, `SELECT COUNT(*) FROM alert_deliveries`+where, args...).Scan(&total); err != nil {
			return nil, 0, err
		}
		if total == 0 || offset >= total {
			return []AlertDelivery{}, total, nil
		}
	}
	q := `
		SELECT id, event_id, channel_id, channel_name, channel_type, status,
		       attempts, max_attempts, next_retry_at, response_code, response_body,
		       error_message, created_at, updated_at, sent_at
		FROM alert_deliveries` + where + ` ORDER BY created_at DESC, id DESC LIMIT ? OFFSET ?`
	queryArgs := append(append([]any(nil), args...), limit, offset)
	rows, err := s.query(ctx, q, queryArgs...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	out := []AlertDelivery{}
	for rows.Next() {
		d, err := scanAlertDelivery(rows)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, *d)
	}
	return out, total, rows.Err()
}

func (s *sqlStore) ListDueAlertDeliveries(ctx context.Context, nowMs int64, limit int) ([]AlertDelivery, error) {
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	rows, err := s.query(ctx, `
		SELECT id, event_id, channel_id, channel_name, channel_type, status,
		       attempts, max_attempts, next_retry_at, response_code, response_body,
		       error_message, created_at, updated_at, sent_at
		FROM alert_deliveries
		WHERE status = ? AND attempts < max_attempts AND next_retry_at > 0 AND next_retry_at <= ?
		ORDER BY next_retry_at ASC
		LIMIT ?
	`, DeliveryStatusPending, nowMs, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []AlertDelivery{}
	for rows.Next() {
		d, err := scanAlertDelivery(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *d)
	}
	return out, rows.Err()
}

func scanAlertDelivery(r rowScanner) (*AlertDelivery, error) {
	var d AlertDelivery
	if err := r.Scan(
		&d.ID, &d.EventID, &d.ChannelID, &d.ChannelName, &d.ChannelType, &d.Status,
		&d.Attempts, &d.MaxAttempts, &d.NextRetryAt, &d.ResponseCode, &d.ResponseBody,
		&d.ErrorMessage, &d.CreatedAt, &d.UpdatedAt, &d.SentAt,
	); err != nil {
		return nil, err
	}
	return &d, nil
}

// --- Users, Source Grants & Audit ---

func (s *sqlStore) CountUsers(ctx context.Context) (int64, error) {
	var n int64
	err := s.queryRow(ctx, `SELECT COUNT(*) FROM users`).Scan(&n)
	return n, err
}

func (s *sqlStore) ListUsers(ctx context.Context) ([]User, error) {
	rows, err := s.query(ctx, `
		SELECT id, username, password_hash, role, display_name, email, remark, enabled,
		       auth_version, must_change_password,
		       created_at, updated_at, last_login_at, password_changed_at
		FROM users
		ORDER BY username ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []User{}
	for rows.Next() {
		u, err := scanUser(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *u)
	}
	return out, rows.Err()
}

func (s *sqlStore) GetUser(ctx context.Context, id string) (*User, error) {
	row := s.queryRow(ctx, `
		SELECT id, username, password_hash, role, display_name, email, remark, enabled,
		       auth_version, must_change_password,
		       created_at, updated_at, last_login_at, password_changed_at
		FROM users WHERE id = ?
	`, id)
	u, err := scanUser(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return u, err
}

func (s *sqlStore) GetUserByUsername(ctx context.Context, username string) (*User, error) {
	row := s.queryRow(ctx, `
		SELECT id, username, password_hash, role, display_name, email, remark, enabled,
		       auth_version, must_change_password,
		       created_at, updated_at, last_login_at, password_changed_at
		FROM users WHERE username = ?
	`, username)
	u, err := scanUser(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return u, err
}

func (s *sqlStore) CreateUser(ctx context.Context, u *User) error {
	_, err := s.exec(ctx, `
		INSERT INTO users (
			id, username, password_hash, role, display_name, email, remark, enabled,
			auth_version, must_change_password,
			created_at, updated_at, last_login_at, password_changed_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, u.ID, u.Username, u.PasswordHash, u.Role, u.DisplayName, u.Email, u.Remark,
		boolToInt(u.Enabled), u.AuthVersion, boolToInt(u.MustChangePassword),
		u.CreatedAt, u.UpdatedAt, u.LastLoginAt, u.PasswordChangedAt)
	return err
}

func (s *sqlStore) UpdateUser(ctx context.Context, u *User) error {
	// Intentionally updates only profile/role/enabled fields so concurrent
	// password rotations, must_change_password flags, login timestamps, or
	// auth_version bumps cannot be rolled back by stale structs.
	res, err := s.exec(ctx, `
		UPDATE users
		SET role = ?, display_name = ?, email = ?, remark = ?,
		    enabled = ?, updated_at = ?
		WHERE id = ?
	`, u.Role, u.DisplayName, u.Email, u.Remark,
		boolToInt(u.Enabled), u.UpdatedAt, u.ID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *sqlStore) MarkUserLastLogin(ctx context.Context, id string, lastLoginAtMs int64) error {
	res, err := s.exec(ctx, `
		UPDATE users SET last_login_at = ? WHERE id = ?
	`, lastLoginAtMs, id)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *sqlStore) SetUserMustChangePassword(ctx context.Context, id string, required bool, updatedAtMs int64) error {
	res, err := s.exec(ctx, `
		UPDATE users SET must_change_password = ?, updated_at = ? WHERE id = ?
	`, boolToInt(required), updatedAtMs, id)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *sqlStore) RotateUserPassword(ctx context.Context, id, passwordHash string, changedAtMs int64, mustChange bool) (int, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()
	res, err := tx.ExecContext(ctx, s.rebind(`
		UPDATE users
		SET password_hash = ?, password_changed_at = ?, must_change_password = ?,
		    updated_at = ?, auth_version = auth_version + 1
		WHERE id = ?
	`), passwordHash, changedAtMs, boolToInt(mustChange), changedAtMs, id)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return 0, ErrNotFound
	}
	var nextVersion int
	if err := tx.QueryRowContext(ctx, s.rebind(`SELECT auth_version FROM users WHERE id = ?`), id).Scan(&nextVersion); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return nextVersion, nil
}

func (s *sqlStore) BumpUserAuthVersion(ctx context.Context, id string) (int, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()
	res, err := tx.ExecContext(ctx, s.rebind(`
		UPDATE users SET auth_version = auth_version + 1 WHERE id = ?
	`), id)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return 0, ErrNotFound
	}
	var nextVersion int
	if err := tx.QueryRowContext(ctx, s.rebind(`SELECT auth_version FROM users WHERE id = ?`), id).Scan(&nextVersion); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return nextVersion, nil
}

func (s *sqlStore) RevokeToken(ctx context.Context, jti string, expiresAtSec, revokedAtMs int64) error {
	jti = strings.TrimSpace(jti)
	if jti == "" {
		return nil
	}
	_, err := s.exec(ctx, `
		INSERT INTO revoked_tokens (jti, expires_at, revoked_at)
		VALUES (?, ?, ?)
		ON CONFLICT (jti) DO UPDATE SET expires_at = excluded.expires_at, revoked_at = excluded.revoked_at
	`, jti, expiresAtSec, revokedAtMs)
	return err
}

func (s *sqlStore) ListActiveRevokedTokens(ctx context.Context, nowSec int64) (map[string]int64, error) {
	rows, err := s.query(ctx, `
		SELECT jti, expires_at FROM revoked_tokens WHERE expires_at >= ?
	`, nowSec)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]int64)
	for rows.Next() {
		var jti string
		var exp int64
		if err := rows.Scan(&jti, &exp); err != nil {
			return nil, err
		}
		out[jti] = exp
	}
	return out, rows.Err()
}

func (s *sqlStore) CleanupExpiredRevokedTokens(ctx context.Context, nowSec int64) (int64, error) {
	res, err := s.exec(ctx, `DELETE FROM revoked_tokens WHERE expires_at < ?`, nowSec)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (s *sqlStore) DeleteUser(ctx context.Context, id string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, s.rebind(`DELETE FROM source_grants WHERE user_id = ?`), id); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, s.rebind(`DELETE FROM users WHERE id = ?`), id)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return tx.Commit()
}

func scanUser(r rowScanner) (*User, error) {
	var u User
	var enabledInt int
	var mustChangeInt int
	if err := r.Scan(
		&u.ID, &u.Username, &u.PasswordHash, &u.Role, &u.DisplayName, &u.Email, &u.Remark,
		&enabledInt, &u.AuthVersion, &mustChangeInt,
		&u.CreatedAt, &u.UpdatedAt, &u.LastLoginAt, &u.PasswordChangedAt,
	); err != nil {
		return nil, err
	}
	u.Enabled = enabledInt != 0
	u.MustChangePassword = mustChangeInt != 0
	return &u, nil
}

func (s *sqlStore) ListSourceGrants(ctx context.Context, userID string) ([]SourceGrant, error) {
	rows, err := s.query(ctx, `
		SELECT user_id, source_id, permission, granted_by, created_at
		FROM source_grants
		WHERE user_id = ?
		ORDER BY source_id ASC
	`, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []SourceGrant{}
	for rows.Next() {
		var g SourceGrant
		if err := rows.Scan(&g.UserID, &g.SourceID, &g.Permission, &g.GrantedBy, &g.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

func (s *sqlStore) ReplaceSourceGrants(ctx context.Context, userID string, sourceIDs []string, grantedBy string, nowMs int64) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, s.rebind(`DELETE FROM source_grants WHERE user_id = ?`), userID); err != nil {
		return err
	}
	seen := make(map[string]bool, len(sourceIDs))
	insertSQL := s.rebind(`
		INSERT INTO source_grants (user_id, source_id, permission, granted_by, created_at)
		VALUES (?, ?, ?, ?, ?)
	`)
	for _, sid := range sourceIDs {
		sid = strings.TrimSpace(sid)
		if sid == "" || seen[sid] {
			continue
		}
		seen[sid] = true
		if _, err := tx.ExecContext(ctx, insertSQL, userID, sid, PermissionOperate, grantedBy, nowMs); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *sqlStore) HasSourceGrant(ctx context.Context, userID, sourceID, permission string) (bool, error) {
	var cnt int
	err := s.queryRow(ctx, `
		SELECT COUNT(*) FROM source_grants
		WHERE user_id = ? AND source_id = ? AND permission = ?
	`, userID, sourceID, permission).Scan(&cnt)
	return cnt > 0, err
}

func (s *sqlStore) CreateAuditEvent(ctx context.Context, ev *AuditEvent) error {
	_, err := s.exec(ctx, `
		INSERT INTO audit_events (
			id, actor, actor_role, action, resource_type, resource_id, source_id, outcome, ip, detail_json, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, ev.ID, ev.Actor, ev.ActorRole, ev.Action, ev.ResourceType, ev.ResourceID,
		ev.SourceID, ev.Outcome, ev.IP, normalizeJSON(ev.Detail), ev.CreatedAt)
	return err
}

func (s *sqlStore) ListAuditEvents(ctx context.Context, filter AuditFilter) ([]AuditEvent, error) {
	limit := filter.Limit
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	items, _, err := s.listAuditEvents(ctx, filter, limit, 0, false)
	return items, err
}

// ListAuditEventsPage returns one 0-based page of audit events ordered
// deterministically by (created_at DESC, id DESC) together with total count.
func (s *sqlStore) ListAuditEventsPage(ctx context.Context, filter AuditFilter, page, pageSize int) ([]AuditEvent, int64, error) {
	if page < 0 {
		page = 0
	}
	if pageSize <= 0 {
		pageSize = 20
	}
	if pageSize > 200 {
		pageSize = 200
	}
	return s.listAuditEvents(ctx, filter, pageSize, int64(page)*int64(pageSize), true)
}

func (s *sqlStore) listAuditEvents(ctx context.Context, filter AuditFilter, limit int, offset int64, withCount bool) ([]AuditEvent, int64, error) {
	var conds []string
	var args []any
	if v := strings.TrimSpace(filter.Actor); v != "" {
		conds = append(conds, "actor = ?")
		args = append(args, v)
	}
	if v := strings.TrimSpace(filter.Action); v != "" {
		conds = append(conds, "action = ?")
		args = append(args, v)
	}
	if v := strings.TrimSpace(filter.ResourceType); v != "" {
		conds = append(conds, "resource_type = ?")
		args = append(args, v)
	}
	if v := strings.ToUpper(strings.TrimSpace(filter.Outcome)); v != "" {
		conds = append(conds, "outcome = ?")
		args = append(args, v)
	}
	if filter.SinceMs > 0 {
		conds = append(conds, "created_at >= ?")
		args = append(args, filter.SinceMs)
	}
	where := ""
	if len(conds) > 0 {
		where = " WHERE " + strings.Join(conds, " AND ")
	}
	var total int64
	if withCount {
		if err := s.queryRow(ctx, `SELECT COUNT(*) FROM audit_events`+where, args...).Scan(&total); err != nil {
			return nil, 0, err
		}
		if total == 0 || offset >= total {
			return []AuditEvent{}, total, nil
		}
	}
	q := `
		SELECT id, actor, actor_role, action, resource_type, resource_id, source_id, outcome, ip, detail_json, created_at
		FROM audit_events` + where + ` ORDER BY created_at DESC, id DESC LIMIT ? OFFSET ?`
	queryArgs := append(append([]any(nil), args...), limit, offset)
	rows, err := s.query(ctx, q, queryArgs...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	out := []AuditEvent{}
	for rows.Next() {
		var ev AuditEvent
		var detailText string
		if err := rows.Scan(
			&ev.ID, &ev.Actor, &ev.ActorRole, &ev.Action, &ev.ResourceType,
			&ev.ResourceID, &ev.SourceID, &ev.Outcome, &ev.IP, &detailText, &ev.CreatedAt,
		); err != nil {
			return nil, 0, err
		}
		ev.Detail = json.RawMessage(detailText)
		out = append(out, ev)
	}
	return out, total, rows.Err()
}
