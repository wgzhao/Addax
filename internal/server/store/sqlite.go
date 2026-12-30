package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	_ "modernc.org/sqlite"
)

// SQLiteStore implements Store using pure-Go modernc.org/sqlite in WAL mode
// with single-writer connection serialization.
type SQLiteStore struct {
	db *sql.DB
}

// OpenSQLite opens (or creates) a SQLite database at path, enables WAL mode,
// and applies schema migrations.
func OpenSQLite(path string) (*SQLiteStore, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("sqlite path is required")
	}
	if path != ":memory:" && !strings.HasPrefix(path, "file:") {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return nil, fmt.Errorf("create sqlite parent dir: %w", err)
		}
	}

	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %q: %w", path, err)
	}
	// Single connection serializes writes cleanly and eliminates SQLITE_BUSY
	// contention while keeping reads fast under WAL.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	pragmas := []string{
		"PRAGMA journal_mode=WAL;",
		"PRAGMA busy_timeout=5000;",
		"PRAGMA foreign_keys=ON;",
		"PRAGMA synchronous=NORMAL;",
	}
	for _, p := range pragmas {
		if _, err := db.Exec(p); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("apply sqlite pragma %q: %w", p, err)
		}
	}

	s := &SQLiteStore{db: db}
	if err := s.migrate(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

// Close closes the underlying database handle.
func (s *SQLiteStore) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *SQLiteStore) migrate() error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS datasources (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL UNIQUE,
			plugin TEXT NOT NULL,
			kind TEXT NOT NULL,
			config_json TEXT NOT NULL,
			worker_labels_json TEXT NOT NULL DEFAULT '{}',
			description TEXT NOT NULL DEFAULT '',
			created_at INTEGER NOT NULL,
			updated_at INTEGER NOT NULL
		);`,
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
			created_at INTEGER NOT NULL,
			updated_at INTEGER NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS executions (
			id TEXT PRIMARY KEY,
			job_id TEXT NOT NULL,
			job_name TEXT NOT NULL,
			status TEXT NOT NULL,
			worker_id TEXT NOT NULL DEFAULT '',
			job_snapshot_json TEXT NOT NULL DEFAULT '{}',
			exit_code INTEGER NOT NULL DEFAULT 0,
			error_message TEXT NOT NULL DEFAULT '',
			total_rows INTEGER NOT NULL DEFAULT 0,
			failed_rows INTEGER NOT NULL DEFAULT 0,
			total_bytes INTEGER NOT NULL DEFAULT 0,
			splits_done INTEGER NOT NULL DEFAULT 0,
			splits_total INTEGER NOT NULL DEFAULT 0,
			rows_per_sec REAL NOT NULL DEFAULT 0,
			mb_per_sec REAL NOT NULL DEFAULT 0,
			last_log_seq INTEGER NOT NULL DEFAULT 0,
			created_at INTEGER NOT NULL,
			started_at INTEGER NOT NULL DEFAULT 0,
			finished_at INTEGER NOT NULL DEFAULT 0
		);`,
		`CREATE INDEX IF NOT EXISTS idx_executions_job_created ON executions(job_id, created_at DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_executions_created ON executions(created_at DESC);`,
		`CREATE TABLE IF NOT EXISTS execution_logs (
			execution_id TEXT NOT NULL,
			seq INTEGER NOT NULL,
			stream TEXT NOT NULL,
			data TEXT NOT NULL,
			timestamp INTEGER NOT NULL,
			PRIMARY KEY (execution_id, seq)
		);`,
	}
	for _, stmt := range stmts {
		if _, err := s.db.Exec(stmt); err != nil {
			return fmt.Errorf("migrate sqlite schema: %w", err)
		}
	}
	return nil
}

// --- DataSources ---

func (s *SQLiteStore) ListDataSources(ctx context.Context) ([]DataSource, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, name, plugin, kind, config_json, worker_labels_json, description, created_at, updated_at
		FROM datasources
		ORDER BY updated_at DESC, name ASC
	`)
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
		out = append(out, *ds)
	}
	return out, rows.Err()
}

func (s *SQLiteStore) GetDataSource(ctx context.Context, id string) (*DataSource, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT id, name, plugin, kind, config_json, worker_labels_json, description, created_at, updated_at
		FROM datasources WHERE id = ?
	`, id)
	ds, err := scanDataSource(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return ds, err
}

func (s *SQLiteStore) CreateDataSource(ctx context.Context, ds *DataSource) error {
	labelsJSON, err := marshalLabels(ds.WorkerLabels)
	if err != nil {
		return err
	}
	cfgJSON := normalizeJSON(ds.Config)
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO datasources (id, name, plugin, kind, config_json, worker_labels_json, description, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, ds.ID, ds.Name, ds.Plugin, ds.Kind, cfgJSON, labelsJSON, ds.Description, ds.CreatedAt, ds.UpdatedAt)
	return err
}

func (s *SQLiteStore) UpdateDataSource(ctx context.Context, ds *DataSource) error {
	labelsJSON, err := marshalLabels(ds.WorkerLabels)
	if err != nil {
		return err
	}
	cfgJSON := normalizeJSON(ds.Config)
	res, err := s.db.ExecContext(ctx, `
		UPDATE datasources
		SET name = ?, plugin = ?, kind = ?, config_json = ?, worker_labels_json = ?, description = ?, updated_at = ?
		WHERE id = ?
	`, ds.Name, ds.Plugin, ds.Kind, cfgJSON, labelsJSON, ds.Description, ds.UpdatedAt, ds.ID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *SQLiteStore) DeleteDataSource(ctx context.Context, id string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM datasources WHERE id = ?`, id)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// --- Jobs ---

func (s *SQLiteStore) ListJobs(ctx context.Context) ([]Job, error) {
	rows, err := s.db.QueryContext(ctx, `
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

func (s *SQLiteStore) GetJob(ctx context.Context, id string) (*Job, error) {
	row := s.db.QueryRowContext(ctx, `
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

func (s *SQLiteStore) CreateJob(ctx context.Context, job *Job) error {
	labelsJSON, err := marshalLabels(job.WorkerLabels)
	if err != nil {
		return err
	}
	cfgJSON := normalizeJSON(job.Config)
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO jobs (id, name, description, reader_source_id, writer_source_id, reader_plugin, writer_plugin,
		                  config_json, worker_labels_json, timeout_sec, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, job.ID, job.Name, job.Description, job.ReaderSourceID, job.WriterSourceID, job.ReaderPlugin, job.WriterPlugin,
		cfgJSON, labelsJSON, job.TimeoutSec, job.CreatedAt, job.UpdatedAt)
	return err
}

func (s *SQLiteStore) UpdateJob(ctx context.Context, job *Job) error {
	labelsJSON, err := marshalLabels(job.WorkerLabels)
	if err != nil {
		return err
	}
	cfgJSON := normalizeJSON(job.Config)
	res, err := s.db.ExecContext(ctx, `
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

func (s *SQLiteStore) DeleteJob(ctx context.Context, id string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM jobs WHERE id = ?`, id)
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

func (s *SQLiteStore) ListExecutions(ctx context.Context, jobID string, limit int) ([]Execution, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	var (
		rows *sql.Rows
		err  error
	)
	if strings.TrimSpace(jobID) != "" {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, job_id, job_name, status, worker_id, job_snapshot_json, exit_code, error_message,
			       total_rows, failed_rows, total_bytes, splits_done, splits_total, rows_per_sec, mb_per_sec,
			       last_log_seq, created_at, started_at, finished_at
			FROM executions
			WHERE job_id = ?
			ORDER BY created_at DESC
			LIMIT ?
		`, jobID, limit)
	} else {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, job_id, job_name, status, worker_id, job_snapshot_json, exit_code, error_message,
			       total_rows, failed_rows, total_bytes, splits_done, splits_total, rows_per_sec, mb_per_sec,
			       last_log_seq, created_at, started_at, finished_at
			FROM executions
			ORDER BY created_at DESC
			LIMIT ?
		`, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []Execution{}
	for rows.Next() {
		ex, err := scanExecution(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *ex)
	}
	return out, rows.Err()
}

func (s *SQLiteStore) GetExecution(ctx context.Context, id string) (*Execution, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT id, job_id, job_name, status, worker_id, job_snapshot_json, exit_code, error_message,
		       total_rows, failed_rows, total_bytes, splits_done, splits_total, rows_per_sec, mb_per_sec,
		       last_log_seq, created_at, started_at, finished_at
		FROM executions WHERE id = ?
	`, id)
	ex, err := scanExecution(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return ex, err
}

func (s *SQLiteStore) CreateExecution(ctx context.Context, ex *Execution) error {
	snapJSON := normalizeJSON(ex.JobSnapshot)
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO executions (
			id, job_id, job_name, status, worker_id, job_snapshot_json, exit_code, error_message,
			total_rows, failed_rows, total_bytes, splits_done, splits_total, rows_per_sec, mb_per_sec,
			last_log_seq, created_at, started_at, finished_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, ex.ID, ex.JobID, ex.JobName, ex.Status, ex.WorkerID, snapJSON, ex.ExitCode, ex.ErrorMessage,
		ex.TotalRows, ex.FailedRows, ex.TotalBytes, ex.SplitsDone, ex.SplitsTotal, ex.RowsPerSec, ex.MBPerSec,
		ex.LastLogSeq, ex.CreatedAt, ex.StartedAt, ex.FinishedAt)
	return err
}

func (s *SQLiteStore) UpdateExecution(ctx context.Context, ex *Execution) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE executions
		SET status = ?, worker_id = ?, exit_code = ?, error_message = ?,
		    total_rows = ?, failed_rows = ?, total_bytes = ?, splits_done = ?, splits_total = ?,
		    rows_per_sec = ?, mb_per_sec = ?, last_log_seq = ?, started_at = ?, finished_at = ?
		WHERE id = ?
	`, ex.Status, ex.WorkerID, ex.ExitCode, ex.ErrorMessage,
		ex.TotalRows, ex.FailedRows, ex.TotalBytes, ex.SplitsDone, ex.SplitsTotal,
		ex.RowsPerSec, ex.MBPerSec, ex.LastLogSeq, ex.StartedAt, ex.FinishedAt, ex.ID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// --- Execution Logs ---

func (s *SQLiteStore) AppendLog(ctx context.Context, entry LogEntry) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT OR IGNORE INTO execution_logs (execution_id, seq, stream, data, timestamp)
		VALUES (?, ?, ?, ?, ?)
	`, entry.ExecutionID, entry.Seq, entry.Stream, entry.Data, entry.Timestamp)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `
		UPDATE executions SET last_log_seq = MAX(last_log_seq, ?) WHERE id = ?
	`, entry.Seq, entry.ExecutionID)
	return err
}

func (s *SQLiteStore) ListLogs(ctx context.Context, executionID string, afterSeq int64, limit int) ([]LogEntry, error) {
	if limit <= 0 || limit > 5000 {
		limit = 1000
	}
	rows, err := s.db.QueryContext(ctx, `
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

// --- Scan helpers ---

type rowScanner interface {
	Scan(dest ...any) error
}

func scanDataSource(r rowScanner) (*DataSource, error) {
	var (
		ds         DataSource
		cfgText    string
		labelsText string
	)
	if err := r.Scan(&ds.ID, &ds.Name, &ds.Plugin, &ds.Kind, &cfgText, &labelsText, &ds.Description, &ds.CreatedAt, &ds.UpdatedAt); err != nil {
		return nil, err
	}
	ds.Config = json.RawMessage(cfgText)
	ds.WorkerLabels = unmarshalLabels(labelsText)
	return &ds, nil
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
		ex       Execution
		snapText string
	)
	if err := r.Scan(&ex.ID, &ex.JobID, &ex.JobName, &ex.Status, &ex.WorkerID, &snapText, &ex.ExitCode, &ex.ErrorMessage,
		&ex.TotalRows, &ex.FailedRows, &ex.TotalBytes, &ex.SplitsDone, &ex.SplitsTotal, &ex.RowsPerSec, &ex.MBPerSec,
		&ex.LastLogSeq, &ex.CreatedAt, &ex.StartedAt, &ex.FinishedAt); err != nil {
		return nil, err
	}
	ex.JobSnapshot = json.RawMessage(snapText)
	return &ex, nil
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
