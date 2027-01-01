package store

import (
	"context"
	"fmt"
	"strings"
)

// InsightAck suppresses a single anomaly type for a collection until a business
// date (inclusive). Once expiresOn is strictly before the current business date
// the anomaly resurfaces automatically without needing a background sweep.
type InsightAck struct {
	CollectionID string `json:"collectionId"`
	AnomalyType  string `json:"anomalyType"`
	Reason       string `json:"reason,omitempty"`
	ExpiresOn    string `json:"expiresOn"` // YYYY-MM-DD (inclusive)
	CreatedBy    string `json:"createdBy,omitempty"`
	CreatedAt    int64  `json:"createdAt"`
}

// InsightStore groups persistence for data-insight acknowledgements.
type InsightStore interface {
	ListInsightAcks(ctx context.Context, activeBizDate string) ([]InsightAck, error)
	UpsertInsightAck(ctx context.Context, ack *InsightAck) error
	DeleteInsightAck(ctx context.Context, collectionID, anomalyType string) error
}

func (s *sqlStore) migrateInsight() error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS insight_acks (
			collection_id TEXT NOT NULL,
			anomaly_type TEXT NOT NULL,
			reason TEXT NOT NULL DEFAULT '',
			expires_on TEXT NOT NULL,
			created_by TEXT NOT NULL DEFAULT '',
			created_at BIGINT NOT NULL,
			PRIMARY KEY (collection_id, anomaly_type)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_insight_acks_expires ON insight_acks(expires_on);`,
	}
	for _, stmt := range stmts {
		if _, err := s.db.Exec(stmt); err != nil {
			return fmt.Errorf("migrate insight schema: %w", err)
		}
	}
	return nil
}

// ListSucceededExecutionStatsByBizDate returns succeeded collection executions
// whose business date lies within [fromBizDate, toBizDate], ordered so the
// first row seen for a (collection_id, biz_date) pair is the latest attempt.
func (s *sqlStore) ListSucceededExecutionStatsByBizDate(ctx context.Context, fromBizDate, toBizDate string) ([]ExecutionStatRow, error) {
	rows, err := s.query(ctx, `
		SELECT id, collection_id, job_name, biz_date, status,
		       total_rows, failed_rows, total_bytes, created_at, started_at, finished_at
		FROM executions
		WHERE status = 'succeeded'
		  AND collection_id <> ''
		  AND biz_date >= ?
		  AND biz_date <= ?
		ORDER BY biz_date ASC, finished_at DESC, created_at DESC
	`, fromBizDate, toBizDate)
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

func (s *sqlStore) ListInsightAcks(ctx context.Context, activeBizDate string) ([]InsightAck, error) {
	var (
		query string
		args  []any
	)
	biz := strings.TrimSpace(activeBizDate)
	if biz != "" {
		query = `
			SELECT collection_id, anomaly_type, reason, expires_on, created_by, created_at
			FROM insight_acks
			WHERE expires_on >= ?
			ORDER BY expires_on ASC, created_at DESC
		`
		args = append(args, biz)
	} else {
		query = `
			SELECT collection_id, anomaly_type, reason, expires_on, created_by, created_at
			FROM insight_acks
			ORDER BY expires_on DESC, created_at DESC
		`
	}
	rows, err := s.query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []InsightAck{}
	for rows.Next() {
		var a InsightAck
		if err := rows.Scan(&a.CollectionID, &a.AnomalyType, &a.Reason, &a.ExpiresOn, &a.CreatedBy, &a.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (s *sqlStore) UpsertInsightAck(ctx context.Context, ack *InsightAck) error {
	_, err := s.exec(ctx, `
		INSERT INTO insight_acks (collection_id, anomaly_type, reason, expires_on, created_by, created_at)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT (collection_id, anomaly_type) DO UPDATE SET
			reason = excluded.reason,
			expires_on = excluded.expires_on,
			created_by = excluded.created_by,
			created_at = excluded.created_at
	`, ack.CollectionID, ack.AnomalyType, ack.Reason, ack.ExpiresOn, ack.CreatedBy, ack.CreatedAt)
	return err
}

func (s *sqlStore) DeleteInsightAck(ctx context.Context, collectionID, anomalyType string) error {
	res, err := s.exec(ctx, `
		DELETE FROM insight_acks WHERE collection_id = ? AND anomaly_type = ?
	`, collectionID, anomalyType)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err == nil && n == 0 {
		return ErrNotFound
	}
	return nil
}
