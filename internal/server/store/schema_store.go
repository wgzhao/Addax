package store

import (
	"context"
	"strings"
)

// --- Column Mappings ---

func (s *sqlStore) ListColumnMappings(ctx context.Context, collectionID string) ([]ColumnMapping, error) {
	rows, err := s.query(ctx, `
		SELECT collection_id, ordinal_no, source_column, target_column,
		       source_type, canonical_type, target_type, nullable, primary_key,
		       length, precision, scale, comment, source_active, updated_at
		FROM column_mappings
		WHERE collection_id = ?
		ORDER BY ordinal_no ASC, source_column ASC
	`, collectionID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []ColumnMapping{}
	for rows.Next() {
		var (
			m               ColumnMapping
			nullableInt     int
			pkInt           int
			sourceActiveInt int
		)
		if err := rows.Scan(
			&m.CollectionID, &m.OrdinalNo, &m.SourceColumn, &m.TargetColumn,
			&m.SourceType, &m.CanonicalType, &m.TargetType, &nullableInt, &pkInt,
			&m.Length, &m.Precision, &m.Scale, &m.Comment, &sourceActiveInt, &m.UpdatedAt,
		); err != nil {
			return nil, err
		}
		m.Nullable = nullableInt != 0
		m.PrimaryKey = pkInt != 0
		m.SourceActive = sourceActiveInt != 0
		out = append(out, m)
	}
	return out, rows.Err()
}

func (s *sqlStore) ReplaceColumnMappings(ctx context.Context, collectionID string, mappings []ColumnMapping) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, s.rebind(`DELETE FROM column_mappings WHERE collection_id = ?`), collectionID); err != nil {
		return err
	}

	insertSQL := s.rebind(`
		INSERT INTO column_mappings (
			collection_id, ordinal_no, source_column, target_column,
			source_type, canonical_type, target_type, nullable, primary_key,
			length, precision, scale, comment, source_active, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`)
	for i, m := range mappings {
		ord := m.OrdinalNo
		if ord <= 0 {
			ord = i + 1
		}
		if _, err := tx.ExecContext(ctx, insertSQL,
			collectionID, ord, m.SourceColumn, m.TargetColumn,
			m.SourceType, m.CanonicalType, m.TargetType, boolToInt(m.Nullable), boolToInt(m.PrimaryKey),
			m.Length, m.Precision, m.Scale, m.Comment, boolToInt(m.SourceActive), m.UpdatedAt,
		); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// --- Partition Bindings ---

func (s *sqlStore) ListPartitionBindings(ctx context.Context, collectionID string) ([]PartitionBinding, error) {
	rows, err := s.query(ctx, `
		SELECT collection_id, ordinal_no, partition_name, partition_type,
		       value_type, constant_value, date_format, updated_at
		FROM partition_bindings
		WHERE collection_id = ?
		ORDER BY ordinal_no ASC, partition_name ASC
	`, collectionID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []PartitionBinding{}
	for rows.Next() {
		var p PartitionBinding
		if err := rows.Scan(
			&p.CollectionID, &p.OrdinalNo, &p.PartitionName, &p.PartitionType,
			&p.ValueType, &p.ConstantValue, &p.DateFormat, &p.UpdatedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (s *sqlStore) ReplacePartitionBindings(ctx context.Context, collectionID string, bindings []PartitionBinding) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, s.rebind(`DELETE FROM partition_bindings WHERE collection_id = ?`), collectionID); err != nil {
		return err
	}

	insertSQL := s.rebind(`
		INSERT INTO partition_bindings (
			collection_id, ordinal_no, partition_name, partition_type,
			value_type, constant_value, date_format, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
	`)
	for i, p := range bindings {
		ord := p.OrdinalNo
		if ord <= 0 {
			ord = i + 1
		}
		pt := strings.TrimSpace(p.PartitionType)
		if pt == "" {
			pt = "string"
		}
		if _, err := tx.ExecContext(ctx, insertSQL,
			collectionID, ord, p.PartitionName, pt,
			p.ValueType, p.ConstantValue, p.DateFormat, p.UpdatedAt,
		); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// --- Schema Changes ---

func (s *sqlStore) InsertSchemaChanges(ctx context.Context, changes []SchemaChange) error {
	if len(changes) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	insertSQL := s.rebind(`
		INSERT INTO schema_changes (
			id, collection_id, source_schema, source_table, column_name,
			change_type, old_source_type, new_source_type, old_comment, new_comment, detected_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`)
	for _, ch := range changes {
		if _, err := tx.ExecContext(ctx, insertSQL,
			ch.ID, ch.CollectionID, ch.SourceSchema, ch.SourceTable, ch.ColumnName,
			ch.ChangeType, ch.OldSourceType, ch.NewSourceType, ch.OldComment, ch.NewComment, ch.DetectedAt,
		); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *sqlStore) ListSchemaChanges(ctx context.Context, collectionID, changeType string, limit int) ([]SchemaChange, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	items, _, err := s.listSchemaChanges(ctx, collectionID, changeType, limit, 0, false)
	return items, err
}

// ListSchemaChangesPage returns one 0-based page of schema change records
// ordered deterministically by (detected_at DESC, id DESC) together with total count.
func (s *sqlStore) ListSchemaChangesPage(ctx context.Context, collectionID, changeType string, page, pageSize int) ([]SchemaChange, int64, error) {
	if page < 0 {
		page = 0
	}
	if pageSize <= 0 {
		pageSize = 20
	}
	if pageSize > 200 {
		pageSize = 200
	}
	return s.listSchemaChanges(ctx, collectionID, changeType, pageSize, int64(page)*int64(pageSize), true)
}

func (s *sqlStore) listSchemaChanges(ctx context.Context, collectionID, changeType string, limit int, offset int64, withCount bool) ([]SchemaChange, int64, error) {
	var conds []string
	var args []any
	if v := strings.TrimSpace(collectionID); v != "" {
		conds = append(conds, "collection_id = ?")
		args = append(args, v)
	}
	if v := strings.ToUpper(strings.TrimSpace(changeType)); v != "" {
		conds = append(conds, "change_type = ?")
		args = append(args, v)
	}
	where := ""
	if len(conds) > 0 {
		where = " WHERE " + strings.Join(conds, " AND ")
	}

	var total int64
	if withCount {
		if err := s.queryRow(ctx, `SELECT COUNT(*) FROM schema_changes`+where, args...).Scan(&total); err != nil {
			return nil, 0, err
		}
		if total == 0 || offset >= total {
			return []SchemaChange{}, total, nil
		}
	}

	query := `
		SELECT id, collection_id, source_schema, source_table, column_name,
		       change_type, old_source_type, new_source_type, old_comment, new_comment, detected_at
		FROM schema_changes` + where + ` ORDER BY detected_at DESC, id DESC LIMIT ? OFFSET ?`
	queryArgs := append(append([]any(nil), args...), limit, offset)

	rows, err := s.query(ctx, query, queryArgs...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	out := []SchemaChange{}
	for rows.Next() {
		var ch SchemaChange
		if err := rows.Scan(
			&ch.ID, &ch.CollectionID, &ch.SourceSchema, &ch.SourceTable, &ch.ColumnName,
			&ch.ChangeType, &ch.OldSourceType, &ch.NewSourceType, &ch.OldComment, &ch.NewComment, &ch.DetectedAt,
		); err != nil {
			return nil, 0, err
		}
		out = append(out, ch)
	}
	return out, total, rows.Err()
}

func (s *sqlStore) UpdateCollectionSchemaFingerprint(ctx context.Context, id, fingerprint string, updatedAt int64) error {
	res, err := s.exec(ctx, `
		UPDATE collections
		SET target_schema_fingerprint = ?, updated_at = ?
		WHERE id = ?
	`, fingerprint, updatedAt, id)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}
