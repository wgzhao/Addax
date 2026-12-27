package clickhouse

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/plugins/rdbms"
	"github.com/wgzhao/addax/internal/spi"
)

// Writer writes columnar batches into ClickHouse using clickhouse-go/v2's
// native batch transaction API (over HTTP or native TCP).
type Writer struct {
	dialect    *Dialect
	driverName string
	param      rdbms.WriterParam
	table      string
	columns    []string
	colTypes   []string
	db         *sql.DB
}

func NewWriter() *Writer {
	d := &Dialect{}
	return &Writer{
		dialect:    d,
		driverName: d.DriverName(),
	}
}

func (w *Writer) Init(raw json.RawMessage, _ string) error {
	if err := json.Unmarshal(raw, &w.param); err != nil {
		return fmt.Errorf("parse clickhouse writer parameter: %w", err)
	}
	jdbcURL, table, err := w.param.PrimaryJDBCURLAndTable()
	if err != nil {
		return fmt.Errorf("clickhouse writer: %w", err)
	}
	w.table = table

	wm, err := rdbms.ParseWriteMode(w.param.WriteMode)
	if err != nil {
		return fmt.Errorf("clickhouse writer: %w", err)
	}
	if wm.Kind != rdbms.WriteModeInsert {
		return fmt.Errorf("clickhouse writer: only writeMode=insert is supported (got %q)", w.param.WriteMode)
	}

	dsn, err := w.dialect.BuildDSN(jdbcURL, w.param.Username, w.param.Password)
	if err != nil {
		return fmt.Errorf("clickhouse writer build dsn: %w", err)
	}

	db, err := sql.Open(w.driverName, dsn)
	if err != nil {
		return fmt.Errorf("clickhouse writer open db: %w", err)
	}
	db.SetMaxOpenConns(32)
	db.SetMaxIdleConns(8)
	db.SetConnMaxLifetime(10 * time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return fmt.Errorf("clickhouse writer ping failed: %w", err)
	}
	w.db = db
	return nil
}

func (w *Writer) Prepare(ctx context.Context, _ *columnar.Schema) error {
	for _, s := range w.param.Session {
		if strings.TrimSpace(s) == "" {
			continue
		}
		if _, err := w.db.ExecContext(ctx, s); err != nil {
			return fmt.Errorf("clickhouse writer session sql %q: %w", s, err)
		}
	}

	// Execute preSql before resolving columns so CREATE TABLE in preSql works.
	quotedTable := w.dialect.QuoteIdent(w.table)
	for _, sqlStr := range w.param.PreSQL {
		sqlStr = strings.TrimSpace(strings.ReplaceAll(sqlStr, "@table", quotedTable))
		if sqlStr == "" {
			continue
		}
		if _, err := w.db.ExecContext(ctx, sqlStr); err != nil {
			return fmt.Errorf("clickhouse writer preSql %q: %w", sqlStr, err)
		}
	}

	return w.resolveColumns(ctx)
}

func (w *Writer) resolveColumns(ctx context.Context) error {
	describeSQL := fmt.Sprintf("DESCRIBE TABLE %s", w.dialect.QuoteIdent(w.table))
	described, descErr := describeColumns(ctx, w.db, describeSQL)
	typeByName := make(map[string]string, len(described))
	for _, c := range described {
		typeByName[strings.ToLower(strings.TrimSpace(c.Name))] = c.Type
	}

	if len(w.param.Column) > 0 && !(len(w.param.Column) == 1 && strings.TrimSpace(w.param.Column[0]) == "*") {
		w.columns = make([]string, len(w.param.Column))
		w.colTypes = make([]string, len(w.param.Column))
		for i, c := range w.param.Column {
			name := strings.Trim(strings.TrimSpace(c), "`")
			w.columns[i] = name
			w.colTypes[i] = typeByName[strings.ToLower(name)]
		}
		return nil
	}

	if descErr != nil {
		return fmt.Errorf("clickhouse writer resolve target columns (%s): %w", describeSQL, descErr)
	}

	cols := make([]string, 0, len(described))
	colTypes := make([]string, 0, len(described))
	for _, c := range described {
		// MATERIALIZED and ALIAS columns cannot be listed in INSERT statements.
		dt := strings.ToUpper(strings.TrimSpace(c.DefaultType))
		if dt == "MATERIALIZED" || dt == "ALIAS" || dt == "EPHEMERAL" {
			continue
		}
		cols = append(cols, c.Name)
		colTypes = append(colTypes, c.Type)
	}
	if len(cols) == 0 {
		return fmt.Errorf("clickhouse writer: target table %q has no insertable columns", w.table)
	}
	w.columns = cols
	w.colTypes = colTypes
	return nil
}

func (w *Writer) OpenSplit(_ context.Context, _ string) (spi.SplitWriter, error) {
	return &splitWriter{parent: w}, nil
}

func (w *Writer) CommitJob(ctx context.Context, _ []string) error {
	quotedTable := w.dialect.QuoteIdent(w.table)
	for _, sqlStr := range w.param.PostSQL {
		sqlStr = strings.TrimSpace(strings.ReplaceAll(sqlStr, "@table", quotedTable))
		if sqlStr == "" {
			continue
		}
		if _, err := w.db.ExecContext(ctx, sqlStr); err != nil {
			return fmt.Errorf("clickhouse writer postSql %q: %w", sqlStr, err)
		}
	}
	return nil
}

func (w *Writer) Close() error {
	if w.db != nil {
		return w.db.Close()
	}
	return nil
}

type splitWriter struct {
	parent *Writer
}

func (s *splitWriter) WriteBatch(ctx context.Context, batch *columnar.Batch) error {
	if batch.NumRows == 0 {
		return nil
	}
	if len(batch.Columns) < len(s.parent.columns) {
		return fmt.Errorf("clickhouse writer: reader has %d columns, writer expects %d",
			len(batch.Columns), len(s.parent.columns))
	}
	return s.parent.dialect.writeBatchWithTypes(ctx, s.parent.db, s.parent.table, s.parent.columns, s.parent.colTypes, batch)
}

func (s *splitWriter) Commit(_ context.Context) error { return nil }
func (s *splitWriter) Abort(_ context.Context) error  { return nil }
