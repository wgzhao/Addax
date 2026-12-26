package rdbms

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

type Writer struct {
	dialect    Dialect
	param      WriterParam
	writeMode  WriteMode
	table      string
	columns    []string
	colDBTypes []string
	batchSize  int
	db         *sql.DB
	logger     spi.Logger
}

func (w *Writer) SetLogger(l spi.Logger) {
	if l != nil {
		w.logger = l
	}
}

func (w *Writer) log() spi.Logger {
	if w.logger != nil {
		return w.logger
	}
	return spi.NopLogger{}
}

func NewWriter(d Dialect) *Writer {
	return &Writer{dialect: d}
}

func (w *Writer) Init(raw json.RawMessage, _ string) error {
	if err := json.Unmarshal(raw, &w.param); err != nil {
		return fmt.Errorf("parse %s writer parameter: %w", w.dialect.Name(), err)
	}
	jdbcURL, table, err := w.param.PrimaryJDBCURLAndTable()
	if err != nil {
		return fmt.Errorf("%s writer: %w", w.dialect.Name(), err)
	}
	w.table = table

	wm, err := ParseWriteMode(w.param.WriteMode)
	if err != nil {
		return fmt.Errorf("%s writer: %w", w.dialect.Name(), err)
	}
	w.writeMode = wm

	w.batchSize = w.param.BatchSize
	if w.batchSize <= 0 {
		w.batchSize = 1024
	}

	dsn, err := w.dialect.BuildDSN(jdbcURL, w.param.Username, w.param.Password)
	if err != nil {
		return fmt.Errorf("%s writer build dsn: %w", w.dialect.Name(), err)
	}

	db, err := sql.Open(w.dialect.DriverName(), dsn)
	if err != nil {
		return fmt.Errorf("%s writer open db: %w", w.dialect.Name(), err)
	}
	db.SetMaxOpenConns(32)
	db.SetMaxIdleConns(8)
	db.SetConnMaxLifetime(10 * time.Minute)
	if cfg, ok := w.dialect.(DBConfigurer); ok {
		cfg.ConfigureDB(db, true)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return fmt.Errorf("%s writer ping failed: %w", w.dialect.Name(), err)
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
			return fmt.Errorf("%s writer session sql %q: %w", w.dialect.Name(), s, err)
		}
	}

	// Execute preSql before resolving target columns so jobs can create or
	// recreate the target table in preSql.
	preCount := 0
	preStart := time.Now()
	for _, sqlStr := range w.param.PreSQL {
		sqlStr = strings.TrimSpace(strings.ReplaceAll(sqlStr, "@table", w.table))
		if sqlStr == "" {
			continue
		}
		t0 := time.Now()
		if _, err := w.db.ExecContext(ctx, sqlStr); err != nil {
			return fmt.Errorf("%s writer preSql %q: %w", w.dialect.Name(), sqlStr, err)
		}
		w.log().Debug(w.dialect.Name(), "preSql executed in %s: %s", time.Since(t0).Round(time.Millisecond), sqlStr)
		preCount++
	}
	if preCount > 0 {
		w.log().Info(w.dialect.Name(), "executed %d preSql statement(s) in %s", preCount, time.Since(preStart).Round(time.Millisecond))
	}

	if err := w.resolveColumns(ctx); err != nil {
		return err
	}
	w.log().Info(w.dialect.Name(), "prepared writer table=%s columns=%d writeMode=%q batchSize=%d",
		w.table, len(w.columns), w.param.WriteMode, w.batchSize)
	return nil
}

func (w *Writer) resolveColumns(ctx context.Context) error {
	var selectExpr string
	if len(w.param.Column) > 0 && !(len(w.param.Column) == 1 && strings.TrimSpace(w.param.Column[0]) == "*") {
		w.columns = make([]string, len(w.param.Column))
		quoted := make([]string, len(w.param.Column))
		for i, c := range w.param.Column {
			clean := strings.TrimSpace(c)
			w.columns[i] = clean
			quoted[i] = w.dialect.QuoteIdent(clean)
		}
		selectExpr = strings.Join(quoted, ", ")
	} else {
		selectExpr = "*"
	}

	probeSQL := fmt.Sprintf("SELECT %s FROM %s WHERE 1=0", selectExpr, w.dialect.QuoteIdent(w.table))
	rows, err := w.db.QueryContext(ctx, probeSQL)
	if err != nil {
		return fmt.Errorf("%s writer resolve target columns: %w", w.dialect.Name(), err)
	}
	defer rows.Close()

	colTypes, err := rows.ColumnTypes()
	if err != nil {
		return fmt.Errorf("%s writer read target column types: %w", w.dialect.Name(), err)
	}
	if len(colTypes) == 0 {
		return fmt.Errorf("%s writer: target table %q has no columns", w.dialect.Name(), w.table)
	}
	if len(w.columns) == 0 {
		w.columns = make([]string, len(colTypes))
		for i, ct := range colTypes {
			w.columns[i] = ct.Name()
		}
	}
	w.colDBTypes = make([]string, len(colTypes))
	for i, ct := range colTypes {
		w.colDBTypes[i] = ct.DatabaseTypeName()
	}
	return nil
}

func (w *Writer) OpenSplit(_ context.Context, _ string) (spi.SplitWriter, error) {
	numCols := len(w.columns)
	maxRowsPerStmt := w.batchSize
	if maxParams := w.dialect.MaxBindParams(); maxParams > 0 && numCols > 0 {
		limit := maxParams / numCols
		if limit < 1 {
			limit = 1
		}
		if maxRowsPerStmt > limit {
			maxRowsPerStmt = limit
		}
	}
	if limiter, ok := w.dialect.(RowBatchLimiter); ok {
		if maxRows := limiter.MaxRowsPerInsert(); maxRows > 0 && maxRowsPerStmt > maxRows {
			maxRowsPerStmt = maxRows
		}
	}
	return &splitWriter{
		parent:         w,
		maxRowsPerStmt: maxRowsPerStmt,
		argsBuf:        make([]any, 0, maxRowsPerStmt*numCols),
	}, nil
}

func (w *Writer) CommitJob(ctx context.Context, _ []string) error {
	postCount := 0
	postStart := time.Now()
	for _, sqlStr := range w.param.PostSQL {
		sqlStr = strings.TrimSpace(strings.ReplaceAll(sqlStr, "@table", w.table))
		if sqlStr == "" {
			continue
		}
		t0 := time.Now()
		if _, err := w.db.ExecContext(ctx, sqlStr); err != nil {
			return fmt.Errorf("%s writer postSql %q: %w", w.dialect.Name(), sqlStr, err)
		}
		w.log().Debug(w.dialect.Name(), "postSql executed in %s: %s", time.Since(t0).Round(time.Millisecond), sqlStr)
		postCount++
	}
	if postCount > 0 {
		w.log().Info(w.dialect.Name(), "executed %d postSql statement(s) in %s", postCount, time.Since(postStart).Round(time.Millisecond))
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
	parent         *Writer
	maxRowsPerStmt int
	argsBuf        []any
	cachedFullSQL  string
}

func (s *splitWriter) WriteBatch(ctx context.Context, batch *columnar.Batch) error {
	if batch.NumRows == 0 {
		return nil
	}
	if len(batch.Columns) < len(s.parent.columns) {
		return fmt.Errorf("%s writer: reader has %d columns, writer expects %d",
			s.parent.dialect.Name(), len(batch.Columns), len(s.parent.columns))
	}

	// Use dialect-native fast path (e.g. PostgreSQL COPY FROM) for plain insert mode
	// when all target column types are supported by the binary copy protocol.
	if s.parent.writeMode.Kind == WriteModeInsert {
		if fast, ok := s.parent.dialect.(FastBatchWriter); ok && fast.CanUseFastWrite(s.parent.colDBTypes) {
			return fast.WriteBatchFast(ctx, s.parent.db, s.parent.table, s.parent.columns, batch)
		}
	}

	tx, err := s.parent.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}

	numCols := len(s.parent.columns)
	for offset := 0; offset < batch.NumRows; offset += s.maxRowsPerStmt {
		end := min(offset+s.maxRowsPerStmt, batch.NumRows)
		chunkRows := end - offset

		var stmtSQL string
		if chunkRows == s.maxRowsPerStmt && s.cachedFullSQL != "" {
			stmtSQL = s.cachedFullSQL
		} else {
			stmtSQL, err = s.parent.dialect.BuildInsertSQL(s.parent.table, s.parent.columns, chunkRows, s.parent.writeMode)
			if err != nil {
				_ = tx.Rollback()
				return err
			}
			if chunkRows == s.maxRowsPerStmt {
				s.cachedFullSQL = stmtSQL
			}
		}

		s.argsBuf = s.argsBuf[:0]
		formatter, hasFormatter := s.parent.dialect.(ValueFormatter)
		for row := offset; row < end; row++ {
			for colIdx := range numCols {
				cv := &batch.Columns[colIdx]
				if hasFormatter {
					if formatted, ok := formatter.FormatBindValue(cv, row); ok {
						s.argsBuf = append(s.argsBuf, formatted)
						continue
					}
				}
				s.argsBuf = append(s.argsBuf, ExtractRowValue(cv, row))
			}
		}

		if _, err := tx.ExecContext(ctx, stmtSQL, s.argsBuf...); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("%s writer exec batch (%d rows): %w", s.parent.dialect.Name(), chunkRows, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit tx: %w", err)
	}
	return nil
}

func (s *splitWriter) Commit(_ context.Context) error { return nil }
func (s *splitWriter) Abort(_ context.Context) error  { return nil }

// ValueFormatter is an optional Dialect extension for drivers whose default
// database/sql formatting differs from expected storage representations
// (for example, SQLite storing Go time.Time with "+0000 UTC" suffixes).
type ValueFormatter interface {
	FormatBindValue(cv *columnar.ColumnVector, row int) (any, bool)
}

// ExtractRowValue reads a single cell from a ColumnVector as a database/sql argument.
func ExtractRowValue(cv *columnar.ColumnVector, row int) any {
	if cv.IsNull(row) {
		return nil
	}
	switch cv.Type {
	case columnar.TypeLong:
		return cv.Int64s[row]
	case columnar.TypeDouble:
		return cv.Float64s[row]
	case columnar.TypeBool:
		return cv.Bools[row]
	case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		return time.UnixMicro(cv.Int64s[row]).UTC()
	case columnar.TypeBytes:
		raw := cv.BytesAt(row)
		cp := make([]byte, len(raw))
		copy(cp, raw)
		return cp
	default: // TypeString
		return string(cv.BytesAt(row))
	}
}
