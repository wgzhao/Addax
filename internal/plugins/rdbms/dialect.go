package rdbms

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/wgzhao/addax/internal/columnar"
)

type WriteModeKind uint8

const (
	WriteModeInsert WriteModeKind = iota
	WriteModeReplace
	WriteModeUpdate
)

type WriteMode struct {
	Kind       WriteModeKind
	UpdateKeys []string
}

func ParseWriteMode(raw string) (WriteMode, error) {
	s := strings.TrimSpace(raw)
	if s == "" || strings.EqualFold(s, "insert") {
		return WriteMode{Kind: WriteModeInsert}, nil
	}
	if strings.EqualFold(s, "replace") {
		return WriteMode{Kind: WriteModeReplace}, nil
	}
	lower := strings.ToLower(s)
	if lower == "update" {
		return WriteMode{Kind: WriteModeUpdate}, nil
	}
	if strings.HasPrefix(lower, "update(") && strings.HasSuffix(s, ")") {
		inner := s[len("update(") : len(s)-1]
		parts := strings.Split(inner, ",")
		keys := make([]string, 0, len(parts))
		for _, p := range parts {
			k := strings.TrimSpace(p)
			if k != "" {
				keys = append(keys, k)
			}
		}
		if len(keys) == 0 {
			return WriteMode{}, fmt.Errorf("update writeMode requires at least one conflict key: %q", raw)
		}
		return WriteMode{Kind: WriteModeUpdate, UpdateKeys: keys}, nil
	}
	return WriteMode{}, fmt.Errorf("unsupported writeMode %q", raw)
}

// FastBatchWriter is an optional hook a dialect can implement (e.g. PostgreSQL
// COPY FROM) to bypass generic multi-row INSERT when writeMode is insert.
type FastBatchWriter interface {
	CanUseFastWrite(colDBTypes []string) bool
	WriteBatchFast(ctx context.Context, db *sql.DB, table string, cols []string, batch *columnar.Batch) error
}

// RowBatchLimiter is an optional hook a dialect can implement to cap the number
// of rows in a single multi-row INSERT statement (e.g. SQL Server's 1000-row
// VALUES limit or Oracle's INSERT ALL sizing).
type RowBatchLimiter interface {
	MaxRowsPerInsert() int
}

// DBConfigurer is an optional hook a dialect can implement to tune *sql.DB
// pool settings (e.g. serializing SQLite writer connections to prevent SQLITE_BUSY).
type DBConfigurer interface {
	ConfigureDB(db *sql.DB, isWriter bool)
}

// ColumnTypeMapper is an optional hook a dialect can implement when column
// type mapping depends on precision/scale metadata (e.g. Oracle NUMBER(p,0)).
type ColumnTypeMapper interface {
	MapColumnType(ct *sql.ColumnType) columnar.DataType
}

// ColumnValueDecoder is an optional hook a dialect can implement to decode
// driver-specific column representations (such as MySQL SRID+WKB geometry)
// before appending to a columnar batch. Returning nil means no custom decoding
// is needed, keeping ordinary columns on a zero-overhead path.
type ColumnValueDecoder interface {
	ColumnDecoder(dbType string) func(val any) (any, error)
}

// Dialect encapsulates database-specific SQL syntax, DSN translation, and limits.
type Dialect interface {
	Name() string
	DriverName() string
	BuildDSN(jdbcURL, username, password string) (string, error)
	QuoteIdent(ident string) string
	Placeholder(paramIndex int) string
	BuildInsertSQL(table string, cols []string, rowCount int, mode WriteMode) (string, error)
	MaxBindParams() int
	MapSQLType(dbType string) columnar.DataType
}

// QuoteQualified quotes dotted identifiers like schema.table component by component.
func QuoteQualified(ident string, quoteChar string) string {
	ident = strings.TrimSpace(ident)
	if ident == "" || ident == "*" {
		return ident
	}
	parts := strings.Split(ident, ".")
	for i, p := range parts {
		p = strings.Trim(strings.TrimSpace(p), quoteChar)
		parts[i] = quoteChar + p + quoteChar
	}
	return strings.Join(parts, ".")
}
