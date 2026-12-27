package sqlite

import (
	"database/sql"
	"fmt"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/plugins/rdbms"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	d := &Dialect{}
	spi.RegisterReader("sqlitereader", func() spi.Reader {
		return rdbms.NewReader(d)
	})
	spi.RegisterWriter("sqlitewriter", func() spi.Writer {
		return rdbms.NewWriter(d)
	})
	rdbms.RegisterPluginMetadata("sqlitereader", "sqlitewriter", "rdbms", d)
}

type Dialect struct{}

func (d *Dialect) Name() string             { return "sqlite" }
func (d *Dialect) DriverName() string       { return "sqlite" }
func (d *Dialect) MaxBindParams() int       { return 32766 }
func (d *Dialect) Placeholder(_ int) string { return "?" }

func (d *Dialect) QuoteIdent(ident string) string {
	return rdbms.QuoteQualified(ident, `"`)
}

// ConfigureDB serializes writer connections to a single connection because
// SQLite allows only one active writer transaction at a time and :memory:
// databases are scoped per connection.
func (d *Dialect) ConfigureDB(db *sql.DB, isWriter bool) {
	if isWriter {
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)
	}
}

func (d *Dialect) MapSQLType(dbType string) columnar.DataType {
	return rdbms.DefaultMapSQLType(dbType)
}

// FormatBindValue formats temporal values as standard ISO TEXT so modernc.org/sqlite
// does not serialize time.Time with Go's "+0000 UTC" suffix.
func (d *Dialect) FormatBindValue(cv *columnar.ColumnVector, row int) (any, bool) {
	if cv.IsNull(row) {
		return nil, true
	}
	switch cv.Type {
	case columnar.TypeDate:
		t := time.UnixMicro(cv.Int64s[row]).UTC()
		if t.Nanosecond() == 0 {
			return t.Format("2006-01-02 15:04:05"), true
		}
		return t.Format("2006-01-02 15:04:05.000"), true
	case columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		t := time.UnixMicro(cv.Int64s[row]).UTC()
		if t.Nanosecond()%1_000_000 != 0 {
			return t.Format("2006-01-02 15:04:05.000000"), true
		}
		return t.Format("2006-01-02 15:04:05.000"), true
	default:
		return nil, false
	}
}

// BuildDSN converts Addax SQLite JDBC URLs (jdbc:sqlite:/path/to.db,
// jdbc:sqlite::memory:, jdbc:sqlite:file:..., sqlite:///path/to.db) into a
// modernc.org/sqlite DSN with a busy_timeout pragma for safe concurrent reads.
func (d *Dialect) BuildDSN(jdbcURL, _, _ string) (string, error) {
	trimmed := strings.TrimSpace(jdbcURL)
	if trimmed == "" {
		return "", fmt.Errorf("sqlite jdbcUrl is empty")
	}

	lower := strings.ToLower(trimmed)
	var dsn string
	switch {
	case strings.HasPrefix(lower, "jdbc:sqlite:"):
		dsn = trimmed[len("jdbc:sqlite:"):]
	case strings.HasPrefix(lower, "sqlite://"):
		dsn = trimmed[len("sqlite://"):]
	default:
		dsn = trimmed
	}

	if dsn == "" {
		return "", fmt.Errorf("sqlite jdbcUrl %q has empty database path", jdbcURL)
	}
	if dsn == ":memory:" {
		return dsn, nil
	}
	if !strings.Contains(strings.ToLower(dsn), "busy_timeout") {
		sep := "?"
		if strings.Contains(dsn, "?") {
			sep = "&"
		}
		dsn += sep + "_pragma=busy_timeout(30000)"
	}
	return dsn, nil
}

func (d *Dialect) BuildInsertSQL(table string, cols []string, rowCount int, mode rdbms.WriteMode) (string, error) {
	if mode.Kind == rdbms.WriteModeUpdate && len(mode.UpdateKeys) == 0 {
		return "", fmt.Errorf("sqlitewriter update writeMode requires conflict keys, e.g. update(id)")
	}

	quotedTable := d.QuoteIdent(table)
	quotedCols := make([]string, len(cols))
	for i, c := range cols {
		quotedCols[i] = d.QuoteIdent(c)
	}

	verb := "INSERT INTO"
	if mode.Kind == rdbms.WriteModeReplace {
		verb = "INSERT OR REPLACE INTO"
	}

	var sb strings.Builder
	sb.Grow(len(quotedTable) + len(cols)*16 + rowCount*(len(cols)*2+4) + 96)
	sb.WriteString(verb)
	sb.WriteByte(' ')
	sb.WriteString(quotedTable)
	sb.WriteString(" (")
	sb.WriteString(strings.Join(quotedCols, ", "))
	sb.WriteString(") VALUES ")

	rowPlaceholder := "(" + strings.Repeat("?,", len(cols)-1) + "?)"
	for i := range rowCount {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(rowPlaceholder)
	}

	if mode.Kind == rdbms.WriteModeUpdate {
		quotedKeys := make([]string, len(mode.UpdateKeys))
		keySet := make(map[string]struct{}, len(mode.UpdateKeys))
		for i, k := range mode.UpdateKeys {
			clean := strings.Trim(strings.TrimSpace(k), `"`)
			quotedKeys[i] = d.QuoteIdent(clean)
			keySet[strings.ToLower(clean)] = struct{}{}
		}

		updates := make([]string, 0, len(cols))
		for i, c := range cols {
			if _, isKey := keySet[strings.ToLower(strings.Trim(c, `"`))]; isKey {
				continue
			}
			qc := quotedCols[i]
			updates = append(updates, fmt.Sprintf("%s=excluded.%s", qc, qc))
		}

		sb.WriteString(" ON CONFLICT (")
		sb.WriteString(strings.Join(quotedKeys, ", "))
		sb.WriteByte(')')
		if len(updates) == 0 {
			sb.WriteString(" DO NOTHING")
		} else {
			sb.WriteString(" DO UPDATE SET ")
			sb.WriteString(strings.Join(updates, ", "))
		}
	}

	return sb.String(), nil
}
