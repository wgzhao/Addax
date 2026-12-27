package postgresql

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/plugins/rdbms"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	d := &Dialect{}
	spi.RegisterReader("postgresqlreader", func() spi.Reader {
		return rdbms.NewReader(d)
	})
	spi.RegisterWriter("postgresqlwriter", func() spi.Writer {
		return rdbms.NewWriter(d)
	})
	rdbms.RegisterPluginMetadata("postgresqlreader", "postgresqlwriter", "rdbms", d)
}

type Dialect struct{}

func (d *Dialect) Name() string       { return "postgresql" }
func (d *Dialect) DriverName() string { return "pgx" }
func (d *Dialect) MaxBindParams() int { return 65535 }

func (d *Dialect) Placeholder(paramIndex int) string {
	return "$" + strconv.Itoa(paramIndex)
}

func (d *Dialect) QuoteIdent(ident string) string {
	return rdbms.QuoteQualified(ident, `"`)
}

func (d *Dialect) MapSQLType(dbType string) columnar.DataType {
	t := strings.ToUpper(strings.TrimSpace(dbType))
	switch {
	case t == "TIMESTAMPTZ", strings.Contains(t, "WITH TIME ZONE"):
		return columnar.TypeTimestampTZ
	case strings.Contains(t, "TIMESTAMP"):
		// PostgreSQL TIMESTAMP (without time zone) is naive wall-clock time.
		return columnar.TypeTimestamp
	default:
		return rdbms.DefaultMapSQLType(dbType)
	}
}

// CanUseFastWrite disables binary COPY FROM when the target table contains
// types without a pgx binary codec (notably TIMETZ, OID 1266). Note that pgx
// stdlib returns the numeric OID string (e.g. "1266") for any type missing
// from its TypeMap, so any numeric-only type name must also fall back to
// parameterized multi-row INSERT where PostgreSQL parses text values natively.
func (d *Dialect) CanUseFastWrite(colDBTypes []string) bool {
	for _, dt := range colDBTypes {
		upper := strings.ToUpper(strings.TrimSpace(dt))
		if upper == "" || strings.Contains(upper, "TIMETZ") || strings.Contains(upper, "BIT") || isNumericOID(upper) {
			return false
		}
	}
	return true
}

func isNumericOID(s string) bool {
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return len(s) > 0
}

// BuildDSN converts a standard Addax JDBC URL (jdbc:postgresql://host:port/db?...)
// into a pgx connection URL.
func (d *Dialect) BuildDSN(jdbcURL, username, password string) (string, error) {
	trimmed := strings.TrimSpace(jdbcURL)
	var rawURL string
	lower := strings.ToLower(trimmed)
	switch {
	case strings.HasPrefix(lower, "jdbc:postgresql://"):
		rawURL = "postgres://" + trimmed[len("jdbc:postgresql://"):]
	case strings.HasPrefix(lower, "postgres://"), strings.HasPrefix(lower, "postgresql://"):
		rawURL = trimmed
	default:
		return trimmed, nil
	}

	u, err := url.Parse(rawURL)
	if err != nil {
		return "", fmt.Errorf("parse postgresql jdbcUrl %q: %w", jdbcURL, err)
	}
	if username != "" {
		u.User = url.UserPassword(username, password)
	}

	q := u.Query()
	if q.Get("sslmode") == "" {
		q.Set("sslmode", "disable")
	}
	if schema := q.Get("currentSchema"); schema != "" {
		q.Del("currentSchema")
		q.Set("search_path", schema)
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func (d *Dialect) BuildInsertSQL(table string, cols []string, rowCount int, mode rdbms.WriteMode) (string, error) {
	if mode.Kind == rdbms.WriteModeReplace {
		return "", fmt.Errorf("postgresqlwriter does not support writeMode=replace; use insert or update(key1,...)")
	}
	if mode.Kind == rdbms.WriteModeUpdate && len(mode.UpdateKeys) == 0 {
		return "", fmt.Errorf("postgresqlwriter update writeMode requires conflict keys, e.g. update(id)")
	}

	quotedTable := d.QuoteIdent(table)
	quotedCols := make([]string, len(cols))
	for i, c := range cols {
		quotedCols[i] = d.QuoteIdent(c)
	}

	var sb strings.Builder
	sb.Grow(len(quotedTable) + len(cols)*16 + rowCount*(len(cols)*4+4) + 96)
	sb.WriteString("INSERT INTO ")
	sb.WriteString(quotedTable)
	sb.WriteString(" (")
	sb.WriteString(strings.Join(quotedCols, ", "))
	sb.WriteString(") VALUES ")

	paramIdx := 1
	for r := range rowCount {
		if r > 0 {
			sb.WriteByte(',')
		}
		sb.WriteByte('(')
		for c := range cols {
			if c > 0 {
				sb.WriteByte(',')
			}
			sb.WriteByte('$')
			sb.WriteString(strconv.Itoa(paramIdx))
			paramIdx++
		}
		sb.WriteByte(')')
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
			updates = append(updates, fmt.Sprintf("%s=EXCLUDED.%s", qc, qc))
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

// WriteBatchFast streams a columnar batch into PostgreSQL via the native binary
// COPY FROM protocol for maximum insert throughput.
func (d *Dialect) WriteBatchFast(
	ctx context.Context,
	db *sql.DB,
	table string,
	cols []string,
	batch *columnar.Batch,
) error {
	sqlConn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquire pg conn: %w", err)
	}
	defer sqlConn.Close()

	ident := parseTableIdentifier(table)
	src := &batchCopySource{
		batch:   batch,
		numCols: len(cols),
		rowBuf:  make([]any, len(cols)),
		rowIdx:  -1,
	}

	return sqlConn.Raw(func(driverConn any) error {
		stdlibConn, ok := driverConn.(*stdlib.Conn)
		if !ok {
			return fmt.Errorf("unexpected driver conn type %T", driverConn)
		}
		pgxConn := stdlibConn.Conn()
		_, err := pgxConn.CopyFrom(ctx, ident, cols, src)
		return err
	})
}

func parseTableIdentifier(table string) pgx.Identifier {
	parts := strings.Split(strings.TrimSpace(table), ".")
	ident := make(pgx.Identifier, len(parts))
	for i, p := range parts {
		ident[i] = strings.Trim(strings.TrimSpace(p), `"`)
	}
	return ident
}

type batchCopySource struct {
	batch   *columnar.Batch
	numCols int
	rowBuf  []any
	rowIdx  int
}

func (s *batchCopySource) Next() bool {
	s.rowIdx++
	return s.rowIdx < s.batch.NumRows
}

func (s *batchCopySource) Values() ([]any, error) {
	for i := range s.numCols {
		v := rdbms.ExtractRowValue(&s.batch.Columns[i], s.rowIdx)
		if str, ok := v.(string); ok {
			if cleaned, isMoney := normalizePGMoneyString(str); isMoney {
				v = cleaned
			}
		}
		s.rowBuf[i] = v
	}
	return s.rowBuf, nil
}

// normalizePGMoneyString strips currency symbols and grouping separators from
// PostgreSQL `money` formatted strings (e.g. "$1,234.56", "-$0.00", "1.234,56 €")
// so they can be encoded into numeric columns via binary COPY.
func normalizePGMoneyString(s string) (string, bool) {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return s, false
	}
	hasCurrency := false
	for _, r := range trimmed {
		switch r {
		case '$', '€', '£', '¥', '₹', '₩':
			hasCurrency = true
		}
	}
	if !hasCurrency {
		return s, false
	}
	neg := strings.Contains(trimmed, "-") || (strings.HasPrefix(trimmed, "(") && strings.HasSuffix(trimmed, ")"))
	var b strings.Builder
	for _, r := range trimmed {
		if (r >= '0' && r <= '9') || r == '.' || r == ',' {
			b.WriteRune(r)
		}
	}
	num := b.String()
	if num == "" {
		return s, false
	}
	// Detect European decimal comma (e.g. "1.234,56" or "0,00").
	lastDot := strings.LastIndexByte(num, '.')
	lastComma := strings.LastIndexByte(num, ',')
	if lastComma > lastDot {
		num = strings.ReplaceAll(num, ".", "")
		num = strings.ReplaceAll(num, ",", ".")
	} else {
		num = strings.ReplaceAll(num, ",", "")
	}
	if neg {
		num = "-" + num
	}
	return num, true
}

func (s *batchCopySource) Err() error {
	return nil
}
