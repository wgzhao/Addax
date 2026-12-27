package clickhouse

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	_ "github.com/ClickHouse/clickhouse-go/v2"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/plugins/rdbms"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterReader("clickhousereader", func() spi.Reader {
		return NewReader()
	})
	spi.RegisterWriter("clickhousewriter", func() spi.Writer {
		return NewWriter()
	})
	rdbms.RegisterPluginMetadata("clickhousereader", "clickhousewriter", "olap", &Dialect{})
}

// Dialect implements rdbms.Dialect and rdbms.FastBatchWriter for ClickHouse
// via github.com/ClickHouse/clickhouse-go/v2.
type Dialect struct{}

func (d *Dialect) Name() string             { return "clickhouse" }
func (d *Dialect) DriverName() string       { return "clickhouse" }
func (d *Dialect) MaxBindParams() int       { return 65535 }
func (d *Dialect) Placeholder(_ int) string { return "?" }

func (d *Dialect) QuoteIdent(ident string) string {
	return rdbms.QuoteQualified(ident, "`")
}

// MapSQLType maps ClickHouse column types (including Nullable/LowCardinality
// wrappers) to canonical Addax columnar DataTypes.
func (d *Dialect) MapSQLType(dbType string) columnar.DataType {
	t := unwrapClickHouseType(dbType)
	upper := strings.ToUpper(t)
	base := upper
	hasArgs := false
	args := ""
	if idx := strings.IndexByte(upper, '('); idx > 0 && strings.HasSuffix(upper, ")") {
		base = strings.TrimSpace(upper[:idx])
		args = strings.TrimSpace(upper[idx+1 : len(upper)-1])
		hasArgs = true
	}

	switch base {
	case "INT8", "INT16", "INT32", "INT64", "UINT8", "UINT16", "UINT32", "UINT64":
		return columnar.TypeLong
	case "FLOAT32", "FLOAT64":
		return columnar.TypeDouble
	case "BOOL", "BOOLEAN":
		return columnar.TypeBool
	case "DATE", "DATE32":
		return columnar.TypeDate
	case "DATETIME":
		if hasArgs && strings.Contains(args, "'") {
			return columnar.TypeTimestampTZ
		}
		return columnar.TypeTimestamp
	case "DATETIME64":
		// DateTime64(precision) is naive; DateTime64(precision, 'tz') is timezone-aware.
		if hasArgs && strings.Contains(args, ",") {
			return columnar.TypeTimestampTZ
		}
		return columnar.TypeTimestamp
	case "DECIMAL", "DECIMAL32", "DECIMAL64", "DECIMAL128", "DECIMAL256",
		"INT128", "INT256", "UINT128", "UINT256":
		// Preserve exact decimal/big-int precision as string.
		return columnar.TypeString
	default:
		return columnar.TypeString
	}
}

func unwrapClickHouseType(dbType string) string {
	t := strings.TrimSpace(dbType)
	for {
		upper := strings.ToUpper(t)
		switch {
		case strings.HasPrefix(upper, "NULLABLE(") && strings.HasSuffix(t, ")"):
			t = strings.TrimSpace(t[len("NULLABLE(") : len(t)-1])
		case strings.HasPrefix(upper, "LOWCARDINALITY(") && strings.HasSuffix(t, ")"):
			t = strings.TrimSpace(t[len("LOWCARDINALITY(") : len(t)-1])
		default:
			return t
		}
	}
}

// BuildDSN translates Addax ClickHouse JDBC URLs into clickhouse-go/v2 DSNs.
// Standard JDBC URLs (jdbc:clickhouse://host:8123/db) use the HTTP protocol by
// default to match ClickHouse JDBC; native TCP ports (9000/9440) or explicit
// clickhouse:// URLs use the native protocol.
func (d *Dialect) BuildDSN(jdbcURL, username, password string) (string, error) {
	trimmed := strings.TrimSpace(jdbcURL)
	if trimmed == "" {
		return "", fmt.Errorf("clickhouse jdbcUrl is empty")
	}

	lower := strings.ToLower(trimmed)
	var targetScheme string
	var rest string
	switch {
	case strings.HasPrefix(lower, "jdbc:clickhouse:https://"):
		targetScheme = "https"
		rest = trimmed[len("jdbc:clickhouse:https://"):]
	case strings.HasPrefix(lower, "jdbc:clickhouse:http://"):
		targetScheme = "http"
		rest = trimmed[len("jdbc:clickhouse:http://"):]
	case strings.HasPrefix(lower, "jdbc:clickhouse://"):
		targetScheme = "http"
		rest = trimmed[len("jdbc:clickhouse://"):]
	case strings.HasPrefix(lower, "https://"):
		targetScheme = "https"
		rest = trimmed[len("https://"):]
	case strings.HasPrefix(lower, "http://"):
		targetScheme = "http"
		rest = trimmed[len("http://"):]
	case strings.HasPrefix(lower, "clickhouse://"):
		targetScheme = "clickhouse"
		rest = trimmed[len("clickhouse://"):]
	default:
		return trimmed, nil
	}

	u, err := url.Parse(targetScheme + "://" + rest)
	if err != nil {
		return "", fmt.Errorf("parse clickhouse jdbcUrl %q: %w", jdbcURL, err)
	}

	q := u.Query()
	if strings.EqualFold(q.Get("protocol"), "native") {
		u.Scheme = "clickhouse"
		q.Del("protocol")
	} else if strings.EqualFold(q.Get("ssl"), "true") && u.Scheme == "http" {
		u.Scheme = "https"
		q.Del("ssl")
	}

	if u.Host == "" {
		if u.Scheme == "clickhouse" {
			u.Host = "127.0.0.1:9000"
		} else {
			u.Host = "127.0.0.1:8123"
		}
	} else if !strings.Contains(u.Host, ":") {
		if u.Scheme == "clickhouse" {
			u.Host += ":9000"
		} else if u.Scheme == "https" {
			u.Host += ":8443"
		} else {
			u.Host += ":8123"
		}
	} else if strings.HasPrefix(lower, "jdbc:clickhouse://") {
		// Auto-detect native TCP port if user passed jdbc:clickhouse://host:9000/db.
		if port := u.Port(); port == "9000" || port == "9440" {
			u.Scheme = "clickhouse"
			if port == "9440" {
				q.Set("secure", "true")
			}
		}
	}

	if username != "" || password != "" {
		u.User = url.UserPassword(username, password)
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func (d *Dialect) BuildInsertSQL(table string, cols []string, rowCount int, mode rdbms.WriteMode) (string, error) {
	if mode.Kind != rdbms.WriteModeInsert {
		return "", fmt.Errorf("clickhousewriter only supports writeMode=insert")
	}
	quotedTable := d.QuoteIdent(table)
	quotedCols := make([]string, len(cols))
	for i, c := range cols {
		quotedCols[i] = d.QuoteIdent(c)
	}

	var sb strings.Builder
	sb.WriteString("INSERT INTO ")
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
	return sb.String(), nil
}

// CanUseFastWrite enables ClickHouse's native prepared-batch protocol for all inserts.
func (d *Dialect) CanUseFastWrite(_ []string) bool {
	return true
}

// WriteBatchFast uses clickhouse-go/v2's database/sql batch transaction pattern
// (BeginTx -> Prepare("INSERT INTO ...") -> Exec per row -> Commit) so the driver
// packs all rows into a single ClickHouse native/HTTP block.
func (d *Dialect) WriteBatchFast(
	ctx context.Context,
	db *sql.DB,
	table string,
	cols []string,
	batch *columnar.Batch,
) error {
	return d.writeBatchWithTypes(ctx, db, table, cols, nil, batch)
}

func (d *Dialect) writeBatchWithTypes(
	ctx context.Context,
	db *sql.DB,
	table string,
	cols []string,
	colTypes []string,
	batch *columnar.Batch,
) error {
	quotedCols := make([]string, len(cols))
	for i, c := range cols {
		quotedCols[i] = d.QuoteIdent(c)
	}
	insertSQL := fmt.Sprintf("INSERT INTO %s (%s)", d.QuoteIdent(table), strings.Join(quotedCols, ", "))

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("clickhouse begin batch tx: %w", err)
	}
	stmt, err := tx.PrepareContext(ctx, insertSQL)
	if err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("clickhouse prepare batch (%s): %w", insertSQL, err)
	}
	defer stmt.Close()

	numCols := len(cols)
	args := make([]any, numCols)
	for row := range batch.NumRows {
		for col := range numCols {
			val := rdbms.ExtractRowValue(&batch.Columns[col], row)
			if col < len(colTypes) && colTypes[col] != "" {
				val = coerceClickHouseValue(val, colTypes[col])
			}
			args[col] = val
		}
		if _, err := stmt.ExecContext(ctx, args...); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("clickhouse append batch row %d: %w", row, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("clickhouse commit batch (%d rows): %w", batch.NumRows, err)
	}
	return nil
}

// coerceClickHouseValue converts numeric Go values to decimal strings when the
// destination ClickHouse column is Decimal*, because clickhouse-go/v2 rejects
// raw float64/int64 arguments for Decimal columns.
func coerceClickHouseValue(val any, chType string) any {
	if val == nil {
		return nil
	}
	base := strings.ToUpper(unwrapClickHouseType(chType))
	if !strings.HasPrefix(base, "DECIMAL") {
		return val
	}
	switch v := val.(type) {
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	case float32:
		return strconv.FormatFloat(float64(v), 'f', -1, 32)
	case int64:
		return strconv.FormatInt(v, 10)
	case int:
		return strconv.Itoa(v)
	default:
		return val
	}
}

type describedColumn struct {
	Name        string
	Type        string
	DefaultType string
}

// describeQuery executes DESCRIBE (query) or DESCRIBE TABLE table and returns
// column metadata. Unlike SELECT ... WHERE 1=0, DESCRIBE always emits non-empty
// rows over ClickHouse's HTTP protocol (FORMAT Native emits 0 bytes on 0 rows).
func describeColumns(ctx context.Context, db *sql.DB, describeSQL string) ([]describedColumn, error) {
	rows, err := db.QueryContext(ctx, describeSQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	colNames, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	if len(colNames) < 2 {
		return nil, fmt.Errorf("describe query %q returned %d columns, expected at least 2", describeSQL, len(colNames))
	}

	rawVals := make([]any, len(colNames))
	scanArgs := make([]any, len(colNames))
	for i := range rawVals {
		scanArgs[i] = &rawVals[i]
	}

	var result []describedColumn
	for rows.Next() {
		if err := rows.Scan(scanArgs...); err != nil {
			return nil, err
		}
		col := describedColumn{
			Name: stringValue(rawVals[0]),
			Type: stringValue(rawVals[1]),
		}
		if len(rawVals) >= 3 {
			col.DefaultType = stringValue(rawVals[2])
		}
		result = append(result, col)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func stringValue(v any) string {
	if v == nil {
		return ""
	}
	switch s := v.(type) {
	case string:
		return s
	case []byte:
		return string(s)
	default:
		return fmt.Sprint(v)
	}
}
