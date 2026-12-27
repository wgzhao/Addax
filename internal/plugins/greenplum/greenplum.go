package greenplum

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
	spi.RegisterReader("greenplumreader", func() spi.Reader {
		return rdbms.NewReader(d)
	})
	spi.RegisterWriter("greenplumwriter", func() spi.Writer {
		return rdbms.NewWriter(d)
	})
	rdbms.RegisterPluginMetadata("greenplumreader", "greenplumwriter", "rdbms", d)
}

type Dialect struct{}

func (d *Dialect) Name() string       { return "greenplum" }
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
		// Greenplum TIMESTAMP (without time zone) is naive wall-clock time.
		return columnar.TypeTimestamp
	default:
		return rdbms.DefaultMapSQLType(dbType)
	}
}

// CanUseFastWrite disables binary COPY FROM when the target table contains
// types without a pgx binary codec (such as TIMETZ or unrecognized numeric OIDs).
func (d *Dialect) CanUseFastWrite(colDBTypes []string) bool {
	for _, dt := range colDBTypes {
		upper := strings.ToUpper(strings.TrimSpace(dt))
		if upper == "" || strings.Contains(upper, "TIMETZ") || isNumericOID(upper) {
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

// BuildDSN converts Addax Greenplum JDBC URLs (jdbc:postgresql://,
// jdbc:greenplum://, or jdbc:pivotal:greenplum://host:port;DatabaseName=db)
// into a pgx connection URL.
func (d *Dialect) BuildDSN(jdbcURL, username, password string) (string, error) {
	trimmed := strings.TrimSpace(jdbcURL)
	lower := strings.ToLower(trimmed)

	if strings.HasPrefix(lower, "jdbc:pivotal:greenplum://") {
		return buildPivotalDSN(trimmed[len("jdbc:pivotal:greenplum://"):], username, password)
	}

	var rawURL string
	switch {
	case strings.HasPrefix(lower, "jdbc:postgresql://"):
		rawURL = "postgres://" + trimmed[len("jdbc:postgresql://"):]
	case strings.HasPrefix(lower, "jdbc:greenplum://"):
		rawURL = "postgres://" + trimmed[len("jdbc:greenplum://"):]
	case strings.HasPrefix(lower, "greenplum://"):
		rawURL = "postgres://" + trimmed[len("greenplum://"):]
	case strings.HasPrefix(lower, "postgres://"), strings.HasPrefix(lower, "postgresql://"):
		rawURL = trimmed
	default:
		return trimmed, nil
	}

	u, err := url.Parse(rawURL)
	if err != nil {
		return "", fmt.Errorf("parse greenplum jdbcUrl %q: %w", jdbcURL, err)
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

func buildPivotalDSN(rest, username, password string) (string, error) {
	parts := strings.Split(rest, ";")
	hostPort := strings.TrimSpace(parts[0])
	if hostPort == "" {
		return "", fmt.Errorf("greenplum pivotal jdbcUrl missing host")
	}

	var dbName string
	q := url.Values{}
	for _, p := range parts[1:] {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		k, v, ok := strings.Cut(p, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		switch strings.ToLower(k) {
		case "databasename", "database":
			dbName = v
		case "currentschema":
			q.Set("search_path", v)
		default:
			q.Set(k, v)
		}
	}
	if q.Get("sslmode") == "" {
		q.Set("sslmode", "disable")
	}

	u := &url.URL{
		Scheme:   "postgres",
		Host:     hostPort,
		Path:     "/" + strings.TrimPrefix(dbName, "/"),
		RawQuery: q.Encode(),
	}
	if username != "" {
		u.User = url.UserPassword(username, password)
	}
	return u.String(), nil
}

func (d *Dialect) BuildInsertSQL(table string, cols []string, rowCount int, mode rdbms.WriteMode) (string, error) {
	if mode.Kind == rdbms.WriteModeReplace {
		return "", fmt.Errorf("greenplumwriter does not support writeMode=replace; use insert or update(key1,...)")
	}
	if mode.Kind == rdbms.WriteModeUpdate && len(mode.UpdateKeys) == 0 {
		return "", fmt.Errorf("greenplumwriter update writeMode requires conflict keys, e.g. update(id)")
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

// WriteBatchFast streams a columnar batch into Greenplum via the native binary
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
		return fmt.Errorf("acquire greenplum conn: %w", err)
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
		s.rowBuf[i] = rdbms.ExtractRowValue(&s.batch.Columns[i], s.rowIdx)
	}
	return s.rowBuf, nil
}

func (s *batchCopySource) Err() error {
	return nil
}
