package oracle

import (
	"database/sql"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	go_ora "github.com/sijms/go-ora/v2"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/plugins/rdbms"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	d := &Dialect{}
	spi.RegisterReader("oraclereader", func() spi.Reader {
		return rdbms.NewReader(d)
	})
	spi.RegisterWriter("oraclewriter", func() spi.Writer {
		return rdbms.NewWriter(d)
	})
	rdbms.RegisterPluginMetadata("oraclereader", "oraclewriter", "rdbms", d)
}

type Dialect struct{}

func (d *Dialect) Name() string          { return "oracle" }
func (d *Dialect) DriverName() string    { return "oracle" }
func (d *Dialect) MaxBindParams() int    { return 32767 }
func (d *Dialect) MaxRowsPerInsert() int { return 200 }

func (d *Dialect) Placeholder(paramIndex int) string {
	return ":" + strconv.Itoa(paramIndex)
}

func (d *Dialect) QuoteIdent(ident string) string {
	return rdbms.QuoteQualified(ident, `"`)
}

func (d *Dialect) MapSQLType(dbType string) columnar.DataType {
	t := strings.ToUpper(strings.TrimSpace(dbType))
	if prec, scale, ok := parseOracleNumberPrecisionScale(t); ok {
		return mapOracleTypeWithPrecision("NUMBER", prec, scale, true)
	}
	return mapOracleTypeWithPrecision(t, 0, 0, false)
}

// MapColumnType uses driver-reported precision/scale so fixed-integer Oracle
// columns such as NUMBER(10,0) map directly to columnar.TypeLong instead of
// falling back to TypeString.
func (d *Dialect) MapColumnType(ct *sql.ColumnType) columnar.DataType {
	prec, scale, hasPS := ct.DecimalSize()
	return mapOracleTypeWithPrecision(ct.DatabaseTypeName(), prec, scale, hasPS)
}

func mapOracleTypeWithPrecision(dbType string, prec, scale int64, hasPS bool) columnar.DataType {
	t := strings.ToUpper(strings.TrimSpace(dbType))
	switch {
	case strings.Contains(t, "WITH TIME ZONE"), strings.Contains(t, "WITH LOCAL TIME ZONE"):
		return columnar.TypeTimestampTZ
	case strings.Contains(t, "TIMESTAMP"):
		return columnar.TypeTimestamp
	case t == "DATE":
		// Oracle DATE always includes time-of-day (HH24:MI:SS); map to TypeTimestamp
		// so downstream writers preserve the full wall-clock timestamp.
		return columnar.TypeTimestamp
	case t == "BINARY_FLOAT", t == "BINARY_DOUBLE", t == "FLOAT":
		return columnar.TypeDouble
	case t == "INTEGER", t == "INT", t == "SMALLINT", t == "PLS_INTEGER", t == "BINARY_INTEGER":
		return columnar.TypeLong
	case t == "NUMBER":
		// Only bounded scale-0 NUMBER(p,0) with 1 <= p <= 18 is guaranteed to fit in int64.
		// Unqualified NUMBER (prec==0), floating NUMBER (scale==-127), and NUMBER(19+,0) stay TypeString.
		if hasPS && prec >= 1 && prec <= 18 && scale == 0 {
			return columnar.TypeLong
		}
		return columnar.TypeString
	case t == "RAW", t == "LONG RAW", t == "BLOB", t == "BFILE":
		return columnar.TypeBytes
	default:
		// VARCHAR2, NVARCHAR2, CHAR, NCHAR, CLOB, NCLOB, LONG, ROWID, XMLTYPE
		return columnar.TypeString
	}
}

func parseOracleNumberPrecisionScale(t string) (prec, scale int64, ok bool) {
	if !strings.HasPrefix(t, "NUMBER(") || !strings.HasSuffix(t, ")") {
		return 0, 0, false
	}
	inner := strings.TrimSpace(t[len("NUMBER(") : len(t)-1])
	pStr, sStr, hasScale := strings.Cut(inner, ",")
	p, err := strconv.ParseInt(strings.TrimSpace(pStr), 10, 64)
	if err != nil {
		return 0, 0, false
	}
	var s int64
	if hasScale {
		s, err = strconv.ParseInt(strings.TrimSpace(sStr), 10, 64)
		if err != nil {
			return 0, 0, false
		}
	}
	return p, s, true
}

// BuildDSN converts Addax Oracle JDBC URLs into a go-ora/v2 connection URL:
//   - jdbc:oracle:thin:@//host[:port]/service_name[?k=v]
//   - jdbc:oracle:thin:@host[:port]/service_name[?k=v]
//   - jdbc:oracle:thin:@host[:port]:sid
//   - jdbc:oracle:thin:@(DESCRIPTION=...)
//   - oracle://user:pass@host:port/service
func (d *Dialect) BuildDSN(jdbcURL, username, password string) (string, error) {
	trimmed := strings.TrimSpace(jdbcURL)
	lower := strings.ToLower(trimmed)

	if strings.HasPrefix(lower, "oracle://") {
		u, err := url.Parse(trimmed)
		if err != nil {
			return "", fmt.Errorf("parse oracle dsn %q: %w", jdbcURL, err)
		}
		if username != "" && u.User == nil {
			u.User = url.UserPassword(username, password)
		}
		return u.String(), nil
	}

	const thinPrefix = "jdbc:oracle:thin:"
	if !strings.HasPrefix(lower, thinPrefix) {
		return trimmed, nil
	}

	rest := trimmed[len(thinPrefix):]
	atIdx := strings.IndexByte(rest, '@')
	if atIdx < 0 {
		return "", fmt.Errorf("invalid oracle jdbcUrl %q: missing '@'", jdbcURL)
	}

	// Support optional inline credentials: jdbc:oracle:thin:user/pass@...
	if cred := strings.TrimSpace(rest[:atIdx]); cred != "" && username == "" {
		if u, p, ok := strings.Cut(cred, "/"); ok {
			username = u
			password = p
		} else {
			username = cred
		}
	}

	target := strings.TrimSpace(rest[atIdx+1:])
	if target == "" {
		return "", fmt.Errorf("invalid oracle jdbcUrl %q: empty target after '@'", jdbcURL)
	}

	// TNS descriptor: @(DESCRIPTION=...)
	if strings.HasPrefix(target, "(") {
		return go_ora.BuildJDBC(username, password, target, nil), nil
	}

	// Extract optional query string (?key=val&...).
	opts := map[string]string{}
	if qIdx := strings.IndexByte(target, '?'); qIdx >= 0 {
		parsedQ, err := url.ParseQuery(target[qIdx+1:])
		if err != nil {
			return "", fmt.Errorf("parse oracle jdbcUrl query %q: %w", jdbcURL, err)
		}
		for k, vals := range parsedQ {
			if len(vals) > 0 {
				opts[k] = vals[0]
			}
		}
		target = target[:qIdx]
	}

	// Easy Connect service format: //host[:port]/service or host[:port]/service
	if strings.HasPrefix(target, "//") || strings.Contains(target, "/") {
		clean := strings.TrimPrefix(target, "//")
		hostPort, service, ok := strings.Cut(clean, "/")
		if !ok || strings.TrimSpace(service) == "" {
			return "", fmt.Errorf("invalid oracle service jdbcUrl %q", jdbcURL)
		}
		host, port, err := splitHostPort(hostPort, 1521)
		if err != nil {
			return "", fmt.Errorf("parse oracle jdbcUrl %q: %w", jdbcURL, err)
		}
		if len(opts) == 0 {
			opts = nil
		}
		return go_ora.BuildUrl(host, port, service, username, password, opts), nil
	}

	// SID format: host[:port]:sid
	parts := strings.Split(target, ":")
	switch len(parts) {
	case 2:
		host := strings.TrimSpace(parts[0])
		sid := strings.TrimSpace(parts[1])
		if host == "" || sid == "" {
			return "", fmt.Errorf("invalid oracle SID jdbcUrl %q", jdbcURL)
		}
		opts["SID"] = sid
		return go_ora.BuildUrl(host, 1521, "", username, password, opts), nil
	case 3:
		host := strings.TrimSpace(parts[0])
		port, err := strconv.Atoi(strings.TrimSpace(parts[1]))
		if err != nil {
			return "", fmt.Errorf("invalid port in oracle jdbcUrl %q: %w", jdbcURL, err)
		}
		sid := strings.TrimSpace(parts[2])
		if host == "" || sid == "" {
			return "", fmt.Errorf("invalid oracle SID jdbcUrl %q", jdbcURL)
		}
		opts["SID"] = sid
		return go_ora.BuildUrl(host, port, "", username, password, opts), nil
	default:
		return "", fmt.Errorf("unrecognized oracle jdbcUrl %q", jdbcURL)
	}
}

func splitHostPort(hostPort string, defaultPort int) (string, int, error) {
	hostPort = strings.TrimSpace(hostPort)
	if hostPort == "" {
		return "", 0, fmt.Errorf("empty host")
	}
	if h, p, ok := strings.Cut(hostPort, ":"); ok {
		port, err := strconv.Atoi(strings.TrimSpace(p))
		if err != nil {
			return "", 0, fmt.Errorf("invalid port %q: %w", p, err)
		}
		return strings.TrimSpace(h), port, nil
	}
	return hostPort, defaultPort, nil
}

func (d *Dialect) BuildInsertSQL(table string, cols []string, rowCount int, mode rdbms.WriteMode) (string, error) {
	if mode.Kind == rdbms.WriteModeReplace {
		return "", fmt.Errorf("oraclewriter does not support writeMode=replace; use insert or update(key1,...)")
	}
	if mode.Kind == rdbms.WriteModeUpdate && len(mode.UpdateKeys) == 0 {
		return "", fmt.Errorf("oraclewriter update writeMode requires conflict keys, e.g. update(id)")
	}

	quotedTable := d.QuoteIdent(table)
	quotedCols := make([]string, len(cols))
	for i, c := range cols {
		quotedCols[i] = d.QuoteIdent(c)
	}
	colList := strings.Join(quotedCols, ", ")

	if mode.Kind == rdbms.WriteModeUpdate {
		return d.buildMergeSQL(quotedTable, cols, quotedCols, colList, rowCount, mode.UpdateKeys), nil
	}

	if rowCount == 1 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO ")
		sb.WriteString(quotedTable)
		sb.WriteString(" (")
		sb.WriteString(colList)
		sb.WriteString(") VALUES (")
		for c := range cols {
			if c > 0 {
				sb.WriteString(", ")
			}
			sb.WriteByte(':')
			sb.WriteString(strconv.Itoa(c + 1))
		}
		sb.WriteByte(')')
		return sb.String(), nil
	}

	// Oracle versions prior to 23c do not support multi-row VALUES (...),(...).
	// INSERT ALL ... SELECT 1 FROM DUAL works across all Oracle versions.
	var sb strings.Builder
	sb.Grow(rowCount*(len(quotedTable)+len(colList)+len(cols)*5+32) + 32)
	sb.WriteString("INSERT ALL")
	paramIdx := 1
	for range rowCount {
		sb.WriteString(" INTO ")
		sb.WriteString(quotedTable)
		sb.WriteString(" (")
		sb.WriteString(colList)
		sb.WriteString(") VALUES (")
		for c := range cols {
			if c > 0 {
				sb.WriteString(", ")
			}
			sb.WriteByte(':')
			sb.WriteString(strconv.Itoa(paramIdx))
			paramIdx++
		}
		sb.WriteByte(')')
	}
	sb.WriteString(" SELECT 1 FROM DUAL")
	return sb.String(), nil
}

func (d *Dialect) buildMergeSQL(quotedTable string, cols, quotedCols []string, colList string, rowCount int, updateKeys []string) string {
	keySet := make(map[string]struct{}, len(updateKeys))
	onClauses := make([]string, len(updateKeys))
	for i, k := range updateKeys {
		clean := strings.Trim(strings.TrimSpace(k), `"`)
		// Oracle quoted identifiers are case-sensitive, so resolve the key to the
		// configured column's exact casing (e.g. update(id) with column "ID").
		for _, c := range cols {
			cc := strings.Trim(strings.TrimSpace(c), `"`)
			if strings.EqualFold(cc, clean) {
				clean = cc
				break
			}
		}
		qk := d.QuoteIdent(clean)
		keySet[strings.ToLower(clean)] = struct{}{}
		onClauses[i] = fmt.Sprintf("tgt.%s = src.%s", qk, qk)
	}

	updates := make([]string, 0, len(cols))
	srcCols := make([]string, len(cols))
	for i, c := range cols {
		clean := strings.Trim(strings.TrimSpace(c), `"`)
		qc := quotedCols[i]
		srcCols[i] = "src." + qc
		if _, isKey := keySet[strings.ToLower(clean)]; isKey {
			continue
		}
		updates = append(updates, fmt.Sprintf("tgt.%s = src.%s", qc, qc))
	}

	var sb strings.Builder
	// Oracle forbids AS before table/subquery aliases.
	sb.WriteString("MERGE INTO ")
	sb.WriteString(quotedTable)
	sb.WriteString(" tgt USING (")

	paramIdx := 1
	for r := range rowCount {
		if r > 0 {
			sb.WriteString(" UNION ALL ")
		}
		sb.WriteString("SELECT ")
		for c := range cols {
			if c > 0 {
				sb.WriteString(", ")
			}
			sb.WriteByte(':')
			sb.WriteString(strconv.Itoa(paramIdx))
			if r == 0 {
				sb.WriteString(" AS ")
				sb.WriteString(quotedCols[c])
			}
			paramIdx++
		}
		sb.WriteString(" FROM DUAL")
	}

	sb.WriteString(") src ON (")
	sb.WriteString(strings.Join(onClauses, " AND "))
	sb.WriteByte(')')
	if len(updates) > 0 {
		sb.WriteString(" WHEN MATCHED THEN UPDATE SET ")
		sb.WriteString(strings.Join(updates, ", "))
	}
	sb.WriteString(" WHEN NOT MATCHED THEN INSERT (")
	sb.WriteString(colList)
	sb.WriteString(") VALUES (")
	sb.WriteString(strings.Join(srcCols, ", "))
	sb.WriteByte(')')
	return sb.String()
}
