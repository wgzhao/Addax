package sqlserver

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"

	_ "github.com/microsoft/go-mssqldb"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/plugins/rdbms"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	d := &Dialect{}
	spi.RegisterReader("sqlserverreader", func() spi.Reader {
		return rdbms.NewReader(d)
	})
	spi.RegisterWriter("sqlserverwriter", func() spi.Writer {
		return rdbms.NewWriter(d)
	})
	rdbms.RegisterPluginMetadata("sqlserverreader", "sqlserverwriter", "rdbms", d)
}

type Dialect struct{}

func (d *Dialect) Name() string       { return "sqlserver" }
func (d *Dialect) DriverName() string { return "sqlserver" }

// SQL Server enforces a hard 2100 RPC parameter cap and a 1000-row cap per
// multi-row VALUES clause. Leave headroom below 2100 for RPC metadata.
func (d *Dialect) MaxBindParams() int    { return 2000 }
func (d *Dialect) MaxRowsPerInsert() int { return 1000 }

func (d *Dialect) Placeholder(paramIndex int) string {
	return "@p" + strconv.Itoa(paramIndex)
}

func (d *Dialect) QuoteIdent(ident string) string {
	ident = strings.TrimSpace(ident)
	if ident == "" || ident == "*" {
		return ident
	}
	parts := strings.Split(ident, ".")
	for i, p := range parts {
		p = strings.TrimSpace(p)
		p = strings.TrimPrefix(p, "[")
		p = strings.TrimSuffix(p, "]")
		parts[i] = "[" + p + "]"
	}
	return strings.Join(parts, ".")
}

func (d *Dialect) MapSQLType(dbType string) columnar.DataType {
	t := strings.ToUpper(strings.TrimSpace(dbType))
	switch {
	case strings.Contains(t, "DATETIMEOFFSET"):
		return columnar.TypeTimestampTZ
	case strings.Contains(t, "DATETIME"):
		// SQL Server DATETIME, DATETIME2, SMALLDATETIME are timezone-naive wall-clock values.
		return columnar.TypeTimestamp
	case t == "DATE":
		return columnar.TypeDate
	case t == "ROWVERSION", t == "TIMESTAMP":
		// In SQL Server, TIMESTAMP is a deprecated synonym for 8-byte binary ROWVERSION.
		return columnar.TypeBytes
	case strings.Contains(t, "BINARY"), t == "IMAGE":
		return columnar.TypeBytes
	case t == "BIT":
		return columnar.TypeBool
	case t == "TINYINT", t == "SMALLINT", t == "INT", t == "BIGINT":
		return columnar.TypeLong
	case t == "FLOAT", t == "REAL":
		return columnar.TypeDouble
	default:
		// DECIMAL/NUMERIC/MONEY/SMALLMONEY/CHAR/NCHAR/VARCHAR/NVARCHAR/TEXT/NTEXT/UNIQUEIDENTIFIER/XML/TIME
		return columnar.TypeString
	}
}

// BuildDSN converts Addax SQL Server JDBC URLs:
//   - jdbc:sqlserver://host[:port][\instance][;databaseName=db;encrypt=false;...]
//   - jdbc:jtds:sqlserver://host[:port][/db][;prop=val...]
//   - sqlserver://...
//
// into a go-mssqldb URL DSN.
func (d *Dialect) BuildDSN(jdbcURL, username, password string) (string, error) {
	trimmed := strings.TrimSpace(jdbcURL)
	lower := strings.ToLower(trimmed)

	switch {
	case strings.HasPrefix(lower, "jdbc:sqlserver://"):
		return buildFromJDBC(trimmed[len("jdbc:sqlserver://"):], username, password)
	case strings.HasPrefix(lower, "jdbc:jtds:sqlserver://"):
		return buildFromJDBC(trimmed[len("jdbc:jtds:sqlserver://"):], username, password)
	case strings.HasPrefix(lower, "sqlserver://"):
		u, err := url.Parse(trimmed)
		if err != nil {
			return "", fmt.Errorf("parse sqlserver dsn %q: %w", jdbcURL, err)
		}
		if username != "" && u.User == nil {
			u.User = url.UserPassword(username, password)
		}
		return u.String(), nil
	default:
		return trimmed, nil
	}
}

func buildFromJDBC(rest, username, password string) (string, error) {
	parts := strings.Split(rest, ";")
	hostSpec := strings.TrimSpace(parts[0])
	if hostSpec == "" {
		return "", fmt.Errorf("sqlserver jdbcUrl missing host")
	}

	var instance string
	var dbFromPath string

	// Handle optional /database in hostSpec (jTDS or slash-style URLs).
	if idx := strings.IndexByte(hostSpec, '/'); idx >= 0 {
		dbFromPath = strings.TrimPrefix(hostSpec[idx:], "/")
		hostSpec = hostSpec[:idx]
	}
	// Handle host\instance form.
	if idx := strings.IndexByte(hostSpec, '\\'); idx >= 0 {
		instance = hostSpec[idx+1:]
		hostSpec = hostSpec[:idx]
	}
	if instance == "" && !strings.Contains(hostSpec, ":") {
		hostSpec += ":1433"
	}

	q := url.Values{}
	if dbFromPath != "" {
		q.Set("database", dbFromPath)
	}

	encryptSet := false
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
			q.Set("database", v)
		case "instancename":
			instance = v
		case "encrypt":
			encryptSet = true
			if strings.EqualFold(v, "false") {
				q.Set("encrypt", "disable")
			} else {
				q.Set("encrypt", v)
			}
		case "trustservercertificate":
			q.Set("TrustServerCertificate", v)
		case "logintimeout":
			q.Set("connection timeout", v)
		case "applicationname":
			q.Set("app name", v)
		case "user", "username":
			if username == "" {
				username = v
			}
		case "password":
			if password == "" {
				password = v
			}
		default:
			q.Set(k, v)
		}
	}

	if !encryptSet {
		q.Set("encrypt", "disable")
	}

	u := &url.URL{
		Scheme:   "sqlserver",
		Host:     hostSpec,
		RawQuery: q.Encode(),
	}
	if instance != "" {
		u.Path = "/" + instance
	}
	if username != "" {
		u.User = url.UserPassword(username, password)
	}
	return u.String(), nil
}

func (d *Dialect) BuildInsertSQL(table string, cols []string, rowCount int, mode rdbms.WriteMode) (string, error) {
	if mode.Kind == rdbms.WriteModeReplace {
		return "", fmt.Errorf("sqlserverwriter does not support writeMode=replace; use insert or update(key1,...)")
	}
	if mode.Kind == rdbms.WriteModeUpdate && len(mode.UpdateKeys) == 0 {
		return "", fmt.Errorf("sqlserverwriter update writeMode requires conflict keys, e.g. update(id)")
	}

	quotedTable := d.QuoteIdent(table)
	quotedCols := make([]string, len(cols))
	for i, c := range cols {
		quotedCols[i] = d.QuoteIdent(c)
	}

	if mode.Kind == rdbms.WriteModeUpdate {
		return d.buildMergeSQL(quotedTable, cols, quotedCols, rowCount, mode.UpdateKeys), nil
	}

	var sb strings.Builder
	sb.Grow(len(quotedTable) + len(cols)*16 + rowCount*(len(cols)*5+4) + 64)
	sb.WriteString("INSERT INTO ")
	sb.WriteString(quotedTable)
	sb.WriteString(" (")
	sb.WriteString(strings.Join(quotedCols, ", "))
	sb.WriteString(") VALUES ")
	writeValuesPlaceholders(&sb, len(cols), rowCount)
	return sb.String(), nil
}

func (d *Dialect) buildMergeSQL(quotedTable string, cols, quotedCols []string, rowCount int, updateKeys []string) string {
	keySet := make(map[string]struct{}, len(updateKeys))
	onClauses := make([]string, len(updateKeys))
	for i, k := range updateKeys {
		clean := strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(k), "["), "]")
		qk := d.QuoteIdent(clean)
		keySet[strings.ToLower(clean)] = struct{}{}
		onClauses[i] = fmt.Sprintf("_t.%s = _s.%s", qk, qk)
	}

	updates := make([]string, 0, len(cols))
	srcCols := make([]string, len(cols))
	for i, c := range cols {
		clean := strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(c), "["), "]")
		qc := quotedCols[i]
		srcCols[i] = "_s." + qc
		if _, isKey := keySet[strings.ToLower(clean)]; isKey {
			continue
		}
		updates = append(updates, fmt.Sprintf("_t.%s = _s.%s", qc, qc))
	}

	var sb strings.Builder
	sb.WriteString("MERGE INTO ")
	sb.WriteString(quotedTable)
	sb.WriteString(" AS _t USING (VALUES ")
	writeValuesPlaceholders(&sb, len(cols), rowCount)
	sb.WriteString(") AS _s (")
	sb.WriteString(strings.Join(quotedCols, ", "))
	sb.WriteString(") ON (")
	sb.WriteString(strings.Join(onClauses, " AND "))
	sb.WriteByte(')')
	if len(updates) > 0 {
		sb.WriteString(" WHEN MATCHED THEN UPDATE SET ")
		sb.WriteString(strings.Join(updates, ", "))
	}
	sb.WriteString(" WHEN NOT MATCHED THEN INSERT (")
	sb.WriteString(strings.Join(quotedCols, ", "))
	sb.WriteString(") VALUES (")
	sb.WriteString(strings.Join(srcCols, ", "))
	sb.WriteString(");")
	return sb.String()
}

func writeValuesPlaceholders(sb *strings.Builder, numCols, rowCount int) {
	paramIdx := 1
	for r := range rowCount {
		if r > 0 {
			sb.WriteByte(',')
		}
		sb.WriteByte('(')
		for c := range numCols {
			if c > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString("@p")
			sb.WriteString(strconv.Itoa(paramIdx))
			paramIdx++
		}
		sb.WriteByte(')')
	}
}
