package rdbms

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/spi"
)

// Introspector implements spi.Introspector for any database backed by rdbms.Dialect.
type Introspector struct {
	dialect Dialect
}

// NewIntrospector creates a control-plane Introspector for the given RDBMS dialect.
func NewIntrospector(d Dialect) *Introspector {
	return &Introspector{dialect: d}
}

type inspectParam struct {
	ReaderParam
	JDBCURL StringList `json:"jdbcUrl"`
}

func (p *inspectParam) resolveJDBCURL() (string, error) {
	if len(p.Connection) > 0 && len(p.Connection[0].JDBCURL) > 0 {
		if u := strings.TrimSpace(p.Connection[0].JDBCURL[0]); u != "" {
			return u, nil
		}
	}
	if len(p.JDBCURL) > 0 {
		if u := strings.TrimSpace(p.JDBCURL[0]); u != "" {
			return u, nil
		}
	}
	return "", fmt.Errorf("jdbcUrl (or connection.jdbcUrl) is required")
}

func (i *Introspector) openDB(ctx context.Context, rawParam json.RawMessage) (*sql.DB, *inspectParam, error) {
	var p inspectParam
	if len(strings.TrimSpace(string(rawParam))) > 0 {
		if err := json.Unmarshal(rawParam, &p); err != nil {
			return nil, nil, fmt.Errorf("parse %s inspect parameter: %w", i.dialect.Name(), err)
		}
	}
	jdbcURL, err := p.resolveJDBCURL()
	if err != nil {
		return nil, nil, fmt.Errorf("%s introspect: %w", i.dialect.Name(), err)
	}
	dsn, err := i.dialect.BuildDSN(jdbcURL, p.Username, p.Password)
	if err != nil {
		return nil, nil, fmt.Errorf("%s build dsn: %w", i.dialect.Name(), err)
	}
	db, err := sql.Open(i.dialect.DriverName(), dsn)
	if err != nil {
		return nil, nil, fmt.Errorf("%s open db: %w", i.dialect.Name(), err)
	}
	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(2 * time.Minute)
	if cfg, ok := i.dialect.(DBConfigurer); ok {
		cfg.ConfigureDB(db, false)
	}
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, nil, fmt.Errorf("%s ping failed: %w", i.dialect.Name(), err)
	}
	for _, s := range p.Session {
		if strings.TrimSpace(s) == "" {
			continue
		}
		if _, err := db.ExecContext(ctx, s); err != nil {
			_ = db.Close()
			return nil, nil, fmt.Errorf("%s session sql %q: %w", i.dialect.Name(), s, err)
		}
	}
	return db, &p, nil
}

func (i *Introspector) TestConnection(ctx context.Context, rawParam json.RawMessage) error {
	db, _, err := i.openDB(ctx, rawParam)
	if err != nil {
		return err
	}
	return db.Close()
}

// ExecuteDDL executes one or more DDL statements sequentially against the
// target database using the dialect's native driver and session configuration.
func (i *Introspector) ExecuteDDL(ctx context.Context, rawParam json.RawMessage, statements []string) error {
	if len(statements) == 0 {
		return nil
	}
	db, _, err := i.openDB(ctx, rawParam)
	if err != nil {
		return err
	}
	defer db.Close()

	for _, stmt := range statements {
		q := strings.TrimSpace(stmt)
		if q == "" {
			continue
		}
		if _, err := db.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("%s execute ddl %q: %w", i.dialect.Name(), q, err)
		}
	}
	return nil
}

// GetMaxValue queries MAX(column) from the target table, optionally filtered by
// a partition or snapshot predicate. Returns nil when the table/partition has no rows
// or the maximum value is NULL.
func (i *Introspector) GetMaxValue(ctx context.Context, rawParam json.RawMessage, req spi.MaxValueRequest) (any, error) {
	table := strings.TrimSpace(req.Table)
	schema := strings.TrimSpace(req.Schema)
	col := strings.TrimSpace(req.Column)
	if table == "" || col == "" {
		return nil, fmt.Errorf("%s max-value: table and column are required", i.dialect.Name())
	}
	db, _, err := i.openDB(ctx, rawParam)
	if err != nil {
		return nil, err
	}
	defer db.Close()

	target := i.dialect.QuoteIdent(table)
	if schema != "" && !strings.EqualFold(i.dialect.Name(), "sqlite") {
		target = i.dialect.QuoteIdent(schema) + "." + target
	}
	q := fmt.Sprintf("SELECT MAX(%s) FROM %s", i.dialect.QuoteIdent(col), target)
	if pf := strings.TrimSpace(req.PartitionFilter); pf != "" {
		q += " WHERE " + pf
	}

	var val any
	if err := db.QueryRowContext(ctx, q).Scan(&val); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("%s max-value query %q: %w", i.dialect.Name(), q, err)
	}
	if val == nil {
		return nil, nil
	}
	switch v := val.(type) {
	case []byte:
		return string(v), nil
	case time.Time:
		return v.Format("2006-01-02 15:04:05"), nil
	default:
		return v, nil
	}
}

func (i *Introspector) ListSchemas(ctx context.Context, rawParam json.RawMessage) ([]string, error) {
	db, _, err := i.openDB(ctx, rawParam)
	if err != nil {
		return nil, err
	}
	defer db.Close()

	switch strings.ToLower(i.dialect.Name()) {
	case "sqlite":
		return listSQLiteSchemas(ctx, db)
	case "hive":
		return querySingleStringColumn(ctx, db, "SHOW DATABASES")
	default:
		q := buildListSchemasSQL(i.dialect.Name())
		if q == "" {
			return nil, fmt.Errorf("%s does not support schema listing", i.dialect.Name())
		}
		schemas, err := querySingleStringColumn(ctx, db, q)
		if err != nil && strings.EqualFold(i.dialect.Name(), "oracle") {
			// Fallback to current user when ALL_USERS is restricted.
			return querySingleStringColumn(ctx, db, "SELECT USER FROM DUAL")
		}
		return schemas, err
	}
}

func (i *Introspector) ListTables(ctx context.Context, rawParam json.RawMessage, schema string) ([]spi.TableBrief, error) {
	db, p, err := i.openDB(ctx, rawParam)
	if err != nil {
		return nil, err
	}
	defer db.Close()

	schema = strings.TrimSpace(schema)
	switch strings.ToLower(i.dialect.Name()) {
	case "sqlite":
		return listSQLiteTables(ctx, db, schema)
	case "hive":
		return listHiveTables(ctx, db, i.dialect, schema)
	default:
		q := buildListTablesSQL(i.dialect.Name(), schema, p.Username)
		if q == "" {
			return nil, fmt.Errorf("%s does not support table listing", i.dialect.Name())
		}
		rows, err := db.QueryContext(ctx, q)
		if err != nil {
			return nil, fmt.Errorf("%s list tables: %w", i.dialect.Name(), err)
		}
		defer rows.Close()

		var tables []spi.TableBrief
		for rows.Next() {
			var (
				sch, name, typ, comment sql.NullString
				approxRows              sql.NullInt64
			)
			if err := rows.Scan(&sch, &name, &typ, &comment, &approxRows); err != nil {
				return nil, fmt.Errorf("%s scan table: %w", i.dialect.Name(), err)
			}
			normType := normalizeTableType(typ.String)
			brief := spi.TableBrief{
				Schema:  strings.TrimSpace(sch.String),
				Name:    strings.TrimSpace(name.String),
				Type:    normType,
				Comment: strings.TrimSpace(comment.String),
			}
			if approxRows.Valid && approxRows.Int64 >= 0 && normType != "VIEW" {
				rc := approxRows.Int64
				brief.ApproxRowCount = &rc
			}
			tables = append(tables, brief)
		}
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("%s list tables rows: %w", i.dialect.Name(), err)
		}
		return tables, nil
	}
}

func (i *Introspector) DescribeTable(ctx context.Context, rawParam json.RawMessage, schema, table string) (*spi.TableMetadata, error) {
	table = strings.TrimSpace(table)
	schema = strings.TrimSpace(schema)
	if table == "" {
		return nil, fmt.Errorf("table name is required")
	}
	if schema == "" && strings.Contains(table, ".") {
		s, t, _ := splitSchemaAndTable(table)
		schema, table = s, t
	} else {
		table = unquoteIdent(table)
		schema = unquoteIdent(schema)
	}

	db, p, err := i.openDB(ctx, rawParam)
	if err != nil {
		return nil, err
	}
	defer db.Close()

	switch strings.ToLower(i.dialect.Name()) {
	case "sqlite":
		return describeSQLiteTable(ctx, db, i.dialect, schema, table)
	case "hive":
		return describeHiveTable(ctx, db, i.dialect, schema, table)
	default:
		q := buildDescribeTableSQL(i.dialect.Name(), schema, table, p.Username)
		if q == "" {
			return nil, fmt.Errorf("%s does not support table inspection", i.dialect.Name())
		}
		rows, err := db.QueryContext(ctx, q)
		if err != nil {
			return nil, fmt.Errorf("%s describe table %s: %w", i.dialect.Name(), table, err)
		}
		defer rows.Close()

		meta := &spi.TableMetadata{
			Schema: schema,
			Name:   table,
			Type:   "TABLE",
		}
		for rows.Next() {
			var (
				colName, rawType, dataType, nullableStr, defaultVal, comment sql.NullString
				isPK, isAutoInc                                              sql.NullBool
				length, precision, scale                                     sql.NullInt64
			)
			if err := rows.Scan(&colName, &rawType, &dataType, &nullableStr, &isPK, &isAutoInc, &defaultVal, &length, &precision, &scale, &comment); err != nil {
				return nil, fmt.Errorf("%s scan column for %s: %w", i.dialect.Name(), table, err)
			}
			rt := strings.TrimSpace(rawType.String)
			if rt == "" {
				rt = strings.TrimSpace(dataType.String)
			}
			mapSrc := introspectMapSourceType(rt, dataType.String)
			col := spi.ColumnMetadata{
				Name:          strings.TrimSpace(colName.String),
				RawType:       rt,
				CanonicalType: i.dialect.MapSQLType(mapSrc).String(),
				Nullable:      isNullableString(nullableStr.String),
				PrimaryKey:    isPK.Bool,
				AutoIncrement: isAutoInc.Bool,
				DefaultValue:  strings.TrimSpace(defaultVal.String),
				Length:        length.Int64,
				Precision:     precision.Int64,
				Scale:         scale.Int64,
				Comment:       strings.TrimSpace(comment.String),
			}
			meta.Columns = append(meta.Columns, col)
			if col.PrimaryKey {
				meta.PrimaryKeys = append(meta.PrimaryKeys, col.Name)
			}
		}
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("%s describe table rows: %w", i.dialect.Name(), err)
		}
		if len(meta.Columns) == 0 {
			return nil, fmt.Errorf("%s table %q not found or has no columns", i.dialect.Name(), table)
		}
		if comment := queryTableComment(ctx, db, i.dialect.Name(), schema, table, p.Username); comment != "" {
			meta.Comment = comment
		}
		return meta, nil
	}
}

func querySingleStringColumn(ctx context.Context, db *sql.DB, query string) ([]string, error) {
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var val sql.NullString
		if err := rows.Scan(&val); err != nil {
			return nil, err
		}
		if s := strings.TrimSpace(val.String); s != "" {
			out = append(out, s)
		}
	}
	return out, rows.Err()
}

func listSQLiteSchemas(ctx context.Context, db *sql.DB) ([]string, error) {
	rows, err := db.QueryContext(ctx, "PRAGMA database_list")
	if err != nil {
		return nil, fmt.Errorf("sqlite list schemas: %w", err)
	}
	defer rows.Close()
	var schemas []string
	for rows.Next() {
		var seq int
		var name, file sql.NullString
		if err := rows.Scan(&seq, &name, &file); err != nil {
			return nil, fmt.Errorf("sqlite scan database_list: %w", err)
		}
		if s := strings.TrimSpace(name.String); s != "" {
			schemas = append(schemas, s)
		}
	}
	return schemas, rows.Err()
}

func listSQLiteTables(ctx context.Context, db *sql.DB, schema string) ([]spi.TableBrief, error) {
	if schema == "" {
		schema = "main"
	}
	master := fmt.Sprintf(`"%s".sqlite_master`, strings.ReplaceAll(schema, `"`, `""`))
	q := fmt.Sprintf(`SELECT name, type FROM %s WHERE type IN ('table', 'view') AND name NOT LIKE 'sqlite_%%' ORDER BY name`, master)
	rows, err := db.QueryContext(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("sqlite list tables: %w", err)
	}
	defer rows.Close()

	var tables []spi.TableBrief
	for rows.Next() {
		var name, typ string
		if err := rows.Scan(&name, &typ); err != nil {
			return nil, fmt.Errorf("sqlite scan table: %w", err)
		}
		tables = append(tables, spi.TableBrief{
			Schema: schema,
			Name:   name,
			Type:   normalizeTableType(typ),
		})
	}
	return tables, rows.Err()
}

func describeSQLiteTable(ctx context.Context, db *sql.DB, d Dialect, schema, table string) (*spi.TableMetadata, error) {
	if schema == "" {
		schema = "main"
	}
	meta, err := querySQLiteTableInfo(ctx, db, d, schema, table)
	if err == nil && len(meta.Columns) > 0 {
		return meta, nil
	}
	// SQLite only has "main" (and "temp") unless another database is ATTACHed;
	// fall back to "main" when a logical route schema name is supplied.
	if !strings.EqualFold(schema, "main") {
		if mainMeta, mainErr := querySQLiteTableInfo(ctx, db, d, "main", table); mainErr == nil && len(mainMeta.Columns) > 0 {
			return mainMeta, nil
		}
	}
	if err != nil {
		return nil, err
	}
	return nil, fmt.Errorf("sqlite table %q not found", table)
}

func querySQLiteTableInfo(ctx context.Context, db *sql.DB, d Dialect, schema, table string) (*spi.TableMetadata, error) {
	q := fmt.Sprintf(`PRAGMA "%s".table_info("%s")`,
		strings.ReplaceAll(schema, `"`, `""`),
		strings.ReplaceAll(table, `"`, `""`))
	rows, err := db.QueryContext(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("sqlite describe table %s: %w", table, err)
	}
	defer rows.Close()

	meta := &spi.TableMetadata{
		Schema: schema,
		Name:   table,
		Type:   "TABLE",
	}
	for rows.Next() {
		var (
			cid        int
			name, ctyp string
			notNull    int
			dflt       sql.NullString
			pk         int
		)
		if err := rows.Scan(&cid, &name, &ctyp, &notNull, &dflt, &pk); err != nil {
			return nil, fmt.Errorf("sqlite scan table_info: %w", err)
		}
		col := spi.ColumnMetadata{
			Name:          name,
			RawType:       ctyp,
			CanonicalType: d.MapSQLType(ctyp).String(),
			Nullable:      notNull == 0,
			PrimaryKey:    pk > 0,
			DefaultValue:  strings.TrimSpace(dflt.String),
		}
		meta.Columns = append(meta.Columns, col)
		if col.PrimaryKey {
			meta.PrimaryKeys = append(meta.PrimaryKeys, col.Name)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return meta, nil
}

func listHiveTables(ctx context.Context, db *sql.DB, d Dialect, schema string) ([]spi.TableBrief, error) {
	q := "SHOW TABLES"
	if schema != "" {
		q = "SHOW TABLES IN " + d.QuoteIdent(schema)
	}
	names, err := querySingleStringColumn(ctx, db, q)
	if err != nil {
		return nil, fmt.Errorf("hive list tables: %w", err)
	}
	out := make([]spi.TableBrief, 0, len(names))
	for _, n := range names {
		out = append(out, spi.TableBrief{
			Schema: schema,
			Name:   n,
			Type:   "TABLE",
		})
	}
	return out, nil
}

type hiveDescribeRow struct {
	name     string
	dataType string
	comment  string
}

func parseHiveDescribeMetadata(d Dialect, schema, table string, entries []hiveDescribeRow) *spi.TableMetadata {
	meta := &spi.TableMetadata{
		Schema: schema,
		Name:   table,
		Type:   "TABLE",
	}
	inPartitions := false
	seenPart := make(map[string]bool)
	for _, entry := range entries {
		n := strings.TrimSpace(entry.name)
		if n == "" {
			// Blank row after partition entries terminates the partition block in
			// DESCRIBE FORMATTED / EXTENDED output.
			if inPartitions && len(meta.Partitions) > 0 {
				break
			}
			continue
		}
		if strings.HasPrefix(n, "#") {
			header := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(n, "#")))
			if strings.HasPrefix(header, "partition information") {
				inPartitions = true
				continue
			}
			if inPartitions && strings.HasPrefix(header, "col_name") {
				continue
			}
			if len(meta.Columns) > 0 || inPartitions {
				// Stop before unrelated trailing sections (e.g. "# Detailed Table Information").
				break
			}
			continue
		}
		dt := strings.TrimSpace(entry.dataType)
		col := spi.ColumnMetadata{
			Name:          n,
			RawType:       dt,
			CanonicalType: d.MapSQLType(dt).String(),
			Nullable:      true,
			Comment:       strings.TrimSpace(entry.comment),
		}
		if inPartitions {
			key := strings.ToLower(n)
			if !seenPart[key] {
				seenPart[key] = true
				meta.Partitions = append(meta.Partitions, col)
			}
			continue
		}
		meta.Columns = append(meta.Columns, col)
	}
	return meta
}

func describeHiveTable(ctx context.Context, db *sql.DB, d Dialect, schema, table string) (*spi.TableMetadata, error) {
	target := d.QuoteIdent(table)
	if schema != "" {
		target = d.QuoteIdent(schema) + "." + target
	}
	rows, err := db.QueryContext(ctx, "DESCRIBE "+target)
	if err != nil {
		return nil, fmt.Errorf("hive describe %s: %w", target, err)
	}
	defer rows.Close()

	var entries []hiveDescribeRow
	for rows.Next() {
		var name, dataType, comment sql.NullString
		if err := rows.Scan(&name, &dataType, &comment); err != nil {
			return nil, fmt.Errorf("hive scan describe %s: %w", target, err)
		}
		entries = append(entries, hiveDescribeRow{
			name:     name.String,
			dataType: dataType.String,
			comment:  comment.String,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	meta := parseHiveDescribeMetadata(d, schema, table, entries)
	if len(meta.Columns) == 0 {
		return nil, fmt.Errorf("hive table %q not found or has no columns", table)
	}
	return meta, nil
}

func buildListSchemasSQL(dialectName string) string {
	switch strings.ToLower(strings.TrimSpace(dialectName)) {
	case "mysql", "doris", "starrocks":
		return `SELECT SCHEMA_NAME FROM information_schema.SCHEMATA
WHERE SCHEMA_NAME NOT IN ('information_schema', 'mysql', 'performance_schema', 'sys', '__internal_schema')
ORDER BY SCHEMA_NAME`
	case "postgresql", "greenplum":
		return `SELECT schema_name FROM information_schema.schemata
WHERE schema_name NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
  AND schema_name NOT LIKE 'pg_temp_%'
  AND schema_name NOT LIKE 'pg_toast_temp_%'
ORDER BY schema_name`
	case "oracle":
		return `SELECT USERNAME FROM ALL_USERS ORDER BY USERNAME`
	case "sqlserver":
		return `SELECT name FROM sys.schemas
WHERE name NOT IN ('sys', 'INFORMATION_SCHEMA', 'guest')
  AND name NOT LIKE 'db_%'
ORDER BY name`
	case "clickhouse":
		return `SELECT name FROM system.databases
WHERE name NOT IN ('INFORMATION_SCHEMA', 'information_schema', 'system')
ORDER BY name`
	default:
		return ""
	}
}

func buildListTablesSQL(dialectName, schema, username string) string {
	escSchema := escapeSQLLiteral(schema)
	switch strings.ToLower(strings.TrimSpace(dialectName)) {
	case "mysql", "doris", "starrocks":
		schemaExpr := "DATABASE()"
		if schema != "" {
			schemaExpr = "'" + escSchema + "'"
		}
		return fmt.Sprintf(`SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE, COALESCE(TABLE_COMMENT, ''), TABLE_ROWS
FROM information_schema.TABLES
WHERE TABLE_SCHEMA = %s
ORDER BY TABLE_NAME`, schemaExpr)

	case "postgresql", "greenplum":
		schemaExpr := "current_schema()"
		if schema != "" {
			schemaExpr = "'" + escSchema + "'"
		}
		return fmt.Sprintf(`SELECT n.nspname, c.relname,
       CASE c.relkind WHEN 'v' THEN 'VIEW' WHEN 'm' THEN 'VIEW' ELSE 'TABLE' END,
       COALESCE(obj_description(c.oid, 'pg_class'), ''),
       CASE WHEN c.relkind IN ('r', 'p') AND c.reltuples >= 0 THEN c.reltuples::bigint ELSE NULL END
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = %s
  AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
ORDER BY c.relname`, schemaExpr)

	case "oracle":
		ownerExpr := "USER"
		if schema != "" {
			ownerExpr = fmt.Sprintf("UPPER('%s')", escSchema)
		} else if strings.TrimSpace(username) != "" {
			ownerExpr = fmt.Sprintf("UPPER('%s')", escapeSQLLiteral(strings.TrimSpace(username)))
		}
		return fmt.Sprintf(`SELECT t.OWNER, t.TABLE_NAME, t.TABLE_TYPE, COALESCE(t.COMMENTS, ''), tb.NUM_ROWS
FROM ALL_TAB_COMMENTS t
LEFT JOIN ALL_TABLES tb
  ON tb.OWNER = t.OWNER AND tb.TABLE_NAME = t.TABLE_NAME
WHERE t.OWNER = %s
  AND t.TABLE_TYPE IN ('TABLE', 'VIEW')
ORDER BY t.TABLE_NAME`, ownerExpr)

	case "sqlserver":
		schemaExpr := "SCHEMA_NAME()"
		if schema != "" {
			schemaExpr = "'" + escSchema + "'"
		}
		return fmt.Sprintf(`SELECT t.TABLE_SCHEMA, t.TABLE_NAME, t.TABLE_TYPE, '', ps.row_count
FROM INFORMATION_SCHEMA.TABLES t
LEFT JOIN (
    SELECT s.name AS schema_name, tb.name AS table_name, SUM(p.rows) AS row_count
    FROM sys.tables tb
    JOIN sys.schemas s ON s.schema_id = tb.schema_id
    JOIN sys.partitions p ON p.object_id = tb.object_id AND p.index_id IN (0, 1)
    GROUP BY s.name, tb.name
) ps ON ps.schema_name = t.TABLE_SCHEMA AND ps.table_name = t.TABLE_NAME
WHERE t.TABLE_SCHEMA = %s
ORDER BY t.TABLE_NAME`, schemaExpr)

	case "clickhouse":
		dbExpr := "currentDatabase()"
		if schema != "" {
			dbExpr = "'" + escSchema + "'"
		}
		return fmt.Sprintf(`SELECT database, name,
       CASE WHEN engine LIKE '%%View%%' THEN 'VIEW' ELSE 'TABLE' END,
       comment,
       total_rows
FROM system.tables
WHERE database = %s
ORDER BY name`, dbExpr)

	default:
		return ""
	}
}

func buildTableCommentSQL(dialectName, schema, table, username string) string {
	escSchema := escapeSQLLiteral(schema)
	escTable := escapeSQLLiteral(table)

	switch strings.ToLower(strings.TrimSpace(dialectName)) {
	case "mysql", "doris", "starrocks":
		schemaExpr := "DATABASE()"
		if schema != "" {
			schemaExpr = "'" + escSchema + "'"
		}
		return fmt.Sprintf(`SELECT COALESCE(TABLE_COMMENT, '')
FROM information_schema.TABLES
WHERE TABLE_SCHEMA = %s
  AND TABLE_NAME = '%s'
LIMIT 1`, schemaExpr, escTable)

	case "postgresql", "greenplum":
		schemaExpr := "current_schema()"
		if schema != "" {
			schemaExpr = "'" + escSchema + "'"
		}
		return fmt.Sprintf(`SELECT COALESCE(obj_description(c.oid, 'pg_class'), '')
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = %s
  AND c.relname = '%s'
LIMIT 1`, schemaExpr, escTable)

	case "oracle":
		ownerExpr := "USER"
		if schema != "" {
			ownerExpr = fmt.Sprintf("UPPER('%s')", escSchema)
		} else if strings.TrimSpace(username) != "" {
			ownerExpr = fmt.Sprintf("UPPER('%s')", escapeSQLLiteral(strings.TrimSpace(username)))
		}
		return fmt.Sprintf(`SELECT COALESCE(COMMENTS, '')
FROM ALL_TAB_COMMENTS
WHERE OWNER = %s
  AND (TABLE_NAME = '%s' OR TABLE_NAME = UPPER('%s'))
  AND ROWNUM = 1`, ownerExpr, escTable, escTable)

	case "sqlserver":
		schemaExpr := "SCHEMA_NAME()"
		if schema != "" {
			schemaExpr = "'" + escSchema + "'"
		}
		return fmt.Sprintf(`SELECT TOP 1 CAST(ep.value AS NVARCHAR(4000))
FROM sys.extended_properties ep
JOIN sys.objects o ON o.object_id = ep.major_id
JOIN sys.schemas s ON s.schema_id = o.schema_id
WHERE ep.minor_id = 0
  AND ep.name = 'MS_Description'
  AND s.name = %s
  AND o.name = '%s'`, schemaExpr, escTable)

	case "clickhouse":
		dbExpr := "currentDatabase()"
		if schema != "" {
			dbExpr = "'" + escSchema + "'"
		}
		return fmt.Sprintf(`SELECT comment
FROM system.tables
WHERE database = %s
  AND name = '%s'
LIMIT 1`, dbExpr, escTable)

	default:
		return ""
	}
}

func queryTableComment(ctx context.Context, db *sql.DB, dialectName, schema, table, username string) string {
	q := buildTableCommentSQL(dialectName, schema, table, username)
	if q == "" {
		return ""
	}
	var comment sql.NullString
	if err := db.QueryRowContext(ctx, q).Scan(&comment); err != nil {
		// Table comment discovery is best-effort so restricted catalog views never fail DescribeTable.
		return ""
	}
	return strings.TrimSpace(comment.String)
}

func buildDescribeTableSQL(dialectName, schema, table, username string) string {
	escSchema := escapeSQLLiteral(schema)
	escTable := escapeSQLLiteral(table)

	switch strings.ToLower(strings.TrimSpace(dialectName)) {
	case "mysql", "doris", "starrocks":
		schemaExpr := "DATABASE()"
		if schema != "" {
			schemaExpr = "'" + escSchema + "'"
		}
		return fmt.Sprintf(`SELECT COLUMN_NAME, COLUMN_TYPE, DATA_TYPE, IS_NULLABLE,
       CASE WHEN COLUMN_KEY = 'PRI' THEN 1 ELSE 0 END,
       CASE WHEN LOWER(COALESCE(EXTRA, '')) LIKE '%%auto_increment%%' THEN 1 ELSE 0 END,
       COALESCE(COLUMN_DEFAULT, ''),
       COALESCE(CHARACTER_MAXIMUM_LENGTH, 0),
       COALESCE(NUMERIC_PRECISION, 0),
       COALESCE(NUMERIC_SCALE, 0),
       COALESCE(COLUMN_COMMENT, '')
FROM information_schema.COLUMNS
WHERE TABLE_SCHEMA = %s
  AND TABLE_NAME = '%s'
ORDER BY ORDINAL_POSITION`, schemaExpr, escTable)

	case "postgresql", "greenplum":
		schemaExpr := "current_schema()"
		if schema != "" {
			schemaExpr = "'" + escSchema + "'"
		}
		// Greenplum 6 (PG 9.4-based) lacks information_schema.columns.is_identity.
		autoIncExpr := `(COALESCE(c.is_identity, 'NO') = 'YES' OR COALESCE(c.column_default, '') LIKE 'nextval(%%')`
		if strings.EqualFold(strings.TrimSpace(dialectName), "greenplum") {
			autoIncExpr = `(COALESCE(c.column_default, '') LIKE 'nextval(%%')`
		}
		return fmt.Sprintf(`SELECT c.column_name,
       c.udt_name,
       c.data_type,
       c.is_nullable,
       EXISTS (
           SELECT 1
           FROM pg_catalog.pg_index i
           JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
           JOIN pg_catalog.pg_class cls ON cls.oid = i.indrelid
           JOIN pg_catalog.pg_namespace ns ON ns.oid = cls.relnamespace
           WHERE i.indisprimary
             AND ns.nspname = c.table_schema
             AND cls.relname = c.table_name
             AND a.attname = c.column_name
       ),
       %s,
       COALESCE(c.column_default, ''),
       COALESCE(c.character_maximum_length, 0),
       COALESCE(c.numeric_precision, 0),
       COALESCE(c.numeric_scale, 0),
       COALESCE(pg_catalog.col_description(cls.oid, c.ordinal_position::int), '')
FROM information_schema.columns c
JOIN pg_catalog.pg_namespace ns ON ns.nspname = c.table_schema
JOIN pg_catalog.pg_class cls ON cls.relnamespace = ns.oid AND cls.relname = c.table_name
WHERE c.table_schema = %s
  AND c.table_name = '%s'
ORDER BY c.ordinal_position`, autoIncExpr, schemaExpr, escTable)

	case "oracle":
		ownerExpr := "USER"
		if schema != "" {
			ownerExpr = fmt.Sprintf("UPPER('%s')", escSchema)
		} else if strings.TrimSpace(username) != "" {
			ownerExpr = fmt.Sprintf("UPPER('%s')", escapeSQLLiteral(strings.TrimSpace(username)))
		}
		// DATA_DEFAULT is LONG in Oracle (incompatible with COALESCE), and
		// IDENTITY_COLUMN requires 12c+; keep placeholders for broad version support.
		return fmt.Sprintf(`SELECT c.COLUMN_NAME, c.DATA_TYPE, c.DATA_TYPE, c.NULLABLE,
       CASE WHEN pk.COLUMN_NAME IS NOT NULL THEN 1 ELSE 0 END,
       0,
       '',
       COALESCE(c.DATA_LENGTH, 0),
       COALESCE(c.DATA_PRECISION, 0),
       COALESCE(c.DATA_SCALE, 0),
       COALESCE(cc.COMMENTS, '')
FROM ALL_TAB_COLUMNS c
LEFT JOIN ALL_COL_COMMENTS cc
  ON cc.OWNER = c.OWNER AND cc.TABLE_NAME = c.TABLE_NAME AND cc.COLUMN_NAME = c.COLUMN_NAME
LEFT JOIN (
    SELECT acc.OWNER, acc.TABLE_NAME, acc.COLUMN_NAME
    FROM ALL_CONSTRAINTS ac
    JOIN ALL_CONS_COLUMNS acc
      ON ac.OWNER = acc.OWNER AND ac.CONSTRAINT_NAME = acc.CONSTRAINT_NAME
    WHERE ac.CONSTRAINT_TYPE = 'P'
) pk
  ON pk.OWNER = c.OWNER AND pk.TABLE_NAME = c.TABLE_NAME AND pk.COLUMN_NAME = c.COLUMN_NAME
WHERE c.OWNER = %s
  AND (c.TABLE_NAME = '%s' OR c.TABLE_NAME = UPPER('%s'))
ORDER BY c.COLUMN_ID`, ownerExpr, escTable, escTable)

	case "sqlserver":
		schemaExpr := "SCHEMA_NAME()"
		if schema != "" {
			schemaExpr = "'" + escSchema + "'"
		}
		return fmt.Sprintf(`SELECT c.COLUMN_NAME, c.DATA_TYPE, c.DATA_TYPE, c.IS_NULLABLE,
       CASE WHEN pk.COLUMN_NAME IS NOT NULL THEN 1 ELSE 0 END,
       CASE WHEN COALESCE(COLUMNPROPERTY(OBJECT_ID(QUOTENAME(c.TABLE_SCHEMA) + '.' + QUOTENAME(c.TABLE_NAME)), c.COLUMN_NAME, 'IsIdentity'), 0) = 1 THEN 1 ELSE 0 END,
       COALESCE(c.COLUMN_DEFAULT, ''),
       COALESCE(c.CHARACTER_MAXIMUM_LENGTH, 0),
       COALESCE(c.NUMERIC_PRECISION, 0),
       COALESCE(c.NUMERIC_SCALE, 0),
       ''
FROM INFORMATION_SCHEMA.COLUMNS c
LEFT JOIN (
    SELECT ku.TABLE_SCHEMA, ku.TABLE_NAME, ku.COLUMN_NAME
    FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc
    JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE ku
      ON tc.CONSTRAINT_NAME = ku.CONSTRAINT_NAME AND tc.TABLE_SCHEMA = ku.TABLE_SCHEMA
    WHERE tc.CONSTRAINT_TYPE = 'PRIMARY KEY'
) pk
  ON pk.TABLE_SCHEMA = c.TABLE_SCHEMA AND pk.TABLE_NAME = c.TABLE_NAME AND pk.COLUMN_NAME = c.COLUMN_NAME
WHERE c.TABLE_SCHEMA = %s
  AND c.TABLE_NAME = '%s'
ORDER BY c.ORDINAL_POSITION`, schemaExpr, escTable)

	case "clickhouse":
		dbExpr := "currentDatabase()"
		if schema != "" {
			dbExpr = "'" + escSchema + "'"
		}
		return fmt.Sprintf(`SELECT name, type, type,
       CASE WHEN startsWith(type, 'Nullable(') THEN 'YES' ELSE 'NO' END,
       is_in_primary_key,
       0,
       default_expression,
       0, 0, 0,
       comment
FROM system.columns
WHERE database = %s
  AND table = '%s'
ORDER BY position`, dbExpr, escTable)

	default:
		return ""
	}
}

func normalizeTableType(raw string) string {
	u := strings.ToUpper(strings.TrimSpace(raw))
	switch {
	case strings.Contains(u, "VIEW"):
		return "VIEW"
	case u == "BASE TABLE", u == "TABLE", u == "":
		return "TABLE"
	default:
		return u
	}
}

func introspectMapSourceType(rawType, dataType string) string {
	mapSrc := strings.TrimSpace(dataType)
	if mapSrc == "" {
		return strings.TrimSpace(rawType)
	}
	// MySQL information_schema.COLUMNS.DATA_TYPE drops the UNSIGNED modifier
	// that only appears in COLUMN_TYPE (e.g. "bigint unsigned").
	if strings.Contains(strings.ToUpper(rawType), "UNSIGNED") && !strings.Contains(strings.ToUpper(mapSrc), "UNSIGNED") {
		return strings.TrimSpace(rawType)
	}
	return mapSrc
}

func isNullableString(raw string) bool {
	u := strings.ToUpper(strings.TrimSpace(raw))
	return u == "YES" || u == "Y" || u == "TRUE" || u == "1"
}

// RegisterPluginMetadata registers the shared RDBMS Introspector and standard
// PluginDescriptors for a dialect's reader and optional writer plugins.
func RegisterPluginMetadata(readerName, writerName, family string, d Dialect) {
	intro := NewIntrospector(d)
	var names []string
	if readerName != "" {
		names = append(names, readerName)
		spi.RegisterDescriptor(spi.PluginDescriptor{
			Name:         readerName,
			Kind:         "reader",
			Family:       family,
			Capabilities: []string{"introspect", "split_pk", "auto_pk"},
			Params:       StandardReaderParams(),
		})
	}
	if writerName != "" {
		names = append(names, writerName)
		spi.RegisterDescriptor(spi.PluginDescriptor{
			Name:         writerName,
			Kind:         "writer",
			Family:       family,
			Capabilities: []string{"introspect", "pre_sql", "post_sql"},
			Params:       StandardWriterParams(),
		})
	}
	if len(names) > 0 {
		spi.RegisterIntrospector(intro, names...)
	}
}

// StandardReaderParams returns the common parameter schema shared by RDBMS readers.
func StandardReaderParams() []spi.ParamSpec {
	return []spi.ParamSpec{
		{Name: "connection", Type: "array", Required: true, Description: "Connection list containing jdbcUrl, table or querySql"},
		{Name: "username", Type: "string", Description: "Database username"},
		{Name: "password", Type: "string", Secret: true, Description: "Database password"},
		{Name: "column", Type: "array", Default: []string{"*"}, Description: "Columns to read"},
		{Name: "where", Type: "string", Description: "Optional SQL WHERE filter predicate"},
		{Name: "splitPk", Type: "string", Description: "Column used to split parallel range queries"},
		{Name: "autoPk", Type: "bool", Default: false, Description: "Automatically detect a primary/unique key for splitting"},
		{Name: "planTimeout", Type: "int", Default: 60, Description: "Per-step timeout in seconds for split planning queries (metadata and MIN/MAX probes)"},
		{Name: "fetchSize", Type: "int", Default: 1024, Description: "Rows fetched per round trip"},
		{Name: "preSql", Type: "array", Description: "SQL statements executed before reading"},
		{Name: "session", Type: "array", Description: "Session initialization SQL statements"},
	}
}

// StandardWriterParams returns the common parameter schema shared by RDBMS writers.
func StandardWriterParams() []spi.ParamSpec {
	return []spi.ParamSpec{
		{Name: "connection", Type: "array", Required: true, Description: "Connection list containing jdbcUrl and table"},
		{Name: "username", Type: "string", Description: "Database username"},
		{Name: "password", Type: "string", Secret: true, Description: "Database password"},
		{Name: "column", Type: "array", Required: true, Description: "Target columns to write"},
		{Name: "writeMode", Type: "string", Default: "insert", Description: "Write mode: insert, replace, or update(k1,k2)"},
		{Name: "batchSize", Type: "int", Default: 1024, Description: "Rows per batch insert"},
		{Name: "preSql", Type: "array", Description: "SQL statements executed before writing"},
		{Name: "postSql", Type: "array", Description: "SQL statements executed after writing"},
		{Name: "session", Type: "array", Description: "Session initialization SQL statements"},
	}
}
