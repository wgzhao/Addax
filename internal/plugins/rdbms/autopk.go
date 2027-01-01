package rdbms

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

type pkCandidate struct {
	column  string
	colType string
	keyType string // "PRI" or "UNI"
}

// detectPrimaryKey probes database metadata to find the best single-column
// primary key or unique key for parallel splitting, mirroring Java Addax's
// GetPrimaryKeyUtil behavior (single-column keys only, numeric preferred).
// Returns the selected column name and whether it is a PRIMARY KEY (guaranteed NOT NULL).
func (r *Reader) detectPrimaryKey(ctx context.Context, db *sql.DB, rawTable string) (string, bool, error) {
	schema, tableName, tableQuoted := splitSchemaAndTable(rawTable)
	query := buildPrimaryKeyQuery(r.dialect.Name(), schema, tableName, tableQuoted, r.param.Username)
	if query == "" {
		return "", false, nil
	}
	r.log().Debug(r.dialect.Name(), "autoPk probe SQL for %s: %s", rawTable, strings.Join(strings.Fields(query), " "))

	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		if ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			r.log().Error(r.dialect.Name(), "autoPk metadata query failed for %s: %v", rawTable, err)
			return "", false, fmt.Errorf("%s reader autoPk metadata query for table %s failed: %w", r.dialect.Name(), rawTable, err)
		}
		r.log().Warn(r.dialect.Name(), "autoPk metadata query failed for %s: %v", rawTable, err)
		return "", false, nil
	}
	defer rows.Close()

	var candidates []pkCandidate
	for rows.Next() {
		var col, colType, keyType sql.NullString
		if err := rows.Scan(&col, &colType, &keyType); err != nil {
			r.log().Warn(r.dialect.Name(), "autoPk metadata scan failed for %s: %v", rawTable, err)
			break
		}
		name := strings.TrimSpace(col.String)
		if name == "" {
			continue
		}
		candidates = append(candidates, pkCandidate{
			column:  name,
			colType: strings.TrimSpace(colType.String),
			keyType: strings.ToUpper(strings.TrimSpace(keyType.String)),
		})
	}
	if err := rows.Err(); err != nil {
		if ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			r.log().Error(r.dialect.Name(), "autoPk metadata iteration failed for %s: %v", rawTable, err)
			return "", false, fmt.Errorf("%s reader autoPk metadata iteration for table %s failed: %w", r.dialect.Name(), rawTable, err)
		}
		r.log().Warn(r.dialect.Name(), "autoPk metadata iteration failed for %s: %v", rawTable, err)
		return "", false, nil
	}
	if len(candidates) > 0 {
		r.log().Debug(r.dialect.Name(), "autoPk candidates for %s: %+v", rawTable, candidates)
	}
	chosen, ok := chooseBestCandidate(candidates)
	if !ok {
		return "", false, nil
	}
	return chosen.column, chosen.keyType == "PRI", nil
}

func splitSchemaAndTable(raw string) (schema, table string, tableQuoted bool) {
	s := strings.TrimSpace(raw)
	if idx := strings.IndexByte(s, '.'); idx >= 0 {
		schema = strings.TrimSpace(s[:idx])
		table = strings.TrimSpace(s[idx+1:])
	} else {
		table = s
	}
	tableQuoted = len(table) >= 2 && table[0] == '"' && table[len(table)-1] == '"'
	schema = unquoteIdent(schema)
	table = unquoteIdent(table)
	return schema, table, tableQuoted
}

func unquoteIdent(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 2 {
		if (s[0] == '"' && s[len(s)-1] == '"') ||
			(s[0] == '`' && s[len(s)-1] == '`') ||
			(s[0] == '[' && s[len(s)-1] == ']') {
			return s[1 : len(s)-1]
		}
	}
	return s
}

func escapeSQLLiteral(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}

// buildPrimaryKeyQuery generates the dialect-specific metadata query returning
// (column_name, column_type, key_type) for single-column PRIMARY KEY and UNIQUE constraints.
func buildPrimaryKeyQuery(dialectName, schema, tableName string, tableQuoted bool, username string) string {
	if tableName == "" {
		return ""
	}
	escTable := escapeSQLLiteral(tableName)
	escSchema := escapeSQLLiteral(schema)

	switch strings.ToLower(strings.TrimSpace(dialectName)) {
	case "mysql", "doris", "starrocks":
		schemaExpr := "(SELECT SCHEMA())"
		if schema != "" {
			schemaExpr = "'" + escSchema + "'"
		}
		return fmt.Sprintf(`
SELECT c.COLUMN_NAME, UPPER(c.DATA_TYPE) AS COLUMN_TYPE,
       CASE WHEN s.INDEX_NAME = 'PRIMARY' THEN 'PRI' ELSE 'UNI' END AS KEY_TYPE
FROM INFORMATION_SCHEMA.STATISTICS s
JOIN INFORMATION_SCHEMA.COLUMNS c
  ON c.TABLE_SCHEMA = s.TABLE_SCHEMA
 AND c.TABLE_NAME = s.TABLE_NAME
 AND c.COLUMN_NAME = s.COLUMN_NAME
WHERE s.TABLE_SCHEMA = %s
  AND s.TABLE_NAME = '%s'
  AND s.NON_UNIQUE = 0
  AND (
      SELECT COUNT(*) FROM INFORMATION_SCHEMA.STATISTICS s2
      WHERE s2.TABLE_SCHEMA = s.TABLE_SCHEMA
        AND s2.TABLE_NAME = s.TABLE_NAME
        AND s2.INDEX_NAME = s.INDEX_NAME
  ) = 1
ORDER BY CASE WHEN s.INDEX_NAME = 'PRIMARY' THEN 0 ELSE 1 END, c.DATA_TYPE ASC`, schemaExpr, escTable)

	case "postgresql", "postgres", "greenplum":
		schemaExpr := "(SELECT CURRENT_SCHEMA())"
		if schema != "" {
			schemaExpr = "'" + escSchema + "'"
		}
		return fmt.Sprintf(`
SELECT a.attname AS COLUMN_NAME,
       UPPER(format_type(a.atttypid, a.atttypmod)) AS COLUMN_TYPE,
       CASE WHEN con.contype = 'p' THEN 'PRI' ELSE 'UNI' END AS KEY_TYPE
FROM pg_constraint con
JOIN pg_class rel ON rel.oid = con.conrelid
JOIN pg_namespace nsp ON nsp.oid = rel.relnamespace
JOIN pg_attribute a ON a.attnum = ANY(con.conkey) AND a.attrelid = con.conrelid
WHERE nsp.nspname = %s
  AND rel.relname = '%s'
  AND con.contype IN ('p', 'u')
  AND array_length(con.conkey, 1) = 1
ORDER BY con.contype ASC, a.atttypid ASC`, schemaExpr, escTable)

	case "sqlserver", "mssql":
		schemaExpr := "(SELECT SCHEMA_NAME())"
		if schema != "" {
			schemaExpr = "'" + escSchema + "'"
		}
		return fmt.Sprintf(`
SELECT kc.COLUMN_NAME, UPPER(c.DATA_TYPE) AS COLUMN_TYPE,
       CASE WHEN tc.CONSTRAINT_TYPE = 'PRIMARY KEY' THEN 'PRI' ELSE 'UNI' END AS KEY_TYPE
FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc
JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE kc
  ON tc.CONSTRAINT_NAME = kc.CONSTRAINT_NAME AND tc.TABLE_SCHEMA = kc.TABLE_SCHEMA
JOIN INFORMATION_SCHEMA.COLUMNS c
  ON kc.TABLE_SCHEMA = c.TABLE_SCHEMA AND kc.TABLE_NAME = c.TABLE_NAME AND kc.COLUMN_NAME = c.COLUMN_NAME
WHERE tc.CONSTRAINT_TYPE IN ('PRIMARY KEY', 'UNIQUE')
  AND kc.TABLE_SCHEMA = %s
  AND kc.TABLE_NAME = '%s'
  AND (
      SELECT COUNT(*) FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE kc2
      WHERE kc2.CONSTRAINT_NAME = kc.CONSTRAINT_NAME AND kc2.TABLE_SCHEMA = kc.TABLE_SCHEMA
  ) = 1
ORDER BY CASE WHEN tc.CONSTRAINT_TYPE = 'PRIMARY KEY' THEN 0 ELSE 1 END, c.DATA_TYPE ASC`, schemaExpr, escTable)

	case "oracle":
		ownerSource := schema
		if ownerSource == "" {
			ownerSource = username
		}
		ownerExpr := "SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')"
		if ownerSource != "" {
			ownerExpr = "'" + escapeSQLLiteral(strings.ToUpper(ownerSource)) + "'"
		}
		normTable := escTable
		if !tableQuoted {
			normTable = strings.ToUpper(escTable)
		}
		return fmt.Sprintf(`
SELECT acc.column_name, UPPER(cc.data_type) AS COLUMN_TYPE,
       CASE WHEN ac.constraint_type = 'P' THEN 'PRI' ELSE 'UNI' END AS KEY_TYPE
FROM all_constraints ac
JOIN all_cons_columns acc ON ac.constraint_name = acc.constraint_name AND ac.owner = acc.owner
JOIN all_tab_columns cc ON acc.owner = cc.owner AND acc.table_name = cc.table_name AND acc.column_name = cc.column_name
WHERE ac.constraint_type IN ('P', 'U')
  AND ac.owner = %s
  AND acc.table_name = '%s'
  AND (
      SELECT COUNT(*) FROM all_cons_columns acc2
      WHERE acc2.constraint_name = ac.constraint_name AND acc2.owner = ac.owner
  ) = 1
ORDER BY ac.constraint_type ASC, cc.data_type ASC`, ownerExpr, normTable)

	case "sqlite", "sqlite3":
		return fmt.Sprintf(`
SELECT name AS column_name, UPPER(type) AS column_type, 'PRI' AS key_type
FROM pragma_table_info('%[1]s')
WHERE pk > 0
  AND (SELECT COUNT(*) FROM pragma_table_info('%[1]s') WHERE pk > 0) = 1
UNION ALL
SELECT t.name AS column_name, UPPER(t.type) AS column_type, 'UNI' AS key_type
FROM pragma_index_list('%[1]s') AS il
JOIN pragma_index_info(il.name) AS ii
JOIN pragma_table_info('%[1]s') AS t ON t.name = ii.name
WHERE il."unique" = 1 AND il.origin != 'pk'
GROUP BY il.name
HAVING COUNT(*) = 1`, escTable)

	case "clickhouse":
		schemaExpr := "(SELECT currentDatabase())"
		if schema != "" {
			schemaExpr = "'" + escSchema + "'"
		}
		return fmt.Sprintf(`
SELECT name AS column_name, type AS column_type, 'PRI' AS key_type
FROM system.columns
WHERE database = %s
  AND table = '%s'
  AND is_in_primary_key = 1
ORDER BY type ASC`, schemaExpr, escTable)

	default:
		return ""
	}
}

// chooseBestCandidate selects the optimal split key from single-column candidates:
// 1. If only one candidate exists, return it.
// 2. Otherwise prefer numeric types (integer > decimal/float), preferring PRI over UNI.
// 3. Fall back to the first candidate (PRI ordered ahead of UNI).
func chooseBestCandidate(candidates []pkCandidate) (pkCandidate, bool) {
	if len(candidates) == 0 {
		return pkCandidate{}, false
	}
	if len(candidates) == 1 {
		return candidates[0], true
	}

	bestIdx := -1
	bestScore := -1
	for i, c := range candidates {
		score := numericTypeRank(c.colType)
		if score == 0 {
			continue
		}
		// Tie-break in favor of PRIMARY KEY over UNIQUE index.
		total := score * 10
		if c.keyType == "PRI" {
			total += 5
		}
		if total > bestScore {
			bestScore = total
			bestIdx = i
		}
	}
	if bestIdx >= 0 {
		return candidates[bestIdx], true
	}
	return candidates[0], true
}

// numericTypeRank scores SQL type names for split key suitability (0 = non-numeric).
func numericTypeRank(raw string) int {
	t := strings.ToUpper(strings.TrimSpace(raw))
	// Strip Nullable(...), LowCardinality(...), and precision/scale modifiers like NUMBER(18,0).
	for _, wrap := range []string{"NULLABLE(", "LOWCARDINALITY("} {
		if strings.HasPrefix(t, wrap) && strings.HasSuffix(t, ")") {
			t = strings.TrimSpace(t[len(wrap) : len(t)-1])
		}
	}
	if idx := strings.IndexByte(t, '('); idx >= 0 {
		t = strings.TrimSpace(t[:idx])
	}
	if fields := strings.Fields(t); len(fields) > 0 {
		t = fields[0]
		if t == "UNSIGNED" && len(fields) > 1 {
			t = fields[1]
		}
	}

	switch t {
	case "BIGINT", "INT8", "INT64", "UINT64", "INT", "INTEGER", "INT4", "INT32", "UINT32",
		"MEDIUMINT", "SMALLINT", "INT2", "INT16", "UINT16", "TINYINT", "INT1", "UINT8", "SERIAL", "BIGSERIAL":
		return 2
	case "DECIMAL", "DEC", "FIXED", "NUMERIC", "NUMBER", "MONEY", "SMALLMONEY", "FLOAT", "FLOAT32", "FLOAT64", "REAL", "DOUBLE":
		return 1
	default:
		return 0
	}
}
