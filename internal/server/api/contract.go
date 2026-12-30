package api

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/spi"
)

// ContractFinding describes one issue or advisory discovered when checking a
// collection's column/partition contract against the actual target table.
type ContractFinding struct {
	Severity string `json:"severity"` // "ERROR" | "WARNING"
	Code     string `json:"code"`
	Column   string `json:"column,omitempty"`
	Expected string `json:"expected,omitempty"`
	Actual   string `json:"actual,omitempty"`
	Message  string `json:"message"`
}

// TargetContractReport summarizes the contract validation outcome for a collection.
type TargetContractReport struct {
	Status       string             `json:"status"` // "READY" | "WARNING" | "ERROR"
	SchemaMode   string             `json:"schemaMode"`
	TargetFamily string             `json:"targetFamily,omitempty"`
	Dialect      string             `json:"dialect,omitempty"`
	CheckedAt    int64              `json:"checkedAt"`
	Fingerprint  string             `json:"fingerprint"`
	TargetExists bool               `json:"targetExists"`
	TargetTable  *spi.TableMetadata `json:"targetTable,omitempty"`
	Findings     []ContractFinding  `json:"findings"`
}

// DDLPlan describes the schema evolution action and statements (if any) for a
// collection under MANAGED vs EXTERNAL schema management.
type DDLPlan struct {
	Action     string   `json:"action"` // CREATE_TABLE | ALTER_TABLE | NO_CHANGE | VALIDATE_EXTERNAL
	Summary    string   `json:"summary"`
	Statements []string `json:"statements"`
}

// ResolveTargetDialect infers a normalized SQL/DDL dialect identifier from a
// target DataSource's plugin name and targetFamily.
func ResolveTargetDialect(dst *store.DataSource) string {
	if dst == nil {
		return "rdbms"
	}
	if strings.EqualFold(dst.TargetFamily, store.TargetFamilyHDFS) {
		return "hive"
	}
	p := strings.ToLower(strings.TrimSpace(dst.Plugin))
	switch {
	case strings.Contains(p, "hdfs"), strings.Contains(p, "hive"):
		return "hive"
	case strings.Contains(p, "postgres"), strings.Contains(p, "greenplum"):
		return "postgresql"
	case strings.Contains(p, "sqlite"):
		return "sqlite"
	case strings.Contains(p, "clickhouse"):
		return "clickhouse"
	case strings.Contains(p, "doris"), strings.Contains(p, "starrocks"):
		return "doris"
	case strings.Contains(p, "oracle"):
		return "oracle"
	case strings.Contains(p, "sqlserver"), strings.Contains(p, "mssql"):
		return "sqlserver"
	case strings.Contains(p, "mysql"):
		return "mysql"
	default:
		return "mysql"
	}
}

// MapTargetType translates a source column's canonical/raw type into a target
// dialect column type string.
func MapTargetType(col spi.ColumnMetadata, dialect string) string {
	canon := strings.ToUpper(strings.TrimSpace(col.CanonicalType))
	if canon == "" {
		canon = inferCanonicalFromRaw(col.RawType)
	}
	d := strings.ToLower(strings.TrimSpace(dialect))

	prec := col.Precision
	scale := col.Scale
	if prec <= 0 {
		prec = 18
		if scale <= 0 {
			scale = 4
		}
	}

	switch d {
	case "hive", "hdfs":
		switch canon {
		case "BOOL", "BOOLEAN":
			return "BOOLEAN"
		case "INT", "INT32":
			return "INT"
		case "LONG", "INT64":
			return "BIGINT"
		case "FLOAT", "FLOAT32":
			return "FLOAT"
		case "DOUBLE", "FLOAT64":
			return "DOUBLE"
		case "DECIMAL":
			return fmt.Sprintf("DECIMAL(%d,%d)", prec, scale)
		case "DATE":
			return "DATE"
		case "TIMESTAMP", "DATETIME":
			return "TIMESTAMP"
		case "BYTES", "BINARY":
			return "BINARY"
		default:
			return "STRING"
		}

	case "postgresql":
		switch canon {
		case "BOOL", "BOOLEAN":
			return "BOOLEAN"
		case "INT", "INT32":
			return "INTEGER"
		case "LONG", "INT64":
			return "BIGINT"
		case "FLOAT", "FLOAT32":
			return "REAL"
		case "DOUBLE", "FLOAT64":
			return "DOUBLE PRECISION"
		case "DECIMAL":
			return fmt.Sprintf("NUMERIC(%d,%d)", prec, scale)
		case "DATE":
			return "DATE"
		case "TIMESTAMP", "DATETIME":
			return "TIMESTAMP"
		case "BYTES", "BINARY":
			return "BYTEA"
		default:
			if col.Length > 0 && col.Length <= 4000 {
				return fmt.Sprintf("VARCHAR(%d)", col.Length)
			}
			return "TEXT"
		}

	case "sqlite":
		switch canon {
		case "BOOL", "BOOLEAN", "INT", "INT32", "LONG", "INT64":
			return "INTEGER"
		case "FLOAT", "FLOAT32", "DOUBLE", "FLOAT64", "DECIMAL":
			return "REAL"
		case "BYTES", "BINARY":
			return "BLOB"
		default:
			return "TEXT"
		}

	case "clickhouse":
		switch canon {
		case "BOOL", "BOOLEAN":
			return "Bool"
		case "INT", "INT32":
			return "Int32"
		case "LONG", "INT64":
			return "Int64"
		case "FLOAT", "FLOAT32":
			return "Float32"
		case "DOUBLE", "FLOAT64":
			return "Float64"
		case "DECIMAL":
			return fmt.Sprintf("Decimal(%d,%d)", prec, scale)
		case "DATE":
			return "Date"
		case "TIMESTAMP", "DATETIME":
			return "DateTime64(3)"
		default:
			return "String"
		}

	case "oracle":
		switch canon {
		case "BOOL", "BOOLEAN":
			return "NUMBER(1)"
		case "INT", "INT32":
			return "NUMBER(10)"
		case "LONG", "INT64":
			return "NUMBER(19)"
		case "FLOAT", "FLOAT32", "DOUBLE", "FLOAT64":
			return "BINARY_DOUBLE"
		case "DECIMAL":
			return fmt.Sprintf("NUMBER(%d,%d)", prec, scale)
		case "DATE":
			return "DATE"
		case "TIMESTAMP", "DATETIME":
			return "TIMESTAMP"
		case "BYTES", "BINARY":
			return "BLOB"
		default:
			if col.Length > 0 && col.Length <= 4000 {
				return fmt.Sprintf("VARCHAR2(%d)", col.Length)
			}
			return "CLOB"
		}

	case "sqlserver":
		switch canon {
		case "BOOL", "BOOLEAN":
			return "BIT"
		case "INT", "INT32":
			return "INT"
		case "LONG", "INT64":
			return "BIGINT"
		case "FLOAT", "FLOAT32", "DOUBLE", "FLOAT64":
			return "FLOAT"
		case "DECIMAL":
			return fmt.Sprintf("DECIMAL(%d,%d)", prec, scale)
		case "DATE":
			return "DATE"
		case "TIMESTAMP", "DATETIME":
			return "DATETIME2"
		case "BYTES", "BINARY":
			return "VARBINARY(MAX)"
		default:
			if col.Length > 0 && col.Length <= 4000 {
				return fmt.Sprintf("NVARCHAR(%d)", col.Length)
			}
			return "NVARCHAR(MAX)"
		}

	default: // mysql, doris, starrocks
		switch canon {
		case "BOOL", "BOOLEAN":
			return "TINYINT(1)"
		case "INT", "INT32":
			return "INT"
		case "LONG", "INT64":
			return "BIGINT"
		case "FLOAT", "FLOAT32":
			return "FLOAT"
		case "DOUBLE", "FLOAT64":
			return "DOUBLE"
		case "DECIMAL":
			return fmt.Sprintf("DECIMAL(%d,%d)", prec, scale)
		case "DATE":
			return "DATE"
		case "TIMESTAMP", "DATETIME":
			return "DATETIME"
		case "BYTES", "BINARY":
			return "LONGBLOB"
		default:
			if col.Length > 0 && col.Length <= 4000 {
				return fmt.Sprintf("VARCHAR(%d)", col.Length)
			}
			if d == "doris" {
				return "STRING"
			}
			return "TEXT"
		}
	}
}

func inferCanonicalFromRaw(raw string) string {
	u := strings.ToUpper(strings.TrimSpace(raw))
	switch {
	case strings.Contains(u, "BOOL"), u == "BIT":
		return "BOOL"
	case strings.Contains(u, "BIGINT"), strings.Contains(u, "INT64"), strings.Contains(u, "LONG"):
		return "LONG"
	case strings.Contains(u, "INT"):
		return "INT"
	case strings.Contains(u, "DECIMAL"), strings.Contains(u, "NUMERIC"):
		return "DECIMAL"
	case strings.Contains(u, "DOUBLE"), strings.Contains(u, "FLOAT"), strings.Contains(u, "REAL"):
		return "DOUBLE"
	case strings.Contains(u, "TIMESTAMP"), strings.Contains(u, "DATETIME"):
		return "TIMESTAMP"
	case u == "DATE":
		return "DATE"
	case strings.Contains(u, "BLOB"), strings.Contains(u, "BINARY"), strings.Contains(u, "BYTEA"):
		return "BYTES"
	default:
		return "STRING"
	}
}

// ComputeSchemaFingerprint computes a deterministic SHA-256 hex digest of a
// target table's column schema for drift detection.
func ComputeSchemaFingerprint(meta *spi.TableMetadata) string {
	if meta == nil || len(meta.Columns) == 0 {
		return ""
	}
	var b strings.Builder
	for _, c := range meta.Columns {
		b.WriteString(strings.ToLower(strings.TrimSpace(c.Name)))
		b.WriteByte('|')
		b.WriteString(strings.ToLower(strings.TrimSpace(c.RawType)))
		b.WriteByte('|')
		if c.Nullable {
			b.WriteByte('1')
		} else {
			b.WriteByte('0')
		}
		b.WriteByte('|')
		if c.PrimaryKey {
			b.WriteByte('1')
		} else {
			b.WriteByte('0')
		}
		b.WriteByte('\n')
	}
	sum := sha256.Sum256([]byte(b.String()))
	return hex.EncodeToString(sum[:16])
}

// ValidateTargetContract compares a collection's active column mappings and
// partition bindings against the actual target table metadata.
func ValidateTargetContract(
	col *store.Collection,
	mappings []store.ColumnMapping,
	partitions []store.PartitionBinding,
	targetMeta *spi.TableMetadata,
	targetDialect string,
	targetFamily string,
) TargetContractReport {
	mode := strings.ToUpper(strings.TrimSpace(col.SchemaMode))
	if mode == "" {
		mode = store.SchemaModeManaged
	}

	report := TargetContractReport{
		Status:       "READY",
		SchemaMode:   mode,
		TargetFamily: targetFamily,
		Dialect:      targetDialect,
		CheckedAt:    time.Now().UnixMilli(),
		TargetExists: targetMeta != nil && len(targetMeta.Columns) > 0,
		TargetTable:  targetMeta,
		Findings:     []ContractFinding{},
	}

	if !report.TargetExists {
		sev := "WARNING"
		msg := "target table does not exist yet; apply managed DDL to create it"
		if mode == store.SchemaModeExternal {
			sev = "ERROR"
			msg = "external-managed target table does not exist and platform will not execute DDL"
		}
		report.Findings = append(report.Findings, ContractFinding{
			Severity: sev,
			Code:     "TARGET_TABLE_MISSING",
			Message:  msg,
		})
		report.Status = summarizeFindings(report.Findings)
		return report
	}

	report.Fingerprint = ComputeSchemaFingerprint(targetMeta)

	targetCols := make(map[string]spi.ColumnMetadata, len(targetMeta.Columns))
	for _, tc := range targetMeta.Columns {
		targetCols[strings.ToLower(strings.TrimSpace(tc.Name))] = tc
	}

	mappedTargets := make(map[string]bool, len(mappings))
	for _, m := range mappings {
		if !m.SourceActive {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(m.TargetColumn))
		if key == "" {
			continue
		}
		mappedTargets[key] = true
		tc, exists := targetCols[key]
		if !exists {
			sev := "WARNING"
			msg := fmt.Sprintf("target column %q is missing; apply managed DDL to add it", m.TargetColumn)
			if mode == store.SchemaModeExternal {
				sev = "ERROR"
				msg = fmt.Sprintf("mapped target column %q does not exist in external-managed target table", m.TargetColumn)
			}
			report.Findings = append(report.Findings, ContractFinding{
				Severity: sev,
				Code:     "TARGET_COLUMN_MISSING",
				Column:   m.TargetColumn,
				Expected: m.TargetType,
				Message:  msg,
			})
			continue
		}

		// Check broad type compatibility when both canonical types are known.
		srcCanon := normalizeBroadType(m.CanonicalType, m.SourceType)
		dstCanon := normalizeBroadType(tc.CanonicalType, tc.RawType)
		if !typesCompatible(srcCanon, dstCanon) {
			report.Findings = append(report.Findings, ContractFinding{
				Severity: "WARNING",
				Code:     "TYPE_INCOMPATIBLE",
				Column:   m.TargetColumn,
				Expected: srcCanon,
				Actual:   dstCanon,
				Message:  fmt.Sprintf("column %q maps %s to %s (%s); verify implicit conversion", m.TargetColumn, srcCanon, dstCanon, tc.RawType),
			})
		}
	}

	// Flag unmapped NOT NULL target columns that may reject writes.
	partSet := make(map[string]bool, len(partitions))
	for _, p := range partitions {
		partSet[strings.ToLower(strings.TrimSpace(p.PartitionName))] = true
	}
	for _, tc := range targetMeta.Columns {
		key := strings.ToLower(strings.TrimSpace(tc.Name))
		if mappedTargets[key] || partSet[key] {
			continue
		}
		if !tc.Nullable && !tc.PrimaryKey {
			report.Findings = append(report.Findings, ContractFinding{
				Severity: "WARNING",
				Code:     "UNMAPPED_NOT_NULL_COLUMN",
				Column:   tc.Name,
				Message:  fmt.Sprintf("target column %q is NOT NULL and unmapped", tc.Name),
			})
		}
	}

	report.Status = summarizeFindings(report.Findings)
	return report
}

func summarizeFindings(findings []ContractFinding) string {
	status := "READY"
	for _, f := range findings {
		if f.Severity == "ERROR" {
			return "ERROR"
		}
		if f.Severity == "WARNING" {
			status = "WARNING"
		}
	}
	return status
}

func normalizeBroadType(canonical, raw string) string {
	c := strings.ToUpper(strings.TrimSpace(canonical))
	if c == "" {
		c = inferCanonicalFromRaw(raw)
	}
	switch c {
	case "INT", "INT32", "LONG", "INT64":
		return "INT"
	case "FLOAT", "FLOAT32", "DOUBLE", "FLOAT64", "DECIMAL":
		return "NUMERIC"
	case "DATE", "TIMESTAMP", "DATETIME":
		return "TEMPORAL"
	case "BOOL", "BOOLEAN":
		return "BOOL"
	case "BYTES", "BINARY":
		return "BYTES"
	default:
		return "STRING"
	}
}

func typesCompatible(src, dst string) bool {
	if src == dst || dst == "STRING" {
		return true
	}
	if src == "INT" && (dst == "NUMERIC" || dst == "BOOL") {
		return true
	}
	if src == "BOOL" && (dst == "INT" || dst == "NUMERIC") {
		return true
	}
	return false
}

// BuildEvolutionDDL produces CREATE TABLE or ALTER TABLE DDL statements for a
// MANAGED collection. EXTERNAL collections never produce DDL.
func BuildEvolutionDDL(
	col *store.Collection,
	mappings []store.ColumnMapping,
	partitions []store.PartitionBinding,
	targetMeta *spi.TableMetadata,
	targetDialect string,
	targetFamily string,
) DDLPlan {
	mode := strings.ToUpper(strings.TrimSpace(col.SchemaMode))
	if mode == store.SchemaModeExternal {
		return DDLPlan{
			Action:     "VALIDATE_EXTERNAL",
			Summary:    "external-managed table: contract validated without DDL",
			Statements: []string{},
		}
	}

	var active []store.ColumnMapping
	for _, m := range mappings {
		if m.SourceActive && strings.TrimSpace(m.TargetColumn) != "" {
			active = append(active, m)
		}
	}
	if len(active) == 0 {
		return DDLPlan{
			Action:     "NO_CHANGE",
			Summary:    "no active column mappings defined",
			Statements: []string{},
		}
	}

	d := strings.ToLower(strings.TrimSpace(targetDialect))
	isHive := d == "hive" || strings.EqualFold(targetFamily, store.TargetFamilyHDFS)
	qualified := quoteTargetTable(d, col.TargetSchema, col.TargetTable)

	// Target table does not exist -> CREATE TABLE.
	if targetMeta == nil || len(targetMeta.Columns) == 0 {
		stmt := buildCreateTableDDL(d, isHive, qualified, col, active, partitions)
		return DDLPlan{
			Action:     "CREATE_TABLE",
			Summary:    fmt.Sprintf("create target table %s with %d columns", qualified, len(active)),
			Statements: []string{stmt},
		}
	}

	// Target table exists -> detect missing mapped columns for ALTER TABLE ADD COLUMN.
	existingCols := make(map[string]bool, len(targetMeta.Columns))
	for _, tc := range targetMeta.Columns {
		existingCols[strings.ToLower(strings.TrimSpace(tc.Name))] = true
	}

	var missing []store.ColumnMapping
	for _, m := range active {
		if !existingCols[strings.ToLower(strings.TrimSpace(m.TargetColumn))] {
			missing = append(missing, m)
		}
	}
	if len(missing) == 0 {
		return DDLPlan{
			Action:     "NO_CHANGE",
			Summary:    "target table already contains all mapped columns",
			Statements: []string{},
		}
	}

	var stmts []string
	if isHive {
		defs := make([]string, len(missing))
		for i, m := range missing {
			typ := resolveMappingTargetType(m, d)
			defs[i] = fmt.Sprintf("%s %s", quoteIdentForDialect(d, m.TargetColumn), typ)
			if c := strings.TrimSpace(m.Comment); c != "" {
				defs[i] += fmt.Sprintf(" COMMENT '%s'", escapeSingleQuote(c))
			}
		}
		stmts = append(stmts, fmt.Sprintf("ALTER TABLE %s ADD COLUMNS (%s)", qualified, strings.Join(defs, ", ")))
	} else {
		for _, m := range missing {
			typ := resolveMappingTargetType(m, d)
			stmt := fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s", qualified, quoteIdentForDialect(d, m.TargetColumn), typ)
			if d == "oracle" || d == "sqlserver" {
				stmt = fmt.Sprintf("ALTER TABLE %s ADD %s %s", qualified, quoteIdentForDialect(d, m.TargetColumn), typ)
			}
			stmts = append(stmts, stmt)
		}
	}

	return DDLPlan{
		Action:     "ALTER_TABLE",
		Summary:    fmt.Sprintf("add %d missing column(s) to %s", len(missing), qualified),
		Statements: stmts,
	}
}

func buildCreateTableDDL(
	dialect string,
	isHive bool,
	qualified string,
	col *store.Collection,
	mappings []store.ColumnMapping,
	partitions []store.PartitionBinding,
) string {
	colDefs := make([]string, 0, len(mappings)+1)
	var pks []string
	for _, m := range mappings {
		typ := resolveMappingTargetType(m, dialect)
		line := fmt.Sprintf("  %s %s", quoteIdentForDialect(dialect, m.TargetColumn), typ)
		if !isHive && !m.Nullable {
			line += " NOT NULL"
		}
		if (isHive || dialect == "mysql" || dialect == "doris") && strings.TrimSpace(m.Comment) != "" {
			line += fmt.Sprintf(" COMMENT '%s'", escapeSingleQuote(strings.TrimSpace(m.Comment)))
		}
		colDefs = append(colDefs, line)
		if m.PrimaryKey {
			pks = append(pks, quoteIdentForDialect(dialect, m.TargetColumn))
		}
	}

	if !isHive && len(pks) > 0 && dialect != "clickhouse" {
		colDefs = append(colDefs, fmt.Sprintf("  PRIMARY KEY (%s)", strings.Join(pks, ", ")))
	}

	var b strings.Builder
	if dialect == "oracle" || dialect == "sqlserver" {
		fmt.Fprintf(&b, "CREATE TABLE %s (\n%s\n)", qualified, strings.Join(colDefs, ",\n"))
	} else {
		fmt.Fprintf(&b, "CREATE TABLE IF NOT EXISTS %s (\n%s\n)", qualified, strings.Join(colDefs, ",\n"))
	}

	if isHive {
		if len(partitions) > 0 {
			pdefs := make([]string, 0, len(partitions))
			for _, p := range partitions {
				pt := strings.TrimSpace(p.PartitionType)
				if pt == "" {
					pt = "STRING"
				}
				pdefs = append(pdefs, fmt.Sprintf("%s %s", quoteIdentForDialect(dialect, p.PartitionName), strings.ToUpper(pt)))
			}
			fmt.Fprintf(&b, "\nPARTITIONED BY (%s)", strings.Join(pdefs, ", "))
		}
		storageFormat := extractHDFSStorageFormat(col.TargetOptions)
		fmt.Fprintf(&b, "\nSTORED AS %s", storageFormat)
	}
	return b.String()
}

func extractHDFSStorageFormat(raw json.RawMessage) string {
	if len(raw) == 0 {
		return "PARQUET"
	}
	var opts struct {
		StorageFormat string `json:"storageFormat"`
		HDFS          struct {
			StorageFormat string `json:"storageFormat"`
		} `json:"hdfs"`
	}
	if err := json.Unmarshal(raw, &opts); err != nil {
		return "PARQUET"
	}
	sf := strings.ToUpper(strings.TrimSpace(opts.HDFS.StorageFormat))
	if sf == "" {
		sf = strings.ToUpper(strings.TrimSpace(opts.StorageFormat))
	}
	if sf == "" {
		return "PARQUET"
	}
	return sf
}

func resolveMappingTargetType(m store.ColumnMapping, dialect string) string {
	if t := strings.TrimSpace(m.TargetType); t != "" {
		return t
	}
	return MapTargetType(spi.ColumnMetadata{
		Name:          m.SourceColumn,
		RawType:       m.SourceType,
		CanonicalType: m.CanonicalType,
		Nullable:      m.Nullable,
		PrimaryKey:    m.PrimaryKey,
		Length:        m.Length,
		Precision:     m.Precision,
		Scale:         m.Scale,
		Comment:       m.Comment,
	}, dialect)
}

func quoteTargetTable(dialect, schema, table string) string {
	t := strings.TrimSpace(table)
	s := strings.TrimSpace(schema)
	if dialect == "sqlite" || s == "" || strings.Contains(t, ".") {
		return quoteIdentForDialect(dialect, t)
	}
	return quoteIdentForDialect(dialect, s) + "." + quoteIdentForDialect(dialect, t)
}

func quoteIdentForDialect(dialect, ident string) string {
	clean := strings.Trim(strings.TrimSpace(ident), "`\"[]")
	switch dialect {
	case "mysql", "hive", "doris", "clickhouse":
		return "`" + strings.ReplaceAll(clean, "`", "``") + "`"
	case "sqlserver":
		return "[" + strings.ReplaceAll(clean, "]", "]]") + "]"
	default: // postgresql, sqlite, oracle
		return `"` + strings.ReplaceAll(clean, `"`, `""`) + `"`
	}
}

func escapeSingleQuote(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}

// DiffSourceSchema compares freshly introspected source columns against
// previously saved column mappings, returning updated mappings and detected
// schema change records.
func DiffSourceSchema(
	col *store.Collection,
	prev []store.ColumnMapping,
	meta *spi.TableMetadata,
	targetDialect string,
	now int64,
) ([]store.ColumnMapping, []store.SchemaChange) {
	prevBySrc := make(map[string]store.ColumnMapping, len(prev))
	for _, m := range prev {
		prevBySrc[strings.ToLower(strings.TrimSpace(m.SourceColumn))] = m
	}

	seenInSource := make(map[string]bool, len(meta.Columns))
	updated := make([]store.ColumnMapping, 0, len(meta.Columns))
	var changes []store.SchemaChange

	for i, sc := range meta.Columns {
		key := strings.ToLower(strings.TrimSpace(sc.Name))
		seenInSource[key] = true
		suggestedTargetType := MapTargetType(sc, targetDialect)

		if old, existed := prevBySrc[key]; existed {
			if !strings.EqualFold(old.SourceType, sc.RawType) && old.SourceType != "" {
				changes = append(changes, store.SchemaChange{
					ID:            "sc-" + randomHex(6),
					CollectionID:  col.ID,
					SourceSchema:  col.SourceSchema,
					SourceTable:   col.SourceTable,
					ColumnName:    sc.Name,
					ChangeType:    store.SchemaChangeTypeChanged,
					OldSourceType: old.SourceType,
					NewSourceType: sc.RawType,
					DetectedAt:    now,
				})
			}
			if old.Comment != sc.Comment && (old.Comment != "" || sc.Comment != "") {
				changes = append(changes, store.SchemaChange{
					ID:           "sc-" + randomHex(6),
					CollectionID: col.ID,
					SourceSchema: col.SourceSchema,
					SourceTable:  col.SourceTable,
					ColumnName:   sc.Name,
					ChangeType:   store.SchemaChangeCommentChanged,
					OldComment:   old.Comment,
					NewComment:   sc.Comment,
					DetectedAt:   now,
				})
			}
			targetType := old.TargetType
			if targetType == "" || !strings.EqualFold(old.SourceType, sc.RawType) {
				targetType = suggestedTargetType
			}
			updated = append(updated, store.ColumnMapping{
				CollectionID:  col.ID,
				OrdinalNo:     i + 1,
				SourceColumn:  sc.Name,
				TargetColumn:  old.TargetColumn,
				SourceType:    sc.RawType,
				CanonicalType: sc.CanonicalType,
				TargetType:    targetType,
				Nullable:      sc.Nullable,
				PrimaryKey:    sc.PrimaryKey,
				Length:        sc.Length,
				Precision:     sc.Precision,
				Scale:         sc.Scale,
				Comment:       sc.Comment,
				SourceActive:  true,
				UpdatedAt:     now,
			})
		} else {
			if len(prev) > 0 {
				changes = append(changes, store.SchemaChange{
					ID:            "sc-" + randomHex(6),
					CollectionID:  col.ID,
					SourceSchema:  col.SourceSchema,
					SourceTable:   col.SourceTable,
					ColumnName:    sc.Name,
					ChangeType:    store.SchemaChangeAdded,
					NewSourceType: sc.RawType,
					NewComment:    sc.Comment,
					DetectedAt:    now,
				})
			}
			updated = append(updated, store.ColumnMapping{
				CollectionID:  col.ID,
				OrdinalNo:     i + 1,
				SourceColumn:  sc.Name,
				TargetColumn:  sc.Name,
				SourceType:    sc.RawType,
				CanonicalType: sc.CanonicalType,
				TargetType:    suggestedTargetType,
				Nullable:      sc.Nullable,
				PrimaryKey:    sc.PrimaryKey,
				Length:        sc.Length,
				Precision:     sc.Precision,
				Scale:         sc.Scale,
				Comment:       sc.Comment,
				SourceActive:  true,
				UpdatedAt:     now,
			})
		}
	}

	// Retain removed source columns as inactive so history & explicit mapping
	// review remain visible without silently breaking existing config.
	ord := len(updated)
	for _, old := range prev {
		key := strings.ToLower(strings.TrimSpace(old.SourceColumn))
		if seenInSource[key] {
			continue
		}
		if old.SourceActive {
			changes = append(changes, store.SchemaChange{
				ID:            "sc-" + randomHex(6),
				CollectionID:  col.ID,
				SourceSchema:  col.SourceSchema,
				SourceTable:   col.SourceTable,
				ColumnName:    old.SourceColumn,
				ChangeType:    store.SchemaChangeRemoved,
				OldSourceType: old.SourceType,
				OldComment:    old.Comment,
				DetectedAt:    now,
			})
		}
		ord++
		old.OrdinalNo = ord
		old.SourceActive = false
		old.UpdatedAt = now
		updated = append(updated, old)
	}

	return updated, changes
}
