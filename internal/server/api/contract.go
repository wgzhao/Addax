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
// dialect column type string using built-in defaults only.
func MapTargetType(col spi.ColumnMetadata, dialect string) string {
	return MapTargetTypeWithDict(col, dialect, nil)
}

// MapTargetTypeWithDict translates a source column's raw/canonical type into a
// target dialect column type string. For HDFS/Hive targets, entries from
// dict 2011 (hiveTypeMap, lowercased source type keys) take precedence over
// built-in rules, matching addax-admin semantics.
func MapTargetTypeWithDict(col spi.ColumnMetadata, dialect string, hiveTypeMap map[string]string) string {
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

	if (d == "hive" || d == "hdfs") && len(hiveTypeMap) > 0 {
		if mapped, ok := lookupHiveTypeMapping(col.RawType, hiveTypeMap); ok {
			if strings.EqualFold(mapped, "decimal") {
				return fmt.Sprintf("DECIMAL(%d,%d)", prec, scale)
			}
			return strings.ToUpper(mapped)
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

	// Validate target-specific options (HDFS partitionCreationMode, Doris options).
	isHiveContract := strings.EqualFold(targetDialect, "hive") || strings.EqualFold(targetFamily, store.TargetFamilyHDFS)
	if isHiveContract {
		if _, err := store.ParseHDFSTableOptions(col.TargetOptions); err != nil {
			report.Findings = append(report.Findings, ContractFinding{
				Severity: "ERROR",
				Code:     "INVALID_HDFS_OPTIONS",
				Message:  err.Error(),
			})
		}
	}
	if strings.EqualFold(targetDialect, "doris") {
		if dorisOpts, err := store.ParseDorisTableOptions(col.TargetOptions); err != nil {
			report.Findings = append(report.Findings, ContractFinding{
				Severity: "ERROR",
				Code:     "INVALID_DORIS_OPTIONS",
				Message:  err.Error(),
			})
		} else if dorisOpts.KeyModel == store.DorisKeyModelAggregate {
			report.Findings = append(report.Findings, ContractFinding{
				Severity: "ERROR",
				Code:     "UNSUPPORTED_DORIS_KEY_MODEL",
				Message:  "Doris AGGREGATE key model is not supported for managed DDL (aggregate functions required)",
			})
		}
	}

	// Validate HDFS/Hive external partition keys when target partition metadata is available.
	if mode == store.SchemaModeExternal && isHiveContract && len(targetMeta.Partitions) > 0 {
		expectedNames := make([]string, len(targetMeta.Partitions))
		for i, p := range targetMeta.Partitions {
			expectedNames[i] = strings.ToLower(strings.TrimSpace(p.Name))
		}
		actualNames := make([]string, len(partitions))
		for i, p := range partitions {
			actualNames[i] = strings.ToLower(strings.TrimSpace(p.PartitionName))
		}
		mismatch := len(expectedNames) != len(actualNames)
		if !mismatch {
			for i := range expectedNames {
				if expectedNames[i] != actualNames[i] {
					mismatch = true
					break
				}
			}
		}
		if mismatch {
			report.Findings = append(report.Findings, ContractFinding{
				Severity: "ERROR",
				Code:     "PARTITION_KEYS_MISMATCH",
				Expected: strings.Join(expectedNames, ", "),
				Actual:   strings.Join(actualNames, ", "),
				Message:  fmt.Sprintf("configured partition keys (%s) do not match external target table partitions (%s)", strings.Join(actualNames, ", "), strings.Join(expectedNames, ", ")),
			})
		}
	}

	// Flag unmapped target columns and validate RDBMS businessDateColumn in EXTERNAL mode.
	partSet := make(map[string]bool, len(partitions))
	for _, p := range partitions {
		partSet[strings.ToLower(strings.TrimSpace(p.PartitionName))] = true
	}
	bizDateColName := ""
	bizDateColKey := ""
	if !isHiveContract {
		rdbmsOpts := store.ParseRDBMSTableOptions(col.TargetOptions)
		bizDateColName = strings.TrimSpace(rdbmsOpts.BusinessDateColumn)
		bizDateColKey = strings.ToLower(bizDateColName)
		if mode == store.SchemaModeExternal && bizDateColKey != "" && !mappedTargets[bizDateColKey] {
			tc, exists := targetCols[bizDateColKey]
			if !exists {
				report.Findings = append(report.Findings, ContractFinding{
					Severity: "ERROR",
					Code:     "TARGET_BUSINESS_DATE_COLUMN_MISSING",
					Column:   bizDateColName,
					Message:  fmt.Sprintf("configured businessDateColumn %q does not exist in external target table", bizDateColName),
				})
			} else if broad := normalizeBroadType(tc.CanonicalType, tc.RawType); broad != "STRING" {
				report.Findings = append(report.Findings, ContractFinding{
					Severity: "ERROR",
					Code:     "TARGET_BUSINESS_DATE_TYPE_INCOMPATIBLE",
					Column:   tc.Name,
					Expected: "STRING",
					Actual:   broad,
					Message:  fmt.Sprintf("businessDateColumn %q has incompatible type %s (%s); expected string-compatible column", tc.Name, broad, tc.RawType),
				})
			}
		}
	}
	for _, tc := range targetMeta.Columns {
		key := strings.ToLower(strings.TrimSpace(tc.Name))
		if mappedTargets[key] || partSet[key] || (bizDateColKey != "" && key == bizDateColKey) {
			continue
		}
		isRequired := !tc.Nullable && !tc.PrimaryKey && !tc.AutoIncrement && strings.TrimSpace(tc.DefaultValue) == ""
		if mode == store.SchemaModeExternal {
			if isRequired {
				report.Findings = append(report.Findings, ContractFinding{
					Severity: "ERROR",
					Code:     "TARGET_REQUIRED_COLUMN_UNMAPPED",
					Column:   tc.Name,
					Message:  fmt.Sprintf("target column %q is NOT NULL with no default value and is unmapped", tc.Name),
				})
			} else {
				report.Findings = append(report.Findings, ContractFinding{
					Severity: "WARNING",
					Code:     "TARGET_EXTRA_COLUMN",
					Column:   tc.Name,
					Message:  fmt.Sprintf("target column %q is not mapped by any source column", tc.Name),
				})
			}
		} else if isRequired {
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
// Optional dstConfig carries the target DataSource.Config JSON (used e.g. for
// Hive/HDFS default storageFormat and compressFormat).
func BuildEvolutionDDL(
	col *store.Collection,
	mappings []store.ColumnMapping,
	partitions []store.PartitionBinding,
	targetMeta *spi.TableMetadata,
	targetDialect string,
	targetFamily string,
	dstConfig ...json.RawMessage,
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

	var rawDstCfg json.RawMessage
	if len(dstConfig) > 0 {
		rawDstCfg = dstConfig[0]
	}

	// Target table does not exist -> CREATE TABLE.
	if targetMeta == nil || len(targetMeta.Columns) == 0 {
		if d == "doris" {
			stmt, err := buildDorisCreateTableDDL(qualified, col, active)
			if err != nil {
				return DDLPlan{
					Action:     "ERROR",
					Summary:    err.Error(),
					Statements: []string{},
				}
			}
			return DDLPlan{
				Action:     "CREATE_TABLE",
				Summary:    fmt.Sprintf("create Doris target table %s with %d columns", qualified, len(active)),
				Statements: []string{stmt},
			}
		}
		stmts := buildCreateTableDDL(d, isHive, qualified, col, active, partitions, rawDstCfg)
		return DDLPlan{
			Action:     "CREATE_TABLE",
			Summary:    fmt.Sprintf("create target table %s with %d columns", qualified, len(active)),
			Statements: stmts,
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
	if !isHive {
		rdbmsOpts := store.ParseRDBMSTableOptions(col.TargetOptions)
		bizCol := rdbmsOpts.BusinessDateColumn
		if bizCol != "" && !hasMappingNamed(active, bizCol) && !existingCols[strings.ToLower(bizCol)] {
			bizType := "VARCHAR(8)"
			if d == "sqlserver" {
				bizType = "NVARCHAR(8)"
			}
			missing = append(missing, store.ColumnMapping{
				TargetColumn: bizCol,
				TargetType:   bizType,
				Nullable:     true,
			})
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

func hasMappingNamed(mappings []store.ColumnMapping, name string) bool {
	for _, m := range mappings {
		if strings.EqualFold(strings.TrimSpace(m.TargetColumn), strings.TrimSpace(name)) {
			return true
		}
	}
	return false
}

func isDorisUnsupportedKeyType(typ string) bool {
	u := strings.ToUpper(strings.TrimSpace(typ))
	switch {
	case u == "TEXT", u == "STRING", u == "BINARY", u == "VARBINARY", u == "BLOB", u == "LONGBLOB", u == "JSON", u == "FLOAT", u == "DOUBLE":
		return true
	case strings.HasPrefix(u, "TEXT"), strings.HasPrefix(u, "STRING"), strings.HasPrefix(u, "BINARY"), strings.HasPrefix(u, "VARBINARY"), strings.HasPrefix(u, "BLOB"), strings.HasPrefix(u, "JSON"):
		return true
	default:
		return false
	}
}

func isDorisDateOrDateTimeType(typ string) bool {
	u := strings.ToUpper(strings.TrimSpace(typ))
	return u == "DATE" || strings.HasPrefix(u, "DATETIME")
}

// buildDorisCreateTableDDL generates Doris ENGINE=OLAP DDL matching addax-admin
// ADR-0015 Phase 2 (key model, key column ordering, bucketing, replication_num,
// dynamic range partitioning, and optional rdbms.businessDateColumn).
func buildDorisCreateTableDDL(
	qualified string,
	col *store.Collection,
	mappings []store.ColumnMapping,
) (string, error) {
	opts, err := store.ParseDorisTableOptions(col.TargetOptions)
	if err != nil {
		return "", err
	}
	if opts.KeyModel == store.DorisKeyModelAggregate {
		return "", fmt.Errorf("Doris AGGREGATE key model is not supported for managed DDL (aggregate functions required)")
	}

	rdbmsOpts := store.ParseRDBMSTableOptions(col.TargetOptions)
	bizCol := rdbmsOpts.BusinessDateColumn

	byName := make(map[string]store.ColumnMapping, len(mappings))
	var pkCols []string
	for _, m := range mappings {
		byName[strings.ToLower(strings.TrimSpace(m.TargetColumn))] = m
		if m.PrimaryKey {
			pkCols = append(pkCols, m.TargetColumn)
		}
	}

	var keyNames []string
	keySet := make(map[string]bool)
	addKey := func(name string) error {
		n := strings.TrimSpace(name)
		if n == "" {
			return nil
		}
		k := strings.ToLower(n)
		if keySet[k] {
			return nil
		}
		m, ok := byName[k]
		if !ok {
			return fmt.Errorf("Doris key column %q does not exist in mapped target columns", n)
		}
		typ := resolveMappingTargetType(m, "doris")
		if isDorisUnsupportedKeyType(typ) {
			return fmt.Errorf("Doris column %q (%s) cannot be used as a key column", m.TargetColumn, typ)
		}
		keySet[k] = true
		keyNames = append(keyNames, m.TargetColumn)
		return nil
	}

	if len(opts.KeyColumns) > 0 {
		for _, kc := range opts.KeyColumns {
			if err := addKey(kc); err != nil {
				return "", err
			}
		}
	} else {
		for _, pk := range pkCols {
			if err := addKey(pk); err != nil {
				return "", err
			}
		}
	}

	model := opts.KeyModel
	if model == store.DorisKeyModelAuto {
		if len(keyNames) > 0 {
			model = store.DorisKeyModelUnique
		} else {
			model = store.DorisKeyModelDuplicate
		}
	}
	if model == store.DorisKeyModelUnique && len(keyNames) == 0 {
		return "", fmt.Errorf("Doris UNIQUE key model requires at least one key column")
	}
	if opts.DistributionType == store.DorisDistRandom && model != store.DorisKeyModelDuplicate {
		return "", fmt.Errorf("Doris RANDOM distribution is only supported with DUPLICATE key model")
	}

	partColName := ""
	if opts.PartitionMode == store.DorisPartitionDynamic {
		if bizCol != "" && strings.EqualFold(opts.PartitionColumn, bizCol) {
			return "", fmt.Errorf("Doris dynamic partition column cannot be businessDateColumn %q (varchar(8) is not DATE/DATETIME)", bizCol)
		}
		pm, ok := byName[strings.ToLower(opts.PartitionColumn)]
		if !ok {
			return "", fmt.Errorf("Doris dynamic partition column %q does not exist in mapped target columns", opts.PartitionColumn)
		}
		ptyp := resolveMappingTargetType(pm, "doris")
		if !isDorisDateOrDateTimeType(ptyp) {
			return "", fmt.Errorf("Doris dynamic partition column %q must be DATE or DATETIME, got %s", pm.TargetColumn, ptyp)
		}
		partColName = pm.TargetColumn
		if err := addKey(partColName); err != nil {
			return "", err
		}
	}

	ordered := make([]store.ColumnMapping, 0, len(mappings)+1)
	for _, kn := range keyNames {
		ordered = append(ordered, byName[strings.ToLower(kn)])
	}
	for _, m := range mappings {
		if !keySet[strings.ToLower(strings.TrimSpace(m.TargetColumn))] {
			ordered = append(ordered, m)
		}
	}
	if bizCol != "" && !hasMappingNamed(mappings, bizCol) {
		ordered = append(ordered, store.ColumnMapping{
			TargetColumn: bizCol,
			TargetType:   "VARCHAR(8)",
			Nullable:     true,
		})
	}

	colDefs := make([]string, 0, len(ordered))
	for _, m := range ordered {
		typ := resolveMappingTargetType(m, "doris")
		line := fmt.Sprintf("  %s %s", quoteIdentForDialect("doris", m.TargetColumn), typ)
		if keySet[strings.ToLower(strings.TrimSpace(m.TargetColumn))] || !m.Nullable {
			line += " NOT NULL"
		}
		if strings.TrimSpace(m.Comment) != "" {
			line += fmt.Sprintf(" COMMENT '%s'", escapeSingleQuote(strings.TrimSpace(m.Comment)))
		}
		colDefs = append(colDefs, line)
	}

	var b strings.Builder
	fmt.Fprintf(&b, "CREATE TABLE IF NOT EXISTS %s (\n%s\n)\nENGINE=OLAP", qualified, strings.Join(colDefs, ",\n"))

	if len(keyNames) > 0 {
		quotedKeys := make([]string, len(keyNames))
		for i, kn := range keyNames {
			quotedKeys[i] = quoteIdentForDialect("doris", kn)
		}
		fmt.Fprintf(&b, "\n%s KEY (%s)", model, strings.Join(quotedKeys, ", "))
	}

	if tableComment := formatDDLTableComment(col); tableComment != "" {
		fmt.Fprintf(&b, "\nCOMMENT '%s'", escapeHiveLiteral(tableComment))
	}

	if opts.PartitionMode == store.DorisPartitionDynamic {
		fmt.Fprintf(&b, "\nPARTITION BY RANGE (%s) ()", quoteIdentForDialect("doris", partColName))
	}

	buckets := opts.Buckets
	if opts.DistributionType == store.DorisDistRandom {
		if buckets == "AUTO" {
			buckets = fmt.Sprintf("%d", store.DorisDefaultRandomBuckets)
		}
		fmt.Fprintf(&b, "\nDISTRIBUTED BY RANDOM BUCKETS %s", buckets)
	} else {
		distCols := opts.DistributionColumns
		if len(distCols) == 0 {
			distCols = keyNames
		}
		if len(distCols) == 0 && len(ordered) > 0 {
			distCols = []string{ordered[0].TargetColumn}
		}
		quotedDist := make([]string, len(distCols))
		for i, dc := range distCols {
			quotedDist[i] = quoteIdentForDialect("doris", dc)
		}
		fmt.Fprintf(&b, "\nDISTRIBUTED BY HASH (%s) BUCKETS %s", strings.Join(quotedDist, ", "), buckets)
	}

	var props []string
	if opts.ReplicationNum != nil {
		props = append(props, fmt.Sprintf(`"replication_num" = "%d"`, *opts.ReplicationNum))
	}
	if opts.PartitionMode == store.DorisPartitionDynamic {
		props = append(props,
			`"dynamic_partition.enable" = "true"`,
			`"dynamic_partition.time_unit" = "DAY"`,
			fmt.Sprintf(`"dynamic_partition.start" = "%d"`, opts.PartitionStart),
			fmt.Sprintf(`"dynamic_partition.end" = "%d"`, opts.PartitionEnd),
			fmt.Sprintf(`"dynamic_partition.prefix" = "%s"`, opts.PartitionPrefix),
			fmt.Sprintf(`"dynamic_partition.buckets" = "%s"`, buckets),
			`"dynamic_partition.create_history_partition" = "true"`,
		)
	}
	if len(props) > 0 {
		fmt.Fprintf(&b, "\nPROPERTIES (\n  %s\n)", strings.Join(props, ",\n  "))
	}
	return b.String(), nil
}

func buildCreateTableDDL(
	dialect string,
	isHive bool,
	qualified string,
	col *store.Collection,
	mappings []store.ColumnMapping,
	partitions []store.PartitionBinding,
	dstConfig json.RawMessage,
) []string {
	rdbmsOpts := store.ParseRDBMSTableOptions(col.TargetOptions)
	bizCol := ""
	if !isHive {
		bizCol = rdbmsOpts.BusinessDateColumn
	}

	colDefs := make([]string, 0, len(mappings)+2)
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

	if !isHive && bizCol != "" && !hasMappingNamed(mappings, bizCol) {
		bizType := "VARCHAR(8)"
		if dialect == "sqlserver" {
			bizType = "NVARCHAR(8)"
		}
		colDefs = append(colDefs, fmt.Sprintf("  %s %s", quoteIdentForDialect(dialect, bizCol), bizType))
	}

	if !isHive && rdbmsOpts.CreatePrimaryKey && len(pks) > 0 && dialect != "clickhouse" {
		colDefs = append(colDefs, fmt.Sprintf("  PRIMARY KEY (%s)", strings.Join(pks, ", ")))
	}

	tableComment := formatDDLTableComment(col)

	var b strings.Builder
	switch {
	case isHive:
		fmt.Fprintf(&b, "CREATE EXTERNAL TABLE IF NOT EXISTS %s (\n%s\n)", qualified, strings.Join(colDefs, ",\n"))
	case dialect == "oracle" || dialect == "sqlserver":
		fmt.Fprintf(&b, "CREATE TABLE %s (\n%s\n)", qualified, strings.Join(colDefs, ",\n"))
	default:
		fmt.Fprintf(&b, "CREATE TABLE IF NOT EXISTS %s (\n%s\n)", qualified, strings.Join(colDefs, ",\n"))
	}

	var extraStmts []string
	if isHive {
		if tableComment != "" {
			fmt.Fprintf(&b, "\nCOMMENT '%s'", escapeHiveLiteral(tableComment))
		}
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
		storageFormat, compressFormat := resolveHiveDDLOptions(col, dstConfig)
		fmt.Fprintf(&b, "\nSTORED AS %s", storageFormat)

		compEsc := escapeHiveLiteral(compressFormat)
		if len(partitions) > 0 {
			fmt.Fprintf(&b, "\nTBLPROPERTIES ('external.table.purge'='true', 'discover.partitions'='true', 'orc.compress'='%s', 'snappy.compress'='%s')", compEsc, compEsc)
		} else {
			fmt.Fprintf(&b, "\nTBLPROPERTIES ('external.table.purge'='true', 'orc.compress'='%s', 'snappy.compress'='%s')", compEsc, compEsc)
		}
	} else {
		switch dialect {
		case "mysql":
			fmt.Fprintf(&b, " ENGINE=InnoDB")
			if tableComment != "" {
				fmt.Fprintf(&b, " COMMENT='%s'", escapeHiveLiteral(tableComment))
			}
		case "clickhouse":
			if tableComment != "" {
				fmt.Fprintf(&b, " COMMENT '%s'", escapeHiveLiteral(tableComment))
			}
		case "postgresql", "oracle":
			if tableComment != "" {
				extraStmts = append(extraStmts, fmt.Sprintf("COMMENT ON TABLE %s IS '%s'", qualified, escapeSingleQuote(tableComment)))
			}
		}
	}

	stmts := make([]string, 0, 1+len(extraStmts))
	stmts = append(stmts, b.String())
	stmts = append(stmts, extraStmts...)
	return stmts
}

func formatDDLTableComment(col *store.Collection) string {
	if col == nil {
		return ""
	}
	c := strings.TrimSpace(col.Description)
	if c == "" {
		return ""
	}
	// Collapse embedded newlines so generated single-line COMMENT clauses stay valid and readable.
	c = strings.ReplaceAll(c, "\r\n", " ")
	c = strings.ReplaceAll(c, "\n", " ")
	c = strings.ReplaceAll(c, "\r", " ")
	return strings.TrimSpace(c)
}

func resolveHiveDDLOptions(col *store.Collection, dstConfig json.RawMessage) (storageFormat, compressFormat string) {
	var cfg map[string]any
	if len(dstConfig) > 0 {
		_ = json.Unmarshal(dstConfig, &cfg)
	}
	var ovr map[string]any
	if col != nil && len(col.WriterOverrides) > 0 {
		_ = json.Unmarshal(col.WriterOverrides, &ovr)
	}

	readStr := func(m map[string]any, keys ...string) string {
		for _, k := range keys {
			if v, ok := m[k].(string); ok && strings.TrimSpace(v) != "" {
				return strings.TrimSpace(v)
			}
		}
		return ""
	}

	if col != nil {
		if opts, err := store.ParseHDFSTableOptions(col.TargetOptions); err == nil {
			storageFormat = opts.StorageFormat
			compressFormat = opts.CompressFormat
		}
	}
	if storageFormat == "" {
		storageFormat = readStr(ovr, "storageFormat", "fileType")
	}
	if storageFormat == "" {
		storageFormat = readStr(cfg, "storageFormat", "fileType")
	}
	storageFormat = strings.ToUpper(strings.TrimSpace(storageFormat))
	if storageFormat == "" {
		storageFormat = "ORC"
	} else if storageFormat == "TEXT" {
		storageFormat = "TEXTFILE"
	}

	if compressFormat == "" {
		compressFormat = readStr(ovr, "compressFormat", "compress")
	}
	if compressFormat == "" {
		compressFormat = readStr(cfg, "compressFormat", "compress")
	}
	compressFormat = strings.ToLower(strings.TrimSpace(compressFormat))
	if compressFormat == "" {
		compressFormat = "lz4"
	}

	return storageFormat, compressFormat
}

func escapeHiveLiteral(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	return strings.ReplaceAll(s, `'`, `\'`)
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

func lookupHiveTypeMapping(rawType string, hiveTypeMap map[string]string) (string, bool) {
	key := strings.ToLower(strings.TrimSpace(rawType))
	if key == "" {
		return "", false
	}
	if v, ok := hiveTypeMap[key]; ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v), true
	}
	// Fall back to stripping parenthesized length/precision qualifiers so e.g.
	// "varchar(64)" -> "varchar", "decimal(18,2)" -> "decimal", and MySQL 5.7
	// "bigint(20) unsigned" -> "bigint unsigned" without dropping modifiers.
	if openIdx := strings.IndexByte(key, '('); openIdx > 0 {
		if closeRel := strings.IndexByte(key[openIdx:], ')'); closeRel > 0 {
			base := strings.TrimSpace(key[:openIdx])
			suffix := strings.TrimSpace(key[openIdx+closeRel+1:])
			candidate := base
			if suffix != "" {
				candidate = strings.Join(strings.Fields(base+" "+suffix), " ")
			}
			if v, ok := hiveTypeMap[candidate]; ok && strings.TrimSpace(v) != "" {
				return strings.TrimSpace(v), true
			}
		}
	}
	return "", false
}

// DiffSourceSchema compares freshly introspected source columns against
// previously saved column mappings, returning updated mappings and detected
// schema change records using built-in type mappings.
func DiffSourceSchema(
	col *store.Collection,
	prev []store.ColumnMapping,
	meta *spi.TableMetadata,
	targetDialect string,
	now int64,
) ([]store.ColumnMapping, []store.SchemaChange) {
	return DiffSourceSchemaWithDict(col, prev, meta, targetDialect, nil, now)
}

// DiffSourceSchemaWithDict is like DiffSourceSchema but applies dict 2011
// overrides for HDFS/Hive targets when provided.
func DiffSourceSchemaWithDict(
	col *store.Collection,
	prev []store.ColumnMapping,
	meta *spi.TableMetadata,
	targetDialect string,
	hiveTypeMap map[string]string,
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
		suggestedTargetType := MapTargetTypeWithDict(sc, targetDialect, hiveTypeMap)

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
			d := strings.ToLower(strings.TrimSpace(targetDialect))
			// For managed HDFS/Hive collections, dict 2011 is the source of truth
			// for TargetType (the UI target-type column is read-only), so refresh
			// must pick up dict edits even when the source column type is unchanged.
			// EXTERNAL collections keep TargetType from the actual target table.
			isHiveManaged := (d == "hive" || d == "hdfs") && !strings.EqualFold(col.SchemaMode, store.SchemaModeExternal)
			targetType := old.TargetType
			if targetType == "" || !strings.EqualFold(old.SourceType, sc.RawType) || isHiveManaged {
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
