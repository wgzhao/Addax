package rdbms

import (
	"context"
	"database/sql"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	_ "modernc.org/sqlite"

	"github.com/wgzhao/addax/internal/columnar"
)

type testSQLiteDialect struct{}

func (testSQLiteDialect) Name() string             { return "sqlite" }
func (testSQLiteDialect) DriverName() string       { return "sqlite" }
func (testSQLiteDialect) MaxBindParams() int       { return 32766 }
func (testSQLiteDialect) Placeholder(_ int) string { return "?" }
func (testSQLiteDialect) QuoteIdent(s string) string {
	return QuoteQualified(s, `"`)
}
func (testSQLiteDialect) BuildDSN(jdbcURL, _, _ string) (string, error) {
	return strings.TrimPrefix(jdbcURL, "jdbc:sqlite:"), nil
}
func (testSQLiteDialect) BuildInsertSQL(string, []string, int, WriteMode) (string, error) {
	return "", nil
}
func (testSQLiteDialect) MapSQLType(dbType string) columnar.DataType {
	return DefaultMapSQLType(dbType)
}

func TestIntrospectorSQLiteEndToEnd(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "meta.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	_, err = db.Exec(`
		CREATE TABLE users (
			id INTEGER PRIMARY KEY,
			name VARCHAR(64) NOT NULL DEFAULT 'guest',
			score DOUBLE DEFAULT 0,
			created_at TIMESTAMP
		);
		CREATE VIEW active_users AS SELECT id, name FROM users;
	`)
	_ = db.Close()
	if err != nil {
		t.Fatalf("seed sqlite: %v", err)
	}

	intro := NewIntrospector(testSQLiteDialect{})
	rawParam := json.RawMessage(`{"jdbcUrl":"jdbc:sqlite:` + dbPath + `"}`)
	ctx := context.Background()

	if err := intro.TestConnection(ctx, rawParam); err != nil {
		t.Fatalf("TestConnection failed: %v", err)
	}

	schemas, err := intro.ListSchemas(ctx, rawParam)
	if err != nil {
		t.Fatalf("ListSchemas failed: %v", err)
	}
	if len(schemas) == 0 || schemas[0] != "main" {
		t.Fatalf("expected main schema, got %v", schemas)
	}

	tables, err := intro.ListTables(ctx, rawParam, "main")
	if err != nil {
		t.Fatalf("ListTables failed: %v", err)
	}
	if len(tables) != 2 {
		t.Fatalf("expected 2 tables/views, got %+v", tables)
	}
	if tables[0].Name != "active_users" || tables[0].Type != "VIEW" {
		t.Fatalf("unexpected first table: %+v", tables[0])
	}
	if tables[1].Name != "users" || tables[1].Type != "TABLE" {
		t.Fatalf("unexpected second table: %+v", tables[1])
	}

	meta, err := intro.DescribeTable(ctx, rawParam, "main", "users")
	if err != nil {
		t.Fatalf("DescribeTable failed: %v", err)
	}
	if len(meta.Columns) != 4 {
		t.Fatalf("expected 4 columns, got %+v", meta.Columns)
	}
	if len(meta.PrimaryKeys) != 1 || meta.PrimaryKeys[0] != "id" {
		t.Fatalf("expected primary key [id], got %v", meta.PrimaryKeys)
	}
	if meta.Columns[1].Name != "name" || meta.Columns[1].Nullable {
		t.Fatalf("expected name NOT NULL, got %+v", meta.Columns[1])
	}
	if meta.Columns[1].DefaultValue != "'guest'" {
		t.Fatalf("expected name default 'guest', got %q", meta.Columns[1].DefaultValue)
	}
	if meta.Columns[2].CanonicalType != "double" {
		t.Fatalf("expected score canonical type double, got %+v", meta.Columns[2])
	}
	if meta.Columns[2].DefaultValue != "0" {
		t.Fatalf("expected score default 0, got %q", meta.Columns[2].DefaultValue)
	}
}

func TestBuildIntrospectSQLCoverage(t *testing.T) {
	dialects := []string{"mysql", "doris", "starrocks", "postgresql", "greenplum", "oracle", "sqlserver", "clickhouse"}
	for _, d := range dialects {
		if q := buildListSchemasSQL(d); q == "" {
			t.Errorf("empty ListSchemas SQL for %s", d)
		}
		if q := buildListTablesSQL(d, "app", "admin"); q == "" {
			t.Errorf("empty ListTables SQL for %s", d)
		}
		if q := buildDescribeTableSQL(d, "app", "orders", "admin"); q == "" {
			t.Errorf("empty DescribeTable SQL for %s", d)
		}
	}

	// Verify dialect-specific metadata columns and compatibility guards.
	listChecks := map[string]string{
		"mysql":      "TABLE_ROWS",
		"doris":      "TABLE_ROWS",
		"starrocks":  "TABLE_ROWS",
		"postgresql": "reltuples",
		"greenplum":  "reltuples",
		"oracle":     "tb.NUM_ROWS",
		"sqlserver":  "sys.partitions",
		"clickhouse": "total_rows",
	}
	for d, want := range listChecks {
		q := buildListTablesSQL(d, "app", "admin")
		if !strings.Contains(q, want) {
			t.Errorf("buildListTablesSQL(%s) missing %q:\n%s", d, want, q)
		}
	}

	descChecks := map[string][]string{
		"mysql":      {"auto_increment", "COLUMN_DEFAULT"},
		"doris":      {"auto_increment", "COLUMN_DEFAULT"},
		"starrocks":  {"auto_increment", "COLUMN_DEFAULT"},
		"postgresql": {"is_identity", "nextval(", "column_default"},
		"greenplum":  {"nextval(", "column_default"},
		"sqlserver":  {"IsIdentity", "COLUMN_DEFAULT"},
		"clickhouse": {"default_expression"},
	}
	for d, wants := range descChecks {
		q := buildDescribeTableSQL(d, "app", "orders", "admin")
		for _, w := range wants {
			if !strings.Contains(q, w) {
				t.Errorf("buildDescribeTableSQL(%s) missing %q:\n%s", d, w, q)
			}
		}
	}
	if q := buildDescribeTableSQL("greenplum", "app", "orders", "admin"); strings.Contains(q, "is_identity") {
		t.Errorf("greenplum describe SQL must not reference is_identity (GP6 compat):\n%s", q)
	}
	if q := buildDescribeTableSQL("oracle", "app", "orders", "admin"); strings.Contains(q, "DATA_DEFAULT") {
		t.Errorf("oracle describe SQL must not reference LONG DATA_DEFAULT:\n%s", q)
	}
	if q := buildListTablesSQL("oracle", "app", "admin"); strings.Contains(q, " at.") {
		t.Errorf("oracle list tables SQL must avoid reserved-word alias 'at':\n%s", q)
	}

	commentChecks := map[string]string{
		"mysql":      "TABLE_COMMENT",
		"doris":      "TABLE_COMMENT",
		"starrocks":  "TABLE_COMMENT",
		"postgresql": "obj_description",
		"greenplum":  "obj_description",
		"oracle":     "ALL_TAB_COMMENTS",
		"sqlserver":  "MS_Description",
		"clickhouse": "system.tables",
	}
	for d, want := range commentChecks {
		q := buildTableCommentSQL(d, "app", "orders", "admin")
		if !strings.Contains(q, want) {
			t.Errorf("buildTableCommentSQL(%s) missing %q:\n%s", d, want, q)
		}
	}
}

func TestParseHiveDescribeMetadata(t *testing.T) {
	d := testSQLiteDialect{}

	// 1. Unpartitioned table.
	plain := parseHiveDescribeMetadata(d, "ods", "dim_user", []hiveDescribeRow{
		{name: "id", dataType: "bigint", comment: "user id"},
		{name: "name", dataType: "string", comment: "user name"},
	})
	if len(plain.Columns) != 2 || len(plain.Partitions) != 0 {
		t.Fatalf("unexpected plain hive metadata: cols=%+v parts=%+v", plain.Columns, plain.Partitions)
	}

	// 2. Partitioned table with blank lines, # col_name, duplicate partition guard,
	//    and trailing # Detailed Table Information section.
	part := parseHiveDescribeMetadata(d, "ods", "fact_orders", []hiveDescribeRow{
		{name: "order_id", dataType: "bigint", comment: "pk"},
		{name: "amount", dataType: "double", comment: "amt"},
		{name: "dt", dataType: "string", comment: "biz date"},
		{name: "region", dataType: "string", comment: "geo"},
		{name: "", dataType: "", comment: ""},
		{name: "# Partition Information", dataType: "", comment: ""},
		{name: "# col_name", dataType: "data_type", comment: "comment"},
		{name: "", dataType: "", comment: ""},
		{name: "dt", dataType: "string", comment: "biz date"},
		{name: "region", dataType: "string", comment: "geo"},
		{name: "DT", dataType: "string", comment: "dup ignored"},
		{name: "", dataType: "", comment: ""},
		{name: "# Detailed Table Information", dataType: "", comment: ""},
		{name: "Database:", dataType: "ods", comment: ""},
	})
	if len(part.Columns) != 4 {
		t.Fatalf("expected 4 columns, got %+v", part.Columns)
	}
	if len(part.Partitions) != 2 {
		t.Fatalf("expected 2 deduplicated partitions, got %+v", part.Partitions)
	}
	if part.Partitions[0].Name != "dt" || part.Partitions[0].RawType != "string" || part.Partitions[0].Comment != "biz date" {
		t.Fatalf("unexpected first partition: %+v", part.Partitions[0])
	}
	if part.Partitions[1].Name != "region" || part.Partitions[1].CanonicalType != "string" {
		t.Fatalf("unexpected second partition: %+v", part.Partitions[1])
	}

	// 3. Direct transition to # Detailed Table Information without blank line.
	compact := parseHiveDescribeMetadata(d, "ods", "fact_events", []hiveDescribeRow{
		{name: "event_id", dataType: "string"},
		{name: "pt", dataType: "string"},
		{name: "# Partition Information"},
		{name: "# col_name", dataType: "data_type"},
		{name: "pt", dataType: "string"},
		{name: "# Detailed Table Information"},
		{name: "Owner:", dataType: "hive"},
	})
	if len(compact.Columns) != 2 || len(compact.Partitions) != 1 || compact.Partitions[0].Name != "pt" {
		t.Fatalf("unexpected compact hive metadata: cols=%+v parts=%+v", compact.Columns, compact.Partitions)
	}
}

func TestIntrospectMapSourceType(t *testing.T) {
	cases := []struct {
		rawType  string
		dataType string
		want     string
	}{
		{"bigint unsigned", "bigint", "bigint unsigned"},
		{"bigint(20) unsigned", "bigint", "bigint(20) unsigned"},
		{"BIGINT UNSIGNED", "bigint unsigned", "bigint unsigned"},
		{"int8", "bigint", "bigint"},
		{"timestamptz", "timestamp with time zone", "timestamp with time zone"},
		{"varchar(64)", "", "varchar(64)"},
	}
	for _, tc := range cases {
		if got := introspectMapSourceType(tc.rawType, tc.dataType); got != tc.want {
			t.Errorf("introspectMapSourceType(%q, %q) = %q, want %q", tc.rawType, tc.dataType, got, tc.want)
		}
	}
}
