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
			name VARCHAR(64) NOT NULL,
			score DOUBLE,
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
	if meta.Columns[2].CanonicalType != "double" {
		t.Fatalf("expected score canonical type double, got %+v", meta.Columns[2])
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
}
