package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/wgzhao/addax/internal/spi"
)

func TestInspectCLISQLiteEndToEnd(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "cli_inspect.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	_, err = db.Exec(`
		CREATE TABLE products (
			sku VARCHAR(32) PRIMARY KEY,
			price REAL NOT NULL,
			stock INTEGER
		);
	`)
	_ = db.Close()
	if err != nil {
		t.Fatalf("seed sqlite: %v", err)
	}

	param := `{"jdbcUrl":"jdbc:sqlite:${db}"}`

	// 1. test-conn with -D variable expansion
	var out, errBuf bytes.Buffer
	code := runCLI([]string{"inspect", "test-conn", "--plugin", "sqlitereader", "--param", param, "-D", "db=" + dbPath}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("test-conn exited %d: %s", code, errBuf.String())
	}
	var testResp struct {
		Plugin string `json:"plugin"`
		OK     bool   `json:"ok"`
	}
	if err := json.Unmarshal(out.Bytes(), &testResp); err != nil || !testResp.OK || testResp.Plugin != "sqlitereader" {
		t.Fatalf("unexpected test-conn output: %s (err=%v)", out.String(), err)
	}

	// 2. schemas
	out.Reset()
	errBuf.Reset()
	code = runCLI([]string{"inspect", "schemas", "--plugin", "sqlitereader", "--param", param, "-D", "db=" + dbPath}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("schemas exited %d: %s", code, errBuf.String())
	}
	var schemasResp struct {
		Schemas []string `json:"schemas"`
	}
	if err := json.Unmarshal(out.Bytes(), &schemasResp); err != nil || len(schemasResp.Schemas) == 0 || schemasResp.Schemas[0] != "main" {
		t.Fatalf("unexpected schemas output: %s (err=%v)", out.String(), err)
	}

	// 3. tables
	out.Reset()
	errBuf.Reset()
	code = runCLI([]string{"inspect", "tables", "--plugin", "sqlitereader", "--schema", "main", "--param", param, "-D", "db=" + dbPath}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("tables exited %d: %s", code, errBuf.String())
	}
	var tablesResp struct {
		Tables []spi.TableBrief `json:"tables"`
	}
	if err := json.Unmarshal(out.Bytes(), &tablesResp); err != nil || len(tablesResp.Tables) != 1 || tablesResp.Tables[0].Name != "products" {
		t.Fatalf("unexpected tables output: %s (err=%v)", out.String(), err)
	}

	// 4. describe (and alias "schema")
	for _, sub := range []string{"describe", "schema"} {
		out.Reset()
		errBuf.Reset()
		code = runCLI([]string{"inspect", sub, "--plugin", "sqlitereader", "--schema", "main", "--table", "products", "--param", param, "-D", "db=" + dbPath}, &out, &errBuf)
		if code != 0 {
			t.Fatalf("%s exited %d: %s", sub, code, errBuf.String())
		}
		var meta spi.TableMetadata
		if err := json.Unmarshal(out.Bytes(), &meta); err != nil {
			t.Fatalf("decode %s output: %v", sub, err)
		}
		if meta.Name != "products" || len(meta.Columns) != 3 || len(meta.PrimaryKeys) != 1 || meta.PrimaryKeys[0] != "sku" {
			t.Fatalf("unexpected %s metadata: %+v", sub, meta)
		}
	}

	// 5. plugin-schema (single and all)
	out.Reset()
	errBuf.Reset()
	code = runCLI([]string{"inspect", "plugin-schema", "--plugin", "mysqlreader"}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("plugin-schema single exited %d: %s", code, errBuf.String())
	}
	var desc spi.PluginDescriptor
	if err := json.Unmarshal(out.Bytes(), &desc); err != nil || desc.Name != "mysqlreader" || desc.Family != "rdbms" {
		t.Fatalf("unexpected plugin-schema output: %s (err=%v)", out.String(), err)
	}

	out.Reset()
	errBuf.Reset()
	code = runCLI([]string{"inspect", "plugin-schema"}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("plugin-schema all exited %d: %s", code, errBuf.String())
	}
	var all []spi.PluginDescriptor
	if err := json.Unmarshal(out.Bytes(), &all); err != nil || len(all) < 20 {
		t.Fatalf("expected >= 20 plugin descriptors, got %d (err=%v)", len(all), err)
	}
}
