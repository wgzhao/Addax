package hdfsplugin

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/wgzhao/addax/internal/spi"
)

func TestHDFSIntrospectorLocalFS(t *testing.T) {
	root := t.TempDir()
	warehouseDir := filepath.Join(root, "warehouse")
	if err := os.MkdirAll(warehouseDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	csvPath := filepath.Join(warehouseDir, "orders.csv")
	if err := os.WriteFile(csvPath, []byte("id,amount,region\n1,99.5,cn\n"), 0o644); err != nil {
		t.Fatalf("write csv: %v", err)
	}

	intro, ok := spi.GetIntrospector("hdfsreader")
	if !ok {
		t.Fatalf("expected hdfsreader introspector")
	}

	rawParam, _ := json.Marshal(map[string]any{
		"defaultFS": "file:///",
		"path":      root,
		"fileType":  "csv",
	})
	ctx := context.Background()

	if err := intro.TestConnection(ctx, rawParam); err != nil {
		t.Fatalf("TestConnection: %v", err)
	}

	schemas, err := intro.ListSchemas(ctx, rawParam)
	if err != nil || len(schemas) != 1 || schemas[0] != warehouseDir {
		t.Fatalf("ListSchemas: got %v, err=%v", schemas, err)
	}

	tables, err := intro.ListTables(ctx, rawParam, warehouseDir)
	if err != nil || len(tables) != 1 || tables[0].Name != "orders.csv" || tables[0].Type != "FILE" {
		t.Fatalf("ListTables: got %+v, err=%v", tables, err)
	}

	meta, err := intro.DescribeTable(ctx, rawParam, warehouseDir, "orders.csv")
	if err != nil {
		t.Fatalf("DescribeTable: %v", err)
	}
	if len(meta.Columns) != 3 || meta.Columns[0].Name != "id" || meta.Columns[2].Name != "region" {
		t.Fatalf("unexpected columns: %+v", meta.Columns)
	}
}
