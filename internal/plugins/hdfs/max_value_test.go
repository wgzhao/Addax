package hdfsplugin

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/wgzhao/addax/internal/spi"
)

func TestBuildHiveMaxValueSQL(t *testing.T) {
	got := buildHiveMaxValueSQL("ods", "crm_customer", "id", "dt = '20261229'")
	want := "SELECT MAX(`id`) AS max_val FROM `ods`.`crm_customer` WHERE dt = '20261229'"
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}

	gotNoPart := buildHiveMaxValueSQL("ods", "crm_customer", "id", "")
	wantNoPart := "SELECT MAX(`id`) AS max_val FROM `ods`.`crm_customer`"
	if gotNoPart != wantNoPart {
		t.Fatalf("got %q, want %q", gotNoPart, wantNoPart)
	}
}

func TestNormalizeHiveMaxValue(t *testing.T) {
	if got := normalizeHiveMaxValue(nil); got != nil {
		t.Fatalf("expected nil for nil, got %v", got)
	}
	if got := normalizeHiveMaxValue(int64(0)); got != nil {
		t.Fatalf("expected nil for 0, got %v", got)
	}
	if got := normalizeHiveMaxValue(int64(123)); got != int64(123) {
		t.Fatalf("expected 123, got %v", got)
	}
	if got := normalizeHiveMaxValue([]byte("2026-12-30")); got != "2026-12-30" {
		t.Fatalf("expected string date, got %v", got)
	}
}

func TestHDFSIntrospectorGetMaxValueLocalCSV(t *testing.T) {
	root := t.TempDir()
	partDir := filepath.Join(root, "ods", "crm_customer", "dt=20261229")
	if err := os.MkdirAll(partDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	csvPath := filepath.Join(partDir, "part-0.csv")
	content := "id,name\n9,alice\n100,bob\n42,carol\n"
	if err := os.WriteFile(csvPath, []byte(content), 0o644); err != nil {
		t.Fatalf("write csv: %v", err)
	}

	intro, ok := spi.GetIntrospector("hdfswriter")
	if !ok {
		t.Fatalf("expected hdfswriter introspector")
	}
	mvr, ok := intro.(spi.MaxValueReader)
	if !ok {
		t.Fatalf("expected hdfswriter introspector to implement spi.MaxValueReader")
	}

	rawParam, _ := json.Marshal(map[string]any{
		"defaultFS":  "file:///",
		"hdfsPrefix": root,
		"fileType":   "csv",
	})
	val, err := mvr.GetMaxValue(context.Background(), rawParam, spi.MaxValueRequest{
		Schema:          "ods",
		Table:           "crm_customer",
		Column:          "id",
		PartitionFilter: "dt = '20261229'",
	})
	if err != nil {
		t.Fatalf("GetMaxValue err: %v", err)
	}
	if val != "100" {
		t.Fatalf("expected max id 100 (numeric compare), got %#v", val)
	}
}
