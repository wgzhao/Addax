package excel

import (
	"archive/zip"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

type collectSink struct {
	batches []*columnar.Batch
	rows    int
}

func (c *collectSink) Send(_ context.Context, batch *columnar.Batch) error {
	c.batches = append(c.batches, batch)
	c.rows += batch.NumRows
	return nil
}

func TestExcelRoundtrip(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "id", Type: columnar.TypeLong},
			{Name: "name", Type: columnar.TypeString},
			{Name: "price", Type: columnar.TypeDouble},
			{Name: "active", Type: columnar.TypeBool},
			{Name: "dt", Type: columnar.TypeTimestamp},
		},
	}

	b := columnar.NewBatch(schema, 4)
	b.Columns[0].AppendInt64(1)
	b.Columns[1].AppendString("  Alice  ")
	b.Columns[2].AppendFloat64(19.99)
	b.Columns[3].AppendBool(true)
	b.Columns[4].AppendInt64(time.Date(2025, 3, 10, 12, 30, 0, 0, time.UTC).UnixMicro())

	b.Columns[0].AppendInt64(2)
	b.Columns[1].AppendString("Bob")
	b.Columns[2].AppendNull()
	b.Columns[3].AppendBool(false)
	b.Columns[4].AppendInt64(time.Date(2025, 3, 11, 8, 0, 0, 0, time.UTC).UnixMicro())
	b.NumRows = 2
	b.RecomputeBytes()

	wParam, _ := json.Marshal(map[string]any{
		"path":      dir,
		"fileName":  "roundtrip.xlsx",
		"writeMode": "truncate",
		"header":    []string{"id", "name", "price", "active", "dt"},
	})
	w := &Writer{}
	if err := w.Init(wParam, "job-xlsx"); err != nil {
		t.Fatalf("writer Init: %v", err)
	}
	if err := w.Prepare(ctx, schema); err != nil {
		t.Fatalf("writer Prepare: %v", err)
	}
	sw, err := w.OpenSplit(ctx, "split-0000")
	if err != nil {
		t.Fatalf("OpenSplit: %v", err)
	}
	if err := sw.WriteBatch(ctx, b); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if err := sw.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := w.CommitJob(ctx, []string{"split-0000"}); err != nil {
		t.Fatalf("CommitJob: %v", err)
	}

	// Read with header=true and trim=true
	rParam, _ := json.Marshal(map[string]any{
		"path":   []string{dir},
		"header": true,
		"trim":   true,
		"column": []map[string]any{
			{"name": "id", "type": "long"},
			{"name": "name", "type": "string"},
			{"name": "price", "type": "double"},
			{"name": "active", "type": "boolean"},
			{"name": "dt", "type": "timestamp", "format": "yyyy-MM-dd HH:mm:ss"},
		},
	})
	r := &Reader{}
	if err := r.Init(rParam); err != nil {
		t.Fatalf("reader Init: %v", err)
	}
	splits, err := r.Plan(1)
	if err != nil || len(splits) != 1 {
		t.Fatalf("Plan: %v", err)
	}
	pool := columnar.NewBoundedPool(r.Schema(), 2, 16)
	sink := &collectSink{}
	if err := r.ReadSplit(ctx, splits[0], pool, sink); err != nil {
		t.Fatalf("ReadSplit: %v", err)
	}
	if sink.rows != 2 {
		t.Fatalf("expected 2 rows, got %d", sink.rows)
	}
	got := sink.batches[0]
	if got.Columns[0].Int64s[0] != 1 || string(got.Columns[1].BytesAt(0)) != "Alice" || got.Columns[2].Float64s[0] != 19.99 || !got.Columns[3].Bools[0] {
		t.Fatalf("unexpected row 0 values")
	}
	if !got.Columns[2].IsNull(1) {
		t.Fatalf("expected null price on row 1")
	}
}

func TestExcelSharedStringsSparseBoolAndDate(t *testing.T) {
	dir := t.TempDir()
	xlsxPath := filepath.Join(dir, "custom.xlsx")

	f, err := os.Create(xlsxPath)
	if err != nil {
		t.Fatalf("create xlsx: %v", err)
	}
	zw := zip.NewWriter(f)
	parts := map[string]string{
		"[Content_Types].xml": `<?xml version="1.0" encoding="UTF-8"?>` +
			`<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">` +
			`<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>` +
			`<Default Extension="xml" ContentType="application/xml"/></Types>`,
		"_rels/.rels": `<?xml version="1.0" encoding="UTF-8"?>` +
			`<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">` +
			`<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>`,
		"xl/workbook.xml": `<?xml version="1.0" encoding="UTF-8"?>` +
			`<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">` +
			`<sheets><sheet name="Data" sheetId="1" r:id="rId1"/></sheets></workbook>`,
		"xl/_rels/workbook.xml.rels": `<?xml version="1.0" encoding="UTF-8"?>` +
			`<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">` +
			`<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/></Relationships>`,
		"xl/sharedStrings.xml": `<?xml version="1.0" encoding="UTF-8"?>` +
			`<sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">` +
			`<si><t>simple</t></si>` +
			`<si><r><t>rich </t></r><r><t>text</t></r></si></sst>`,
		"xl/styles.xml": `<?xml version="1.0" encoding="UTF-8"?>` +
			`<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">` +
			`<numFmts count="1"><numFmt numFmtId="164" formatCode="yyyy-mm-dd"/></numFmts>` +
			`<cellXfs count="2"><xf numFmtId="0"/><xf numFmtId="164"/></cellXfs></styleSheet>`,
		// Row 1 has sparse cells: A1=shared(0), C1=rich shared(1), D1=bool(1), E1=date serial 45658 (2025-01-01)
		"xl/worksheets/sheet1.xml": `<?xml version="1.0" encoding="UTF-8"?>` +
			`<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>` +
			`<row r="1">` +
			`<c r="A1" t="s"><v>0</v></c>` +
			`<c r="C1" t="s"><v>1</v></c>` +
			`<c r="D1" t="b"><v>1</v></c>` +
			`<c r="E1" s="1"><v>45658</v></c>` +
			`</row></sheetData></worksheet>`,
	}
	for name, body := range parts {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		if _, err := w.Write([]byte(body)); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("close zip: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close file: %v", err)
	}

	rParam, _ := json.Marshal(map[string]any{
		"path":  xlsxPath,
		"sheet": "Data",
		"column": []map[string]any{
			{"index": 0, "type": "string"},
			{"index": 1, "type": "string"},
			{"index": 2, "type": "string"},
			{"index": 3, "type": "string"},
			{"index": 4, "type": "date", "format": "yyyy-MM-dd"},
		},
	})
	r := &Reader{}
	if err := r.Init(rParam); err != nil {
		t.Fatalf("Init: %v", err)
	}
	splits, err := r.Plan(1)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	pool := columnar.NewBoundedPool(r.Schema(), 2, 16)
	sink := &collectSink{}
	if err := r.ReadSplit(context.Background(), splits[0], pool, sink); err != nil {
		t.Fatalf("ReadSplit: %v", err)
	}
	if sink.rows != 1 {
		t.Fatalf("expected 1 row, got %d", sink.rows)
	}
	got := sink.batches[0]
	if s := string(got.Columns[0].BytesAt(0)); s != "simple" {
		t.Fatalf("col0 = %q, want simple", s)
	}
	if s := string(got.Columns[1].BytesAt(0)); s != "" {
		t.Fatalf("col1 = %q, want empty string for sparse gap", s)
	}
	if s := string(got.Columns[2].BytesAt(0)); s != "rich text" {
		t.Fatalf("col2 = %q, want 'rich text'", s)
	}
	if s := string(got.Columns[3].BytesAt(0)); s != "true" {
		t.Fatalf("col3 = %q, want 'true'", s)
	}
	wantDate := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()
	if got.Columns[4].Int64s[0] != wantDate {
		t.Fatalf("col4 = %v, want %v", time.UnixMicro(got.Columns[4].Int64s[0]).UTC(), time.UnixMicro(wantDate).UTC())
	}
}

var (
	_ spi.Reader = (*Reader)(nil)
	_ spi.Writer = (*Writer)(nil)
)
