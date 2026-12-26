package excel

import (
	"context"
	"encoding/json"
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

var (
	_ spi.Reader = (*Reader)(nil)
	_ spi.Writer = (*Writer)(nil)
)
