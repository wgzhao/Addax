package dbf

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

func TestDBFRoundtrip(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "id", Type: columnar.TypeLong},
			{Name: "name", Type: columnar.TypeString},
			{Name: "amount", Type: columnar.TypeDouble},
			{Name: "active", Type: columnar.TypeBool},
			{Name: "d", Type: columnar.TypeDate},
		},
	}

	b := columnar.NewBatch(schema, 4)
	b.Columns[0].AppendInt64(101)
	b.Columns[1].AppendString("Alice")
	b.Columns[2].AppendFloat64(123.45)
	b.Columns[3].AppendBool(true)
	b.Columns[4].AppendInt64(time.Date(2024, 6, 15, 0, 0, 0, 0, time.UTC).UnixMicro())

	b.Columns[0].AppendInt64(102)
	b.Columns[1].AppendNull()
	b.Columns[2].AppendFloat64(0.5)
	b.Columns[3].AppendBool(false)
	b.Columns[4].AppendNull()
	b.NumRows = 2
	b.RecomputeBytes()

	wParam, _ := json.Marshal(map[string]any{
		"path":      dir,
		"fileName":  "roundtrip",
		"writeMode": "truncate",
		"column": []map[string]any{
			{"name": "id", "type": "numeric", "length": 10, "scale": 0},
			{"name": "name", "type": "char", "length": 30},
			{"name": "amount", "type": "numeric", "length": 10, "scale": 2},
			{"name": "active", "type": "logical"},
			{"name": "d", "type": "date"},
		},
	})

	w := &Writer{}
	if err := w.Init(wParam, "job-dbf"); err != nil {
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

	// 1. Wildcard auto-schema read
	rParam, _ := json.Marshal(map[string]any{
		"path":   []string{dir},
		"column": []string{"*"},
	})
	r := &Reader{}
	if err := r.Init(rParam); err != nil {
		t.Fatalf("reader Init: %v", err)
	}
	splits, err := r.Plan(1)
	if err != nil || len(splits) != 1 {
		t.Fatalf("Plan: %v (len=%d)", err, len(splits))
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
	if got.Columns[0].Int64s[0] != 101 || string(got.Columns[1].BytesAt(0)) != "Alice" || string(got.Columns[2].BytesAt(0)) != "123.45" || !got.Columns[3].Bools[0] {
		t.Fatalf("unexpected row 0 values")
	}
	wantDate := time.Date(2024, 6, 15, 0, 0, 0, 0, time.UTC).UnixMicro()
	if got.Columns[4].Int64s[0] != wantDate {
		t.Fatalf("expected date %d, got %d", wantDate, got.Columns[4].Int64s[0])
	}
	if string(got.Columns[1].BytesAt(1)) != "" || !got.Columns[4].IsNull(1) {
		t.Fatalf("expected blank char and null date in row 1")
	}

	// 2. Explicit column projection + constant
	rParam2, _ := json.Marshal(map[string]any{
		"path": []string{dir},
		"column": []map[string]any{
			{"index": 0, "type": "long"},
			{"index": 2, "type": "decimal"},
			{"value": "const_tag", "type": "string"},
		},
	})
	r2 := &Reader{}
	if err := r2.Init(rParam2); err != nil {
		t.Fatalf("reader2 Init: %v", err)
	}
	splits2, _ := r2.Plan(1)
	pool2 := columnar.NewBoundedPool(r2.Schema(), 2, 16)
	sink2 := &collectSink{}
	if err := r2.ReadSplit(ctx, splits2[0], pool2, sink2); err != nil {
		t.Fatalf("reader2 ReadSplit: %v", err)
	}
	if sink2.rows != 2 || string(sink2.batches[0].Columns[2].BytesAt(0)) != "const_tag" {
		t.Fatalf("unexpected projected results")
	}
}

var (
	_ spi.Reader = (*Reader)(nil)
	_ spi.Writer = (*Writer)(nil)
)
