package jsonfile

import (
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

func TestJSONFileRoundtripJSONLinesAndArray(t *testing.T) {
	ctx := context.Background()
	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "id", Type: columnar.TypeLong},
			{Name: "name", Type: columnar.TypeString},
			{Name: "score", Type: columnar.TypeDouble},
			{Name: "active", Type: columnar.TypeBool},
			{Name: "d", Type: columnar.TypeDate},
		},
	}

	makeBatch := func() *columnar.Batch {
		b := columnar.NewBatch(schema, 4)
		b.Columns[0].AppendInt64(1)
		b.Columns[1].AppendString("alice")
		b.Columns[2].AppendFloat64(9.5)
		b.Columns[3].AppendBool(true)
		b.Columns[4].AppendInt64(time.Date(2025, 1, 15, 0, 0, 0, 0, time.UTC).UnixMicro())

		b.Columns[0].AppendInt64(2)
		b.Columns[1].AppendNull()
		b.Columns[2].AppendFloat64(4.25)
		b.Columns[3].AppendBool(false)
		b.Columns[4].AppendInt64(time.Date(2025, 1, 16, 0, 0, 0, 0, time.UTC).UnixMicro())
		b.NumRows = 2
		b.RecomputeBytes()
		return b
	}

	for _, singleLine := range []bool{true, false} {
		mode := "jsonl"
		if !singleLine {
			mode = "array"
		}
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			wParam, _ := json.Marshal(map[string]any{
				"path":       dir,
				"fileName":   "out",
				"writeMode":  "truncate",
				"singleLine": singleLine,
				"dateFormat": "yyyy-MM-dd",
			})
			w := &Writer{}
			if err := w.Init(wParam, "job-1"); err != nil {
				t.Fatalf("writer Init: %v", err)
			}
			if err := w.Prepare(ctx, schema); err != nil {
				t.Fatalf("writer Prepare: %v", err)
			}
			sw, err := w.OpenSplit(ctx, "split-0000")
			if err != nil {
				t.Fatalf("OpenSplit: %v", err)
			}
			if err := sw.WriteBatch(ctx, makeBatch()); err != nil {
				t.Fatalf("WriteBatch: %v", err)
			}
			if err := sw.Commit(ctx); err != nil {
				t.Fatalf("Commit: %v", err)
			}
			if err := w.CommitJob(ctx, []string{"split-0000"}); err != nil {
				t.Fatalf("CommitJob: %v", err)
			}

			rParam, _ := json.Marshal(map[string]any{
				"path":       []string{dir},
				"singleLine": singleLine,
				"column": []map[string]any{
					{"index": "$.id", "type": "long"},
					{"index": "$.name", "type": "string"},
					{"index": "$.score", "type": "double"},
					{"index": "$.active", "type": "boolean"},
					{"index": "$.d", "type": "date", "format": "yyyy-MM-dd"},
				},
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
			b := sink.batches[0]
			if b.Columns[0].Int64s[0] != 1 || string(b.Columns[1].BytesAt(0)) != "alice" {
				t.Fatalf("unexpected row 0 values")
			}
			if !b.Columns[1].IsNull(1) || b.Columns[3].Bools[1] != false {
				t.Fatalf("unexpected row 1 values")
			}
		})
	}
}

func TestJSONFileReaderNestedArrayExpansion(t *testing.T) {
	dir := t.TempDir()
	docPath := filepath.Join(dir, "array.json")
	payload := `{"items":[{"id":10,"label":"x","flag":true},{"id":20,"label":"y","flag":false}]}`
	if err := os.WriteFile(docPath, []byte(payload), 0o644); err != nil {
		t.Fatal(err)
	}

	rParam, _ := json.Marshal(map[string]any{
		"path":       []string{docPath},
		"singleLine": false,
		"column": []map[string]any{
			{"index": "$.items[*].id", "type": "long"},
			{"index": "$.items[*].label", "type": "string"},
			{"index": "$.items[*].flag", "type": "boolean"},
			{"value": "doc", "type": "string"},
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
	if sink.rows != 2 {
		t.Fatalf("expected 2 rows, got %d", sink.rows)
	}
	b := sink.batches[0]
	if b.Columns[0].Int64s[1] != 20 || string(b.Columns[1].BytesAt(1)) != "y" || string(b.Columns[3].BytesAt(1)) != "doc" {
		t.Fatalf("unexpected expanded values")
	}
}

var (
	_ spi.Reader = (*Reader)(nil)
	_ spi.Writer = (*Writer)(nil)
)
