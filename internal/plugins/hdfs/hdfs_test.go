package hdfsplugin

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

func TestHDFSConfigParsing(t *testing.T) {
	cfg, err := parseHDFSConfig("hdfs://namenode.local:9000", "etl")
	if err != nil || cfg.IsLocal || len(cfg.Addresses) != 1 || cfg.Addresses[0] != "namenode.local:9000" || cfg.User != "etl" {
		t.Fatalf("unexpected hdfs config: %+v err=%v", cfg, err)
	}
	cfgDefaultPort, err := parseHDFSConfig("hdfs://nn1", "")
	if err != nil || cfgDefaultPort.Addresses[0] != "nn1:8020" {
		t.Fatalf("expected default port 8020, got %+v err=%v", cfgDefaultPort, err)
	}
	if _, err := parseHDFSConfig("s3a://bucket", ""); err == nil {
		t.Fatalf("expected error for unsupported scheme")
	}
	if _, err := validateFileType("PARQUET"); err == nil {
		t.Fatalf("expected error for unsupported fileType PARQUET")
	}
}

func TestHDFSLocalFileSchemeRoundtrip(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "id", Type: columnar.TypeLong},
			{Name: "name", Type: columnar.TypeString},
			{Name: "price", Type: columnar.TypeDouble},
			{Name: "active", Type: columnar.TypeBool},
			{Name: "d", Type: columnar.TypeDate},
		},
	}

	b := columnar.NewBatch(schema, 4)
	b.Columns[0].AppendInt64(1)
	b.Columns[1].AppendString("widget")
	b.Columns[2].AppendFloat64(12.34)
	b.Columns[3].AppendBool(true)
	b.Columns[4].AppendInt64(time.Date(2025, 5, 1, 0, 0, 0, 0, time.UTC).UnixMicro())
	b.Columns[0].AppendInt64(2)
	b.Columns[1].AppendNull()
	b.Columns[2].AppendFloat64(56.78)
	b.Columns[3].AppendBool(false)
	b.Columns[4].AppendInt64(time.Date(2025, 5, 2, 0, 0, 0, 0, time.UTC).UnixMicro())
	b.NumRows = 2

	wParam, _ := json.Marshal(map[string]any{
		"defaultFS":      "file:///",
		"path":           dir,
		"fileName":       "e2e_src",
		"fileType":       "TEXT",
		"fieldDelimiter": ",",
		"writeMode":      "overwrite",
		"nullFormat":     "<null>",
		"dateFormat":     "yyyy-MM-dd",
	})

	w := &Writer{}
	if err := w.Init(wParam, "job-hdfs"); err != nil {
		t.Fatalf("writer Init: %v", err)
	}
	defer w.Close()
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

	rParam, _ := json.Marshal(map[string]any{
		"defaultFS":      "file:///",
		"path":           dir,
		"fileType":       "TEXT",
		"fieldDelimiter": ",",
		"nullFormat":     "<null>",
		"column": []map[string]any{
			{"index": 0, "type": "bigint"},
			{"index": 1, "type": "varchar(20)"},
			{"index": 2, "type": "decimal(12,2)"},
			{"index": 3, "type": "boolean"},
			{"index": 4, "type": "date", "format": "yyyy-MM-dd"},
		},
	})
	r := &Reader{}
	if err := r.Init(rParam); err != nil {
		t.Fatalf("reader Init: %v", err)
	}
	defer r.Close()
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
	if got.Columns[0].Int64s[0] != 1 || string(got.Columns[1].BytesAt(0)) != "widget" || !got.Columns[1].IsNull(1) {
		t.Fatalf("unexpected hdfs roundtrip values")
	}
}

var (
	_ spi.Reader = (*Reader)(nil)
	_ spi.Writer = (*Writer)(nil)
)
