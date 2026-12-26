package fileformat

import (
	"bytes"
	"context"
	"io"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"

	"github.com/wgzhao/addax/internal/columnar"
)

type sliceSink struct {
	batches []*columnar.Batch
	rows    int
}

func (s *sliceSink) Send(_ context.Context, b *columnar.Batch) error {
	s.rows += b.NumRows
	s.batches = append(s.batches, b)
	return nil
}

func TestCompressionRoundtrip(t *testing.T) {
	payload := []byte("Addax pure-Go streaming compression test — 北京 UTF-8 1234567890")
	for _, codec := range []string{"", "gzip", "snappy", "zstd", "lz4"} {
		var buf bytes.Buffer
		w, err := WrapWriter(&buf, codec)
		if err != nil {
			t.Fatalf("WrapWriter(%q): %v", codec, err)
		}
		if _, err := w.Write(payload); err != nil {
			t.Fatalf("Write(%q): %v", codec, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close(%q): %v", codec, err)
		}

		r, err := WrapReader(io.NopCloser(bytes.NewReader(buf.Bytes())), codec, "data"+CompressExt(codec))
		if err != nil {
			t.Fatalf("WrapReader(%q): %v", codec, err)
		}
		got, err := io.ReadAll(r)
		_ = r.Close()
		if err != nil {
			t.Fatalf("ReadAll(%q): %v", codec, err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("codec %q mismatch: got %q", codec, got)
		}
	}
}

func sampleSchemaAndBatch() (*columnar.Schema, *columnar.Batch) {
	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "id", Type: columnar.TypeLong},
			{Name: "name", Type: columnar.TypeString},
			{Name: "score", Type: columnar.TypeDouble},
			{Name: "active", Type: columnar.TypeBool},
			{Name: "dt", Type: columnar.TypeDate},
			{Name: "ts", Type: columnar.TypeTimestamp},
		},
	}
	b := columnar.NewBatch(schema, 4)
	d1 := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC).UnixMicro()
	ts1 := time.Date(2026, 5, 1, 12, 34, 56, 123456000, time.UTC).UnixMicro()

	b.Columns[0].AppendInt64(1)
	b.Columns[1].AppendString("北京_UTF8")
	b.Columns[2].AppendFloat64(-3.25)
	b.Columns[3].AppendBool(true)
	b.Columns[4].AppendInt64(d1)
	b.Columns[5].AppendInt64(ts1)

	b.Columns[0].AppendInt64(2)
	b.Columns[1].AppendNull()
	b.Columns[2].AppendNull()
	b.Columns[3].AppendBool(false)
	b.Columns[4].AppendNull()
	b.Columns[5].AppendNull()

	b.NumRows = 2
	b.RecomputeBytes()
	return schema, b
}

func TestParquetRoundtripSnappyAndZstd(t *testing.T) {
	schema, batch := sampleSchemaAndBatch()
	for _, codec := range []string{"snappy", "zstd", "lz4", "lz4_raw"} {
		var buf bytes.Buffer
		pw, err := NewParquetWriter(&buf, schema, codec)
		if err != nil {
			t.Fatalf("NewParquetWriter(%s): %v", codec, err)
		}
		if err := pw.WriteBatch(batch); err != nil {
			t.Fatalf("WriteBatch(%s): %v", codec, err)
		}
		if err := pw.Close(); err != nil {
			t.Fatalf("Close(%s): %v", codec, err)
		}

		data := buf.Bytes()
		inferred, err := InferParquetSchema(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatalf("InferParquetSchema(%s): %v", codec, err)
		}
		if len(inferred.Fields) != len(schema.Fields) {
			t.Fatalf("inferred fields = %d, want %d", len(inferred.Fields), len(schema.Fields))
		}

		pool := columnar.NewBoundedPool(schema, 2, 8)
		sink := &sliceSink{}
		if err := ReadParquet(context.Background(), bytes.NewReader(data), int64(len(data)), "s0", schema, pool, sink); err != nil {
			t.Fatalf("ReadParquet(%s): %v", codec, err)
		}
		if sink.rows != 2 {
			t.Fatalf("ReadParquet(%s) rows = %d, want 2", codec, sink.rows)
		}
		got := sink.batches[0]
		if got.Columns[0].Int64s[0] != 1 || string(got.Columns[1].BytesAt(0)) != "北京_UTF8" || got.Columns[2].Float64s[0] != -3.25 || !got.Columns[3].Bools[0] {
			t.Fatalf("Parquet(%s) row 0 mismatch", codec)
		}
		if got.Columns[4].Int64s[0] != batch.Columns[4].Int64s[0] || got.Columns[5].Int64s[0] != batch.Columns[5].Int64s[0] {
			t.Fatalf("Parquet(%s) row 0 temporal mismatch: dt=%d/%d ts=%d/%d",
				codec, got.Columns[4].Int64s[0], batch.Columns[4].Int64s[0], got.Columns[5].Int64s[0], batch.Columns[5].Int64s[0])
		}
		if !got.Columns[1].IsNull(1) || !got.Columns[2].IsNull(1) || !got.Columns[4].IsNull(1) || !got.Columns[5].IsNull(1) {
			t.Fatalf("Parquet(%s) row 1 NULL preservation failed", codec)
		}
	}
}

func TestHadoopLZ4CodecAndParquetMetadata(t *testing.T) {
	c := &hadoopLZ4Codec{}
	incomp := make([]byte, 300)
	for i := range incomp {
		incomp[i] = byte((i*73 + 19) & 0xFF)
	}
	cases := [][]byte{
		{},
		[]byte("a"),
		[]byte("short"),
		incomp,
		bytes.Repeat([]byte("addax-parquet-lz4-compressible-"), 100),
	}
	for i, src := range cases {
		enc, err := c.Encode(nil, src)
		if err != nil {
			t.Fatalf("case %d encode: %v", i, err)
		}
		dec, err := c.Decode(nil, enc)
		if err != nil {
			t.Fatalf("case %d decode: %v", i, err)
		}
		if !bytes.Equal(dec, src) {
			t.Fatalf("case %d mismatch: got %d bytes, want %d", i, len(dec), len(src))
		}
	}

	schema, batch := sampleSchemaAndBatch()
	for name, wantCodec := range map[string]format.CompressionCodec{
		"lz4":     format.Lz4,
		"lz4_raw": format.Lz4Raw,
	} {
		var buf bytes.Buffer
		pw, err := NewParquetWriter(&buf, schema, name)
		if err != nil {
			t.Fatalf("NewParquetWriter(%s): %v", name, err)
		}
		if err := pw.WriteBatch(batch); err != nil {
			t.Fatalf("WriteBatch(%s): %v", name, err)
		}
		if err := pw.Close(); err != nil {
			t.Fatalf("Close(%s): %v", name, err)
		}
		f, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()), parquet.FileCompressionCodecs(&hadoopLZ4Codec{}))
		if err != nil {
			t.Fatalf("OpenFile(%s): %v", name, err)
		}
		rg := f.Metadata().RowGroups[0]
		gotCodec := rg.Columns[0].MetaData.Codec
		if gotCodec != wantCodec {
			t.Fatalf("Parquet(%s) metadata codec = %v (%d), want %v (%d)", name, gotCodec, gotCodec, wantCodec, wantCodec)
		}
		for _, es := range rg.Columns[0].MetaData.EncodingStats {
			if es.PageType == format.DataPageV2 {
				t.Fatalf("Parquet(%s) emitted DATA_PAGE_V2, want V1 for Hive 3.1 compatibility", name)
			}
		}
		// Verify TypeLength is omitted for non-FIXED_LEN_BYTE_ARRAY columns and column order is preserved.
		elems := f.Metadata().Schema
		if len(elems) != len(schema.Fields)+1 {
			t.Fatalf("Parquet(%s) schema elements = %d, want %d", name, len(elems), len(schema.Fields)+1)
		}
		for i, sf := range schema.Fields {
			el := elems[i+1]
			if el.Name != sf.Name {
				t.Fatalf("Parquet(%s) col %d name = %q, want %q (order preserved)", name, i, el.Name, sf.Name)
			}
			if el.TypeLength.Valid {
				t.Fatalf("Parquet(%s) col %q has TypeLength=%d, want unset for Hive 3.1 compatibility", name, el.Name, el.TypeLength.V)
			}
		}
	}
}

func TestORCRoundtripCodecs(t *testing.T) {
	schema, batch := sampleSchemaAndBatch()
	for _, codec := range []string{"none", "zlib", "snappy", "lz4", "zstd"} {
		var buf bytes.Buffer
		ow, err := NewORCWriter(&buf, schema, codec)
		if err != nil {
			t.Fatalf("NewORCWriter(%s): %v", codec, err)
		}
		if err := ow.WriteBatch(batch); err != nil {
			t.Fatalf("WriteBatch(%s): %v", codec, err)
		}
		if err := ow.Close(); err != nil {
			t.Fatalf("Close(%s): %v", codec, err)
		}

		data := buf.Bytes()
		inferred, err := InferORCSchema(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatalf("InferORCSchema(%s): %v", codec, err)
		}
		if len(inferred.Fields) != len(schema.Fields) {
			t.Fatalf("inferred fields = %d, want %d", len(inferred.Fields), len(schema.Fields))
		}

		pool := columnar.NewBoundedPool(schema, 2, 8)
		sink := &sliceSink{}
		if err := ReadORC(context.Background(), bytes.NewReader(data), int64(len(data)), "s0", schema, pool, sink); err != nil {
			t.Fatalf("ReadORC(%s): %v", codec, err)
		}
		if sink.rows != 2 {
			t.Fatalf("ReadORC(%s) rows = %d, want 2", codec, sink.rows)
		}
		got := sink.batches[0]
		if got.Columns[0].Int64s[0] != 1 || string(got.Columns[1].BytesAt(0)) != "北京_UTF8" || got.Columns[2].Float64s[0] != -3.25 || !got.Columns[3].Bools[0] {
			t.Fatalf("ORC(%s) row 0 mismatch: id=%d name=%q score=%v active=%v", codec, got.Columns[0].Int64s[0], got.Columns[1].BytesAt(0), got.Columns[2].Float64s[0], got.Columns[3].Bools[0])
		}
		if !got.Columns[1].IsNull(1) || !got.Columns[2].IsNull(1) {
			t.Fatalf("ORC(%s) row 1 NULL preservation failed", codec)
		}
	}
}
