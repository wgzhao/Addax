package fileformat

import (
	"bytes"
	"context"
	"io"
	"math"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
	orc "github.com/wgzhao/orc-go"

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
	for _, codec := range []string{"", "gzip", "zlib", "snappy", "zstd", "lz4"} {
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

func TestORCRoundtripExtendedTypes(t *testing.T) {
	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "b", Type: columnar.TypeLong},
			{Name: "s", Type: columnar.TypeLong},
			{Name: "i", Type: columnar.TypeLong},
			{Name: "f", Type: columnar.TypeDouble},
			{Name: "amt", Type: columnar.TypeString},
			{Name: "bin", Type: columnar.TypeBytes},
			{Name: "vc", Type: columnar.TypeString},
			{Name: "ch", Type: columnar.TypeString},
		},
	}
	specs := []ColumnSpec{
		{Name: "b", Type: "tinyint"},
		{Name: "s", Type: "smallint"},
		{Name: "i", Type: "int"},
		{Name: "f", Type: "float"},
		{Name: "amt", Type: "decimal(18,4)"},
		{Name: "bin", Type: "binary"},
		{Name: "vc", Type: "varchar(32)"},
		{Name: "ch", Type: "char(8)"},
	}
	batch := columnar.NewBatch(schema, 4)
	batch.Columns[0].AppendInt64(42)
	batch.Columns[1].AppendInt64(-1234)
	batch.Columns[2].AppendInt64(987654)
	batch.Columns[3].AppendFloat64(1.5)
	batch.Columns[4].AppendString("-12345.6789")
	batch.Columns[5].AppendBytes([]byte{0xDE, 0xAD, 0xBE, 0xEF})
	batch.Columns[6].AppendString("hello_orc")
	batch.Columns[7].AppendString("ABC")

	batch.Columns[0].AppendNull()
	batch.Columns[1].AppendInt64(0)
	batch.Columns[2].AppendNull()
	batch.Columns[3].AppendNull()
	batch.Columns[4].AppendNull()
	batch.Columns[5].AppendNull()
	batch.Columns[6].AppendNull()
	batch.Columns[7].AppendNull()
	batch.NumRows = 2
	batch.RecomputeBytes()

	var buf bytes.Buffer
	ow, err := NewORCWriterWithColumns(&buf, schema, "lz4", specs)
	if err != nil {
		t.Fatalf("NewORCWriterWithColumns: %v", err)
	}
	if err := ow.WriteBatch(batch); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if err := ow.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	data := buf.Bytes()
	inferred, err := InferORCSchema(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("InferORCSchema: %v", err)
	}
	if len(inferred.Fields) != len(schema.Fields) {
		t.Fatalf("inferred fields = %d, want %d", len(inferred.Fields), len(schema.Fields))
	}

	pool := columnar.NewBoundedPool(schema, 2, 8)
	sink := &sliceSink{}
	if err := ReadORC(context.Background(), bytes.NewReader(data), int64(len(data)), "s0", schema, pool, sink); err != nil {
		t.Fatalf("ReadORC: %v", err)
	}
	if sink.rows != 2 {
		t.Fatalf("rows = %d, want 2", sink.rows)
	}
	got := sink.batches[0]
	if got.Columns[0].Int64s[0] != 42 || got.Columns[1].Int64s[0] != -1234 || got.Columns[2].Int64s[0] != 987654 || got.Columns[3].Float64s[0] != 1.5 {
		t.Fatalf("numeric mismatch: b=%d s=%d i=%d f=%v", got.Columns[0].Int64s[0], got.Columns[1].Int64s[0], got.Columns[2].Int64s[0], got.Columns[3].Float64s[0])
	}
	if string(got.Columns[4].BytesAt(0)) != "-12345.6789" {
		t.Fatalf("decimal = %q, want -12345.6789", got.Columns[4].BytesAt(0))
	}
	if !bytes.Equal(got.Columns[5].BytesAt(0), []byte{0xDE, 0xAD, 0xBE, 0xEF}) {
		t.Fatalf("binary = %x, want deadbeef", got.Columns[5].BytesAt(0))
	}
	if string(got.Columns[6].BytesAt(0)) != "hello_orc" || strings.TrimRight(string(got.Columns[7].BytesAt(0)), " ") != "ABC" {
		t.Fatalf("string cols mismatch: vc=%q ch=%q", got.Columns[6].BytesAt(0), got.Columns[7].BytesAt(0))
	}
	if !got.Columns[0].IsNull(1) || !got.Columns[4].IsNull(1) || !got.Columns[5].IsNull(1) {
		t.Fatalf("row 1 NULL preservation failed")
	}
}

func decodeFixedDecimal(t *testing.T, b []byte) *big.Int {
	t.Helper()
	v := new(big.Int).SetBytes(b)
	if len(b) > 0 && b[0]&0x80 != 0 {
		v.Sub(v, new(big.Int).Lsh(big.NewInt(1), uint(8*len(b))))
	}
	return v
}

func TestParquetTypedColumns(t *testing.T) {
	maxF32 := float64(math.Float32frombits(0x7f7fffff))
	schema := &columnar.Schema{Fields: []columnar.Field{
		{Name: "ti", Type: columnar.TypeLong},
		{Name: "si", Type: columnar.TypeLong},
		{Name: "ii", Type: columnar.TypeLong},
		{Name: "bi", Type: columnar.TypeLong},
		{Name: "fl", Type: columnar.TypeDouble},
		{Name: "db", Type: columnar.TypeDouble},
		{Name: "bo", Type: columnar.TypeBool},
		{Name: "dec1", Type: columnar.TypeString},
		{Name: "dec2", Type: columnar.TypeString},
		{Name: "dec3", Type: columnar.TypeString},
		{Name: "st", Type: columnar.TypeString},
		{Name: "dt", Type: columnar.TypeDate},
		{Name: "ts", Type: columnar.TypeTimestamp},
		{Name: "bin", Type: columnar.TypeBytes},
	}}
	specs := []ColumnSpec{
		{Name: "ti", Type: "TINYINT"},
		{Name: "si", Type: "SMALLINT"},
		{Name: "ii", Type: "INT"},
		{Name: "bi", Type: "BIGINT"},
		{Name: "fl", Type: "FLOAT"},
		{Name: "db", Type: "DOUBLE"},
		{Name: "bo", Type: "BOOLEAN"},
		{Name: "dec1", Type: "DECIMAL(10,2)"},
		{Name: "dec2", Type: "DECIMAL(38,10)"},
		{Name: "dec3", Type: "DECIMAL(5,0)"},
		{Name: "st", Type: "STRING"},
		{Name: "dt", Type: "DATE"},
		{Name: "ts", Type: "TIMESTAMP"},
		{Name: "bin", Type: "BINARY"},
	}
	date0 := time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC).UnixMicro()
	ts0 := time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC).UnixMicro()
	date1 := time.Date(1000, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()
	ts1 := time.Date(1000, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()

	batch := columnar.NewBatch(schema, 4)
	// Row 0: upper boundaries.
	batch.Columns[0].AppendInt64(127)
	batch.Columns[1].AppendInt64(32767)
	batch.Columns[2].AppendInt64(math.MaxInt32)
	batch.Columns[3].AppendInt64(math.MaxInt64)
	batch.Columns[4].AppendFloat64(maxF32)
	batch.Columns[5].AppendFloat64(math.MaxFloat64)
	batch.Columns[6].AppendBool(true)
	batch.Columns[7].AppendString("99999999.99")
	batch.Columns[8].AppendString("9999999999999999999999999999.9999999999")
	batch.Columns[9].AppendString("99999")
	batch.Columns[10].AppendString("max/边界✓")
	batch.Columns[11].AppendInt64(date0)
	batch.Columns[12].AppendInt64(ts0)
	batch.Columns[13].AppendBytes([]byte{0xDE, 0xAD, 0xBE, 0xEF})
	// Row 1: lower boundaries and subnormals.
	batch.Columns[0].AppendInt64(-128)
	batch.Columns[1].AppendInt64(-32768)
	batch.Columns[2].AppendInt64(math.MinInt32)
	batch.Columns[3].AppendInt64(math.MinInt64)
	batch.Columns[4].AppendFloat64(float64(math.SmallestNonzeroFloat32))
	batch.Columns[5].AppendFloat64(math.SmallestNonzeroFloat64)
	batch.Columns[6].AppendBool(false)
	batch.Columns[7].AppendString("-99999999.99")
	batch.Columns[8].AppendString("-9999999999999999999999999999.9999999999")
	batch.Columns[9].AppendString("-99999")
	batch.Columns[10].AppendString("")
	batch.Columns[11].AppendInt64(date1)
	batch.Columns[12].AppendInt64(ts1)
	batch.Columns[13].AppendBytes([]byte{})
	// Row 2: all NULL.
	for i := range schema.Fields {
		batch.Columns[i].AppendNull()
	}
	batch.NumRows = 3
	batch.RecomputeBytes()

	var buf bytes.Buffer
	pw, err := NewParquetWriterWithColumns(&buf, schema, "zlib", specs)
	if err != nil {
		t.Fatalf("NewParquetWriterWithColumns: %v", err)
	}
	if err := pw.WriteBatch(batch); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if err := pw.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	f, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	pqFields := f.Schema().Fields()
	if len(pqFields) != len(schema.Fields) {
		t.Fatalf("fields = %d, want %d", len(pqFields), len(schema.Fields))
	}
	wantKinds := []parquet.Kind{
		parquet.Int32, parquet.Int32, parquet.Int32, parquet.Int64,
		parquet.Float, parquet.Double, parquet.Boolean,
		parquet.FixedLenByteArray, parquet.FixedLenByteArray, parquet.FixedLenByteArray,
		parquet.ByteArray, parquet.Int32, parquet.Int96, parquet.ByteArray,
	}
	wantLen := map[int]int{7: 5, 8: 16, 9: 3}
	for i, pf := range pqFields {
		if pf.Name() != schema.Fields[i].Name {
			t.Fatalf("col %d name = %q, want %q", i, pf.Name(), schema.Fields[i].Name)
		}
		if got := pf.Type().Kind(); got != wantKinds[i] {
			t.Fatalf("col %q kind = %v, want %v", pf.Name(), got, wantKinds[i])
		}
		if i == 7 || i == 8 || i == 9 {
			if pf.Type().Length() != wantLen[i] {
				t.Fatalf("col %q decimal type length = %d, want %d", pf.Name(), pf.Type().Length(), wantLen[i])
			}
			lt := pf.Type().LogicalType()
			if lt == nil {
				t.Fatalf("col %q missing DECIMAL logical type", pf.Name())
			}
			if _, ok := lt.Value.(*format.DecimalType); !ok {
				t.Fatalf("col %q logical type = %T, want *format.DecimalType", pf.Name(), lt.Value)
			}
		}
		if i == 0 {
			lt := pf.Type().LogicalType()
			if lt == nil {
				t.Fatalf("col %q missing signed INT(8) logical type", pf.Name())
			}
			it, ok := lt.Value.(*format.IntType)
			if !ok || it.BitWidth != 8 || !it.IsSigned {
				t.Fatalf("col %q logical type = %T, want signed INT(8)", pf.Name(), lt.Value)
			}
		}
	}
	elems := f.Metadata().Schema
	for i, byteLen := range wantLen {
		el := elems[i+1]
		if !el.TypeLength.Valid || int(el.TypeLength.V) != byteLen {
			t.Fatalf("col %q TypeLength = %v, want %d", el.Name, el.TypeLength, byteLen)
		}
	}
	for i, el := range elems[1:] {
		if _, isDec := wantLen[i]; !isDec && el.TypeLength.Valid {
			t.Fatalf("col %q has unexpected TypeLength=%d", el.Name, el.TypeLength.V)
		}
	}

	reader := parquet.NewReader(f)
	defer reader.Close()
	rows := make([]parquet.Row, 3)
	n, err := reader.ReadRows(rows)
	if err != nil && err != io.EOF {
		t.Fatalf("ReadRows: %v", err)
	}
	if n != 3 {
		t.Fatalf("rows = %d, want 3", n)
	}
	row := rows[0]
	if row[0].Int32() != 127 || row[1].Int32() != 32767 || row[2].Int32() != math.MaxInt32 || row[3].Int64() != math.MaxInt64 {
		t.Fatalf("row 0 integer values mismatch")
	}
	if row[4].Float() != math.Float32frombits(0x7f7fffff) || row[5].Double() != math.MaxFloat64 || !row[6].Boolean() {
		t.Fatalf("row 0 float/bool values mismatch")
	}
	if decodeFixedDecimal(t, row[7].ByteArray()).String() != strings.Repeat("9", 10) ||
		decodeFixedDecimal(t, row[8].ByteArray()).String() != strings.Repeat("9", 38) ||
		decodeFixedDecimal(t, row[9].ByteArray()).String() != "99999" {
		t.Fatalf("row 0 decimal values mismatch")
	}
	if string(row[10].ByteArray()) != "max/边界✓" || row[11].Int32() != int32(date0/microsPerDay) || int96ToMicros(row[12].Int96()) != ts0 {
		t.Fatalf("row 0 string/date/ts mismatch")
	}
	if !bytes.Equal(row[13].ByteArray(), []byte{0xDE, 0xAD, 0xBE, 0xEF}) {
		t.Fatalf("row 0 binary mismatch: %x", row[13].ByteArray())
	}
	row = rows[1]
	if row[0].Int32() != -128 || row[1].Int32() != -32768 || row[2].Int32() != math.MinInt32 || row[3].Int64() != math.MinInt64 {
		t.Fatalf("row 1 integer values mismatch")
	}
	if row[4].Float() != math.SmallestNonzeroFloat32 || row[5].Double() != math.SmallestNonzeroFloat64 || row[6].Boolean() {
		t.Fatalf("row 1 float/bool values mismatch")
	}
	if decodeFixedDecimal(t, row[7].ByteArray()).String() != "-"+strings.Repeat("9", 10) ||
		decodeFixedDecimal(t, row[8].ByteArray()).String() != "-"+strings.Repeat("9", 38) ||
		decodeFixedDecimal(t, row[9].ByteArray()).String() != "-99999" {
		t.Fatalf("row 1 decimal values mismatch")
	}
	if string(row[10].ByteArray()) != "" || row[11].Int32() != int32(date1/microsPerDay) || int96ToMicros(row[12].Int96()) != ts1 {
		t.Fatalf("row 1 string/date/ts mismatch")
	}
	for i, v := range rows[2] {
		if !v.IsNull() {
			t.Fatalf("row 2 col %d expected NULL, got kind %v", i, v.Kind())
		}
	}

	// The generic reader path (used by hdfsreader, including column: ["*"]) must
	// infer DECIMAL columns as strings and render them with their logical scale.
	inferred, err := InferParquetSchema(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("InferParquetSchema: %v", err)
	}
	if inferred.Fields[7].Type != columnar.TypeString || inferred.Fields[8].Type != columnar.TypeString || inferred.Fields[9].Type != columnar.TypeString {
		t.Fatalf("inferred decimal types = %v/%v/%v, want string", inferred.Fields[7].Type, inferred.Fields[8].Type, inferred.Fields[9].Type)
	}
	pool := columnar.NewBoundedPool(inferred, 2, 8)
	sink := &sliceSink{}
	if err := ReadParquet(context.Background(), bytes.NewReader(buf.Bytes()), int64(buf.Len()), "s0", inferred, pool, sink); err != nil {
		t.Fatalf("ReadParquet: %v", err)
	}
	if sink.rows != 3 {
		t.Fatalf("ReadParquet rows = %d, want 3", sink.rows)
	}
	got := sink.batches[0]
	wantDec := [][]string{
		{"99999999.99", "9999999999999999999999999999.9999999999", "99999"},
		{"-99999999.99", "-9999999999999999999999999999.9999999999", "-99999"},
	}
	for r, want := range wantDec {
		for j, col := range []int{7, 8, 9} {
			if s := string(got.Columns[col].BytesAt(r)); s != want[j] {
				t.Fatalf("ReadParquet row %d col %d = %q, want %q", r, col, s, want[j])
			}
		}
	}
	if !got.Columns[7].IsNull(2) || !got.Columns[8].IsNull(2) || !got.Columns[9].IsNull(2) {
		t.Fatalf("ReadParquet row 2 decimal NULL preservation failed")
	}

	// Explicit hdfsreader column specs map decimal to double; ensure that path works too.
	doubleSchema := &columnar.Schema{Fields: []columnar.Field{
		{Name: "dec1", Type: columnar.TypeDouble},
		{Name: "dec2", Type: columnar.TypeDouble},
		{Name: "dec3", Type: columnar.TypeDouble},
	}}
	dpool := columnar.NewBoundedPool(doubleSchema, 2, 8)
	dsink := &sliceSink{}
	if err := ReadParquet(context.Background(), bytes.NewReader(buf.Bytes()), int64(buf.Len()), "s0", doubleSchema, dpool, dsink); err != nil {
		t.Fatalf("ReadParquet double schema: %v", err)
	}
	dgot := dsink.batches[0]
	if dgot.Columns[0].Float64s[0] != 99999999.99 || dgot.Columns[1].Float64s[0] != 1e28 || dgot.Columns[2].Float64s[0] != 99999 {
		t.Fatalf("ReadParquet double decimals row 0 mismatch: %v %v %v", dgot.Columns[0].Float64s[0], dgot.Columns[1].Float64s[0], dgot.Columns[2].Float64s[0])
	}
	if dgot.Columns[0].Float64s[1] != -99999999.99 || !dgot.Columns[0].IsNull(2) {
		t.Fatalf("ReadParquet double decimals row 1/2 mismatch")
	}
}

func TestORCStatisticsCompatibility(t *testing.T) {
	schema := &columnar.Schema{Fields: []columnar.Field{
		{Name: "b", Type: columnar.TypeBool},
		{Name: "ts", Type: columnar.TypeTimestamp},
		{Name: "ti", Type: columnar.TypeLong},
		{Name: "i", Type: columnar.TypeLong},
		{Name: "amt", Type: columnar.TypeString},
	}}
	specs := []ColumnSpec{
		{Name: "b", Type: "BOOLEAN"},
		{Name: "ts", Type: "TIMESTAMP"},
		{Name: "ti", Type: "TINYINT"},
		{Name: "i", Type: "INT"},
		{Name: "amt", Type: "DECIMAL(5,0)"},
	}
	ts0 := time.Date(2024, 1, 1, 0, 0, 0, 123456000, time.UTC).UnixMicro()
	ts1 := time.Date(1000, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()
	ts2 := time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC).UnixMicro()
	batch := columnar.NewBatch(schema, 4)
	batch.Columns[0].AppendBool(true)
	batch.Columns[1].AppendInt64(ts0)
	batch.Columns[2].AppendInt64(127)
	batch.Columns[3].AppendInt64(100)
	batch.Columns[4].AppendString("99999")
	batch.Columns[0].AppendBool(false)
	batch.Columns[1].AppendInt64(ts1)
	batch.Columns[2].AppendInt64(-128)
	batch.Columns[3].AppendInt64(-100)
	batch.Columns[4].AppendString("-99999")
	batch.Columns[0].AppendNull()
	batch.Columns[1].AppendNull()
	batch.Columns[2].AppendNull()
	batch.Columns[3].AppendNull()
	batch.Columns[4].AppendNull()
	batch.Columns[0].AppendBool(true)
	batch.Columns[1].AppendInt64(ts2)
	batch.Columns[2].AppendInt64(5)
	batch.Columns[3].AppendInt64(5)
	batch.Columns[4].AppendString("0")
	batch.NumRows = 4
	batch.RecomputeBytes()

	var buf bytes.Buffer
	ow, err := NewORCWriterWithColumns(&buf, schema, "snappy", specs)
	if err != nil {
		t.Fatalf("NewORCWriterWithColumns: %v", err)
	}
	if err := ow.WriteBatch(batch); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if err := ow.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	data := buf.Bytes()
	r, err := orc.NewReader(sizedReaderAt{r: bytes.NewReader(data), size: int64(len(data))})
	if err != nil {
		t.Fatalf("orc.NewReader (decimal(5,0) schema parsing): %v", err)
	}
	defer r.Close()
	md := r.Metadata()
	if md == nil || len(md.StripeStats) != 1 {
		t.Fatalf("expected 1 stripe stats entry, got %+v", md)
	}
	stats := md.StripeStats[0].ColStats
	if len(stats) != len(schema.Fields)+1 {
		t.Fatalf("column stats = %d, want %d", len(stats), len(schema.Fields)+1)
	}
	// Field i is stored at stats index i+1 because index 0 is the root struct.
	bStat := stats[1]
	if bStat.GetNumberOfValues() != 3 || !bStat.GetHasNull() {
		t.Fatalf("bool base stats num=%d hasNull=%v, want 3/true", bStat.GetNumberOfValues(), bStat.GetHasNull())
	}
	if counts := bStat.GetBucketStatistics().GetCount(); len(counts) == 0 || counts[0] != 2 {
		t.Fatalf("bool bucket counts = %v, want [2]", counts)
	}
	tsStat := stats[2]
	if tsStat.GetNumberOfValues() != 3 || !tsStat.GetHasNull() {
		t.Fatalf("timestamp base stats num=%d hasNull=%v, want 3/true", tsStat.GetNumberOfValues(), tsStat.GetHasNull())
	}
	ts := tsStat.GetTimestampStatistics()
	// min rounds down, max rounds up to the next millisecond for conservative pruning.
	wantMinMs := ts1 / 1000
	wantMaxMs := ts2/1000 + 1
	if ts.GetMinimumUtc() != wantMinMs || ts.GetMaximumUtc() != wantMaxMs {
		t.Fatalf("timestamp stats utc = [%d,%d], want [%d,%d]", ts.GetMinimumUtc(), ts.GetMaximumUtc(), wantMinMs, wantMaxMs)
	}
	if ts.GetMinimum() != wantMinMs || ts.GetMaximum() != wantMaxMs {
		t.Fatalf("timestamp stats local = [%d,%d], want [%d,%d]", ts.GetMinimum(), ts.GetMaximum(), wantMinMs, wantMaxMs)
	}
	ti := stats[3].GetIntStatistics()
	if ti.GetMinimum() != -128 || ti.GetMaximum() != 127 {
		t.Fatalf("tinyint stats = [%d,%d], want [-128,127]", ti.GetMinimum(), ti.GetMaximum())
	}
	ii := stats[4].GetIntStatistics()
	if ii.GetMinimum() != -100 || ii.GetMaximum() != 100 {
		t.Fatalf("int stats = [%d,%d], want [-100,100]", ii.GetMinimum(), ii.GetMaximum())
	}
}

func TestTypeSpecValidation(t *testing.T) {
	validDecimals := []struct {
		raw       string
		wantORC   string
		wantPrec  int
		wantScale int
	}{
		{"decimal", "decimal(38,10)", 38, 10},
		{"decimal(10)", "decimal(10,0)", 10, 0},
		{"decimal(38,9)", "decimal(38,9)", 38, 9},
		{"DECIMAL( 18 , 4 )", "decimal(18,4)", 18, 4},
		{"numeric(5,5)", "decimal(5,5)", 5, 5},
	}
	for _, tc := range validDecimals {
		orcType, orcPlan, err := parseORCTypeSpec(tc.raw)
		if err != nil {
			t.Fatalf("parseORCTypeSpec(%q) unexpected error: %v", tc.raw, err)
		}
		if orcType != tc.wantORC || orcPlan.scale != int64(tc.wantScale) {
			t.Fatalf("parseORCTypeSpec(%q) = (%q, scale=%d), want (%q, scale=%d)", tc.raw, orcType, orcPlan.scale, tc.wantORC, tc.wantScale)
		}
		pqPlan, err := parseParquetTypeSpec(tc.raw)
		if err != nil {
			t.Fatalf("parseParquetTypeSpec(%q) unexpected error: %v", tc.raw, err)
		}
		if pqPlan.precision != tc.wantPrec || pqPlan.scale != tc.wantScale {
			t.Fatalf("parseParquetTypeSpec(%q) = (%d,%d), want (%d,%d)", tc.raw, pqPlan.precision, pqPlan.scale, tc.wantPrec, tc.wantScale)
		}
	}

	invalidBoth := []string{
		"decimal(38.9)",
		"decimal(38,9,1)",
		"decimal(39,2)",
		"decimal(0,0)",
		"decimal(10,12)",
		"decimal(10,-1)",
		"decimal()",
		"decimal(38,9",
		"decimal38,9)",
	}
	schema := &columnar.Schema{Fields: []columnar.Field{{Name: "c1", Type: columnar.TypeString}}}
	for _, raw := range invalidBoth {
		if _, _, err := parseORCTypeSpec(raw); err == nil {
			t.Errorf("parseORCTypeSpec(%q) expected error, got nil", raw)
		}
		if _, err := parseParquetTypeSpec(raw); err == nil {
			t.Errorf("parseParquetTypeSpec(%q) expected error, got nil", raw)
		}
		var buf bytes.Buffer
		if _, err := NewORCWriterWithColumns(&buf, schema, "none", []ColumnSpec{{Name: "c1", Type: raw}}); err == nil {
			t.Errorf("NewORCWriterWithColumns(%q) expected error, got nil", raw)
		}
		if _, err := NewParquetWriterWithColumns(&buf, schema, "none", []ColumnSpec{{Name: "c1", Type: raw}}); err == nil {
			t.Errorf("NewParquetWriterWithColumns(%q) expected error, got nil", raw)
		}
	}

	for _, raw := range []string{"char(abc)", "char(0)", "char(-5)", "varchar(abc)", "varchar(0)"} {
		if _, _, err := parseORCTypeSpec(raw); err == nil {
			t.Errorf("parseORCTypeSpec(%q) expected error, got nil", raw)
		}
	}
}
