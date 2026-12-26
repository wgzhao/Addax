package fileformat

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"strings"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress"
	"github.com/parquet-go/parquet-go/deprecated"
	"github.com/parquet-go/parquet-go/format"
	"github.com/pierrec/lz4/v4"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

// ParquetWriter streams columnar.Batch records into a pure-Go Parquet file.
type ParquetWriter struct {
	schema   *columnar.Schema
	pqSchema *parquet.Schema
	pqToCol  []int // maps parquet field index -> columnar.Schema field index
	pw       *parquet.Writer
}

func NewParquetWriter(w io.Writer, schema *columnar.Schema, compression string) (*ParquetWriter, error) {
	pqSchema := columnarToParquetSchema(schema)
	codec, err := parquetCodec(compression)
	if err != nil {
		return nil, err
	}
	// Use DataPageVersion(1) for broad compatibility with legacy readers such as Hive 3.1 (parquet-mr 1.10).
	cfg, err := parquet.NewWriterConfig(pqSchema, parquet.Compression(codec), parquet.DataPageVersion(1))
	if err != nil {
		return nil, fmt.Errorf("parquet writer config: %w", err)
	}
	nameToIdx := make(map[string]int, len(schema.Fields))
	for i, f := range schema.Fields {
		nameToIdx[f.Name] = i
	}
	pqFields := pqSchema.Fields()
	pqToCol := make([]int, len(pqFields))
	for pqIdx, pf := range pqFields {
		pqToCol[pqIdx] = nameToIdx[pf.Name()]
	}
	return &ParquetWriter{
		schema:   schema,
		pqSchema: pqSchema,
		pqToCol:  pqToCol,
		pw:       parquet.NewWriter(w, cfg),
	}, nil
}

func (w *ParquetWriter) WriteBatch(batch *columnar.Batch) error {
	if batch.NumRows == 0 {
		return nil
	}
	numCols := len(w.pqToCol)
	rows := make([]parquet.Row, batch.NumRows)
	for row := range batch.NumRows {
		vals := make([]parquet.Value, numCols)
		for pqIdx, colIdx := range w.pqToCol {
			col := &batch.Columns[colIdx]
			if col.IsNull(row) {
				vals[pqIdx] = parquet.ValueOf(nil).Level(0, 0, pqIdx)
				continue
			}
			var v parquet.Value
			switch col.Type {
			case columnar.TypeLong:
				v = parquet.Int64Value(col.Int64s[row])
			case columnar.TypeTimestamp, columnar.TypeTimestampTZ:
				// Write timestamps as INT96 for Hive 3.1 compatibility (Hive 3.1 rejects INT64
				// TIMESTAMP_MICROS with ClassCastException: LongWritable -> TimestampWritableV2).
				v = parquet.Int96Value(microsToInt96(col.Int64s[row]))
			case columnar.TypeDate:
				// Parquet DATE logical type stores days since 1970-01-01.
				days := col.Int64s[row] / microsPerDay
				if col.Int64s[row]%microsPerDay < 0 {
					days--
				}
				v = parquet.Int32Value(int32(days))
			case columnar.TypeDouble:
				v = parquet.DoubleValue(col.Float64s[row])
			case columnar.TypeBool:
				v = parquet.BooleanValue(col.Bools[row])
			case columnar.TypeBytes:
				cp := append([]byte(nil), col.BytesAt(row)...)
				v = parquet.ByteArrayValue(cp)
			default: // TypeString
				v = parquet.ByteArrayValue([]byte(string(col.BytesAt(row))))
			}
			vals[pqIdx] = v.Level(0, 1, pqIdx)
		}
		rows[row] = vals
	}
	_, err := w.pw.WriteRows(rows)
	return err
}

func (w *ParquetWriter) Close() error {
	return w.pw.Close()
}

// InferParquetSchema inspects Parquet file metadata and returns the Addax schema.
func InferParquetSchema(r io.ReaderAt, size int64) (*columnar.Schema, error) {
	f, err := parquet.OpenFile(r, size, parquet.FileCompressionCodecs(&hadoopLZ4Codec{}))
	if err != nil {
		return nil, fmt.Errorf("open parquet: %w", err)
	}
	pqFields := f.Schema().Fields()
	fields := make([]columnar.Field, len(pqFields))
	for i, pf := range pqFields {
		fields[i] = columnar.Field{
			Name: pf.Name(),
			Type: parquetFieldToDataType(pf),
		}
	}
	return &columnar.Schema{Fields: fields}, nil
}

// ReadParquet reads all rows from a Parquet file into columnar batches.
func ReadParquet(
	ctx context.Context,
	r io.ReaderAt,
	size int64,
	splitID string,
	schema *columnar.Schema,
	pool *columnar.BoundedPool,
	sink spi.BatchSink,
) error {
	f, err := parquet.OpenFile(r, size, parquet.FileCompressionCodecs(&hadoopLZ4Codec{}))
	if err != nil {
		return fmt.Errorf("open parquet: %w", err)
	}
	reader := parquet.NewReader(f)
	defer reader.Close()

	// Map each target schema column index to its Parquet leaf column index by name.
	pqNameToIdx := make(map[string]int)
	for pqIdx, pf := range f.Schema().Fields() {
		pqNameToIdx[pf.Name()] = pqIdx
	}
	colToPQ := make([]int, len(schema.Fields))
	for i, sf := range schema.Fields {
		if pqIdx, ok := pqNameToIdx[sf.Name]; ok {
			colToPQ[i] = pqIdx
		} else {
			colToPQ[i] = i
		}
	}

	batchSize := pool.BatchSize()
	rowBuf := make([]parquet.Row, batchSize)

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, readErr := reader.ReadRows(rowBuf)
		if n > 0 {
			batch, err := pool.Acquire(ctx)
			if err != nil {
				return err
			}
			batch.SplitID = splitID
			for i := range n {
				pqRow := rowBuf[i]
				for colIdx, pqIdx := range colToPQ {
					cv := &batch.Columns[colIdx]
					if pqIdx >= len(pqRow) || pqRow[pqIdx].IsNull() {
						cv.AppendNull()
						continue
					}
					appendParquetValue(cv, pqRow[pqIdx])
				}
				batch.NumRows++
			}
			batch.RecomputeBytes()
			if err := sink.Send(ctx, batch); err != nil {
				pool.Release(batch)
				return err
			}
		}
		if readErr == io.EOF {
			return nil
		}
		if readErr != nil {
			return fmt.Errorf("read parquet rows: %w", readErr)
		}
	}
}

func appendParquetValue(cv *columnar.ColumnVector, v parquet.Value) {
	switch cv.Type {
	case columnar.TypeLong:
		switch v.Kind() {
		case parquet.Int32:
			cv.AppendInt64(int64(v.Int32()))
		case parquet.Int64:
			cv.AppendInt64(v.Int64())
		default:
			cv.AppendInt64(0)
		}
	case columnar.TypeDate:
		if v.Kind() == parquet.Int32 {
			cv.AppendInt64(int64(v.Int32()) * 86_400_000_000)
		} else {
			cv.AppendInt64(v.Int64())
		}
	case columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		if v.Kind() == parquet.Int96 {
			cv.AppendInt64(int96ToMicros(v.Int96()))
		} else {
			cv.AppendInt64(v.Int64())
		}
	case columnar.TypeDouble:
		switch v.Kind() {
		case parquet.Float:
			cv.AppendFloat64(float64(v.Float()))
		case parquet.Double:
			cv.AppendFloat64(v.Double())
		default:
			cv.AppendFloat64(0)
		}
	case columnar.TypeBool:
		cv.AppendBool(v.Boolean())
	case columnar.TypeBytes:
		cv.AppendBytes(v.ByteArray())
	default:
		cv.AppendString(v.String())
	}
}

// noLengthType wraps a non-FIXED_LEN_BYTE_ARRAY parquet.Type so Length() returns 0.
// parquet-go writes SchemaElement.TypeLength whenever Type.Length() > 0, which causes
// Hive 3.1 (parquet-mr 1.10) to reject non-FIXED_LEN_BYTE_ARRAY columns in checkContains
// because PrimitiveType.length (64/32/1) does not equal the requested field's length (0).
type noLengthType struct {
	parquet.Type
}

func (noLengthType) Length() int { return 0 }

// orderedGroup preserves Addax's column declaration order instead of parquet.Group's
// default alphabetical ordering.
type orderedGroup struct {
	parquet.Group
	fields []parquet.Field
}

func (g orderedGroup) Fields() []parquet.Field { return g.fields }

func columnarToParquetSchema(schema *columnar.Schema) *parquet.Schema {
	group := make(parquet.Group, len(schema.Fields))
	for _, f := range schema.Fields {
		var node parquet.Node
		switch f.Type {
		case columnar.TypeLong:
			node = parquet.Leaf(noLengthType{parquet.Int64Type})
		case columnar.TypeDouble:
			node = parquet.Leaf(noLengthType{parquet.DoubleType})
		case columnar.TypeBool:
			node = parquet.Leaf(noLengthType{parquet.BooleanType})
		case columnar.TypeDate:
			node = parquet.Leaf(noLengthType{parquet.Date().Type()})
		case columnar.TypeTimestamp, columnar.TypeTimestampTZ:
			node = parquet.Leaf(noLengthType{parquet.Int96Type})
		case columnar.TypeBytes:
			node = parquet.Leaf(parquet.ByteArrayType)
		default:
			node = parquet.String()
		}
		group[f.Name] = parquet.Optional(node)
	}
	byName := make(map[string]parquet.Field, len(schema.Fields))
	for _, pf := range group.Fields() {
		byName[pf.Name()] = pf
	}
	ordered := make([]parquet.Field, len(schema.Fields))
	for i, f := range schema.Fields {
		ordered[i] = byName[f.Name]
	}
	return parquet.NewSchema("addax", orderedGroup{Group: group, fields: ordered})
}

func parquetFieldToDataType(f parquet.Field) columnar.DataType {
	t := f.Type()
	if lt := t.LogicalType(); lt != nil {
		s := strings.ToUpper(lt.String())
		switch {
		case strings.HasPrefix(s, "DATE"):
			return columnar.TypeDate
		case strings.HasPrefix(s, "TIMESTAMP"):
			if strings.Contains(s, "ISADJUSTEDTOUTC=TRUE") || strings.Contains(s, "UTC") {
				return columnar.TypeTimestampTZ
			}
			return columnar.TypeTimestamp
		case strings.Contains(s, "STRING"), strings.Contains(s, "UTF8"):
			return columnar.TypeString
		}
	}
	switch t.Kind() {
	case parquet.Int32, parquet.Int64:
		return columnar.TypeLong
	case parquet.Int96:
		return columnar.TypeTimestamp
	case parquet.Float, parquet.Double:
		return columnar.TypeDouble
	case parquet.Boolean:
		return columnar.TypeBool
	case parquet.ByteArray, parquet.FixedLenByteArray:
		return columnar.TypeBytes
	default:
		return columnar.TypeString
	}
}

func parquetCodec(c string) (compress.Codec, error) {
	switch strings.ToLower(strings.TrimSpace(c)) {
	case "", "none", "uncompressed":
		return &parquet.Uncompressed, nil
	case "snappy":
		return &parquet.Snappy, nil
	case "gzip", "gz":
		return &parquet.Gzip, nil
	case "zstd", "zst":
		return &parquet.Zstd, nil
	case "lz4":
		// Use Hadoop LZ4 (Thrift enum 5) so legacy readers like Hive 3.1 (parquet-format 2.4)
		// that do not recognize LZ4_RAW (enum 7) can deserialize FileMetaData and read pages.
		return &hadoopLZ4Codec{}, nil
	case "lz4_raw":
		return &parquet.Lz4Raw, nil
	default:
		return nil, fmt.Errorf("unsupported parquet compression %q (supported: snappy, gzip, zstd, lz4, lz4_raw, none)", c)
	}
}

// hadoopLZ4Codec implements Hadoop's BlockCompressorStream framing over raw LZ4 blocks
// (Parquet CompressionCodec enum 5, LZ4) for compatibility with Hive 3.1 / parquet-mr 1.10.
type hadoopLZ4Codec struct{}

func (*hadoopLZ4Codec) String() string { return "LZ4" }

func (*hadoopLZ4Codec) CompressionCodec() format.CompressionCodec { return format.Lz4 }

func (*hadoopLZ4Codec) Encode(dst, src []byte) ([]byte, error) {
	if len(src) == 0 {
		return dst[:0], nil
	}
	maxComp := lz4.CompressBlockBound(len(src))
	if cap(dst) < 8+maxComp {
		dst = make([]byte, 8+maxComp)
	} else {
		dst = dst[:8+maxComp]
	}
	n, err := lz4.CompressBlock(src, dst[8:], nil)
	if err != nil {
		return nil, fmt.Errorf("hadoop lz4 compress: %w", err)
	}
	if n == 0 {
		// pierrec/lz4 returns n=0 when src is incompressible; emit a valid literal-only LZ4 block.
		lit := encodeLZ4LiteralBlock(src)
		dst = append(dst[:8], lit...)
		n = len(lit)
	} else {
		dst = dst[:8+n]
	}
	binary.BigEndian.PutUint32(dst[0:4], uint32(len(src)))
	binary.BigEndian.PutUint32(dst[4:8], uint32(n))
	return dst, nil
}

// encodeLZ4LiteralBlock encodes src as a standard LZ4 block containing a single literal sequence.
func encodeLZ4LiteralBlock(src []byte) []byte {
	l := len(src)
	extra := 0
	if l >= 15 {
		extra = (l-15)/255 + 1
	}
	out := make([]byte, 1+extra+l)
	if l < 15 {
		out[0] = byte(l << 4)
	} else {
		out[0] = 0xF0
		rem := l - 15
		pos := 1
		for rem >= 255 {
			out[pos] = 255
			pos++
			rem -= 255
		}
		out[pos] = byte(rem)
	}
	copy(out[1+extra:], src)
	return out
}

func (*hadoopLZ4Codec) Decode(dst, src []byte) ([]byte, error) {
	out := dst[:0]
	pos := 0
	for pos < len(src) {
		if pos+4 > len(src) {
			return nil, fmt.Errorf("hadoop lz4 decode: truncated block uncompressed length")
		}
		blockUncompLen := int(binary.BigEndian.Uint32(src[pos : pos+4]))
		pos += 4
		blockDecoded := 0
		for blockDecoded < blockUncompLen {
			if pos+4 > len(src) {
				return nil, fmt.Errorf("hadoop lz4 decode: truncated sub-block compressed length")
			}
			compLen := int(binary.BigEndian.Uint32(src[pos : pos+4]))
			pos += 4
			if pos+compLen > len(src) {
				return nil, fmt.Errorf("hadoop lz4 decode: truncated sub-block payload")
			}
			need := blockUncompLen - blockDecoded
			start := len(out)
			if cap(out)-start < need {
				grown := make([]byte, start, start+need)
				copy(grown, out)
				out = grown
			}
			out = out[:start+need]
			n, err := lz4.UncompressBlock(src[pos:pos+compLen], out[start:])
			if err != nil {
				return nil, fmt.Errorf("hadoop lz4 uncompress: %w", err)
			}
			out = out[:start+n]
			blockDecoded += n
			pos += compLen
		}
	}
	return out, nil
}

const (
	julianDayUnixEpoch = 2440588
	microsPerDay       = 86_400_000_000
)

func microsToInt96(micros int64) deprecated.Int96 {
	days := micros / microsPerDay
	rem := micros % microsPerDay
	if rem < 0 {
		rem += microsPerDay
		days--
	}
	nanos := uint64(rem) * 1000
	return deprecated.Int96{
		uint32(nanos),
		uint32(nanos >> 32),
		uint32(julianDayUnixEpoch + days),
	}
}

func int96ToMicros(v deprecated.Int96) int64 {
	nanos := uint64(v[0]) | (uint64(v[1]) << 32)
	days := int64(v[2]) - julianDayUnixEpoch
	return days*microsPerDay + int64(nanos/1000)
}
