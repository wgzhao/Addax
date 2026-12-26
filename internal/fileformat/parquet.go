package fileformat

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress"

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
	cfg, err := parquet.NewWriterConfig(pqSchema, parquet.Compression(codec))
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
			case columnar.TypeLong, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
				v = parquet.Int64Value(col.Int64s[row])
			case columnar.TypeDate:
				// Parquet DATE logical type stores days since 1970-01-01.
				days := int32(col.Int64s[row] / 86_400_000_000)
				v = parquet.Int32Value(days)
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
	f, err := parquet.OpenFile(r, size)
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
	f, err := parquet.OpenFile(r, size)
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
		cv.AppendInt64(v.Int64())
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

func columnarToParquetSchema(schema *columnar.Schema) *parquet.Schema {
	group := make(parquet.Group, len(schema.Fields))
	for _, f := range schema.Fields {
		var node parquet.Node
		switch f.Type {
		case columnar.TypeLong:
			node = parquet.Leaf(parquet.Int64Type)
		case columnar.TypeDouble:
			node = parquet.Leaf(parquet.DoubleType)
		case columnar.TypeBool:
			node = parquet.Leaf(parquet.BooleanType)
		case columnar.TypeDate:
			node = parquet.Date()
		case columnar.TypeTimestamp:
			node = parquet.Timestamp(parquet.Microsecond)
		case columnar.TypeTimestampTZ:
			node = parquet.Timestamp(parquet.Microsecond)
		case columnar.TypeBytes:
			node = parquet.Leaf(parquet.ByteArrayType)
		default:
			node = parquet.String()
		}
		group[f.Name] = parquet.Optional(node)
	}
	return parquet.NewSchema("addax", group)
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
	case "lz4", "lz4_raw":
		return &parquet.Lz4Raw, nil
	default:
		return nil, fmt.Errorf("unsupported parquet compression %q (supported: snappy, gzip, zstd, lz4, none)", c)
	}
}
