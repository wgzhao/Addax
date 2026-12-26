package fileformat

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	orc "github.com/wgzhao/orc-go"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

// ORCWriter streams columnar.Batch records into a pure-Go Apache ORC file.
type ORCWriter struct {
	schema *columnar.Schema
	ow     *orc.Writer
	rowBuf []any
}

func NewORCWriter(w io.Writer, schema *columnar.Schema, compression string) (*ORCWriter, error) {
	orcSchema, err := columnarToORCSchema(schema)
	if err != nil {
		return nil, err
	}
	codec, err := orcCodec(compression)
	if err != nil {
		return nil, err
	}
	ow, err := orc.NewWriter(w, orc.SetSchema(orcSchema), orc.SetCompression(codec))
	if err != nil {
		return nil, fmt.Errorf("orc writer init: %w", err)
	}
	return &ORCWriter{
		schema: schema,
		ow:     ow,
		rowBuf: make([]any, len(schema.Fields)),
	}, nil
}

func (w *ORCWriter) WriteBatch(batch *columnar.Batch) error {
	numCols := len(w.schema.Fields)
	for row := range batch.NumRows {
		for colIdx := range numCols {
			col := &batch.Columns[colIdx]
			if col.IsNull(row) {
				w.rowBuf[colIdx] = nil
				continue
			}
			switch col.Type {
			case columnar.TypeLong:
				w.rowBuf[colIdx] = col.Int64s[row]
			case columnar.TypeDouble:
				w.rowBuf[colIdx] = col.Float64s[row]
			case columnar.TypeBool:
				w.rowBuf[colIdx] = col.Bools[row]
			case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
				w.rowBuf[colIdx] = time.UnixMicro(col.Int64s[row]).UTC()
			case columnar.TypeBytes:
				w.rowBuf[colIdx] = append([]byte(nil), col.BytesAt(row)...)
			default:
				w.rowBuf[colIdx] = string(col.BytesAt(row))
			}
		}
		if err := w.ow.Write(w.rowBuf...); err != nil {
			return fmt.Errorf("orc write row: %w", err)
		}
	}
	return nil
}

func (w *ORCWriter) Close() error {
	return w.ow.Close()
}

type sizedReaderAt struct {
	r    io.ReaderAt
	size int64
}

func (s sizedReaderAt) ReadAt(p []byte, off int64) (int, error) { return s.r.ReadAt(p, off) }
func (s sizedReaderAt) Size() int64                             { return s.size }

// InferORCSchema inspects ORC file metadata and returns the Addax schema.
func InferORCSchema(r io.ReaderAt, size int64) (*columnar.Schema, error) {
	or, err := orc.NewReader(sizedReaderAt{r: r, size: size})
	if err != nil {
		return nil, fmt.Errorf("open orc: %w", err)
	}
	defer or.Close()

	td := or.Schema()
	cols := td.Columns()
	fields := make([]columnar.Field, len(cols))
	for i, name := range cols {
		colTD, err := td.GetField(name)
		if err != nil {
			fields[i] = columnar.Field{Name: name, Type: columnar.TypeString}
			continue
		}
		fields[i] = columnar.Field{
			Name: name,
			Type: orcCategoryToDataType(colTD.String()),
		}
	}
	return &columnar.Schema{Fields: fields}, nil
}

// ReadORC reads all rows from an ORC file into columnar batches.
func ReadORC(
	ctx context.Context,
	r io.ReaderAt,
	size int64,
	splitID string,
	schema *columnar.Schema,
	pool *columnar.BoundedPool,
	sink spi.BatchSink,
) error {
	or, err := orc.NewReader(sizedReaderAt{r: r, size: size})
	if err != nil {
		return fmt.Errorf("open orc: %w", err)
	}
	defer or.Close()

	colNames := make([]string, len(schema.Fields))
	for i, f := range schema.Fields {
		colNames[i] = f.Name
	}
	cursor := or.Select(colNames...)
	defer cursor.Close()

	batchSize := pool.BatchSize()
	var batch *columnar.Batch

	flush := func() error {
		if batch == nil || batch.NumRows == 0 {
			return nil
		}
		batch.SplitID = splitID
		batch.RecomputeBytes()
		if err := sink.Send(ctx, batch); err != nil {
			pool.Release(batch)
			batch = nil
			return err
		}
		batch = nil
		return nil
	}

	for cursor.Stripes() {
		for cursor.Next() {
			if err := ctx.Err(); err != nil {
				if batch != nil {
					pool.Release(batch)
				}
				return err
			}
			if batch == nil {
				batch, err = pool.Acquire(ctx)
				if err != nil {
					return err
				}
			}
			rowVals := cursor.Row()
			for colIdx := range len(schema.Fields) {
				cv := &batch.Columns[colIdx]
				if colIdx >= len(rowVals) || rowVals[colIdx] == nil {
					cv.AppendNull()
					continue
				}
				appendORCValue(cv, rowVals[colIdx])
			}
			batch.NumRows++
			if batch.NumRows >= batchSize {
				if err := flush(); err != nil {
					return err
				}
			}
		}
	}
	if err := cursor.Err(); err != nil {
		if batch != nil {
			pool.Release(batch)
		}
		return fmt.Errorf("read orc cursor: %w", err)
	}
	return flush()
}

func appendORCValue(cv *columnar.ColumnVector, v any) {
	switch cv.Type {
	case columnar.TypeLong:
		switch x := v.(type) {
		case int64:
			cv.AppendInt64(x)
		case int32:
			cv.AppendInt64(int64(x))
		case int16:
			cv.AppendInt64(int64(x))
		case int8:
			cv.AppendInt64(int64(x))
		case int:
			cv.AppendInt64(int64(x))
		default:
			cv.AppendInt64(0)
		}
	case columnar.TypeDouble:
		switch x := v.(type) {
		case float64:
			cv.AppendFloat64(x)
		case float32:
			cv.AppendFloat64(float64(x))
		case orc.Double:
			cv.AppendFloat64(float64(x))
		case orc.Float:
			cv.AppendFloat64(float64(x))
		case orc.Decimal:
			cv.AppendFloat64(x.Float64())
		default:
			cv.AppendFloat64(0)
		}
	case columnar.TypeBool:
		if b, ok := v.(bool); ok {
			cv.AppendBool(b)
		} else {
			cv.AppendBool(false)
		}
	case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		if t, ok := v.(time.Time); ok {
			cv.AppendInt64(t.UTC().UnixMicro())
		} else {
			cv.AppendNull()
		}
	case columnar.TypeBytes:
		if b, ok := v.([]byte); ok {
			cv.AppendBytes(b)
		} else {
			cv.AppendString(fmt.Sprint(v))
		}
	default:
		if s, ok := v.(string); ok {
			cv.AppendString(s)
		} else {
			cv.AppendString(fmt.Sprint(v))
		}
	}
}

func columnarToORCSchema(schema *columnar.Schema) (*orc.TypeDescription, error) {
	parts := make([]string, len(schema.Fields))
	for i, f := range schema.Fields {
		var orcType string
		switch f.Type {
		case columnar.TypeLong:
			orcType = "bigint"
		case columnar.TypeDouble:
			orcType = "double"
		case columnar.TypeBool:
			orcType = "boolean"
		case columnar.TypeDate:
			orcType = "date"
		case columnar.TypeTimestamp, columnar.TypeTimestampTZ:
			orcType = "timestamp"
		case columnar.TypeBytes:
			orcType = "binary"
		default:
			orcType = "string"
		}
		parts[i] = fmt.Sprintf("%s:%s", f.Name, orcType)
	}
	return orc.ParseSchema("struct<" + strings.Join(parts, ",") + ">")
}

func orcCategoryToDataType(cat string) columnar.DataType {
	switch strings.ToLower(cat) {
	case "byte", "short", "int", "long", "bigint":
		return columnar.TypeLong
	case "float", "double":
		return columnar.TypeDouble
	case "boolean":
		return columnar.TypeBool
	case "date":
		return columnar.TypeDate
	case "timestamp":
		return columnar.TypeTimestamp
	case "binary":
		return columnar.TypeBytes
	default:
		return columnar.TypeString
	}
}

func orcCodec(c string) (orc.CompressionCodec, error) {
	switch strings.ToLower(strings.TrimSpace(c)) {
	case "", "none", "uncompressed":
		return orc.CompressionNone{}, nil
	case "zlib", "gzip", "gz":
		return orc.CompressionZlib{Level: 6}, nil
	case "snappy":
		return orc.CompressionSnappy{}, nil
	case "lz4":
		return orc.CompressionLz4{}, nil
	case "zstd", "zst":
		return orc.CompressionZstd{}, nil
	default:
		return nil, fmt.Errorf("unsupported orc compression %q (supported: none, zlib, snappy, lz4, zstd)", c)
	}
}
