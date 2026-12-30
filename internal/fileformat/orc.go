package fileformat

import (
	"context"
	"fmt"
	"io"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"

	orc "github.com/wgzhao/orc-go"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

// ColumnSpec optionally overrides the target ORC column name and Hive/ORC type
// (e.g. "decimal(18,2)", "tinyint", "smallint", "int", "float", "binary", "varchar(64)").
type ColumnSpec struct {
	Name string
	Type string
}

type orcColKind uint8

const (
	orcKindString orcColKind = iota
	orcKindByte
	orcKindInt
	orcKindFloat
	orcKindDouble
	orcKindBool
	orcKindDate
	orcKindTimestamp
	orcKindBinary
	orcKindDecimal
)

type orcColPlan struct {
	kind  orcColKind
	scale int64
}

type orcColScratch struct {
	ints       []int64
	floats     []float64
	bools      []bool
	strBytes   []byte
	strOffsets []int32
	times      []time.Time
	decimals   []orc.Decimal
	bigInts    []big.Int
}

// ORCWriter streams columnar.Batch records into a pure-Go Apache ORC file.
type ORCWriter struct {
	schema  *columnar.Schema
	plans   []orcColPlan
	ow      *orc.Writer
	colsBuf []orc.ColumnData
	scratch []orcColScratch
}

func NewORCWriter(w io.Writer, schema *columnar.Schema, compression string) (*ORCWriter, error) {
	return NewORCWriterWithColumns(w, schema, compression, nil)
}

func NewORCWriterWithColumns(w io.Writer, schema *columnar.Schema, compression string, cols []ColumnSpec) (*ORCWriter, error) {
	orcSchema, plans, err := columnarToORCSchema(schema, cols)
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
	numCols := len(schema.Fields)
	return &ORCWriter{
		schema:  schema,
		plans:   plans,
		ow:      ow,
		colsBuf: make([]orc.ColumnData, numCols),
		scratch: make([]orcColScratch, numCols),
	}, nil
}

func ensureLen[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n)
	}
	return s[:n]
}

func (w *ORCWriter) WriteBatch(batch *columnar.Batch) error {
	n := batch.NumRows
	if n == 0 {
		return nil
	}
	numCols := len(w.schema.Fields)
	for colIdx := range numCols {
		col := &batch.Columns[colIdx]
		if err := fillORCColumn(&w.colsBuf[colIdx], &w.scratch[colIdx], col, n, w.plans[colIdx]); err != nil {
			return fmt.Errorf("orc convert col %q: %w", w.schema.Fields[colIdx].Name, err)
		}
	}
	if err := w.ow.WriteBatch(n, w.colsBuf); err != nil {
		return fmt.Errorf("orc write batch: %w", err)
	}
	return nil
}

func fillORCColumn(dst *orc.ColumnData, sc *orcColScratch, col *columnar.ColumnVector, n int, plan orcColPlan) error {
	*dst = orc.ColumnData{}
	if col.HasNulls {
		dst.Valid = col.Valid[:n]
	}

	switch plan.kind {
	case orcKindString:
		if col.Type == columnar.TypeString || col.Type == columnar.TypeBytes {
			// orc-go WriteBatch never retains references to StrBytes after returning.
			dst.StrBytes = col.Data
			dst.StrOffsets = col.Offsets[:n+1]
			return nil
		}
		sc.strBytes = sc.strBytes[:0]
		sc.strOffsets = ensureLen(sc.strOffsets, n+1)
		sc.strOffsets[0] = 0
		for row := range n {
			if !col.IsNull(row) {
				switch col.Type {
				case columnar.TypeLong:
					sc.strBytes = strconv.AppendInt(sc.strBytes, col.Int64s[row], 10)
				case columnar.TypeDouble:
					sc.strBytes = strconv.AppendFloat(sc.strBytes, col.Float64s[row], 'g', -1, 64)
				case columnar.TypeBool:
					sc.strBytes = strconv.AppendBool(sc.strBytes, col.Bools[row])
				case columnar.TypeDate:
					sc.strBytes = time.UnixMicro(col.Int64s[row]).UTC().AppendFormat(sc.strBytes, "2006-01-02")
				case columnar.TypeTimestamp, columnar.TypeTimestampTZ:
					sc.strBytes = time.UnixMicro(col.Int64s[row]).UTC().AppendFormat(sc.strBytes, "2006-01-02 15:04:05.999999")
				default:
					sc.strBytes = append(sc.strBytes, col.BytesAt(row)...)
				}
			}
			sc.strOffsets[row+1] = int32(len(sc.strBytes))
		}
		dst.StrBytes = sc.strBytes
		dst.StrOffsets = sc.strOffsets
		return nil

	case orcKindBinary:
		if col.Type == columnar.TypeBytes || col.Type == columnar.TypeString {
			dst.StrBytes = col.Data
			dst.StrOffsets = col.Offsets[:n+1]
			return nil
		}
		sc.strBytes = sc.strBytes[:0]
		sc.strOffsets = ensureLen(sc.strOffsets, n+1)
		sc.strOffsets[0] = 0
		for row := range n {
			if !col.IsNull(row) {
				sc.strBytes = strconv.AppendInt(sc.strBytes, col.Int64s[row], 10)
			}
			sc.strOffsets[row+1] = int32(len(sc.strBytes))
		}
		dst.StrBytes = sc.strBytes
		dst.StrOffsets = sc.strOffsets
		return nil

	case orcKindInt:
		if col.Type == columnar.TypeLong {
			dst.Ints = col.Int64s[:n]
			return nil
		}
		sc.ints = ensureLen(sc.ints, n)
		for row := range n {
			if col.IsNull(row) {
				sc.ints[row] = 0
				continue
			}
			switch col.Type {
			case columnar.TypeDouble:
				sc.ints[row] = int64(col.Float64s[row])
			case columnar.TypeBool:
				if col.Bools[row] {
					sc.ints[row] = 1
				} else {
					sc.ints[row] = 0
				}
			default:
				v, err := strconv.ParseInt(strings.TrimSpace(string(col.BytesAt(row))), 10, 64)
				if err != nil {
					return err
				}
				sc.ints[row] = v
			}
		}
		dst.Ints = sc.ints
		return nil

	case orcKindByte:
		sc.ints = ensureLen(sc.ints, n)
		for row := range n {
			if col.IsNull(row) {
				sc.ints[row] = 0
				continue
			}
			switch col.Type {
			case columnar.TypeLong:
				v := col.Int64s[row]
				if v < math.MinInt8 || v > math.MaxInt8 {
					return fmt.Errorf("value %d out of range for tinyint column at row %d", v, row)
				}
				sc.ints[row] = v
			case columnar.TypeDouble:
				f := col.Float64s[row]
				if math.IsNaN(f) || math.IsInf(f, 0) || f < math.MinInt8 || f > math.MaxInt8 {
					return fmt.Errorf("value %g out of range for tinyint column at row %d", f, row)
				}
				sc.ints[row] = int64(f)
			case columnar.TypeBool:
				if col.Bools[row] {
					sc.ints[row] = 1
				} else {
					sc.ints[row] = 0
				}
			default:
				v, err := strconv.ParseInt(strings.TrimSpace(string(col.BytesAt(row))), 10, 8)
				if err != nil {
					return err
				}
				sc.ints[row] = v
			}
		}
		dst.Ints = sc.ints
		return nil

	case orcKindDouble:
		if col.Type == columnar.TypeDouble {
			dst.Floats = col.Float64s[:n]
			return nil
		}
		sc.floats = ensureLen(sc.floats, n)
		for row := range n {
			if col.IsNull(row) {
				sc.floats[row] = 0
				continue
			}
			switch col.Type {
			case columnar.TypeLong:
				sc.floats[row] = float64(col.Int64s[row])
			default:
				v, err := strconv.ParseFloat(strings.TrimSpace(string(col.BytesAt(row))), 64)
				if err != nil {
					return err
				}
				sc.floats[row] = v
			}
		}
		dst.Floats = sc.floats
		return nil

	case orcKindFloat:
		sc.floats = ensureLen(sc.floats, n)
		for row := range n {
			if col.IsNull(row) {
				sc.floats[row] = 0
				continue
			}
			switch col.Type {
			case columnar.TypeDouble:
				sc.floats[row] = float64(float32(col.Float64s[row]))
			case columnar.TypeLong:
				sc.floats[row] = float64(float32(col.Int64s[row]))
			default:
				v, err := strconv.ParseFloat(strings.TrimSpace(string(col.BytesAt(row))), 32)
				if err != nil {
					return err
				}
				sc.floats[row] = float64(float32(v))
			}
		}
		dst.Floats = sc.floats
		return nil

	case orcKindBool:
		if col.Type == columnar.TypeBool {
			dst.Bools = col.Bools[:n]
			return nil
		}
		sc.bools = ensureLen(sc.bools, n)
		for row := range n {
			if col.IsNull(row) {
				sc.bools[row] = false
				continue
			}
			switch col.Type {
			case columnar.TypeLong:
				sc.bools[row] = col.Int64s[row] != 0
			default:
				v, err := strconv.ParseBool(strings.TrimSpace(string(col.BytesAt(row))))
				if err != nil {
					return err
				}
				sc.bools[row] = v
			}
		}
		dst.Bools = sc.bools
		return nil

	case orcKindDate, orcKindTimestamp:
		sc.times = ensureLen(sc.times, n)
		for row := range n {
			if col.IsNull(row) {
				sc.times[row] = time.Time{}
				continue
			}
			switch col.Type {
			case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ, columnar.TypeLong:
				sc.times[row] = time.UnixMicro(col.Int64s[row]).UTC()
			default:
				s := strings.TrimSpace(string(col.BytesAt(row)))
				var parsed time.Time
				ok := false
				for _, layout := range []string{time.RFC3339Nano, "2006-01-02 15:04:05.999999", "2006-01-02 15:04:05", "2006-01-02"} {
					if t, err := time.Parse(layout, s); err == nil {
						parsed = t.UTC()
						ok = true
						break
					}
				}
				if !ok {
					return fmt.Errorf("cannot parse temporal %q", s)
				}
				sc.times[row] = parsed
			}
		}
		dst.Times = sc.times
		return nil

	case orcKindDecimal:
		sc.decimals = ensureLen(sc.decimals, n)
		sc.bigInts = ensureLen(sc.bigInts, n)
		for row := range n {
			if col.IsNull(row) {
				sc.decimals[row] = orc.Decimal{}
				continue
			}
			mant := &sc.bigInts[row]
			var scale int64
			var err error
			switch col.Type {
			case columnar.TypeLong:
				v := col.Int64s[row]
				scale = plan.scale
				if scale < 0 {
					scale = 0
				}
				if scale == 0 || v == 0 {
					mant.SetInt64(v)
				} else if scale < int64(len(pow10Int64)) {
					p := pow10Int64[scale]
					if v <= math.MaxInt64/p && v >= math.MinInt64/p {
						mant.SetInt64(v * p)
					} else {
						mant.SetInt64(v)
						mant.Mul(mant, scalePow10(scale))
					}
				} else {
					mant.SetInt64(v)
					mant.Mul(mant, scalePow10(scale))
				}
			case columnar.TypeDouble:
				sc.strBytes = strconv.AppendFloat(sc.strBytes[:0], col.Float64s[row], 'f', -1, 64)
				scale, err = parseDecimalScaledBytes(sc.strBytes, plan.scale, mant)
			default:
				scale, err = parseDecimalScaledBytes(col.BytesAt(row), plan.scale, mant)
			}
			if err != nil {
				return err
			}
			sc.decimals[row] = orc.Decimal{Int: mant, Scale: scale}
		}
		dst.Decimals = sc.decimals
		return nil

	default:
		return fmt.Errorf("unsupported orc column kind %d", plan.kind)
	}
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

func columnarToORCSchema(schema *columnar.Schema, cols []ColumnSpec) (*orc.TypeDescription, []orcColPlan, error) {
	parts := make([]string, len(schema.Fields))
	plans := make([]orcColPlan, len(schema.Fields))
	for i, f := range schema.Fields {
		colName := f.Name
		var orcType string
		if i < len(cols) {
			if strings.TrimSpace(cols[i].Name) != "" {
				colName = strings.TrimSpace(cols[i].Name)
			}
			if strings.TrimSpace(cols[i].Type) != "" {
				var err error
				orcType, plans[i], err = parseORCTypeSpec(cols[i].Type)
				if err != nil {
					return nil, nil, err
				}
			}
		}
		if orcType == "" {
			switch f.Type {
			case columnar.TypeLong:
				orcType = "bigint"
				plans[i] = orcColPlan{kind: orcKindInt}
			case columnar.TypeDouble:
				orcType = "double"
				plans[i] = orcColPlan{kind: orcKindDouble}
			case columnar.TypeBool:
				orcType = "boolean"
				plans[i] = orcColPlan{kind: orcKindBool}
			case columnar.TypeDate:
				orcType = "date"
				plans[i] = orcColPlan{kind: orcKindDate}
			case columnar.TypeTimestamp, columnar.TypeTimestampTZ:
				orcType = "timestamp"
				plans[i] = orcColPlan{kind: orcKindTimestamp}
			case columnar.TypeBytes:
				orcType = "binary"
				plans[i] = orcColPlan{kind: orcKindBinary}
			default:
				orcType = "string"
				plans[i] = orcColPlan{kind: orcKindString}
			}
		}
		parts[i] = fmt.Sprintf("%s:%s", colName, orcType)
	}
	td, err := orc.ParseSchema("struct<" + strings.Join(parts, ",") + ">")
	if err != nil {
		return nil, nil, err
	}
	return td, plans, nil
}

func parseORCTypeSpec(raw string) (string, orcColPlan, error) {
	base, params, hasParams, err := splitTypeSpec(raw)
	if err != nil {
		return "", orcColPlan{}, err
	}
	switch base {
	case "tinyint", "byte":
		return "tinyint", orcColPlan{kind: orcKindByte}, nil
	case "smallint", "short":
		return "smallint", orcColPlan{kind: orcKindInt}, nil
	case "int", "integer":
		return "int", orcColPlan{kind: orcKindInt}, nil
	case "bigint", "long":
		return "bigint", orcColPlan{kind: orcKindInt}, nil
	case "float":
		return "float", orcColPlan{kind: orcKindFloat}, nil
	case "double":
		return "double", orcColPlan{kind: orcKindDouble}, nil
	case "boolean", "bool":
		return "boolean", orcColPlan{kind: orcKindBool}, nil
	case "date":
		return "date", orcColPlan{kind: orcKindDate}, nil
	case "timestamp":
		return "timestamp", orcColPlan{kind: orcKindTimestamp}, nil
	case "binary", "bytes":
		return "binary", orcColPlan{kind: orcKindBinary}, nil
	case "decimal", "numeric":
		prec, scale, err := parseDecimalTypeParams(params, hasParams)
		if err != nil {
			return "", orcColPlan{}, err
		}
		return fmt.Sprintf("decimal(%d,%d)", prec, scale), orcColPlan{kind: orcKindDecimal, scale: int64(scale)}, nil
	case "char":
		n := 255
		if hasParams {
			v, err := strconv.Atoi(params)
			if err != nil || v <= 0 {
				return "", orcColPlan{}, fmt.Errorf("invalid char length %q", params)
			}
			n = v
		}
		return fmt.Sprintf("char(%d)", n), orcColPlan{kind: orcKindString}, nil
	case "varchar":
		n := 65535
		if hasParams {
			v, err := strconv.Atoi(params)
			if err != nil || v <= 0 {
				return "", orcColPlan{}, fmt.Errorf("invalid varchar length %q", params)
			}
			n = v
		}
		return fmt.Sprintf("varchar(%d)", n), orcColPlan{kind: orcKindString}, nil
	default:
		return "string", orcColPlan{kind: orcKindString}, nil
	}
}

func orcCategoryToDataType(cat string) columnar.DataType {
	c := strings.ToLower(strings.TrimSpace(cat))
	if idx := strings.IndexByte(c, '('); idx >= 0 {
		c = strings.TrimSpace(c[:idx])
	}
	switch c {
	case "tinyint", "byte", "smallint", "short", "int", "long", "bigint":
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
