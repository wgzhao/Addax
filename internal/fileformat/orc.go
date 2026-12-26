package fileformat

import (
	"context"
	"fmt"
	"io"
	"math/big"
	"strconv"
	"strings"
	"time"

	orc "github.com/wgzhao/orc-go"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

// ORCColumnSpec optionally overrides the target ORC column name and Hive/ORC type
// (e.g. "decimal(18,2)", "tinyint", "smallint", "int", "float", "binary", "varchar(64)").
type ORCColumnSpec struct {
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

// ORCWriter streams columnar.Batch records into a pure-Go Apache ORC file.
type ORCWriter struct {
	schema *columnar.Schema
	plans  []orcColPlan
	ow     *orc.Writer
	rowBuf []any
}

func NewORCWriter(w io.Writer, schema *columnar.Schema, compression string) (*ORCWriter, error) {
	return NewORCWriterWithColumns(w, schema, compression, nil)
}

func NewORCWriterWithColumns(w io.Writer, schema *columnar.Schema, compression string, cols []ORCColumnSpec) (*ORCWriter, error) {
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
	return &ORCWriter{
		schema: schema,
		plans:  plans,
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
			val, err := convertColumnValueForORC(col, row, w.plans[colIdx])
			if err != nil {
				return fmt.Errorf("orc convert col %q: %w", w.schema.Fields[colIdx].Name, err)
			}
			w.rowBuf[colIdx] = val
		}
		if err := w.ow.Write(w.rowBuf...); err != nil {
			return fmt.Errorf("orc write row: %w", err)
		}
	}
	return nil
}

func convertColumnValueForORC(col *columnar.ColumnVector, row int, plan orcColPlan) (any, error) {
	switch plan.kind {
	case orcKindByte:
		switch col.Type {
		case columnar.TypeLong:
			return int8(col.Int64s[row]), nil
		case columnar.TypeDouble:
			return int8(col.Float64s[row]), nil
		case columnar.TypeBool:
			if col.Bools[row] {
				return int8(1), nil
			}
			return int8(0), nil
		default:
			v, err := strconv.ParseInt(strings.TrimSpace(string(col.BytesAt(row))), 10, 8)
			if err != nil {
				return nil, err
			}
			return int8(v), nil
		}
	case orcKindInt:
		switch col.Type {
		case columnar.TypeLong:
			return col.Int64s[row], nil
		case columnar.TypeDouble:
			return int64(col.Float64s[row]), nil
		case columnar.TypeBool:
			if col.Bools[row] {
				return int64(1), nil
			}
			return int64(0), nil
		default:
			return strconv.ParseInt(strings.TrimSpace(string(col.BytesAt(row))), 10, 64)
		}
	case orcKindFloat:
		switch col.Type {
		case columnar.TypeDouble:
			return float32(col.Float64s[row]), nil
		case columnar.TypeLong:
			return float32(col.Int64s[row]), nil
		default:
			v, err := strconv.ParseFloat(strings.TrimSpace(string(col.BytesAt(row))), 32)
			if err != nil {
				return nil, err
			}
			return float32(v), nil
		}
	case orcKindDouble:
		switch col.Type {
		case columnar.TypeDouble:
			return col.Float64s[row], nil
		case columnar.TypeLong:
			return float64(col.Int64s[row]), nil
		default:
			return strconv.ParseFloat(strings.TrimSpace(string(col.BytesAt(row))), 64)
		}
	case orcKindBool:
		switch col.Type {
		case columnar.TypeBool:
			return col.Bools[row], nil
		case columnar.TypeLong:
			return col.Int64s[row] != 0, nil
		default:
			return strconv.ParseBool(strings.TrimSpace(string(col.BytesAt(row))))
		}
	case orcKindDate, orcKindTimestamp:
		switch col.Type {
		case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
			return time.UnixMicro(col.Int64s[row]).UTC(), nil
		case columnar.TypeLong:
			return time.UnixMicro(col.Int64s[row]).UTC(), nil
		default:
			s := strings.TrimSpace(string(col.BytesAt(row)))
			for _, layout := range []string{time.RFC3339Nano, "2006-01-02 15:04:05.999999", "2006-01-02 15:04:05", "2006-01-02"} {
				if t, err := time.Parse(layout, s); err == nil {
					return t.UTC(), nil
				}
			}
			return nil, fmt.Errorf("cannot parse temporal %q", s)
		}
	case orcKindBinary:
		if col.Type == columnar.TypeBytes || col.Type == columnar.TypeString {
			return append([]byte(nil), col.BytesAt(row)...), nil
		}
		return []byte(fmt.Sprint(col.Int64s[row])), nil
	case orcKindDecimal:
		switch col.Type {
		case columnar.TypeLong:
			return parseORCDecimal(strconv.FormatInt(col.Int64s[row], 10), plan.scale)
		case columnar.TypeDouble:
			return parseORCDecimal(strconv.FormatFloat(col.Float64s[row], 'f', -1, 64), plan.scale)
		default:
			return parseORCDecimal(string(col.BytesAt(row)), plan.scale)
		}
	default:
		switch col.Type {
		case columnar.TypeString, columnar.TypeBytes:
			return string(col.BytesAt(row)), nil
		case columnar.TypeLong:
			return strconv.FormatInt(col.Int64s[row], 10), nil
		case columnar.TypeDouble:
			return strconv.FormatFloat(col.Float64s[row], 'g', -1, 64), nil
		case columnar.TypeBool:
			return strconv.FormatBool(col.Bools[row]), nil
		case columnar.TypeDate:
			return time.UnixMicro(col.Int64s[row]).UTC().Format("2006-01-02"), nil
		case columnar.TypeTimestamp, columnar.TypeTimestampTZ:
			return time.UnixMicro(col.Int64s[row]).UTC().Format("2006-01-02 15:04:05.999999"), nil
		default:
			return string(col.BytesAt(row)), nil
		}
	}
}

// parseORCDecimal converts a decimal string into an orc.Decimal without floating-point loss.
func parseORCDecimal(raw string, targetScale int64) (orc.Decimal, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return orc.NewDecimal(big.NewInt(0), targetScale), nil
	}
	neg := false
	switch s[0] {
	case '-':
		neg = true
		s = s[1:]
	case '+':
		s = s[1:]
	}
	// Handle scientific notation if present (e.g. "1.23e-4") via big.Rat.
	if strings.ContainsAny(s, "eE") {
		r, ok := new(big.Rat).SetString(raw)
		if !ok {
			return orc.Decimal{}, fmt.Errorf("invalid decimal %q", raw)
		}
		scale := targetScale
		if scale < 0 {
			scale = 0
		}
		pow10 := new(big.Int).Exp(big.NewInt(10), big.NewInt(scale), nil)
		scaled := new(big.Rat).Mul(r, new(big.Rat).SetInt(pow10))
		mant := new(big.Int).Quo(scaled.Num(), scaled.Denom())
		return orc.NewDecimal(mant, scale), nil
	}
	intPart, fracPart, hasDot := strings.Cut(s, ".")
	if intPart == "" {
		intPart = "0"
	}
	scale := int64(len(fracPart))
	if targetScale >= 0 {
		if scale < targetScale {
			fracPart += strings.Repeat("0", int(targetScale-scale))
		} else if scale > targetScale {
			fracPart = fracPart[:targetScale]
		}
		scale = targetScale
	} else if !hasDot {
		scale = 0
	}
	digits := intPart + fracPart
	mant, ok := new(big.Int).SetString(digits, 10)
	if !ok {
		return orc.Decimal{}, fmt.Errorf("invalid decimal %q", raw)
	}
	if neg {
		mant.Neg(mant)
	}
	return orc.NewDecimal(mant, scale), nil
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

func columnarToORCSchema(schema *columnar.Schema, cols []ORCColumnSpec) (*orc.TypeDescription, []orcColPlan, error) {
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
				orcType, plans[i] = parseORCTypeSpec(cols[i].Type)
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

func parseORCTypeSpec(raw string) (string, orcColPlan) {
	t := strings.ToLower(strings.TrimSpace(raw))
	base := t
	params := ""
	if idx := strings.IndexByte(t, '('); idx >= 0 {
		base = strings.TrimSpace(t[:idx])
		params = strings.TrimSpace(strings.TrimSuffix(t[idx+1:], ")"))
	}
	switch base {
	case "tinyint", "byte":
		return "tinyint", orcColPlan{kind: orcKindByte}
	case "smallint", "short":
		return "smallint", orcColPlan{kind: orcKindInt}
	case "int", "integer":
		return "int", orcColPlan{kind: orcKindInt}
	case "bigint", "long":
		return "bigint", orcColPlan{kind: orcKindInt}
	case "float":
		return "float", orcColPlan{kind: orcKindFloat}
	case "double":
		return "double", orcColPlan{kind: orcKindDouble}
	case "boolean", "bool":
		return "boolean", orcColPlan{kind: orcKindBool}
	case "date":
		return "date", orcColPlan{kind: orcKindDate}
	case "timestamp":
		return "timestamp", orcColPlan{kind: orcKindTimestamp}
	case "binary", "bytes":
		return "binary", orcColPlan{kind: orcKindBinary}
	case "decimal", "numeric":
		prec := int64(38)
		scale := int64(10)
		if params != "" {
			parts := strings.Split(params, ",")
			if p, err := strconv.ParseInt(strings.TrimSpace(parts[0]), 10, 64); err == nil && p > 0 {
				prec = p
			}
			if len(parts) > 1 {
				if s, err := strconv.ParseInt(strings.TrimSpace(parts[1]), 10, 64); err == nil && s >= 0 {
					scale = s
				}
			} else {
				scale = 0
			}
		}
		return fmt.Sprintf("decimal(%d,%d)", prec, scale), orcColPlan{kind: orcKindDecimal, scale: scale}
	case "char":
		n := 255
		if params != "" {
			if v, err := strconv.Atoi(strings.TrimSpace(params)); err == nil && v > 0 {
				n = v
			}
		}
		return fmt.Sprintf("char(%d)", n), orcColPlan{kind: orcKindString}
	case "varchar":
		n := 65535
		if params != "" {
			if v, err := strconv.Atoi(strings.TrimSpace(params)); err == nil && v > 0 {
				n = v
			}
		}
		return fmt.Sprintf("varchar(%d)", n), orcColPlan{kind: orcKindString}
	default:
		return "string", orcColPlan{kind: orcKindString}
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
