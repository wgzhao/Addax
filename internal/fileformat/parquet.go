package fileformat

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math/big"
	"strconv"
	"strings"
	"time"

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
	plans    []parquetColPlan
	pw       *parquet.Writer
}

func NewParquetWriter(w io.Writer, schema *columnar.Schema, compression string) (*ParquetWriter, error) {
	return NewParquetWriterWithColumns(w, schema, compression, nil)
}

// NewParquetWriterWithColumns creates a Parquet writer whose physical/logical
// schema follows the optional target column specifications (Hive types such as
// TINYINT, FLOAT, DECIMAL(p,s)). Unspecified columns fall back to the reader
// columnar types.
func NewParquetWriterWithColumns(w io.Writer, schema *columnar.Schema, compression string, cols []ColumnSpec) (*ParquetWriter, error) {
	pqSchema, plans, err := columnarToParquetSchema(schema, cols)
	if err != nil {
		return nil, err
	}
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
		if idx, ok := nameToIdx[pf.Name()]; ok {
			pqToCol[pqIdx] = idx
			continue
		}
		pqToCol[pqIdx] = pqIdx
	}
	return &ParquetWriter{
		schema:   schema,
		pqSchema: pqSchema,
		pqToCol:  pqToCol,
		plans:    plans,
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
			v, err := encodeParquetValue(col, row, w.plans[pqIdx])
			if err != nil {
				return fmt.Errorf("parquet convert col %q: %w", w.schema.Fields[colIdx].Name, err)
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

type parquetColKind uint8

const (
	pqKindAuto parquetColKind = iota
	pqKindTinyInt
	pqKindSmallInt
	pqKindInt
	pqKindBigInt
	pqKindFloat
	pqKindDouble
	pqKindBool
	pqKindDecimal
	pqKindString
	pqKindDate
	pqKindTimestamp
	pqKindBinary
)

type parquetColPlan struct {
	kind      parquetColKind
	precision int
	scale     int
}

func encodeParquetValue(col *columnar.ColumnVector, row int, plan parquetColPlan) (parquet.Value, error) {
	switch plan.kind {
	case pqKindAuto:
		return encodeAutoParquetValue(col, row), nil
	case pqKindTinyInt, pqKindSmallInt, pqKindInt:
		v, err := columnAsInt64(col, row)
		if err != nil {
			return parquet.Value{}, err
		}
		var minVal, maxVal int64
		switch plan.kind {
		case pqKindTinyInt:
			minVal, maxVal = -128, 127
		case pqKindSmallInt:
			minVal, maxVal = -32768, 32767
		default:
			minVal, maxVal = -2147483648, 2147483647
		}
		if v < minVal || v > maxVal {
			return parquet.Value{}, fmt.Errorf("value %d out of range [%d,%d]", v, minVal, maxVal)
		}
		return parquet.Int32Value(int32(v)), nil
	case pqKindBigInt:
		v, err := columnAsInt64(col, row)
		if err != nil {
			return parquet.Value{}, err
		}
		return parquet.Int64Value(v), nil
	case pqKindFloat:
		v, err := columnAsFloat64(col, row)
		if err != nil {
			return parquet.Value{}, err
		}
		return parquet.FloatValue(float32(v)), nil
	case pqKindDouble:
		v, err := columnAsFloat64(col, row)
		if err != nil {
			return parquet.Value{}, err
		}
		return parquet.DoubleValue(v), nil
	case pqKindBool:
		v, err := columnAsBool(col, row)
		if err != nil {
			return parquet.Value{}, err
		}
		return parquet.BooleanValue(v), nil
	case pqKindDecimal:
		raw, err := columnAsText(col, row)
		if err != nil {
			return parquet.Value{}, err
		}
		mant, _, err := parseDecimalScaled(raw, int64(plan.scale))
		if err != nil {
			return parquet.Value{}, err
		}
		limit := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(plan.precision)), nil)
		if new(big.Int).Abs(new(big.Int).Set(mant)).Cmp(limit) >= 0 {
			return parquet.Value{}, fmt.Errorf("decimal %q exceeds precision %d", raw, plan.precision)
		}
		encoded, err := encodeFixedDecimal(mant, decimalByteLength(plan.precision))
		if err != nil {
			return parquet.Value{}, err
		}
		return parquet.FixedLenByteArrayValue(encoded), nil
	case pqKindString:
		s, err := columnAsText(col, row)
		if err != nil {
			return parquet.Value{}, err
		}
		return parquet.ByteArrayValue([]byte(s)), nil
	case pqKindDate:
		micros, err := columnAsMicros(col, row)
		if err != nil {
			return parquet.Value{}, err
		}
		// Parquet DATE logical type stores days since 1970-01-01.
		days := micros / microsPerDay
		if micros%microsPerDay < 0 {
			days--
		}
		return parquet.Int32Value(int32(days)), nil
	case pqKindTimestamp:
		micros, err := columnAsMicros(col, row)
		if err != nil {
			return parquet.Value{}, err
		}
		// Write timestamps as INT96 for Hive 3.1 compatibility (Hive 3.1 rejects INT64
		// TIMESTAMP_MICROS with ClassCastException: LongWritable -> TimestampWritableV2).
		return parquet.Int96Value(microsToInt96(micros)), nil
	case pqKindBinary:
		switch col.Type {
		case columnar.TypeBytes, columnar.TypeString:
			cp := append([]byte(nil), col.BytesAt(row)...)
			return parquet.ByteArrayValue(cp), nil
		default:
			s, err := columnAsText(col, row)
			if err != nil {
				return parquet.Value{}, err
			}
			return parquet.ByteArrayValue([]byte(s)), nil
		}
	default:
		return parquet.Value{}, fmt.Errorf("unsupported parquet column plan %d", plan.kind)
	}
}

func encodeAutoParquetValue(col *columnar.ColumnVector, row int) parquet.Value {
	switch col.Type {
	case columnar.TypeLong:
		return parquet.Int64Value(col.Int64s[row])
	case columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		return parquet.Int96Value(microsToInt96(col.Int64s[row]))
	case columnar.TypeDate:
		days := col.Int64s[row] / microsPerDay
		if col.Int64s[row]%microsPerDay < 0 {
			days--
		}
		return parquet.Int32Value(int32(days))
	case columnar.TypeDouble:
		return parquet.DoubleValue(col.Float64s[row])
	case columnar.TypeBool:
		return parquet.BooleanValue(col.Bools[row])
	case columnar.TypeBytes:
		cp := append([]byte(nil), col.BytesAt(row)...)
		return parquet.ByteArrayValue(cp)
	default: // TypeString
		return parquet.ByteArrayValue([]byte(string(col.BytesAt(row))))
	}
}

func columnAsInt64(col *columnar.ColumnVector, row int) (int64, error) {
	switch col.Type {
	case columnar.TypeLong:
		return col.Int64s[row], nil
	case columnar.TypeDouble:
		return int64(col.Float64s[row]), nil
	case columnar.TypeBool:
		if col.Bools[row] {
			return 1, nil
		}
		return 0, nil
	default:
		v, err := strconv.ParseInt(strings.TrimSpace(string(col.BytesAt(row))), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("parse integer %q: %w", string(col.BytesAt(row)), err)
		}
		return v, nil
	}
}

func columnAsFloat64(col *columnar.ColumnVector, row int) (float64, error) {
	switch col.Type {
	case columnar.TypeDouble:
		return col.Float64s[row], nil
	case columnar.TypeLong:
		return float64(col.Int64s[row]), nil
	default:
		s := strings.TrimSpace(string(col.BytesAt(row)))
		v, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return 0, fmt.Errorf("parse float %q: %w", s, err)
		}
		return v, nil
	}
}

func columnAsBool(col *columnar.ColumnVector, row int) (bool, error) {
	switch col.Type {
	case columnar.TypeBool:
		return col.Bools[row], nil
	case columnar.TypeLong:
		return col.Int64s[row] != 0, nil
	case columnar.TypeDouble:
		return col.Float64s[row] != 0, nil
	default:
		s := strings.TrimSpace(string(col.BytesAt(row)))
		v, err := strconv.ParseBool(s)
		if err != nil {
			return false, fmt.Errorf("parse boolean %q: %w", s, err)
		}
		return v, nil
	}
}

func columnAsText(col *columnar.ColumnVector, row int) (string, error) {
	switch col.Type {
	case columnar.TypeString, columnar.TypeBytes:
		return string(col.BytesAt(row)), nil
	case columnar.TypeLong:
		return strconv.FormatInt(col.Int64s[row], 10), nil
	case columnar.TypeDouble:
		return strconv.FormatFloat(col.Float64s[row], 'f', -1, 64), nil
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

func columnAsMicros(col *columnar.ColumnVector, row int) (int64, error) {
	switch col.Type {
	case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ, columnar.TypeLong:
		return col.Int64s[row], nil
	default:
		s := strings.TrimSpace(string(col.BytesAt(row)))
		for _, layout := range []string{
			time.RFC3339Nano,
			time.RFC3339,
			"2006-01-02 15:04:05.999999",
			"2006-01-02 15:04:05",
			"2006-01-02",
		} {
			if t, err := time.Parse(layout, s); err == nil {
				return t.UTC().UnixMicro(), nil
			}
		}
		return 0, fmt.Errorf("parse temporal %q", s)
	}
}

// decimalByteLength returns the minimal fixed byte width for a signed
// two's-complement decimal of the given precision.
func decimalByteLength(precision int) int {
	limit := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(precision)), nil)
	limit.Sub(limit, big.NewInt(1))
	for n := 1; ; n++ {
		maxSigned := new(big.Int).Lsh(big.NewInt(1), uint(8*n-1))
		if maxSigned.Cmp(limit) > 0 {
			return n
		}
	}
}

func encodeFixedDecimal(mant *big.Int, byteLen int) ([]byte, error) {
	bits := uint(8 * byteLen)
	limit := new(big.Int).Lsh(big.NewInt(1), bits-1)
	if mant.Cmp(limit) >= 0 || new(big.Int).Neg(limit).Cmp(mant) > 0 {
		return nil, fmt.Errorf("decimal mantissa %s does not fit in %d bytes", mant.String(), byteLen)
	}
	v := new(big.Int).Set(mant)
	if v.Sign() < 0 {
		v.Add(v, new(big.Int).Lsh(big.NewInt(1), bits))
	}
	b := v.Bytes()
	out := make([]byte, byteLen)
	copy(out[byteLen-len(b):], b)
	return out, nil
}

func parseParquetTypeSpec(raw string) (parquetColPlan, error) {
	t := strings.ToLower(strings.TrimSpace(raw))
	base := t
	params := ""
	if idx := strings.IndexByte(t, '('); idx >= 0 {
		base = strings.TrimSpace(t[:idx])
		params = strings.TrimSpace(strings.TrimSuffix(t[idx+1:], ")"))
	}
	switch base {
	case "tinyint", "byte":
		return parquetColPlan{kind: pqKindTinyInt}, nil
	case "smallint", "short":
		return parquetColPlan{kind: pqKindSmallInt}, nil
	case "int", "integer":
		return parquetColPlan{kind: pqKindInt}, nil
	case "bigint", "long":
		return parquetColPlan{kind: pqKindBigInt}, nil
	case "float", "real":
		return parquetColPlan{kind: pqKindFloat}, nil
	case "double":
		return parquetColPlan{kind: pqKindDouble}, nil
	case "boolean", "bool":
		return parquetColPlan{kind: pqKindBool}, nil
	case "string", "varchar", "char", "text":
		return parquetColPlan{kind: pqKindString}, nil
	case "date":
		return parquetColPlan{kind: pqKindDate}, nil
	case "timestamp", "datetime":
		return parquetColPlan{kind: pqKindTimestamp}, nil
	case "binary", "bytes", "blob":
		return parquetColPlan{kind: pqKindBinary}, nil
	case "decimal", "numeric":
		precision := 38
		scale := 10
		if params != "" {
			parts := strings.Split(params, ",")
			p, err := strconv.Atoi(strings.TrimSpace(parts[0]))
			if err != nil || p <= 0 {
				return parquetColPlan{}, fmt.Errorf("invalid decimal precision %q", params)
			}
			precision = p
			if len(parts) > 1 {
				s, err := strconv.Atoi(strings.TrimSpace(parts[1]))
				if err != nil || s < 0 {
					return parquetColPlan{}, fmt.Errorf("invalid decimal scale %q", params)
				}
				scale = s
			} else {
				scale = 0
			}
		}
		if precision < 1 || precision > 38 {
			return parquetColPlan{}, fmt.Errorf("parquet decimal precision %d out of range [1,38]", precision)
		}
		if scale > precision {
			return parquetColPlan{}, fmt.Errorf("parquet decimal scale %d exceeds precision %d", scale, precision)
		}
		return parquetColPlan{kind: pqKindDecimal, precision: precision, scale: scale}, nil
	default:
		return parquetColPlan{kind: pqKindString}, nil
	}
}

func parquetNodeForField(f columnar.Field, plan parquetColPlan) parquet.Node {
	switch plan.kind {
	case pqKindTinyInt:
		return parquet.Leaf(noLengthType{parquet.Int(8).Type()})
	case pqKindSmallInt:
		return parquet.Leaf(noLengthType{parquet.Int(16).Type()})
	case pqKindInt:
		return parquet.Leaf(noLengthType{parquet.Int(32).Type()})
	case pqKindBigInt:
		return parquet.Leaf(noLengthType{parquet.Int(64).Type()})
	case pqKindFloat:
		return parquet.Leaf(noLengthType{parquet.FloatType})
	case pqKindDouble:
		return parquet.Leaf(noLengthType{parquet.DoubleType})
	case pqKindBool:
		return parquet.Leaf(noLengthType{parquet.BooleanType})
	case pqKindString:
		return parquet.String()
	case pqKindDate:
		return parquet.Leaf(noLengthType{parquet.Date().Type()})
	case pqKindTimestamp:
		return parquet.Leaf(noLengthType{parquet.Int96Type})
	case pqKindBinary:
		return parquet.Leaf(parquet.ByteArrayType)
	case pqKindDecimal:
		return parquet.Decimal(plan.scale, plan.precision, parquet.FixedLenByteArrayType(decimalByteLength(plan.precision)))
	}
	switch f.Type {
	case columnar.TypeLong:
		return parquet.Leaf(noLengthType{parquet.Int64Type})
	case columnar.TypeDouble:
		return parquet.Leaf(noLengthType{parquet.DoubleType})
	case columnar.TypeBool:
		return parquet.Leaf(noLengthType{parquet.BooleanType})
	case columnar.TypeDate:
		return parquet.Leaf(noLengthType{parquet.Date().Type()})
	case columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		return parquet.Leaf(noLengthType{parquet.Int96Type})
	case columnar.TypeBytes:
		return parquet.Leaf(parquet.ByteArrayType)
	default:
		return parquet.String()
	}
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
	pqFields := f.Schema().Fields()
	colToPQ := make([]int, len(schema.Fields))
	colDecimalScale := make([]int, len(schema.Fields))
	for i, sf := range schema.Fields {
		colDecimalScale[i] = -1
		if pqIdx, ok := pqNameToIdx[sf.Name]; ok {
			colToPQ[i] = pqIdx
		} else {
			colToPQ[i] = i
		}
		if pqIdx := colToPQ[i]; pqIdx < len(pqFields) {
			if lt := pqFields[pqIdx].Type().LogicalType(); lt != nil {
				if dt, ok := lt.Value.(*format.DecimalType); ok {
					colDecimalScale[i] = int(dt.Scale)
				}
			}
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
					appendParquetValue(cv, pqRow[pqIdx], colDecimalScale[colIdx])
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

func appendParquetValue(cv *columnar.ColumnVector, v parquet.Value, decimalScale int) {
	if decimalScale >= 0 {
		var text string
		switch v.Kind() {
		case parquet.Int32:
			text = formatDecimalInt(int64(v.Int32()), decimalScale)
		case parquet.Int64:
			text = formatDecimalInt(v.Int64(), decimalScale)
		case parquet.FixedLenByteArray, parquet.ByteArray:
			text = formatDecimalBytes(v.ByteArray(), decimalScale)
		default:
			cv.AppendNull()
			return
		}
		switch cv.Type {
		case columnar.TypeDouble:
			if f, err := strconv.ParseFloat(text, 64); err == nil {
				cv.AppendFloat64(f)
			} else {
				cv.AppendNull()
			}
		case columnar.TypeLong:
			if n, err := strconv.ParseInt(text, 10, 64); err == nil {
				cv.AppendInt64(n)
			} else {
				cv.AppendNull()
			}
		default:
			cv.AppendString(text)
		}
		return
	}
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

func columnarToParquetSchema(schema *columnar.Schema, cols []ColumnSpec) (*parquet.Schema, []parquetColPlan, error) {
	group := make(parquet.Group, len(schema.Fields))
	plans := make([]parquetColPlan, len(schema.Fields))
	names := make([]string, len(schema.Fields))
	for i, f := range schema.Fields {
		name := f.Name
		plan := parquetColPlan{kind: pqKindAuto}
		if i < len(cols) {
			if strings.TrimSpace(cols[i].Name) != "" {
				name = strings.TrimSpace(cols[i].Name)
			}
			if strings.TrimSpace(cols[i].Type) != "" {
				var err error
				plan, err = parseParquetTypeSpec(cols[i].Type)
				if err != nil {
					return nil, nil, err
				}
			}
		}
		names[i] = name
		plans[i] = plan
		group[name] = parquet.Optional(parquetNodeForField(f, plan))
	}
	byName := make(map[string]parquet.Field, len(schema.Fields))
	for _, pf := range group.Fields() {
		byName[pf.Name()] = pf
	}
	ordered := make([]parquet.Field, len(schema.Fields))
	for i := range schema.Fields {
		ordered[i] = byName[names[i]]
	}
	return parquet.NewSchema("addax", orderedGroup{Group: group, fields: ordered}), plans, nil
}

func parquetFieldToDataType(f parquet.Field) columnar.DataType {
	t := f.Type()
	if lt := t.LogicalType(); lt != nil {
		if _, ok := lt.Value.(*format.DecimalType); ok {
			return columnar.TypeString
		}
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

func formatDecimalBytes(b []byte, scale int) string {
	v := new(big.Int).SetBytes(b)
	if len(b) > 0 && b[0]&0x80 != 0 {
		v.Sub(v, new(big.Int).Lsh(big.NewInt(1), uint(8*len(b))))
	}
	neg := v.Sign() < 0
	digits := new(big.Int).Abs(v).String()
	if scale <= 0 {
		if neg {
			return "-" + digits
		}
		return digits
	}
	if len(digits) <= scale {
		digits = strings.Repeat("0", scale-len(digits)+1) + digits
	}
	out := digits[:len(digits)-scale] + "." + digits[len(digits)-scale:]
	if neg {
		return "-" + out
	}
	return out
}

func formatDecimalInt(v int64, scale int) string {
	var b [8]byte
	u := uint64(v)
	for i := 7; i >= 0; i-- {
		b[i] = byte(u)
		u >>= 8
	}
	return formatDecimalBytes(b[:], scale)
}

func parquetCodec(c string) (compress.Codec, error) {
	switch strings.ToLower(strings.TrimSpace(c)) {
	case "", "none", "uncompressed":
		return &parquet.Uncompressed, nil
	case "snappy":
		return &parquet.Snappy, nil
	case "gzip", "gz", "zlib":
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
		return nil, fmt.Errorf("unsupported parquet compression %q (supported: snappy, gzip/zlib, zstd, lz4, lz4_raw, none)", c)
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
