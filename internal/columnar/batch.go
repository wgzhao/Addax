package columnar

// ColumnVector stores one column's values in contiguous slices (Arrow-like
// layout: flat data buffer + offsets for variable-length values + validity
// bitmap) so batches can be reused with near-zero heap allocations.
type ColumnVector struct {
	Type DataType

	// Validity tracks non-null rows; empty means all rows are non-null (fast path).
	HasNulls bool
	Valid    []bool

	// Fixed-width contiguous buffers.
	Int64s   []int64
	Float64s []float64
	Bools    []bool

	// Variable-length contiguous buffer for String and Bytes:
	// row i occupies Data[Offsets[i]:Offsets[i+1]].
	Data    []byte
	Offsets []int32
}

func NewColumnVector(dt DataType, capacity int) ColumnVector {
	cv := ColumnVector{Type: dt}
	switch dt {
	case TypeLong, TypeDate, TypeTimestamp, TypeTimestampTZ:
		cv.Int64s = make([]int64, 0, capacity)
	case TypeDouble:
		cv.Float64s = make([]float64, 0, capacity)
	case TypeBool:
		cv.Bools = make([]bool, 0, capacity)
	case TypeString, TypeBytes:
		cv.Data = make([]byte, 0, capacity*16)
		cv.Offsets = make([]int32, 1, capacity+1)
		cv.Offsets[0] = 0
	}
	return cv
}

// maxRetainedDataBytes caps the variable-length Data buffer retained across
// batch resets so a single giant-row batch cannot permanently pin tens of MiB
// per pool slot.
const maxRetainedDataBytes = 4 << 20 // 4 MiB

func (cv *ColumnVector) Reset() {
	cv.HasNulls = false
	cv.Valid = cv.Valid[:0]
	cv.Int64s = cv.Int64s[:0]
	cv.Float64s = cv.Float64s[:0]
	cv.Bools = cv.Bools[:0]
	if cv.Type == TypeString || cv.Type == TypeBytes {
		if cap(cv.Data) > maxRetainedDataBytes {
			cv.Data = nil
		} else {
			cv.Data = cv.Data[:0]
		}
		cv.Offsets = cv.Offsets[:1]
		cv.Offsets[0] = 0
	} else {
		cv.Data = cv.Data[:0]
	}
}

func (cv *ColumnVector) markValid(valid bool, currentLen int) {
	if valid && !cv.HasNulls {
		return
	}
	if !cv.HasNulls {
		// Backfill previous rows as valid the first time a null appears.
		cv.HasNulls = true
		if cap(cv.Valid) < currentLen+1 {
			cv.Valid = make([]bool, currentLen, max(currentLen*2, 64))
		} else {
			cv.Valid = cv.Valid[:currentLen]
		}
		for i := range currentLen {
			cv.Valid[i] = true
		}
	}
	cv.Valid = append(cv.Valid, valid)
}

func (cv *ColumnVector) IsNull(row int) bool {
	return cv.HasNulls && row < len(cv.Valid) && !cv.Valid[row]
}

func (cv *ColumnVector) AppendInt64(v int64) {
	cv.markValid(true, len(cv.Int64s))
	cv.Int64s = append(cv.Int64s, v)
}

func (cv *ColumnVector) AppendFloat64(v float64) {
	cv.markValid(true, len(cv.Float64s))
	cv.Float64s = append(cv.Float64s, v)
}

func (cv *ColumnVector) AppendBool(v bool) {
	cv.markValid(true, len(cv.Bools))
	cv.Bools = append(cv.Bools, v)
}

func (cv *ColumnVector) AppendBytes(v []byte) {
	cv.markValid(true, len(cv.Offsets)-1)
	cv.Data = append(cv.Data, v...)
	cv.Offsets = append(cv.Offsets, int32(len(cv.Data)))
}

func (cv *ColumnVector) AppendString(v string) {
	cv.markValid(true, len(cv.Offsets)-1)
	cv.Data = append(cv.Data, v...)
	cv.Offsets = append(cv.Offsets, int32(len(cv.Data)))
}

func (cv *ColumnVector) AppendNull() {
	switch cv.Type {
	case TypeLong, TypeDate, TypeTimestamp, TypeTimestampTZ:
		cv.markValid(false, len(cv.Int64s))
		cv.Int64s = append(cv.Int64s, 0)
	case TypeDouble:
		cv.markValid(false, len(cv.Float64s))
		cv.Float64s = append(cv.Float64s, 0)
	case TypeBool:
		cv.markValid(false, len(cv.Bools))
		cv.Bools = append(cv.Bools, false)
	case TypeString, TypeBytes:
		cv.markValid(false, len(cv.Offsets)-1)
		cv.Offsets = append(cv.Offsets, int32(len(cv.Data)))
	}
}

func (cv *ColumnVector) BytesAt(row int) []byte {
	return cv.Data[cv.Offsets[row]:cv.Offsets[row+1]]
}

func (cv *ColumnVector) nonNullCount(n int) int64 {
	if !cv.HasNulls {
		return int64(n)
	}
	limit := min(n, len(cv.Valid))
	var nulls int64
	for i := range limit {
		if !cv.Valid[i] {
			nulls++
		}
	}
	return int64(n) - nulls
}

// ByteSize returns the logical payload size in bytes, excluding internal layout
// overhead (such as variable-length offsets) and null slots.
func (cv *ColumnVector) ByteSize() int64 {
	switch cv.Type {
	case TypeLong, TypeDate, TypeTimestamp, TypeTimestampTZ:
		return cv.nonNullCount(len(cv.Int64s)) * 8
	case TypeDouble:
		return cv.nonNullCount(len(cv.Float64s)) * 8
	case TypeBool:
		return cv.nonNullCount(len(cv.Bools))
	case TypeString, TypeBytes:
		// AppendNull adds no bytes to Data, so len(Data) is already the exact UTF-8/raw payload.
		return int64(len(cv.Data))
	default:
		return 0
	}
}

// Batch is the unit of transfer between Reader and Writer.
// Ownership passes from Reader -> Channel -> Writer -> Pool.Release.
type Batch struct {
	SplitID string
	Schema  *Schema
	Columns []ColumnVector
	NumRows int
	Bytes   int64
}

func NewBatch(schema *Schema, capacity int) *Batch {
	cols := make([]ColumnVector, len(schema.Fields))
	for i, f := range schema.Fields {
		cols[i] = NewColumnVector(f.Type, capacity)
	}
	return &Batch{
		Schema:  schema,
		Columns: cols,
	}
}

func (b *Batch) Reset() {
	b.SplitID = ""
	b.NumRows = 0
	b.Bytes = 0
	for i := range b.Columns {
		b.Columns[i].Reset()
	}
}

// RecomputeBytes updates the cached byte footprint of this batch.
func (b *Batch) RecomputeBytes() int64 {
	var total int64
	for i := range b.Columns {
		total += b.Columns[i].ByteSize()
	}
	b.Bytes = total
	return total
}
