package columnar

import (
	"bytes"
	"context"
	"testing"
	"time"
)

func TestParseDataTypeAndString(t *testing.T) {
	cases := []struct {
		in   string
		want DataType
		str  string
	}{
		{"", TypeString, "string"},
		{"string", TypeString, "string"},
		{"LONG", TypeLong, "long"},
		{"int64", TypeLong, "long"},
		{"double", TypeDouble, "double"},
		{"float64", TypeDouble, "double"},
		{"bool", TypeBool, "bool"},
		{"boolean", TypeBool, "bool"},
		{"date", TypeDate, "date"},
		{"bytes", TypeBytes, "bytes"},
		{"binary", TypeBytes, "bytes"},
		{"timestamp", TypeTimestamp, "timestamp"},
		{"timestamptz", TypeTimestampTZ, "timestamptz"},
	}
	for _, tc := range cases {
		got, err := ParseDataType(tc.in)
		if err != nil {
			t.Fatalf("ParseDataType(%q) error: %v", tc.in, err)
		}
		if got != tc.want {
			t.Fatalf("ParseDataType(%q) = %v, want %v", tc.in, got, tc.want)
		}
		if got.String() != tc.str {
			t.Fatalf("DataType.String() = %q, want %q", got.String(), tc.str)
		}
	}
	if _, err := ParseDataType("unsupported"); err == nil {
		t.Fatal("expected error for unsupported data type")
	}
}

func TestColumnVectorAppendNullResetAndByteSize(t *testing.T) {
	schema := &Schema{
		Fields: []Field{
			{Name: "id", Type: TypeLong},
			{Name: "score", Type: TypeDouble},
			{Name: "active", Type: TypeBool},
			{Name: "name", Type: TypeString},
			{Name: "raw", Type: TypeBytes},
		},
	}
	b := NewBatch(schema, 8)

	// Row 0: non-null (fast path, HasNulls stays false).
	b.Columns[0].AppendInt64(42)
	b.Columns[1].AppendFloat64(3.14)
	b.Columns[2].AppendBool(true)
	b.Columns[3].AppendString("alice")
	b.Columns[4].AppendBytes([]byte{0xde, 0xad})
	b.NumRows = 1

	for i := range b.Columns {
		if b.Columns[i].HasNulls {
			t.Fatalf("col %d should not have nulls on fast path", i)
		}
		if b.Columns[i].IsNull(0) {
			t.Fatalf("col %d row 0 should not be null", i)
		}
	}

	// Row 1: all nulls (triggers validity backfill for row 0).
	for i := range b.Columns {
		b.Columns[i].AppendNull()
	}
	b.NumRows = 2

	for i := range b.Columns {
		if !b.Columns[i].HasNulls {
			t.Fatalf("col %d should have HasNulls=true", i)
		}
		if b.Columns[i].IsNull(0) {
			t.Fatalf("col %d row 0 must remain non-null after backfill", i)
		}
		if !b.Columns[i].IsNull(1) {
			t.Fatalf("col %d row 1 must be null", i)
		}
	}

	// Row 2: non-null after null.
	b.Columns[0].AppendInt64(99)
	b.Columns[1].AppendFloat64(2.71)
	b.Columns[2].AppendBool(false)
	b.Columns[3].AppendString("bob")
	b.Columns[4].AppendBytes([]byte{0xbe, 0xef})
	b.NumRows = 3

	if string(b.Columns[3].BytesAt(0)) != "alice" || string(b.Columns[3].BytesAt(2)) != "bob" {
		t.Fatalf("unexpected string column values: %q, %q", b.Columns[3].BytesAt(0), b.Columns[3].BytesAt(2))
	}
	if b.Columns[0].IsNull(2) || b.Columns[3].IsNull(2) {
		t.Fatal("row 2 should not be null")
	}

	gotBytes := b.RecomputeBytes()
	// Logical payload excludes null slots and internal Offsets overhead:
	// Row 0: 8 + 8 + 1 + len("alice")(5) + 2 = 24
	// Row 1 (all nulls): 0
	// Row 2: 8 + 8 + 1 + len("bob")(3) + 2 = 22
	const wantBytes int64 = 46
	if gotBytes != wantBytes || b.Bytes != wantBytes {
		t.Fatalf("RecomputeBytes() = %d (b.Bytes=%d), want %d", gotBytes, b.Bytes, wantBytes)
	}

	// Reset must clear lengths and validity while reusing backing buffers.
	b.Reset()
	if b.NumRows != 0 || b.Bytes != 0 {
		t.Fatalf("batch not reset: rows=%d bytes=%d", b.NumRows, b.Bytes)
	}
	if b.Columns[0].HasNulls || len(b.Columns[0].Int64s) != 0 || len(b.Columns[3].Offsets) != 1 {
		t.Fatal("column vectors not reset cleanly")
	}
}

func TestColumnVectorByteSizeLogicalPayload(t *testing.T) {
	// All-null columns of every type must contribute 0 bytes.
	allTypes := []DataType{
		TypeLong, TypeDouble, TypeBool, TypeString, TypeBytes,
		TypeDate, TypeTimestamp, TypeTimestampTZ,
	}
	for _, dt := range allTypes {
		cv := NewColumnVector(dt, 4)
		cv.AppendNull()
		cv.AppendNull()
		if got := cv.ByteSize(); got != 0 {
			t.Fatalf("all-null type %v: ByteSize() = %d, want 0", dt, got)
		}
	}

	// Empty non-null string/bytes contribute 0 bytes (no offset overhead).
	sv := NewColumnVector(TypeString, 4)
	sv.AppendString("")
	sv.AppendNull()
	sv.AppendString("中文") // 6 UTF-8 bytes
	if got := sv.ByteSize(); got != 6 {
		t.Fatalf("string ByteSize() = %d, want 6", got)
	}

	bv := NewColumnVector(TypeBytes, 4)
	bv.AppendBytes(nil)
	bv.AppendBytes([]byte{1, 2, 3})
	if got := bv.ByteSize(); got != 3 {
		t.Fatalf("bytes ByteSize() = %d, want 3", got)
	}

	// Temporal types count 8 bytes per non-null row, 0 per null row.
	for _, dt := range []DataType{TypeDate, TypeTimestamp, TypeTimestampTZ} {
		cv := NewColumnVector(dt, 4)
		cv.AppendInt64(100)
		cv.AppendNull()
		cv.AppendInt64(200)
		if got := cv.ByteSize(); got != 16 {
			t.Fatalf("temporal type %v: ByteSize() = %d, want 16", dt, got)
		}
	}

	// Fast path (no nulls) counts full fixed-width sizes.
	lv := NewColumnVector(TypeLong, 4)
	lv.AppendInt64(1)
	lv.AppendInt64(2)
	if got := lv.ByteSize(); got != 16 {
		t.Fatalf("non-null long ByteSize() = %d, want 16", got)
	}

	// Defensive check: when Valid is shorter than value slice, trailing rows are non-null
	// (matching IsNull semantics).
	dv := NewColumnVector(TypeDouble, 4)
	dv.HasNulls = true
	dv.Valid = []bool{false, true}
	dv.Float64s = []float64{0, 1.5, 2.5}
	if got := dv.ByteSize(); got != 16 {
		t.Fatalf("short Valid double ByteSize() = %d, want 16", got)
	}
}

func TestBoundedPoolBackpressureAndCancel(t *testing.T) {
	schema := &Schema{Fields: []Field{{Name: "id", Type: TypeLong}}}
	pool := NewBoundedPool(schema, 2, 16)
	if pool.BatchSize() != 16 {
		t.Fatalf("BatchSize = %d, want 16", pool.BatchSize())
	}

	ctx := context.Background()
	b1, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire 1: %v", err)
	}
	b2, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire 2: %v", err)
	}

	// Pool is now exhausted; Acquire must respect context cancellation.
	cancelCtx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	if _, err := pool.Acquire(cancelCtx); err == nil {
		t.Fatal("expected timeout error when pool is exhausted")
	}

	// Releasing a batch unblocks Acquire and resets batch state.
	b1.NumRows = 10
	pool.Release(b1)
	b3, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire after release: %v", err)
	}
	if b3.NumRows != 0 {
		t.Fatalf("reused batch was not reset: NumRows=%d", b3.NumRows)
	}
	pool.Release(b2)
	pool.Release(b3)
	pool.Release(nil) // must not panic
}

func TestColumnVectorResetDropsOversizedDataBuffer(t *testing.T) {
	// Normal-sized string/bytes buffers keep their backing array on Reset.
	strVec := NewColumnVector(TypeString, 16)
	strVec.AppendString("hello world")
	normalCap := cap(strVec.Data)
	normalPtr := &strVec.Data[:1][0]
	strVec.Reset()
	if len(strVec.Data) != 0 || cap(strVec.Data) != normalCap || &strVec.Data[:1][0] != normalPtr {
		t.Fatalf("expected normal-sized string buffer to be reused (cap=%d, want %d)", cap(strVec.Data), normalCap)
	}

	// Exactly at maxRetainedDataBytes is still reused.
	atCap := NewColumnVector(TypeBytes, 1)
	atCap.Data = make([]byte, maxRetainedDataBytes)
	atCap.Offsets = []int32{0, int32(maxRetainedDataBytes)}
	atCapPtr := &atCap.Data[0]
	atCap.Reset()
	if cap(atCap.Data) != maxRetainedDataBytes || &atCap.Data[:1][0] != atCapPtr {
		t.Fatalf("expected buffer at cap (%d) to be reused, got cap=%d", maxRetainedDataBytes, cap(atCap.Data))
	}

	// Oversized string and bytes buffers must be dropped on Reset.
	bigPayload := bytes.Repeat([]byte("x"), maxRetainedDataBytes+1)
	for _, dt := range []DataType{TypeString, TypeBytes} {
		cv := NewColumnVector(dt, 1)
		if dt == TypeString {
			cv.AppendString(string(bigPayload))
		} else {
			cv.AppendBytes(bigPayload)
		}
		if cap(cv.Data) <= maxRetainedDataBytes {
			t.Fatalf("setup failed: expected cap > %d, got %d", maxRetainedDataBytes, cap(cv.Data))
		}
		cv.Reset()
		if cv.Data != nil || cap(cv.Data) != 0 || len(cv.Offsets) != 1 || cv.Offsets[0] != 0 {
			t.Fatalf("type %v: oversized Data buffer was not dropped on Reset (cap=%d, offsets=%v)", dt, cap(cv.Data), cv.Offsets)
		}
		// Subsequent appends must still work cleanly.
		cv.AppendBytes([]byte("ok"))
		if string(cv.BytesAt(0)) != "ok" {
			t.Fatalf("type %v: append after drop failed, got %q", dt, cv.BytesAt(0))
		}
	}
}
