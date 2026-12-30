package fileformat

import (
	"bytes"
	"context"
	"math"
	"math/big"
	"strconv"
	"testing"

	"github.com/wgzhao/addax/internal/columnar"
)

func TestParseDecimalScaledBytes(t *testing.T) {
	tests := []struct {
		name        string
		raw         string
		targetScale int64
		wantMant    string
		wantScale   int64
		wantErr     bool
	}{
		{"empty target 4", "", 4, "0", 4, false},
		{"whitespace target -1", "  \t\r\n ", -1, "0", 0, false},
		{"unicode space", "\u00a012.34\u00a0", 4, "123400", 4, false},
		{"plus sign", "+12.34", 4, "123400", 4, false},
		{"negative truncate", "-123.456789", 4, "-1234567", 4, false},
		{"positive truncate to zero", "123.99", 0, "123", 0, false},
		{"leading dot", ".5", 4, "5000", 4, false},
		{"negative leading dot", "-.25", -1, "-25", 2, false},
		{"trailing dot natural", "42.", -1, "42", 0, false},
		{"trailing dot target", "42.", 3, "42000", 3, false},
		{"bare dot", ".", 2, "0", 2, false},
		{"zero with huge scale", "0.00", 25, "0", 25, false},
		{"leading zeros", "000000000000000000000012.34", 4, "123400", 4, false},
		{"natural preserves trailing zero", "1.200", -1, "1200", 3, false},
		{"max int64", strconv.FormatInt(math.MaxInt64, 10), 0, strconv.FormatInt(math.MaxInt64, 10), 0, false},
		{"min int64", strconv.FormatInt(math.MinInt64, 10), 0, strconv.FormatInt(math.MinInt64, 10), 0, false},
		{"max int64 plus 1", "9223372036854775808", 0, "9223372036854775808", 0, false},
		{"min int64 minus 1", "-9223372036854775809", 0, "-9223372036854775809", 0, false},
		{"uint64 pad overflow to big", "9999999999999999999", 4, "99999999999999999990000", 4, false},
		{"decimal 38 positive", "1234567890123456789012345678.1234567890", 10, "12345678901234567890123456781234567890", 10, false},
		{"decimal 38 negative", "-9999999999999999999999999999.9999999999", 10, "-99999999999999999999999999999999999999", 10, false},
		{"big with trailing zero chunks", "10000000000000000000000000000", 2, "1000000000000000000000000000000", 2, false},
		{"big truncate extra frac", "12345678901234567890.123456", 2, "1234567890123456789012", 2, false},
		{"big natural scale", "-12345678901234567890.123", -1, "-12345678901234567890123", 3, false},
		{"scientific positive", "1.2345e2", 4, "1234500", 4, false},
		{"scientific negative", "-1.25E-2", 4, "-125", 4, false},
		{"scientific after many digits", "123456789012345678901e-10", 4, "123456789012345", 4, false},
		{"err bare plus", "+", 2, "", 0, true},
		{"err bare minus", "-", 2, "", 0, true},
		{"err alpha", "12a34", 2, "", 0, true},
		{"err trailing garbage truncated", "12.34abc", 2, "", 0, true},
		{"err double dot", "1.2.3", 2, "", 0, true},
		{"err double dot after big", "12345678901234567890.2.3", 2, "", 0, true},
		{"err invalid sci", "1.2e", 2, "", 0, true},
	}

	var reused big.Int
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			scale, err := parseDecimalScaledBytes([]byte(tc.raw), tc.targetScale, &reused)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error for %q (targetScale=%d), got mant=%s scale=%d", tc.raw, tc.targetScale, reused.String(), scale)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error for %q (targetScale=%d): %v", tc.raw, tc.targetScale, err)
			}
			if reused.String() != tc.wantMant || scale != tc.wantScale {
				t.Fatalf("%q (targetScale=%d) = (%s, scale=%d), want (%s, scale=%d)",
					tc.raw, tc.targetScale, reused.String(), scale, tc.wantMant, tc.wantScale)
			}
		})
	}
}

func TestParseDecimalScaledBytesZeroAllocs(t *testing.T) {
	var dst big.Int
	// Warm up dst's backing word slice.
	if _, err := parseDecimalScaledBytes([]byte("1234567890123456789012345678.1234"), 4, &dst); err != nil {
		t.Fatal(err)
	}
	inputs := [][]byte{
		[]byte("12345.6789"),
		[]byte("-987654321.1"),
		[]byte("12345678901234567890.1234"),
		[]byte("0"),
	}
	for _, in := range inputs {
		allocs := testing.AllocsPerRun(200, func() {
			if _, err := parseDecimalScaledBytes(in, 4, &dst); err != nil {
				t.Fatal(err)
			}
		})
		if allocs != 0 {
			t.Fatalf("parseDecimalScaledBytes(%q) allocs = %v, want 0", in, allocs)
		}
	}
}

func TestORCWriterDecimalLongAndDoublePaths(t *testing.T) {
	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "from_long", Type: columnar.TypeLong},
			{Name: "from_double", Type: columnar.TypeDouble},
			{Name: "from_str", Type: columnar.TypeString},
		},
	}
	specs := []ColumnSpec{
		{Name: "from_long", Type: "decimal(22,4)"},
		{Name: "from_double", Type: "decimal(19,4)"},
		{Name: "from_str", Type: "decimal(19,4)"},
	}
	overflowLong := int64(-math.MaxInt64 / 100)
	batch := columnar.NewBatch(schema, 4)
	batch.Columns[0].AppendInt64(12345)
	batch.Columns[1].AppendFloat64(-67.89)
	batch.Columns[2].AppendString("999999999999999.1234")
	batch.Columns[0].AppendInt64(overflowLong) // exceeds MaxInt64 after *10000, triggers big.Int Mul path
	batch.Columns[1].AppendFloat64(0.5)
	batch.Columns[2].AppendString("-12345.67899")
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

	readSchema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "from_long", Type: columnar.TypeString},
			{Name: "from_double", Type: columnar.TypeString},
			{Name: "from_str", Type: columnar.TypeString},
		},
	}
	pool := columnar.NewBoundedPool(readSchema, 2, 8)
	sink := &sliceSink{}
	data := buf.Bytes()
	if err := ReadORC(context.Background(), bytes.NewReader(data), int64(len(data)), "s0", readSchema, pool, sink); err != nil {
		t.Fatalf("ReadORC: %v", err)
	}
	if sink.rows != 2 {
		t.Fatalf("rows = %d, want 2", sink.rows)
	}
	got := sink.batches[0]
	want := [2][3]string{
		{"12345.0000", "-67.8900", "999999999999999.1234"},
		{strconv.FormatInt(overflowLong, 10) + ".0000", "0.5000", "-12345.6789"},
	}
	for r := range 2 {
		for c := range 3 {
			if g := string(got.Columns[c].BytesAt(r)); g != want[r][c] {
				t.Fatalf("row %d col %d = %q, want %q", r, c, g, want[r][c])
			}
		}
	}
}

func BenchmarkParseDecimalScaledBytes(b *testing.B) {
	inputs := []struct {
		name string
		raw  string
	}{
		{"int64_fit", "123456.7891"},
		{"int64_pad", "123456.7"},
		{"decimal19_big", "123456789012345.6789"},
	}
	for _, in := range inputs {
		rawBytes := []byte(in.raw)
		var dst big.Int
		b.Run("bytes_"+in.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := parseDecimalScaledBytes(rawBytes, 4, &dst); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("string_"+in.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, _, err := parseDecimalScaled(in.raw, 4); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
