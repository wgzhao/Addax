package fileformat

import (
	"bytes"
	"math"
	"strings"
	"testing"
	"time"

	orc "github.com/wgzhao/orc-go"

	"github.com/wgzhao/addax/internal/columnar"
)

func TestORCIntegerRangeValidation(t *testing.T) {
	t.Run("tinyint_overflow_long_double_string", func(t *testing.T) {
		cases := []struct {
			name string
			dt   columnar.DataType
			fill func(cv *columnar.ColumnVector)
		}{
			{"long_gt_max", columnar.TypeLong, func(cv *columnar.ColumnVector) { cv.AppendInt64(128) }},
			{"long_lt_min", columnar.TypeLong, func(cv *columnar.ColumnVector) { cv.AppendInt64(-129) }},
			{"long_255", columnar.TypeLong, func(cv *columnar.ColumnVector) { cv.AppendInt64(255) }},
			{"double_gt_max", columnar.TypeDouble, func(cv *columnar.ColumnVector) { cv.AppendFloat64(128.0) }},
			{"double_lt_min", columnar.TypeDouble, func(cv *columnar.ColumnVector) { cv.AppendFloat64(-129.0) }},
			{"double_nan", columnar.TypeDouble, func(cv *columnar.ColumnVector) { cv.AppendFloat64(math.NaN()) }},
			{"double_inf", columnar.TypeDouble, func(cv *columnar.ColumnVector) { cv.AppendFloat64(math.Inf(1)) }},
			{"string_255", columnar.TypeString, func(cv *columnar.ColumnVector) { cv.AppendString("255") }},
			{"string_lt_min", columnar.TypeString, func(cv *columnar.ColumnVector) { cv.AppendString("-129") }},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				schema := &columnar.Schema{Fields: []columnar.Field{{Name: "c", Type: tc.dt}}}
				batch := columnar.NewBatch(schema, 2)
				tc.fill(&batch.Columns[0])
				batch.NumRows = 1
				var buf bytes.Buffer
				ow, err := NewORCWriterWithColumns(&buf, schema, "none", []ColumnSpec{{Name: "c", Type: "tinyint"}})
				if err != nil {
					t.Fatalf("NewORCWriterWithColumns: %v", err)
				}
				if err := ow.WriteBatch(batch); err == nil {
					t.Fatalf("expected tinyint range error for %s", tc.name)
				}
			})
		}
	})

	t.Run("tinyint_valid_bounds", func(t *testing.T) {
		schema := &columnar.Schema{Fields: []columnar.Field{{Name: "c", Type: columnar.TypeLong}}}
		batch := columnar.NewBatch(schema, 4)
		batch.Columns[0].AppendInt64(math.MinInt8)
		batch.Columns[0].AppendInt64(math.MaxInt8)
		batch.Columns[0].AppendNull()
		batch.NumRows = 3
		var buf bytes.Buffer
		ow, err := NewORCWriterWithColumns(&buf, schema, "none", []ColumnSpec{{Name: "c", Type: "tinyint"}})
		if err != nil {
			t.Fatalf("NewORCWriterWithColumns: %v", err)
		}
		if err := ow.WriteBatch(batch); err != nil {
			t.Fatalf("WriteBatch valid tinyint bounds: %v", err)
		}
		if err := ow.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})

	t.Run("smallint_and_int_overflow", func(t *testing.T) {
		for _, tc := range []struct {
			orcType string
			val     int64
			wantSub string
		}{
			{"smallint", 65535, "smallint"},
			{"smallint", -32769, "smallint"},
			{"int", 4294967295, "int"},
			{"int", -2147483649, "int"},
		} {
			t.Run(tc.orcType, func(t *testing.T) {
				schema := &columnar.Schema{Fields: []columnar.Field{{Name: "c", Type: columnar.TypeLong}}}
				batch := columnar.NewBatch(schema, 2)
				batch.Columns[0].AppendInt64(tc.val)
				batch.NumRows = 1
				var buf bytes.Buffer
				ow, err := NewORCWriterWithColumns(&buf, schema, "none", []ColumnSpec{{Name: "c", Type: tc.orcType}})
				if err != nil {
					t.Fatalf("NewORCWriterWithColumns: %v", err)
				}
				err = ow.WriteBatch(batch)
				if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
					t.Fatalf("WriteBatch(%s, %d) err = %v, want substring %q", tc.orcType, tc.val, err, tc.wantSub)
				}
			})
		}
	})
}

func TestORCAllDatatypesRoundtrip(t *testing.T) {
	// Representative subset of all_datatypes_test.sql covering unsigned extremes,
	// decimals, microsecond temporal types, UTF-8/emoji strings, WKT spatial
	// strings, and a trailing all-NULL row.
	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "id", Type: columnar.TypeLong},
			{Name: "test_tinyint", Type: columnar.TypeLong},
			{Name: "test_smallint", Type: columnar.TypeLong},
			{Name: "test_int_unsigned", Type: columnar.TypeLong},
			{Name: "test_bigint", Type: columnar.TypeLong},
			{Name: "test_bigint_unsigned", Type: columnar.TypeString},
			{Name: "test_decimal", Type: columnar.TypeString},
			{Name: "test_numeric", Type: columnar.TypeString},
			{Name: "test_time_with_precision", Type: columnar.TypeString},
			{Name: "test_datetime_with_precision", Type: columnar.TypeTimestamp},
			{Name: "test_timestamp_with_precision", Type: columnar.TypeTimestampTZ},
			{Name: "test_varchar", Type: columnar.TypeString},
			{Name: "test_point", Type: columnar.TypeString},
		},
	}
	specs := []ColumnSpec{
		{Name: "id", Type: "bigint"},
		{Name: "test_tinyint", Type: "tinyint"},
		{Name: "test_smallint", Type: "smallint"},
		{Name: "test_int_unsigned", Type: "bigint"},
		{Name: "test_bigint", Type: "bigint"},
		{Name: "test_bigint_unsigned", Type: "decimal(38,0)"},
		{Name: "test_decimal", Type: "decimal(10,2)"},
		{Name: "test_numeric", Type: "decimal(8,3)"},
		{Name: "test_time_with_precision", Type: "string"},
		{Name: "test_datetime_with_precision", Type: "string"},
		{Name: "test_timestamp_with_precision", Type: "string"},
		{Name: "test_varchar", Type: "string"},
		{Name: "test_point", Type: "string"},
	}

	dt1 := time.Date(2024, 1, 15, 14, 30, 25, 123456000, time.UTC).UnixMicro()
	ts1 := time.Date(2024, 1, 15, 6, 30, 25, 123456000, time.UTC).UnixMicro()
	dt2 := time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC).UnixMicro()
	ts2 := time.Date(2038, 1, 18, 19, 14, 7, 999999000, time.UTC).UnixMicro()

	batch := columnar.NewBatch(schema, 4)
	// Row 1: positive extremes
	batch.Columns[0].AppendInt64(1)
	batch.Columns[1].AppendInt64(127)
	batch.Columns[2].AppendInt64(32767)
	batch.Columns[3].AppendInt64(4294967295)
	batch.Columns[4].AppendInt64(math.MaxInt64)
	batch.Columns[5].AppendString("18446744073709551615")
	batch.Columns[6].AppendString("12345.67")
	batch.Columns[7].AppendString("12345.678")
	batch.Columns[8].AppendString("14:30:25.123456")
	batch.Columns[9].AppendInt64(dt1)
	batch.Columns[10].AppendInt64(ts1)
	batch.Columns[11].AppendString("Test VARCHAR data with UTF8: 测试中文字符 🚀")
	batch.Columns[12].AppendString("POINT (116.397128 39.916527)")
	// Row 2: negative/zero extremes
	batch.Columns[0].AppendInt64(2)
	batch.Columns[1].AppendInt64(-128)
	batch.Columns[2].AppendInt64(-32768)
	batch.Columns[3].AppendInt64(0)
	batch.Columns[4].AppendInt64(math.MinInt64)
	batch.Columns[5].AppendString("0")
	batch.Columns[6].AppendString("-99999.99")
	batch.Columns[7].AppendString("-99999.999")
	batch.Columns[8].AppendString("23:59:59.999999")
	batch.Columns[9].AppendInt64(dt2)
	batch.Columns[10].AppendInt64(ts2)
	batch.Columns[11].AppendString("")
	batch.Columns[12].AppendString("POINT (-180 -90)")
	// Row 3: all NULLs (except id)
	batch.Columns[0].AppendInt64(4)
	for i := 1; i < len(batch.Columns); i++ {
		batch.Columns[i].AppendNull()
	}
	batch.NumRows = 3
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
	r, err := orc.NewReader(sizedReaderAt{r: bytes.NewReader(data), size: int64(len(data))})
	if err != nil {
		t.Fatalf("orc.NewReader: %v", err)
	}
	defer r.Close()

	c := r.Select(
		"id", "test_tinyint", "test_smallint", "test_int_unsigned", "test_bigint",
		"test_bigint_unsigned", "test_decimal", "test_numeric",
		"test_time_with_precision", "test_datetime_with_precision", "test_timestamp_with_precision",
		"test_varchar", "test_point",
	)
	defer c.Close()

	var rows [][]any
	for c.Stripes() {
		for c.Next() {
			rows = append(rows, append([]any(nil), c.Row()...))
		}
	}
	if err := c.Err(); err != nil {
		t.Fatalf("cursor err: %v", err)
	}
	if len(rows) != 3 {
		t.Fatalf("got %d rows, want 3", len(rows))
	}

	if got := rows[0][3]; got != int64(4294967295) {
		t.Errorf("row0 test_int_unsigned = %#v, want 4294967295", got)
	}
	if got := rows[0][5].(orc.Decimal).Int.String(); got != "18446744073709551615" {
		t.Errorf("row0 test_bigint_unsigned = %s, want 18446744073709551615", got)
	}
	if got := rows[0][9]; got != "2024-01-15 14:30:25.123456" {
		t.Errorf("row0 test_datetime_with_precision = %#v", got)
	}
	if got := rows[0][10]; got != "2024-01-15 06:30:25.123456" {
		t.Errorf("row0 test_timestamp_with_precision = %#v", got)
	}
	if got := rows[0][11]; got != "Test VARCHAR data with UTF8: 测试中文字符 🚀" {
		t.Errorf("row0 test_varchar = %#v", got)
	}
	if got := rows[0][12]; got != "POINT (116.397128 39.916527)" {
		t.Errorf("row0 test_point = %#v", got)
	}
	if got := rows[1][9]; got != "9999-12-31 23:59:59.999999" {
		t.Errorf("row1 test_datetime_with_precision = %#v", got)
	}
	if got := rows[1][10]; got != "2038-01-18 19:14:07.999999" {
		t.Errorf("row1 test_timestamp_with_precision = %#v", got)
	}
	for i := 1; i < len(rows[2]); i++ {
		if rows[2][i] != nil {
			t.Errorf("row2 col %d = %#v, want nil", i, rows[2][i])
		}
	}
}
