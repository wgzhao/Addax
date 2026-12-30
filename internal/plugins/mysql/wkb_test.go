package mysql

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"math"
	"testing"
)

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("hex decode %q: %v", s, err)
	}
	return b
}

func makeWKBPoint(bo binary.ByteOrder, x, y float64) []byte {
	var buf bytes.Buffer
	if bo == binary.BigEndian {
		buf.WriteByte(0)
	} else {
		buf.WriteByte(1)
	}
	_ = binary.Write(&buf, bo, wkbPoint)
	_ = binary.Write(&buf, bo, math.Float64bits(x))
	_ = binary.Write(&buf, bo, math.Float64bits(y))
	return buf.Bytes()
}

func withSRID(srid uint32, wkb []byte) []byte {
	out := make([]byte, 4+len(wkb))
	binary.LittleEndian.PutUint32(out[:4], srid)
	copy(out[4:], wkb)
	return out
}

func TestDecodeGeometryFromAllDatatypesSQL(t *testing.T) {
	// Exact SRID+WKB payloads extracted from all_datatypes_test.sql (rows 1-3).
	cases := []struct {
		name string
		hex  string
		want string
	}{
		{"r1_geometry", "000000000101000000000000000000F03F000000000000F03F", "POINT (1 1)"},
		{"r1_point", "000000000101000000DB148F8B6A195D405473B9C150F54340", "POINT (116.397128 39.916527)"},
		{"r1_linestring", "0000000001020000000300000000000000000000000000000000000000000000000000F03F000000000000F03F00000000000000400000000000000040", "LINESTRING (0 0, 1 1, 2 2)"},
		{"r1_polygon", "0000000001030000000100000005000000000000000000000000000000000000000000000000000000000000000000F03F000000000000F03F000000000000F03F000000000000F03F000000000000000000000000000000000000000000000000", "POLYGON ((0 0, 0 1, 1 1, 1 0, 0 0))"},
		{"r2_geometry", "00000000010100000000000000000000000000000000000000", "POINT (0 0)"},
		{"r2_point", "00000000010100000000000000008066C000000000008056C0", "POINT (-180 -90)"},
		{"r2_linestring", "00000000010200000002000000000000000000F0BF000000000000F0BF00000000000000000000000000000000", "LINESTRING (-1 -1, 0 0)"},
		{"r2_polygon", "0000000001030000000100000005000000000000000000F0BF000000000000F0BF000000000000F0BF0000000000000000000000000000000000000000000000000000000000000000000000000000F0BF000000000000F0BF000000000000F0BF", "POLYGON ((-1 -1, -1 0, 0 0, 0 -1, -1 -1))"},
		{"r3_geometry", "00000000010100000000000000000049400000000000004940", "POINT (50 50)"},
		{"r3_point", "00000000010100000048C5FF1D515E5E40A379008BFC3A3F40", "POINT (121.473701 31.230416)"},
		{"r3_linestring", "00000000010200000003000000000000000000594000000000000059400000000000805B400000000000805B400000000000005E400000000000005E40", "LINESTRING (100 100, 110 110, 120 120)"},
		{"r3_polygon", "00000000010300000001000000050000000000000000002440000000000000244000000000000024400000000000003440000000000000344000000000000034400000000000003440000000000000244000000000000024400000000000002440", "POLYGON ((10 10, 10 20, 20 20, 20 10, 10 10))"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := decodeGeometryValue(mustHex(t, tc.hex))
			if err != nil {
				t.Fatalf("decodeGeometryValue error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestDecodeGeometryCollectionAndMultiTypes(t *testing.T) {
	bo := binary.LittleEndian

	// MultiPoint
	var mp bytes.Buffer
	mp.WriteByte(1)
	_ = binary.Write(&mp, bo, wkbMultiPoint)
	_ = binary.Write(&mp, bo, uint32(2))
	mp.Write(makeWKBPoint(bo, 0, 0))
	mp.Write(makeWKBPoint(bo, 1, 2))
	got, err := decodeGeometryValue(withSRID(4326, mp.Bytes()))
	if err != nil {
		t.Fatalf("multipoint error: %v", err)
	}
	if got != "MULTIPOINT ((0 0), (1 2))" {
		t.Fatalf("multipoint = %q", got)
	}

	// MultiLineString
	var ml bytes.Buffer
	ml.WriteByte(1)
	_ = binary.Write(&ml, bo, wkbMultiLineString)
	_ = binary.Write(&ml, bo, uint32(2))
	for _, seg := range [][2][2]float64{{{0, 0}, {1, 1}}, {{2, 2}, {3, 3}}} {
		ml.WriteByte(1)
		_ = binary.Write(&ml, bo, wkbLineString)
		_ = binary.Write(&ml, bo, uint32(2))
		for _, pt := range seg {
			_ = binary.Write(&ml, bo, math.Float64bits(pt[0]))
			_ = binary.Write(&ml, bo, math.Float64bits(pt[1]))
		}
	}
	got, err = decodeGeometryValue(withSRID(0, ml.Bytes()))
	if err != nil {
		t.Fatalf("multilinestring error: %v", err)
	}
	if got != "MULTILINESTRING ((0 0, 1 1), (2 2, 3 3))" {
		t.Fatalf("multilinestring = %q", got)
	}

	// MultiPolygon
	var mpoly bytes.Buffer
	mpoly.WriteByte(1)
	_ = binary.Write(&mpoly, bo, wkbMultiPolygon)
	_ = binary.Write(&mpoly, bo, uint32(1))
	mpoly.WriteByte(1)
	_ = binary.Write(&mpoly, bo, wkbPolygon)
	_ = binary.Write(&mpoly, bo, uint32(1))
	_ = binary.Write(&mpoly, bo, uint32(4))
	for _, pt := range [][2]float64{{0, 0}, {1, 0}, {1, 1}, {0, 0}} {
		_ = binary.Write(&mpoly, bo, math.Float64bits(pt[0]))
		_ = binary.Write(&mpoly, bo, math.Float64bits(pt[1]))
	}
	got, err = decodeGeometryValue(withSRID(0, mpoly.Bytes()))
	if err != nil {
		t.Fatalf("multipolygon error: %v", err)
	}
	if got != "MULTIPOLYGON (((0 0, 1 0, 1 1, 0 0)))" {
		t.Fatalf("multipolygon = %q", got)
	}

	// GeometryCollection mixing Point (big-endian) and empty LineString
	var gc bytes.Buffer
	gc.WriteByte(1)
	_ = binary.Write(&gc, bo, wkbGeometryCollection)
	_ = binary.Write(&gc, bo, uint32(2))
	gc.Write(makeWKBPoint(binary.BigEndian, 10, -20.5))
	gc.WriteByte(1)
	_ = binary.Write(&gc, bo, wkbLineString)
	_ = binary.Write(&gc, bo, uint32(0))
	got, err = decodeGeometryValue(withSRID(0, gc.Bytes()))
	if err != nil {
		t.Fatalf("geometrycollection error: %v", err)
	}
	if got != "GEOMETRYCOLLECTION (POINT (10 -20.5), LINESTRING EMPTY)" {
		t.Fatalf("geometrycollection = %q", got)
	}
}

func TestDecodeGeometryNullAndErrors(t *testing.T) {
	// SQL NULL and bare 4-byte SRID header return nil.
	for _, in := range []any{nil, []byte{}, []byte{0, 0, 0, 0}} {
		got, err := decodeGeometryValue(in)
		if err != nil || got != nil {
			t.Fatalf("decodeGeometryValue(%#v) = (%v, %v), want (nil, nil)", in, got, err)
		}
	}

	// Malformed inputs fail fast.
	bad := []struct {
		name string
		in   any
	}{
		{"wrong_type", 123},
		{"truncated_header", []byte{0, 0, 0, 0, 1, 1}},
		{"bad_byte_order", []byte{0, 0, 0, 0, 9, 1, 0, 0, 0}},
		{"unsupported_type", []byte{0, 0, 0, 0, 1, 99, 0, 0, 0}},
		{"truncated_point", []byte{0, 0, 0, 0, 1, 1, 0, 0, 0, 1, 2, 3}},
		{"trailing_bytes", append(withSRID(0, makeWKBPoint(binary.LittleEndian, 1, 2)), 0xff)},
		{"huge_point_count", []byte{0, 0, 0, 0, 1, 2, 0, 0, 0, 0xff, 0xff, 0xff, 0xff}},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := decodeGeometryValue(tc.in); err == nil {
				t.Fatalf("expected error for %s, got %q", tc.name, got)
			}
		})
	}
}
