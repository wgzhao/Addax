package mysql

import (
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"strings"
)

const (
	wkbPoint              uint32 = 1
	wkbLineString         uint32 = 2
	wkbPolygon            uint32 = 3
	wkbMultiPoint         uint32 = 4
	wkbMultiLineString    uint32 = 5
	wkbMultiPolygon       uint32 = 6
	wkbGeometryCollection uint32 = 7

	maxWKBDepth = 16
)

// decodeGeometryValue converts MySQL's wire representation of spatial values
// (4-byte little-endian SRID header followed by an OGC WKB geometry) into WKT
// text, matching Java MysqlReader's JTS WKBReader.read(...).toText() output.
func decodeGeometryValue(val any) (any, error) {
	if val == nil {
		return nil, nil
	}
	var raw []byte
	switch v := val.(type) {
	case []byte:
		raw = v
	case string:
		raw = []byte(v)
	default:
		return nil, fmt.Errorf("unexpected geometry scan type %T", val)
	}
	// SQL NULL or a bare 4-byte SRID header with no WKB payload.
	if len(raw) <= 4 {
		return nil, nil
	}
	wkt, err := wkbToWKT(raw[4:])
	if err != nil {
		return nil, err
	}
	return wkt, nil
}

func wkbToWKT(data []byte) (string, error) {
	var sb strings.Builder
	rem, err := writeWKB(&sb, data, 0)
	if err != nil {
		return "", err
	}
	if len(rem) != 0 {
		return "", fmt.Errorf("invalid WKB: %d trailing byte(s)", len(rem))
	}
	return sb.String(), nil
}

func writeWKB(sb *strings.Builder, data []byte, depth int) ([]byte, error) {
	if depth > maxWKBDepth {
		return nil, fmt.Errorf("invalid WKB: nesting depth exceeds %d", maxWKBDepth)
	}
	bo, geomType, rest, err := readWKBHeader(data)
	if err != nil {
		return nil, err
	}

	switch geomType {
	case wkbPoint:
		var x, y float64
		var err error
		x, y, rest, err = readPoint(rest, bo)
		if err != nil {
			return nil, err
		}
		sb.WriteString("POINT (")
		writeCoord(sb, x, y)
		sb.WriteByte(')')
		return rest, nil

	case wkbLineString:
		var err error
		sb.WriteString("LINESTRING ")
		rest, err = writeLineStringBody(sb, rest, bo)
		return rest, err

	case wkbPolygon:
		var err error
		sb.WriteString("POLYGON ")
		rest, err = writePolygonBody(sb, rest, bo)
		return rest, err

	case wkbMultiPoint:
		count, r, err := readUint32(rest, bo)
		if err != nil {
			return nil, err
		}
		rest = r
		if count == 0 {
			sb.WriteString("MULTIPOINT EMPTY")
			return rest, nil
		}
		if uint64(count) > uint64(len(rest))/21 {
			return nil, fmt.Errorf("invalid WKB MULTIPOINT count %d", count)
		}
		sb.WriteString("MULTIPOINT (")
		for i := range count {
			if i > 0 {
				sb.WriteString(", ")
			}
			var innerBO binary.ByteOrder
			var innerType uint32
			innerBO, innerType, rest, err = readWKBHeader(rest)
			if err != nil {
				return nil, err
			}
			if innerType != wkbPoint {
				return nil, fmt.Errorf("invalid WKB MULTIPOINT member type %d", innerType)
			}
			var x, y float64
			x, y, rest, err = readPoint(rest, innerBO)
			if err != nil {
				return nil, err
			}
			sb.WriteByte('(')
			writeCoord(sb, x, y)
			sb.WriteByte(')')
		}
		sb.WriteByte(')')
		return rest, nil

	case wkbMultiLineString:
		count, r, err := readUint32(rest, bo)
		if err != nil {
			return nil, err
		}
		rest = r
		if count == 0 {
			sb.WriteString("MULTILINESTRING EMPTY")
			return rest, nil
		}
		if uint64(count) > uint64(len(rest))/9 {
			return nil, fmt.Errorf("invalid WKB MULTILINESTRING count %d", count)
		}
		sb.WriteString("MULTILINESTRING (")
		for i := range count {
			if i > 0 {
				sb.WriteString(", ")
			}
			var innerBO binary.ByteOrder
			var innerType uint32
			innerBO, innerType, rest, err = readWKBHeader(rest)
			if err != nil {
				return nil, err
			}
			if innerType != wkbLineString {
				return nil, fmt.Errorf("invalid WKB MULTILINESTRING member type %d", innerType)
			}
			rest, err = writeLineStringBody(sb, rest, innerBO)
			if err != nil {
				return nil, err
			}
		}
		sb.WriteByte(')')
		return rest, nil

	case wkbMultiPolygon:
		count, r, err := readUint32(rest, bo)
		if err != nil {
			return nil, err
		}
		rest = r
		if count == 0 {
			sb.WriteString("MULTIPOLYGON EMPTY")
			return rest, nil
		}
		if uint64(count) > uint64(len(rest))/9 {
			return nil, fmt.Errorf("invalid WKB MULTIPOLYGON count %d", count)
		}
		sb.WriteString("MULTIPOLYGON (")
		for i := range count {
			if i > 0 {
				sb.WriteString(", ")
			}
			var innerBO binary.ByteOrder
			var innerType uint32
			innerBO, innerType, rest, err = readWKBHeader(rest)
			if err != nil {
				return nil, err
			}
			if innerType != wkbPolygon {
				return nil, fmt.Errorf("invalid WKB MULTIPOLYGON member type %d", innerType)
			}
			rest, err = writePolygonBody(sb, rest, innerBO)
			if err != nil {
				return nil, err
			}
		}
		sb.WriteByte(')')
		return rest, nil

	case wkbGeometryCollection:
		count, r, err := readUint32(rest, bo)
		if err != nil {
			return nil, err
		}
		rest = r
		if count == 0 {
			sb.WriteString("GEOMETRYCOLLECTION EMPTY")
			return rest, nil
		}
		if uint64(count) > uint64(len(rest))/5 {
			return nil, fmt.Errorf("invalid WKB GEOMETRYCOLLECTION count %d", count)
		}
		sb.WriteString("GEOMETRYCOLLECTION (")
		for i := range count {
			if i > 0 {
				sb.WriteString(", ")
			}
			rest, err = writeWKB(sb, rest, depth+1)
			if err != nil {
				return nil, err
			}
		}
		sb.WriteByte(')')
		return rest, nil

	default:
		return nil, fmt.Errorf("unsupported WKB geometry type %d", geomType)
	}
}

func readWKBHeader(data []byte) (binary.ByteOrder, uint32, []byte, error) {
	if len(data) < 5 {
		return nil, 0, nil, fmt.Errorf("invalid WKB: truncated header (%d bytes)", len(data))
	}
	var bo binary.ByteOrder
	switch data[0] {
	case 0:
		bo = binary.BigEndian
	case 1:
		bo = binary.LittleEndian
	default:
		return nil, 0, nil, fmt.Errorf("invalid WKB byte order %d", data[0])
	}
	return bo, bo.Uint32(data[1:5]), data[5:], nil
}

func readUint32(data []byte, bo binary.ByteOrder) (uint32, []byte, error) {
	if len(data) < 4 {
		return 0, nil, fmt.Errorf("invalid WKB: truncated uint32 (%d bytes)", len(data))
	}
	return bo.Uint32(data[:4]), data[4:], nil
}

func readPoint(data []byte, bo binary.ByteOrder) (float64, float64, []byte, error) {
	if len(data) < 16 {
		return 0, 0, nil, fmt.Errorf("invalid WKB: truncated point (%d bytes)", len(data))
	}
	x := math.Float64frombits(bo.Uint64(data[0:8]))
	y := math.Float64frombits(bo.Uint64(data[8:16]))
	return x, y, data[16:], nil
}

func writeLineStringBody(sb *strings.Builder, data []byte, bo binary.ByteOrder) ([]byte, error) {
	count, rest, err := readUint32(data, bo)
	if err != nil {
		return nil, err
	}
	if count == 0 {
		sb.WriteString("EMPTY")
		return rest, nil
	}
	if uint64(count) > uint64(len(rest))/16 {
		return nil, fmt.Errorf("invalid WKB point sequence count %d", count)
	}
	sb.WriteByte('(')
	for i := range count {
		if i > 0 {
			sb.WriteString(", ")
		}
		var x, y float64
		x, y, rest, err = readPoint(rest, bo)
		if err != nil {
			return nil, err
		}
		writeCoord(sb, x, y)
	}
	sb.WriteByte(')')
	return rest, nil
}

func writePolygonBody(sb *strings.Builder, data []byte, bo binary.ByteOrder) ([]byte, error) {
	numRings, rest, err := readUint32(data, bo)
	if err != nil {
		return nil, err
	}
	if numRings == 0 {
		sb.WriteString("EMPTY")
		return rest, nil
	}
	if uint64(numRings) > uint64(len(rest))/4 {
		return nil, fmt.Errorf("invalid WKB polygon ring count %d", numRings)
	}
	sb.WriteByte('(')
	for i := range numRings {
		if i > 0 {
			sb.WriteString(", ")
		}
		rest, err = writeLineStringBody(sb, rest, bo)
		if err != nil {
			return nil, err
		}
	}
	sb.WriteByte(')')
	return rest, nil
}

func writeCoord(sb *strings.Builder, x, y float64) {
	if x == 0 {
		x = 0 // normalize -0 to 0
	}
	if y == 0 {
		y = 0
	}
	var buf [64]byte
	out := strconv.AppendFloat(buf[:0], x, 'f', -1, 64)
	out = append(out, ' ')
	out = strconv.AppendFloat(out, y, 'f', -1, 64)
	sb.Write(out)
}
