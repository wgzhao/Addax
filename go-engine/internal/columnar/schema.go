package columnar

import (
	"fmt"
	"strings"
)

// DataType represents the canonical column types supported by the engine.
type DataType uint8

const (
	TypeString DataType = iota
	TypeLong
	TypeDouble
	TypeBool
	TypeDate        // Civil date at 00:00:00 UTC in microseconds
	TypeBytes
	TypeTimestamp   // Naive wall-clock timestamp encoded as UTC microseconds
	TypeTimestampTZ // Aware UTC instant in microseconds
)

func (t DataType) String() string {
	switch t {
	case TypeString:
		return "string"
	case TypeLong:
		return "long"
	case TypeDouble:
		return "double"
	case TypeBool:
		return "bool"
	case TypeDate:
		return "date"
	case TypeBytes:
		return "bytes"
	case TypeTimestamp:
		return "timestamp"
	case TypeTimestampTZ:
		return "timestamptz"
	default:
		return "unknown"
	}
}

func ParseDataType(s string) (DataType, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "string":
		return TypeString, nil
	case "long", "int", "int64":
		return TypeLong, nil
	case "double", "float64":
		return TypeDouble, nil
	case "bool", "boolean":
		return TypeBool, nil
	case "date":
		return TypeDate, nil
	case "bytes", "binary":
		return TypeBytes, nil
	case "timestamp":
		return TypeTimestamp, nil
	case "timestamptz":
		return TypeTimestampTZ, nil
	default:
		return TypeString, fmt.Errorf("unsupported column type %q", s)
	}
}

type Field struct {
	Name string
	Type DataType
}

type Schema struct {
	Fields []Field
}
