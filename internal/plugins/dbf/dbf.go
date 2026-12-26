package dbf

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
)

const (
	dbfVersionIII   byte = 0x03
	dbfHeaderTerm   byte = 0x0D
	dbfEOFMarker    byte = 0x1A
	dbfActiveRecord byte = 0x20
	dbfDeletedRec   byte = 0x2A
)

// fieldDesc describes a single column in a dBASE III/IV file header.
type fieldDesc struct {
	Name   string
	Type   byte // 'C', 'N', 'F', 'L', 'D', 'I'
	Length uint8
	Scale  uint8
	Offset int // byte offset within a record (excluding deletion flag)
}

type dbfHeader struct {
	Version    byte
	NumRecords uint32
	HeaderLen  uint16
	RecordLen  uint16
	Fields     []fieldDesc
}

func readDBFHeader(r io.Reader) (*dbfHeader, error) {
	var hdr [32]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, fmt.Errorf("read dbf header: %w", err)
	}
	h := &dbfHeader{
		Version:    hdr[0],
		NumRecords: binary.LittleEndian.Uint32(hdr[4:8]),
		HeaderLen:  binary.LittleEndian.Uint16(hdr[8:10]),
		RecordLen:  binary.LittleEndian.Uint16(hdr[10:12]),
	}
	if h.HeaderLen < 33 || h.RecordLen < 1 {
		return nil, fmt.Errorf("invalid dbf header lengths: header=%d record=%d", h.HeaderLen, h.RecordLen)
	}

	remaining := int(h.HeaderLen) - 32
	buf := make([]byte, remaining)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, fmt.Errorf("read dbf field descriptors: %w", err)
	}

	offset := 0
	for pos := 0; pos+32 <= len(buf); pos += 32 {
		if buf[pos] == dbfHeaderTerm {
			break
		}
		rawName := buf[pos : pos+11]
		if nul := bytes.IndexByte(rawName, 0); nul >= 0 {
			rawName = rawName[:nul]
		}
		fd := fieldDesc{
			Name:   strings.TrimSpace(string(rawName)),
			Type:   buf[pos+11],
			Length: buf[pos+16],
			Scale:  buf[pos+17],
			Offset: offset,
		}
		offset += int(fd.Length)
		h.Fields = append(h.Fields, fd)
	}
	if len(h.Fields) == 0 {
		return nil, fmt.Errorf("dbf file contains no fields")
	}
	return h, nil
}

func writeDBFHeader(w io.Writer, fields []fieldDesc, numRecords uint32) error {
	now := time.Now().UTC()
	headerLen := uint16(32 + len(fields)*32 + 1)
	var recordLen uint16 = 1 // deletion flag byte
	for _, f := range fields {
		recordLen += uint16(f.Length)
	}

	var hdr [32]byte
	hdr[0] = dbfVersionIII
	hdr[1] = byte(now.Year() - 1900)
	hdr[2] = byte(now.Month())
	hdr[3] = byte(now.Day())
	binary.LittleEndian.PutUint32(hdr[4:8], numRecords)
	binary.LittleEndian.PutUint16(hdr[8:10], headerLen)
	binary.LittleEndian.PutUint16(hdr[10:12], recordLen)

	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}

	var fdBuf [32]byte
	for _, f := range fields {
		clear(fdBuf[:])
		name := f.Name
		if len(name) > 10 {
			name = name[:10]
		}
		copy(fdBuf[0:11], name)
		fdBuf[11] = f.Type
		fdBuf[16] = f.Length
		fdBuf[17] = f.Scale
		if _, err := w.Write(fdBuf[:]); err != nil {
			return err
		}
	}

	_, err := w.Write([]byte{dbfHeaderTerm})
	return err
}

func dbfFieldToColumnarType(f fieldDesc) columnar.DataType {
	switch f.Type {
	case 'N', 'F':
		if f.Scale == 0 {
			return columnar.TypeLong
		}
		// Preserve exact fixed-point decimal string (e.g. 0.00, 100.50).
		return columnar.TypeString
	case 'I':
		return columnar.TypeLong
	case 'L':
		return columnar.TypeBool
	case 'D':
		return columnar.TypeDate
	default:
		return columnar.TypeString
	}
}

func parseColumnType(t string) (columnar.DataType, error) {
	switch strings.ToLower(strings.TrimSpace(t)) {
	case "", "string", "char", "character", "varchar", "text":
		return columnar.TypeString, nil
	case "long", "int", "integer", "bigint", "smallint", "tinyint", "int64":
		return columnar.TypeLong, nil
	case "double", "float", "float64", "decimal", "numeric":
		return columnar.TypeDouble, nil
	case "bool", "boolean", "logical":
		return columnar.TypeBool, nil
	case "date":
		return columnar.TypeDate, nil
	case "timestamp", "datetime":
		return columnar.TypeTimestamp, nil
	case "timestamptz":
		return columnar.TypeTimestampTZ, nil
	case "bytes", "binary":
		return columnar.TypeBytes, nil
	default:
		return columnar.ParseDataType(t)
	}
}

func parseStringOrSlice(raw json.RawMessage) ([]string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return nil, err
		}
		if strings.TrimSpace(s) == "" {
			return nil, nil
		}
		return []string{s}, nil
	}
	var list []string
	if err := json.Unmarshal(trimmed, &list); err != nil {
		return nil, err
	}
	return list, nil
}

func resolveFiles(patterns []string) ([]string, error) {
	seen := make(map[string]struct{})
	var out []string
	addFile := func(p string) {
		if _, ok := seen[p]; !ok {
			seen[p] = struct{}{}
			out = append(out, p)
		}
	}
	for _, pat := range patterns {
		pat = strings.TrimSpace(pat)
		if pat == "" {
			continue
		}
		if info, err := os.Stat(pat); err == nil {
			if info.IsDir() {
				entries, err := os.ReadDir(pat)
				if err != nil {
					return nil, err
				}
				for _, e := range entries {
					if e.IsDir() || strings.HasPrefix(e.Name(), ".") {
						continue
					}
					addFile(filepath.Join(pat, e.Name()))
				}
			} else {
				addFile(pat)
			}
			continue
		}
		matches, err := filepath.Glob(pat)
		if err != nil {
			return nil, fmt.Errorf("invalid path pattern %q: %w", pat, err)
		}
		for _, m := range matches {
			if info, err := os.Stat(m); err == nil && !info.IsDir() {
				addFile(m)
			}
		}
	}
	sort.Strings(out)
	return out, nil
}
