package dbf

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/fileformat"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterWriter("dbfwriter", func() spi.Writer {
		return &Writer{}
	})
}

type writerRawParam struct {
	Path      string           `json:"path"`
	FileName  string           `json:"fileName"`
	WriteMode string           `json:"writeMode"`
	Encoding  string           `json:"encoding"`
	Column    []rawWriteColumn `json:"column"`
}

type rawWriteColumn struct {
	Name   string `json:"name"`
	Type   string `json:"type"`
	Length int    `json:"length"`
	Scale  int    `json:"scale"`
}

type Writer struct {
	jobID      string
	path       string
	fileName   string
	writeMode  string
	rawCols    []rawWriteColumn
	fields     []fieldDesc
	stagingDir string
	namer      *fileformat.SplitFileNamer
}

func (w *Writer) Init(raw json.RawMessage, jobID string) error {
	var p writerRawParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse dbfwriter parameter: %w", err)
	}
	w.jobID = jobID
	w.path = strings.TrimSpace(p.Path)
	w.fileName = strings.TrimSpace(p.FileName)
	if w.path == "" {
		return fmt.Errorf("dbfwriter: path is required")
	}
	if w.fileName == "" {
		return fmt.Errorf("dbfwriter: fileName is required")
	}

	w.writeMode = strings.ToLower(strings.TrimSpace(p.WriteMode))
	if w.writeMode == "" {
		w.writeMode = "truncate"
	}
	switch w.writeMode {
	case "truncate", "overwrite", "append", "nonconflict":
	default:
		return fmt.Errorf("dbfwriter: unsupported writeMode %q", p.WriteMode)
	}
	w.rawCols = p.Column
	return nil
}

func (w *Writer) Prepare(_ context.Context, schema *columnar.Schema) error {
	w.namer = fileformat.NewSplitFileNamer()
	fields, err := buildDBFFields(w.rawCols, schema)
	if err != nil {
		return fmt.Errorf("dbfwriter: %w", err)
	}
	w.fields = fields

	info, err := os.Stat(w.path)
	if err == nil && !info.IsDir() {
		return fmt.Errorf("dbfwriter: path %q is a file, not a directory", w.path)
	}
	if os.IsNotExist(err) {
		if err := os.MkdirAll(w.path, 0o755); err != nil {
			return fmt.Errorf("dbfwriter: create directory %q: %w", w.path, err)
		}
	} else if err != nil {
		return fmt.Errorf("dbfwriter: stat path %q: %w", w.path, err)
	}

	entries, err := os.ReadDir(w.path)
	if err != nil {
		return fmt.Errorf("dbfwriter: read dir %q: %w", w.path, err)
	}
	switch w.writeMode {
	case "truncate", "overwrite":
		for _, entry := range entries {
			if fileformat.MatchesOutputPrefix(entry.Name(), w.fileName) {
				if err := os.RemoveAll(filepath.Join(w.path, entry.Name())); err != nil {
					return fmt.Errorf("dbfwriter: clean existing file %s: %w", entry.Name(), err)
				}
			}
		}
	case "nonconflict":
		for _, entry := range entries {
			if fileformat.MatchesOutputPrefix(entry.Name(), w.fileName) {
				return fmt.Errorf("dbfwriter: file %q already exists under %q in nonConflict mode", entry.Name(), w.path)
			}
		}
	}

	w.stagingDir = filepath.Join(w.path, ".staging-"+w.jobID)
	if err := os.MkdirAll(w.stagingDir, 0o755); err != nil {
		return fmt.Errorf("dbfwriter: create staging dir: %w", err)
	}
	return nil
}

func (w *Writer) outputFileName(splitID string) string {
	if w.namer == nil {
		w.namer = fileformat.NewSplitFileNamer()
	}
	return w.namer.Name(splitID, w.fileName, ".dbf", "")
}

func (w *Writer) OpenSplit(_ context.Context, splitID string) (spi.SplitWriter, error) {
	name := w.outputFileName(splitID)
	tmpPath := filepath.Join(w.stagingDir, name+".tmp")
	finalPath := filepath.Join(w.stagingDir, name)
	f, err := os.Create(tmpPath)
	if err != nil {
		return nil, fmt.Errorf("dbfwriter: create split file %s: %w", tmpPath, err)
	}
	bw := bufio.NewWriterSize(f, 256*1024)
	if err := writeDBFHeader(bw, w.fields, 0); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return nil, fmt.Errorf("dbfwriter: write header: %w", err)
	}
	recLen := 1
	for _, fd := range w.fields {
		recLen += int(fd.Length)
	}
	return &splitWriter{
		parent:    w,
		file:      f,
		bw:        bw,
		tmpPath:   tmpPath,
		finalPath: finalPath,
		recBuf:    make([]byte, recLen),
	}, nil
}

func (w *Writer) CommitJob(_ context.Context, splitIDs []string) error {
	single := len(splitIDs) == 1
	for _, id := range splitIDs {
		name := w.outputFileName(id)
		dstName := name
		if single {
			dstName = strings.TrimSuffix(w.fileName, ".dbf") + ".dbf"
		}
		src := filepath.Join(w.stagingDir, name)
		dst := filepath.Join(w.path, dstName)
		if err := os.Rename(src, dst); err != nil {
			return fmt.Errorf("dbfwriter: publish split file %s -> %s: %w", src, dst, err)
		}
	}
	_ = os.RemoveAll(w.stagingDir)
	return nil
}

func (w *Writer) Close() error {
	return nil
}

type splitWriter struct {
	parent    *Writer
	file      *os.File
	bw        *bufio.Writer
	tmpPath   string
	finalPath string
	recBuf    []byte
	numRecs   uint32
}

func (s *splitWriter) WriteBatch(_ context.Context, batch *columnar.Batch) error {
	fields := s.parent.fields
	for row := range batch.NumRows {
		// Initialize record to active flag + ASCII spaces for fixed-width padding.
		s.recBuf[0] = dbfActiveRecord
		for i := 1; i < len(s.recBuf); i++ {
			s.recBuf[i] = ' '
		}
		pos := 1
		for colIdx, fd := range fields {
			flen := int(fd.Length)
			dst := s.recBuf[pos : pos+flen]
			pos += flen

			if colIdx >= len(batch.Columns) {
				continue
			}
			col := &batch.Columns[colIdx]
			if col.IsNull(row) {
				continue
			}
			formatDBFField(dst, fd, col, row)
		}
		if _, err := s.bw.Write(s.recBuf); err != nil {
			return err
		}
		s.numRecs++
	}
	return nil
}

func (s *splitWriter) Commit(_ context.Context) error {
	if err := s.bw.WriteByte(dbfEOFMarker); err != nil {
		_ = s.file.Close()
		return err
	}
	if err := s.bw.Flush(); err != nil {
		_ = s.file.Close()
		return err
	}
	// Backpatch the 4-byte little-endian record count at header offset 4.
	var countBuf [4]byte
	binary.LittleEndian.PutUint32(countBuf[:], s.numRecs)
	if _, err := s.file.WriteAt(countBuf[:], 4); err != nil {
		_ = s.file.Close()
		return fmt.Errorf("dbfwriter: update record count: %w", err)
	}
	if err := s.file.Close(); err != nil {
		return err
	}
	return os.Rename(s.tmpPath, s.finalPath)
}

func (s *splitWriter) Abort(_ context.Context) error {
	_ = s.file.Close()
	if s.tmpPath != "" {
		_ = os.Remove(s.tmpPath)
	}
	return nil
}

func buildDBFFields(rawCols []rawWriteColumn, schema *columnar.Schema) ([]fieldDesc, error) {
	if len(rawCols) == 0 {
		if schema == nil || len(schema.Fields) == 0 {
			return nil, fmt.Errorf("column definition or input schema is required")
		}
		fields := make([]fieldDesc, len(schema.Fields))
		for i, sf := range schema.Fields {
			fields[i] = schemaFieldToDBF(sf, i)
		}
		return fields, nil
	}

	fields := make([]fieldDesc, len(rawCols))
	for i, rc := range rawCols {
		name := strings.TrimSpace(rc.Name)
		if name == "" {
			name = fmt.Sprintf("COL_%d", i)
		}
		ft, defLen, defScale, err := parseDBFType(rc.Type)
		if err != nil {
			return nil, fmt.Errorf("column[%d]: %w", i, err)
		}
		length := rc.Length
		if length <= 0 {
			length = defLen
		}
		if length > 254 {
			length = 254
		}
		scale := rc.Scale
		if scale < 0 {
			scale = defScale
		}
		fields[i] = fieldDesc{
			Name:   name,
			Type:   ft,
			Length: uint8(length),
			Scale:  uint8(scale),
		}
	}
	return fields, nil
}

func schemaFieldToDBF(sf columnar.Field, idx int) fieldDesc {
	name := sf.Name
	if name == "" {
		name = fmt.Sprintf("COL_%d", idx)
	}
	switch sf.Type {
	case columnar.TypeLong:
		return fieldDesc{Name: name, Type: 'N', Length: 20, Scale: 0}
	case columnar.TypeDouble:
		return fieldDesc{Name: name, Type: 'N', Length: 20, Scale: 6}
	case columnar.TypeBool:
		return fieldDesc{Name: name, Type: 'L', Length: 1, Scale: 0}
	case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		return fieldDesc{Name: name, Type: 'D', Length: 8, Scale: 0}
	default:
		return fieldDesc{Name: name, Type: 'C', Length: 64, Scale: 0}
	}
}

func parseDBFType(t string) (byte, int, int, error) {
	switch strings.ToLower(strings.TrimSpace(t)) {
	case "c", "char", "character", "string", "varchar":
		return 'C', 64, 0, nil
	case "n", "numeric", "number", "decimal", "int", "long":
		return 'N', 18, 0, nil
	case "f", "float", "double":
		return 'F', 18, 4, nil
	case "l", "logical", "bool", "boolean":
		return 'L', 1, 0, nil
	case "d", "date":
		return 'D', 8, 0, nil
	default:
		return 0, 0, 0, fmt.Errorf("unsupported dbf column type %q", t)
	}
}

func formatDBFField(dst []byte, fd fieldDesc, col *columnar.ColumnVector, row int) {
	switch fd.Type {
	case 'L':
		var v bool
		switch col.Type {
		case columnar.TypeBool:
			v = col.Bools[row]
		case columnar.TypeLong:
			v = col.Int64s[row] != 0
		default:
			v = strings.EqualFold(strings.TrimSpace(string(col.BytesAt(row))), "true")
		}
		if v {
			dst[0] = 'T'
		} else {
			dst[0] = 'F'
		}
	case 'D':
		var s string
		switch col.Type {
		case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
			s = time.UnixMicro(col.Int64s[row]).UTC().Format("20060102")
		default:
			s = strings.ReplaceAll(string(col.BytesAt(row)), "-", "")
		}
		copy(dst, s)
	case 'N', 'F':
		var s string
		switch col.Type {
		case columnar.TypeLong:
			if fd.Scale > 0 {
				s = strconv.FormatFloat(float64(col.Int64s[row]), 'f', int(fd.Scale), 64)
			} else {
				s = strconv.FormatInt(col.Int64s[row], 10)
			}
		case columnar.TypeDouble:
			s = strconv.FormatFloat(col.Float64s[row], 'f', int(fd.Scale), 64)
		default:
			s = strings.TrimSpace(string(col.BytesAt(row)))
		}
		// Numeric fields are right-aligned in DBF.
		if len(s) >= len(dst) {
			copy(dst, s[len(s)-len(dst):])
		} else {
			copy(dst[len(dst)-len(s):], s)
		}
	default: // 'C' left-aligned
		var s string
		switch col.Type {
		case columnar.TypeString, columnar.TypeBytes:
			s = string(col.BytesAt(row))
		case columnar.TypeLong:
			s = strconv.FormatInt(col.Int64s[row], 10)
		case columnar.TypeDouble:
			s = strconv.FormatFloat(col.Float64s[row], 'f', -1, 64)
		case columnar.TypeBool:
			s = strconv.FormatBool(col.Bools[row])
		case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
			s = time.UnixMicro(col.Int64s[row]).UTC().Format("2006-01-02")
		}
		copy(dst, s)
	}
}
