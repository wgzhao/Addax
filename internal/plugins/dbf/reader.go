package dbf

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterReader("dbfreader", func() spi.Reader {
		return &Reader{}
	})
}

type readerRawParam struct {
	Path       json.RawMessage   `json:"path"`
	Encoding   string            `json:"encoding"`
	NullFormat *string           `json:"nullFormat"`
	Column     []json.RawMessage `json:"column"`
}

type rawReadColumn struct {
	Index *int            `json:"index"`
	Name  string          `json:"name"`
	Type  string          `json:"type"`
	Value json.RawMessage `json:"value"`
}

type readColSpec struct {
	name      string
	index     int
	hasIndex  bool
	isConst   bool
	constNull bool
	constStr  string
	dataType  columnar.DataType
}

type splitPayload struct {
	Path string `json:"path"`
}

type Reader struct {
	files         []string
	nullFormat    string
	hasNullFormat bool
	columns       []readColSpec
	schema        *columnar.Schema
}

func (r *Reader) Init(raw json.RawMessage) error {
	var p readerRawParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse dbfreader parameter: %w", err)
	}
	rawPaths, err := parseStringOrSlice(p.Path)
	if err != nil {
		return fmt.Errorf("dbfreader: parse path: %w", err)
	}
	if len(rawPaths) == 0 {
		return fmt.Errorf("dbfreader: path is required")
	}
	files, err := resolveFiles(rawPaths)
	if err != nil {
		return fmt.Errorf("dbfreader: resolve path: %w", err)
	}
	if len(files) == 0 {
		return fmt.Errorf("dbfreader: no files matched path %v", rawPaths)
	}
	r.files = files

	if p.NullFormat != nil {
		r.nullFormat = *p.NullFormat
		r.hasNullFormat = true
	}

	hdr, err := readHeaderFromFile(files[0])
	if err != nil {
		return fmt.Errorf("dbfreader: read header of %s: %w", files[0], err)
	}

	if isWildcardColumns(p.Column) {
		fields := make([]columnar.Field, len(hdr.Fields))
		cols := make([]readColSpec, len(hdr.Fields))
		for i, f := range hdr.Fields {
			dt := dbfFieldToColumnarType(f)
			name := f.Name
			if name == "" {
				name = fmt.Sprintf("col_%d", i)
			}
			fields[i] = columnar.Field{Name: name, Type: dt}
			cols[i] = readColSpec{name: name, index: i, hasIndex: true, dataType: dt}
		}
		r.columns = cols
		r.schema = &columnar.Schema{Fields: fields}
		return nil
	}

	cols := make([]readColSpec, 0, len(p.Column))
	fields := make([]columnar.Field, 0, len(p.Column))
	for i, rawCol := range p.Column {
		var rc rawReadColumn
		if err := json.Unmarshal(rawCol, &rc); err != nil {
			return fmt.Errorf("dbfreader: column[%d]: %w", i, err)
		}
		dt, err := parseColumnType(rc.Type)
		if err != nil {
			return fmt.Errorf("dbfreader: column[%d]: %w", i, err)
		}
		spec := readColSpec{
			name:     rc.Name,
			index:    -1,
			dataType: dt,
		}
		if len(bytes.TrimSpace(rc.Value)) > 0 {
			spec.isConst = true
			if bytes.Equal(bytes.TrimSpace(rc.Value), []byte("null")) {
				spec.constNull = true
			} else {
				spec.constStr = rawJSONToString(rc.Value)
			}
		} else if rc.Index != nil {
			spec.index = *rc.Index
			spec.hasIndex = true
		} else if rc.Name != "" {
			for idx, f := range hdr.Fields {
				if strings.EqualFold(f.Name, rc.Name) {
					spec.index = idx
					spec.hasIndex = true
					break
				}
			}
			if !spec.hasIndex {
				return fmt.Errorf("dbfreader: column %q not found in %s", rc.Name, files[0])
			}
		} else {
			spec.index = i
			spec.hasIndex = true
		}
		name := spec.name
		if name == "" && spec.hasIndex && spec.index >= 0 && spec.index < len(hdr.Fields) {
			name = hdr.Fields[spec.index].Name
		}
		if name == "" {
			name = fmt.Sprintf("col_%d", i)
		}
		cols = append(cols, spec)
		fields = append(fields, columnar.Field{Name: name, Type: dt})
	}
	r.columns = cols
	r.schema = &columnar.Schema{Fields: fields}
	return nil
}

func (r *Reader) Schema() *columnar.Schema {
	return r.schema
}

func (r *Reader) Plan(_ int) ([]spi.Split, error) {
	splits := make([]spi.Split, 0, len(r.files))
	for i, path := range r.files {
		payload, err := json.Marshal(splitPayload{Path: path})
		if err != nil {
			return nil, err
		}
		splits = append(splits, spi.Split{
			ID:      fmt.Sprintf("split-%04d", i),
			Payload: payload,
		})
	}
	return splits, nil
}

func (r *Reader) ReadSplit(
	ctx context.Context,
	sp spi.Split,
	pool *columnar.BoundedPool,
	sink spi.BatchSink,
) error {
	var pl splitPayload
	if err := json.Unmarshal(sp.Payload, &pl); err != nil {
		return fmt.Errorf("dbfreader: decode split payload: %w", err)
	}

	f, err := os.Open(pl.Path)
	if err != nil {
		return fmt.Errorf("dbfreader: open %s: %w", pl.Path, err)
	}
	defer f.Close()

	br := bufio.NewReaderSize(f, 256*1024)
	hdr, err := readDBFHeader(br)
	if err != nil {
		return fmt.Errorf("dbfreader: read header %s: %w", pl.Path, err)
	}

	recBuf := make([]byte, hdr.RecordLen)
	batchSize := pool.BatchSize()
	var batch *columnar.Batch

	flush := func() error {
		if batch == nil || batch.NumRows == 0 {
			return nil
		}
		batch.SplitID = sp.ID
		batch.RecomputeBytes()
		if err := sink.Send(ctx, batch); err != nil {
			pool.Release(batch)
			batch = nil
			return err
		}
		batch = nil
		return nil
	}

	for recIdx := uint32(0); recIdx < hdr.NumRecords; recIdx++ {
		if err := ctx.Err(); err != nil {
			if batch != nil {
				pool.Release(batch)
			}
			return err
		}
		_, err := io.ReadFull(br, recBuf)
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			break
		}
		if err != nil {
			if batch != nil {
				pool.Release(batch)
			}
			return fmt.Errorf("dbfreader: read %s record %d: %w", pl.Path, recIdx, err)
		}
		if recBuf[0] == dbfEOFMarker {
			break
		}
		if recBuf[0] == dbfDeletedRec {
			continue
		}

		if batch == nil {
			batch, err = pool.Acquire(ctx)
			if err != nil {
				return err
			}
		}

		data := recBuf[1:]
		for colIdx, spec := range r.columns {
			cv := &batch.Columns[colIdx]
			if spec.isConst {
				if spec.constNull {
					cv.AppendNull()
				} else if err := appendDBFStringValue(cv, spec.constStr, r.nullFormat, r.hasNullFormat); err != nil {
					pool.Release(batch)
					return fmt.Errorf("dbfreader: constant col %d: %w", colIdx, err)
				}
				continue
			}
			if spec.index < 0 || spec.index >= len(hdr.Fields) {
				cv.AppendNull()
				continue
			}
			fd := hdr.Fields[spec.index]
			rawField := data[fd.Offset : fd.Offset+int(fd.Length)]
			if err := appendDBFField(cv, fd, rawField, r.nullFormat, r.hasNullFormat); err != nil {
				pool.Release(batch)
				return fmt.Errorf("dbfreader: %s rec %d col %d: %w", pl.Path, recIdx, colIdx, err)
			}
		}
		batch.NumRows++
		if batch.NumRows >= batchSize {
			if err := flush(); err != nil {
				return err
			}
		}
	}

	return flush()
}

func (r *Reader) Close() error {
	return nil
}

func readHeaderFromFile(path string) (*dbfHeader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return readDBFHeader(f)
}

func isWildcardColumns(cols []json.RawMessage) bool {
	if len(cols) == 0 {
		return true
	}
	if len(cols) == 1 {
		var s string
		if err := json.Unmarshal(cols[0], &s); err == nil && strings.TrimSpace(s) == "*" {
			return true
		}
	}
	return false
}

func appendDBFField(cv *columnar.ColumnVector, fd fieldDesc, raw []byte, nullFmt string, hasNullFmt bool) error {
	if fd.Type == 'I' && len(raw) == 4 {
		v := int64(int32(binary.LittleEndian.Uint32(raw)))
		switch cv.Type {
		case columnar.TypeLong:
			cv.AppendInt64(v)
		case columnar.TypeDouble:
			cv.AppendFloat64(float64(v))
		default:
			cv.AppendString(strconv.FormatInt(v, 10))
		}
		return nil
	}

	trimmed := strings.TrimSpace(string(bytes.TrimRight(raw, "\x00")))
	if hasNullFmt && trimmed == nullFmt {
		cv.AppendNull()
		return nil
	}
	if trimmed == "" {
		// DBF character fields have no distinct NULL flag; blank spaces represent empty string.
		if fd.Type == 'C' && cv.Type == columnar.TypeString {
			cv.AppendString("")
			return nil
		}
		cv.AppendNull()
		return nil
	}

	if fd.Type == 'L' {
		switch trimmed[0] {
		case 'T', 't', 'Y', 'y':
			return appendBoolOrStr(cv, true)
		case 'F', 'f', 'N', 'n':
			return appendBoolOrStr(cv, false)
		case '?':
			cv.AppendNull()
			return nil
		default:
			return fmt.Errorf("invalid DBF logical value %q", trimmed)
		}
	}

	if fd.Type == 'D' && (cv.Type == columnar.TypeDate || cv.Type == columnar.TypeTimestamp || cv.Type == columnar.TypeTimestampTZ) {
		t, err := time.ParseInLocation("20060102", trimmed, time.UTC)
		if err != nil {
			return fmt.Errorf("parse DBF date %q: %w", trimmed, err)
		}
		cv.AppendInt64(t.UTC().UnixMicro())
		return nil
	}

	return appendDBFStringValue(cv, trimmed, nullFmt, hasNullFmt)
}

func appendBoolOrStr(cv *columnar.ColumnVector, v bool) error {
	switch cv.Type {
	case columnar.TypeBool:
		cv.AppendBool(v)
	case columnar.TypeLong:
		if v {
			cv.AppendInt64(1)
		} else {
			cv.AppendInt64(0)
		}
	default:
		cv.AppendString(strconv.FormatBool(v))
	}
	return nil
}

func appendDBFStringValue(cv *columnar.ColumnVector, s, nullFmt string, hasNullFmt bool) error {
	if hasNullFmt && s == nullFmt {
		cv.AppendNull()
		return nil
	}
	switch cv.Type {
	case columnar.TypeString:
		cv.AppendString(s)
	case columnar.TypeBytes:
		cv.AppendBytes([]byte(s))
	case columnar.TypeLong:
		if i, err := strconv.ParseInt(s, 10, 64); err == nil {
			cv.AppendInt64(i)
			return nil
		}
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return err
		}
		cv.AppendInt64(int64(f))
	case columnar.TypeDouble:
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return err
		}
		cv.AppendFloat64(f)
	case columnar.TypeBool:
		switch strings.ToLower(s) {
		case "true", "t", "y", "yes", "1":
			cv.AppendBool(true)
		case "false", "f", "n", "no", "0":
			cv.AppendBool(false)
		default:
			return fmt.Errorf("invalid bool %q", s)
		}
	case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		for _, layout := range []string{"20060102", "2006-01-02", "2006-01-02 15:04:05"} {
			if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
				cv.AppendInt64(t.UTC().UnixMicro())
				return nil
			}
		}
		return fmt.Errorf("unsupported date value %q", s)
	}
	return nil
}

func rawJSONToString(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) >= 2 && trimmed[0] == '"' && trimmed[len(trimmed)-1] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err == nil {
			return s
		}
	}
	return string(trimmed)
}
