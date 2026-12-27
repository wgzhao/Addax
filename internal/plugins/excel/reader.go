package excel

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/xuri/excelize/v2"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/config"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterReader("excelreader", func() spi.Reader {
		return &Reader{}
	})
}

type readerRawParam struct {
	Path       json.RawMessage   `json:"path"`
	Sheet      string            `json:"sheet"`
	Header     config.FlexBool   `json:"header"`
	SkipHeader config.FlexBool   `json:"skipHeader"`
	SkipRows   int               `json:"skipRows"`
	Trim       config.FlexBool   `json:"trim"`
	NullFormat *string           `json:"nullFormat"`
	DateFormat string            `json:"dateFormat"`
	Column     []json.RawMessage `json:"column"`
}

type rawColumn struct {
	Index      *int            `json:"index"`
	Name       string          `json:"name"`
	Type       string          `json:"type"`
	Value      json.RawMessage `json:"value"`
	Format     string          `json:"format"`
	DateFormat string          `json:"dateFormat"`
}

type columnSpec struct {
	name       string
	index      int
	hasIndex   bool
	isConst    bool
	constNull  bool
	constStr   string
	dataType   columnar.DataType
	dateLayout string
}

type splitPayload struct {
	Path string `json:"path"`
}

type Reader struct {
	files         []string
	sheet         string
	skipRows      int
	hasHeaderRow  bool
	trim          bool
	nullFormat    string
	hasNullFormat bool
	columns       []columnSpec
	schema        *columnar.Schema
}

func (r *Reader) Init(raw json.RawMessage) error {
	var p readerRawParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse excelreader parameter: %w", err)
	}
	rawPaths, err := parseStringOrSlice(p.Path)
	if err != nil {
		return fmt.Errorf("excelreader: parse path: %w", err)
	}
	if len(rawPaths) == 0 {
		return fmt.Errorf("excelreader: path is required")
	}
	files, err := resolveFiles(rawPaths)
	if err != nil {
		return fmt.Errorf("excelreader: resolve path: %w", err)
	}
	if len(files) == 0 {
		return fmt.Errorf("excelreader: no files matched path %v", rawPaths)
	}
	r.files = files
	r.sheet = strings.TrimSpace(p.Sheet)
	r.hasHeaderRow = p.Header.Bool() || p.SkipHeader.Bool()
	r.skipRows = p.SkipRows
	if r.skipRows == 0 && r.hasHeaderRow {
		r.skipRows = 1
	}
	r.trim = p.Trim.Bool()
	if p.NullFormat != nil {
		r.nullFormat = *p.NullFormat
		r.hasNullFormat = true
	}

	cols, wildcard, err := parseColumns(p.Column, javaDateFormatToGo(p.DateFormat))
	if err != nil {
		return fmt.Errorf("excelreader: %w", err)
	}
	if wildcard {
		fields, inferred, err := r.inferSchemaFromFirstFile()
		if err != nil {
			return fmt.Errorf("excelreader: infer schema: %w", err)
		}
		r.columns = inferred
		r.schema = &columnar.Schema{Fields: fields}
		return nil
	}

	r.columns = cols
	fields := make([]columnar.Field, len(cols))
	for i, c := range cols {
		name := c.name
		if name == "" {
			name = fmt.Sprintf("col_%d", i)
		}
		fields[i] = columnar.Field{Name: name, Type: c.dataType}
	}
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
		return fmt.Errorf("excelreader: decode split payload: %w", err)
	}

	f, err := excelize.OpenFile(pl.Path)
	if err != nil {
		return fmt.Errorf("excelreader: open %s: %w", pl.Path, err)
	}
	defer f.Close()

	sheetName := r.sheet
	if sheetName == "" {
		sheetName = f.GetSheetName(0)
	}
	if sheetName == "" {
		return fmt.Errorf("excelreader: workbook %s has no sheets", pl.Path)
	}

	rows, err := f.Rows(sheetName)
	if err != nil {
		return fmt.Errorf("excelreader: read sheet %q in %s: %w", sheetName, pl.Path, err)
	}
	defer rows.Close()

	colIndices := make([]int, len(r.columns))
	for i, c := range r.columns {
		if c.hasIndex {
			colIndices[i] = c.index
		} else {
			colIndices[i] = -1
		}
	}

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

	rowIdx := 0
	for rows.Next() {
		if err := ctx.Err(); err != nil {
			if batch != nil {
				pool.Release(batch)
			}
			return err
		}
		rec, err := rows.Columns()
		if err != nil {
			if batch != nil {
				pool.Release(batch)
			}
			return fmt.Errorf("excelreader: read row %d of %s: %w", rowIdx+1, pl.Path, err)
		}
		rowIdx++

		if rowIdx == 1 && r.hasHeaderRow {
			headerMap := make(map[string]int, len(rec))
			for idx, h := range rec {
				headerMap[h] = idx
				headerMap[strings.TrimSpace(h)] = idx
			}
			for i, c := range r.columns {
				if c.isConst || c.hasIndex {
					continue
				}
				idx, ok := headerMap[c.name]
				if !ok {
					idx, ok = headerMap[strings.TrimSpace(c.name)]
				}
				if !ok {
					if batch != nil {
						pool.Release(batch)
					}
					return fmt.Errorf("excelreader: column %q not found in header of %s", c.name, pl.Path)
				}
				colIndices[i] = idx
			}
		}

		if rowIdx <= r.skipRows {
			continue
		}

		if batch == nil {
			batch, err = pool.Acquire(ctx)
			if err != nil {
				return err
			}
		}

		for colIdx, spec := range r.columns {
			cv := &batch.Columns[colIdx]
			if spec.isConst {
				if spec.constNull {
					cv.AppendNull()
				} else if err := appendCellValue(cv, spec.constStr, spec.dateLayout, r.nullFormat, r.hasNullFormat); err != nil {
					pool.Release(batch)
					return fmt.Errorf("excelreader: constant col %d: %w", colIdx, err)
				}
				continue
			}
			srcIdx := colIndices[colIdx]
			if srcIdx < 0 || srcIdx >= len(rec) {
				cv.AppendNull()
				continue
			}
			val := rec[srcIdx]
			if spec.dataType == columnar.TypeString && (val == "TRUE" || val == "FALSE") {
				if cellName, cerr := excelize.CoordinatesToCellName(srcIdx+1, rowIdx); cerr == nil {
					if ct, terr := f.GetCellType(sheetName, cellName); terr == nil && ct == excelize.CellTypeBool {
						val = strings.ToLower(val)
					}
				}
			}
			if r.trim {
				val = strings.TrimSpace(val)
			}
			if err := appendCellValue(cv, val, spec.dateLayout, r.nullFormat, r.hasNullFormat); err != nil {
				pool.Release(batch)
				return fmt.Errorf("excelreader: %s row %d col %d (%q): %w", pl.Path, rowIdx, colIdx, val, err)
			}
		}
		batch.NumRows++
		if batch.NumRows >= batchSize {
			if err := flush(); err != nil {
				return err
			}
		}
	}

	if err := rows.Error(); err != nil {
		if batch != nil {
			pool.Release(batch)
		}
		return fmt.Errorf("excelreader: iterate %s: %w", pl.Path, err)
	}
	return flush()
}

func (r *Reader) Close() error {
	return nil
}

func (r *Reader) inferSchemaFromFirstFile() ([]columnar.Field, []columnSpec, error) {
	f, err := excelize.OpenFile(r.files[0])
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()

	sheetName := r.sheet
	if sheetName == "" {
		sheetName = f.GetSheetName(0)
	}
	rows, err := f.Rows(sheetName)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	var first []string
	if rows.Next() {
		first, err = rows.Columns()
		if err != nil {
			return nil, nil, err
		}
	}
	if len(first) == 0 {
		return []columnar.Field{{Name: "col_0", Type: columnar.TypeString}},
			[]columnSpec{{name: "col_0", index: 0, hasIndex: true, dataType: columnar.TypeString}}, nil
	}

	fields := make([]columnar.Field, len(first))
	cols := make([]columnSpec, len(first))
	for i, v := range first {
		name := fmt.Sprintf("col_%d", i)
		if r.hasHeaderRow && strings.TrimSpace(v) != "" {
			name = strings.TrimSpace(v)
		}
		fields[i] = columnar.Field{Name: name, Type: columnar.TypeString}
		cols[i] = columnSpec{name: name, index: i, hasIndex: true, dataType: columnar.TypeString}
	}
	return fields, cols, nil
}

func parseColumns(rawCols []json.RawMessage, defaultDateLayout string) ([]columnSpec, bool, error) {
	if len(rawCols) == 0 {
		return nil, true, nil
	}
	if len(rawCols) == 1 {
		var s string
		if err := json.Unmarshal(rawCols[0], &s); err == nil && strings.TrimSpace(s) == "*" {
			return nil, true, nil
		}
	}
	cols := make([]columnSpec, 0, len(rawCols))
	for i, raw := range rawCols {
		var rc rawColumn
		if err := json.Unmarshal(raw, &rc); err != nil {
			return nil, false, fmt.Errorf("column[%d]: %w", i, err)
		}
		dt, err := parseColumnType(rc.Type)
		if err != nil {
			return nil, false, fmt.Errorf("column[%d]: %w", i, err)
		}
		dateLayout := defaultDateLayout
		if rc.DateFormat != "" {
			dateLayout = javaDateFormatToGo(rc.DateFormat)
		} else if rc.Format != "" {
			dateLayout = javaDateFormatToGo(rc.Format)
		}
		spec := columnSpec{
			name:       rc.Name,
			index:      -1,
			dataType:   dt,
			dateLayout: dateLayout,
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
		} else if rc.Name == "" {
			spec.index = i
			spec.hasIndex = true
		}
		cols = append(cols, spec)
	}
	return cols, false, nil
}

func appendCellValue(cv *columnar.ColumnVector, raw, dateLayout, nullFormat string, hasNullFormat bool) error {
	if hasNullFormat && raw == nullFormat {
		cv.AppendNull()
		return nil
	}
	if raw == "" && cv.Type != columnar.TypeString && cv.Type != columnar.TypeBytes {
		cv.AppendNull()
		return nil
	}
	switch cv.Type {
	case columnar.TypeString:
		cv.AppendString(raw)
	case columnar.TypeBytes:
		cv.AppendBytes([]byte(raw))
	case columnar.TypeLong:
		s := strings.TrimSpace(raw)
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
		f, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
		if err != nil {
			return err
		}
		cv.AppendFloat64(f)
	case columnar.TypeBool:
		switch strings.ToLower(strings.TrimSpace(raw)) {
		case "true", "1", "t", "y", "yes":
			cv.AppendBool(true)
		case "false", "0", "f", "n", "no":
			cv.AppendBool(false)
		default:
			return fmt.Errorf("invalid bool %q", raw)
		}
	case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		us, err := parseTimeMicros(strings.TrimSpace(raw), dateLayout)
		if err != nil {
			return err
		}
		cv.AppendInt64(us)
	}
	return nil
}

func parseColumnType(t string) (columnar.DataType, error) {
	switch strings.ToLower(strings.TrimSpace(t)) {
	case "", "string", "varchar", "char", "text":
		return columnar.TypeString, nil
	case "long", "int", "integer", "bigint", "smallint", "tinyint", "int64":
		return columnar.TypeLong, nil
	case "double", "float", "float64", "decimal", "numeric":
		return columnar.TypeDouble, nil
	case "bool", "boolean":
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

func parseTimeMicros(s, layout string) (int64, error) {
	if layout != "" {
		if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
			return t.UTC().UnixMicro(), nil
		}
	}
	for _, l := range []string{
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02",
		"2006/01/02 15:04:05",
		"2006/01/02",
		time.RFC3339Nano,
		time.RFC3339,
	} {
		if t, err := time.ParseInLocation(l, s, time.UTC); err == nil {
			return t.UTC().UnixMicro(), nil
		}
	}
	return 0, fmt.Errorf("unsupported date/time value %q", s)
}

func javaDateFormatToGo(fmtStr string) string {
	switch strings.TrimSpace(fmtStr) {
	case "", "yyyy-MM-dd HH:mm:ss":
		return "2006-01-02 15:04:05"
	case "yyyy-MM-dd":
		return "2006-01-02"
	case "yyyy/MM/dd HH:mm:ss":
		return "2006/01/02 15:04:05"
	case "yyyy/MM/dd":
		return "2006/01/02"
	case "yyyyMMdd":
		return "20060102"
	default:
		r := strings.NewReplacer(
			"yyyy", "2006",
			"MM", "01",
			"dd", "02",
			"HH", "15",
			"mm", "04",
			"ss", "05",
			"SSS", "000",
		)
		return r.Replace(fmtStr)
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
