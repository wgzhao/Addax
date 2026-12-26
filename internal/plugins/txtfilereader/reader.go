package txtfilereader

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterReader("txtfilereader", func() spi.Reader {
		return &Reader{}
	})
}

type rawParam struct {
	Path           json.RawMessage   `json:"path"`
	Encoding       string            `json:"encoding"`
	FieldDelimiter string            `json:"fieldDelimiter"`
	SkipHeader     bool              `json:"skipHeader"`
	NullFormat     *string           `json:"nullFormat"`
	Compress       string            `json:"compress"`
	FileFormat     string            `json:"fileFormat"`
	DateFormat     string            `json:"dateFormat"`
	Column         []json.RawMessage `json:"column"`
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
	index      int // -1 when resolved by header name or constant
	hasIndex   bool
	isConst    bool
	constNull  bool
	constStr   string
	dataType   columnar.DataType
	dateLayout string
}

type splitPayload struct {
	Path  string   `json:"path,omitempty"`
	Paths []string `json:"paths,omitempty"`
}

type Reader struct {
	files          []string
	fieldDelimiter string
	skipHeader     bool
	nullFormat     string
	hasNullFormat  bool
	compress       string
	fileFormat     string
	wildcard       bool
	columns        []columnSpec
	schema         *columnar.Schema
}

func (r *Reader) Init(raw json.RawMessage) error {
	var p rawParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse txtfilereader parameter: %w", err)
	}

	rawPaths, err := parseStringOrSlice(p.Path)
	if err != nil {
		return fmt.Errorf("txtfilereader: parse path: %w", err)
	}
	if len(rawPaths) == 0 {
		return fmt.Errorf("txtfilereader: path is required")
	}

	files, err := resolveFiles(rawPaths)
	if err != nil {
		return fmt.Errorf("txtfilereader: resolve path: %w", err)
	}
	if len(files) == 0 {
		return fmt.Errorf("txtfilereader: no files matched path %v", rawPaths)
	}
	r.files = files

	r.fieldDelimiter = p.FieldDelimiter
	if r.fieldDelimiter == "" {
		r.fieldDelimiter = ","
	}
	r.skipHeader = p.SkipHeader
	if p.NullFormat != nil {
		r.nullFormat = *p.NullFormat
		r.hasNullFormat = true
	}
	r.compress = strings.ToLower(strings.TrimSpace(p.Compress))
	if r.compress != "" && r.compress != "gzip" && r.compress != "gz" {
		return fmt.Errorf("txtfilereader: unsupported compress %q (supported: gzip/gz)", p.Compress)
	}
	r.fileFormat = strings.ToLower(strings.TrimSpace(p.FileFormat))

	defaultDateLayout := javaDateFormatToGo(p.DateFormat)
	cols, wildcard, err := parseColumns(p.Column, defaultDateLayout)
	if err != nil {
		return fmt.Errorf("txtfilereader: %w", err)
	}
	r.wildcard = wildcard

	if wildcard {
		// Infer column count and optional header names from the first file.
		fields, inferredCols, err := r.inferSchemaFromFirstFile()
		if err != nil {
			return fmt.Errorf("txtfilereader: infer schema: %w", err)
		}
		r.columns = inferredCols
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

func (r *Reader) Plan(concurrency int) ([]spi.Split, error) {
	if len(r.files) == 0 {
		return nil, nil
	}
	numSplits := len(r.files)
	if concurrency > 0 && concurrency < numSplits {
		numSplits = concurrency
	}
	buckets := make([][]string, numSplits)
	for i, path := range r.files {
		buckets[i%numSplits] = append(buckets[i%numSplits], path)
	}
	splits := make([]spi.Split, 0, numSplits)
	for i, paths := range buckets {
		payload, err := json.Marshal(splitPayload{Paths: paths})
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
		return fmt.Errorf("txtfilereader: decode split payload: %w", err)
	}
	paths := pl.Paths
	if len(paths) == 0 && pl.Path != "" {
		paths = []string{pl.Path}
	}
	for _, filePath := range paths {
		if err := r.readOneFile(ctx, sp.ID, filePath, pool, sink); err != nil {
			return err
		}
	}
	return nil
}

func (r *Reader) readOneFile(
	ctx context.Context,
	splitID string,
	filePath string,
	pool *columnar.BoundedPool,
	sink spi.BatchSink,
) error {
	rc, err := openMaybeGzip(filePath, r.compress)
	if err != nil {
		return fmt.Errorf("txtfilereader: open %s: %w", filePath, err)
	}
	defer rc.Close()

	recReader := newRecordReader(rc, r.fieldDelimiter, r.fileFormat)

	// Map named columns against the file's header row when present.
	colIndices := make([]int, len(r.columns))
	for i, c := range r.columns {
		if c.hasIndex {
			colIndices[i] = c.index
		} else {
			colIndices[i] = -1
		}
	}

	needHeader := r.skipHeader
	for _, c := range r.columns {
		if !c.isConst && !c.hasIndex && c.name != "" {
			needHeader = true
			break
		}
	}

	if needHeader {
		hdr, err := recReader.Read()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("txtfilereader: read header %s: %w", filePath, err)
		}
		headerMap := make(map[string]int, len(hdr))
		for idx, h := range hdr {
			h = strings.TrimPrefix(h, "\ufeff")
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
				return fmt.Errorf("txtfilereader: column %q not found in header of %s", c.name, filePath)
			}
			colIndices[i] = idx
		}
	}

	batchSize := pool.BatchSize()
	var batch *columnar.Batch

	flush := func() error {
		if batch == nil || batch.NumRows == 0 {
			return nil
		}
		batch.SplitID = splitID
		batch.RecomputeBytes()
		if err := sink.Send(ctx, batch); err != nil {
			pool.Release(batch)
			batch = nil
			return err
		}
		batch = nil
		return nil
	}

	rowNum := 0
	for {
		if err := ctx.Err(); err != nil {
			if batch != nil {
				pool.Release(batch)
			}
			return err
		}
		rec, err := recReader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			if batch != nil {
				pool.Release(batch)
			}
			return fmt.Errorf("txtfilereader: read %s row %d: %w", filePath, rowNum+1, err)
		}
		rowNum++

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
				} else if err := appendParsedValue(cv, spec.constStr, spec.dateLayout, r.nullFormat, r.hasNullFormat); err != nil {
					pool.Release(batch)
					return fmt.Errorf("txtfilereader: constant col %d: %w", colIdx, err)
				}
				continue
			}
			srcIdx := colIndices[colIdx]
			if srcIdx < 0 || srcIdx >= len(rec) {
				cv.AppendNull()
				continue
			}
			val := rec[srcIdx]
			if err := appendParsedValue(cv, val, spec.dateLayout, r.nullFormat, r.hasNullFormat); err != nil {
				pool.Release(batch)
				return fmt.Errorf("txtfilereader: %s row %d col %d (%q): %w", filePath, rowNum, colIdx, val, err)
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

func (r *Reader) inferSchemaFromFirstFile() ([]columnar.Field, []columnSpec, error) {
	rc, err := openMaybeGzip(r.files[0], r.compress)
	if err != nil {
		return nil, nil, err
	}
	defer rc.Close()

	recReader := newRecordReader(rc, r.fieldDelimiter, r.fileFormat)
	first, err := recReader.Read()
	if errors.Is(err, io.EOF) {
		return []columnar.Field{{Name: "col_0", Type: columnar.TypeString}},
			[]columnSpec{{name: "col_0", index: 0, hasIndex: true, dataType: columnar.TypeString}}, nil
	}
	if err != nil {
		return nil, nil, err
	}

	fields := make([]columnar.Field, len(first))
	cols := make([]columnSpec, len(first))
	for i, v := range first {
		name := fmt.Sprintf("col_%d", i)
		if r.skipHeader {
			cleaned := strings.TrimSpace(strings.TrimPrefix(v, "\ufeff"))
			if cleaned != "" {
				name = cleaned
			}
		}
		fields[i] = columnar.Field{Name: name, Type: columnar.TypeString}
		cols[i] = columnSpec{
			name:     name,
			index:    i,
			hasIndex: true,
			dataType: columnar.TypeString,
		}
	}
	return fields, cols, nil
}

type recordReader interface {
	Read() ([]string, error)
}

func newRecordReader(r io.Reader, delim, fileFormat string) recordReader {
	// Use encoding/csv for single-rune delimiters (like ',' or '|') when csv mode
	// or default delimiter is used so RFC4180 quotes are parsed properly.
	runes := []rune(delim)
	if len(runes) == 1 && (fileFormat == "csv" || delim == ",") {
		cr := csv.NewReader(r)
		cr.Comma = runes[0]
		cr.FieldsPerRecord = -1
		cr.LazyQuotes = true
		return cr
	}
	return &delimLineReader{
		br:    bufio.NewReaderSize(r, 256*1024),
		delim: delim,
	}
}

type delimLineReader struct {
	br    *bufio.Reader
	delim string
}

func (d *delimLineReader) Read() ([]string, error) {
	line, err := d.br.ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if errors.Is(err, io.EOF) && line == "" {
		return nil, io.EOF
	}
	line = strings.TrimRight(line, "\r\n")
	return strings.Split(line, d.delim), nil
}

func openMaybeGzip(path string, compress string) (io.ReadCloser, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	br := bufio.NewReaderSize(f, 256*1024)
	useGzip := compress == "gzip" || compress == "gz" || strings.HasSuffix(strings.ToLower(path), ".gz")
	if !useGzip {
		// Peek gzip magic bytes (0x1f 0x8b) for extensionless gzipped files.
		if hdr, err := br.Peek(2); err == nil && bytes.Equal(hdr, []byte{0x1f, 0x8b}) {
			useGzip = true
		}
	}
	if !useGzip {
		return &bufReadCloser{Reader: br, closer: f}, nil
	}
	gz, err := gzip.NewReader(br)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return &gzipReadCloser{gz: gz, f: f}, nil
}

type bufReadCloser struct {
	io.Reader
	closer io.Closer
}

func (b *bufReadCloser) Close() error {
	return b.closer.Close()
}

type gzipReadCloser struct {
	gz *gzip.Reader
	f  *os.File
}

func (g *gzipReadCloser) Read(p []byte) (int, error) {
	return g.gz.Read(p)
}

func (g *gzipReadCloser) Close() error {
	err1 := g.gz.Close()
	err2 := g.f.Close()
	if err1 != nil {
		return err1
	}
	return err2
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
		// Check literal path first so filenames containing glob metacharacters
		// (e.g., ends_with_]) are handled without glob syntax errors.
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
			info, err := os.Stat(m)
			if err != nil || info.IsDir() {
				continue
			}
			addFile(m)
		}
	}
	sort.Strings(out)
	return out, nil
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

func appendParsedValue(cv *columnar.ColumnVector, raw, dateLayout, nullFormat string, hasNullFormat bool) error {
	if hasNullFormat && raw == nullFormat {
		cv.AppendNull()
		return nil
	}
	if !hasNullFormat && raw == "" && cv.Type != columnar.TypeString && cv.Type != columnar.TypeBytes {
		cv.AppendNull()
		return nil
	}

	switch cv.Type {
	case columnar.TypeString:
		cv.AppendString(raw)
	case columnar.TypeBytes:
		cv.AppendBytes([]byte(raw))
	case columnar.TypeLong:
		v, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
		if err != nil {
			return err
		}
		cv.AppendInt64(v)
	case columnar.TypeDouble:
		v, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
		if err != nil {
			return err
		}
		cv.AppendFloat64(v)
	case columnar.TypeBool:
		v, err := parseBool(raw)
		if err != nil {
			return err
		}
		cv.AppendBool(v)
	case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		us, err := parseTimeMicros(strings.TrimSpace(raw), dateLayout)
		if err != nil {
			return err
		}
		cv.AppendInt64(us)
	default:
		cv.AppendString(raw)
	}
	return nil
}

func parseBool(s string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "true", "1", "t", "y", "yes":
		return true, nil
	case "false", "0", "f", "n", "no":
		return false, nil
	default:
		return strconv.ParseBool(strings.TrimSpace(s))
	}
}

func parseTimeMicros(s, layout string) (int64, error) {
	if layout != "" {
		if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
			return t.UTC().UnixMicro(), nil
		}
	}
	layouts := []string{
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02",
		"2006-1-2 15:4:5",
		"2006-1-2",
		"2006/01/02 15:04:05",
		"2006/01/02",
		"20060102",
		time.RFC3339Nano,
		time.RFC3339,
	}
	for _, l := range layouts {
		if t, err := time.ParseInLocation(l, s, time.UTC); err == nil {
			return t.UTC().UnixMicro(), nil
		}
	}
	return 0, fmt.Errorf("unsupported date/time value %q", s)
}

func javaDateFormatToGo(fmtStr string) string {
	switch strings.TrimSpace(fmtStr) {
	case "":
		return ""
	case "yyyy-MM-dd HH:mm:ss":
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
