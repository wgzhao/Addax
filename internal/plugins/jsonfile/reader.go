package jsonfile

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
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
	spi.RegisterReader("jsonfilereader", func() spi.Reader {
		return &Reader{}
	})
}

type readerRawParam struct {
	Path       json.RawMessage   `json:"path"`
	SingleLine *bool             `json:"singleLine"`
	Encoding   string            `json:"encoding"`
	Compress   string            `json:"compress"`
	NullFormat *string           `json:"nullFormat"`
	DateFormat string            `json:"dateFormat"`
	Column     []json.RawMessage `json:"column"`
}

type rawColumn struct {
	Index      string          `json:"index"`
	Name       string          `json:"name"`
	Type       string          `json:"type"`
	Value      json.RawMessage `json:"value"`
	Format     string          `json:"format"`
	DateFormat string          `json:"dateFormat"`
}

type columnSpec struct {
	name       string
	path       string // e.g. "$.user.name" or "$.items[*].id"
	isConst    bool
	constNull  bool
	constVal   any
	dataType   columnar.DataType
	dateLayout string
}

type splitPayload struct {
	Path string `json:"path"`
}

type Reader struct {
	files         []string
	singleLine    bool
	compress      string
	nullFormat    string
	hasNullFormat bool
	wildcard      bool
	columns       []columnSpec
	schema        *columnar.Schema
}

func (r *Reader) Init(raw json.RawMessage) error {
	var p readerRawParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse jsonfilereader parameter: %w", err)
	}
	rawPaths, err := parseStringOrSlice(p.Path)
	if err != nil {
		return fmt.Errorf("jsonfilereader: parse path: %w", err)
	}
	if len(rawPaths) == 0 {
		return fmt.Errorf("jsonfilereader: path is required")
	}
	files, err := resolveFiles(rawPaths)
	if err != nil {
		return fmt.Errorf("jsonfilereader: resolve path: %w", err)
	}
	if len(files) == 0 {
		return fmt.Errorf("jsonfilereader: no files matched path %v", rawPaths)
	}
	r.files = files

	if p.SingleLine != nil {
		r.singleLine = *p.SingleLine
	} else {
		r.singleLine = true
	}
	r.compress = strings.ToLower(strings.TrimSpace(p.Compress))
	if r.compress != "" && r.compress != "gzip" && r.compress != "gz" {
		return fmt.Errorf("jsonfilereader: unsupported compress %q (supported: gzip/gz)", p.Compress)
	}
	if p.NullFormat != nil {
		r.nullFormat = *p.NullFormat
		r.hasNullFormat = true
	}

	defaultDateLayout := javaDateFormatToGo(p.DateFormat)
	cols, wildcard, err := parseColumns(p.Column, defaultDateLayout)
	if err != nil {
		return fmt.Errorf("jsonfilereader: %w", err)
	}
	r.wildcard = wildcard
	if wildcard {
		fields, inferred, err := r.inferSchemaFromFirstFile()
		if err != nil {
			return fmt.Errorf("jsonfilereader: infer schema: %w", err)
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
			name = pathLeafName(c.path, i)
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
		return fmt.Errorf("jsonfilereader: decode split payload: %w", err)
	}

	rc, err := openMaybeGzip(pl.Path, r.compress)
	if err != nil {
		return fmt.Errorf("jsonfilereader: open %s: %w", pl.Path, err)
	}
	defer rc.Close()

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

	emitRecord := func(doc any, useSuffixPaths []string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if batch == nil {
			var err error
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
				} else if err := appendAnyValue(cv, spec.constVal, spec.dateLayout, r.nullFormat, r.hasNullFormat); err != nil {
					return fmt.Errorf("constant col %d: %w", colIdx, err)
				}
				continue
			}
			p := spec.path
			if useSuffixPaths != nil {
				p = useSuffixPaths[colIdx]
			}
			val, ok := evalJSONPath(doc, p)
			if !ok || val == nil {
				cv.AppendNull()
				continue
			}
			if err := appendAnyValue(cv, val, spec.dateLayout, r.nullFormat, r.hasNullFormat); err != nil {
				return fmt.Errorf("col %d (%s): %w", colIdx, spec.path, err)
			}
		}
		batch.NumRows++
		if batch.NumRows >= batchSize {
			return flush()
		}
		return nil
	}

	if r.singleLine {
		br := bufio.NewReaderSize(rc, 256*1024)
		lineNo := 0
		for {
			line, err := br.ReadBytes('\n')
			if err != nil && !errors.Is(err, io.EOF) {
				if batch != nil {
					pool.Release(batch)
				}
				return fmt.Errorf("jsonfilereader: read %s: %w", pl.Path, err)
			}
			trimmed := bytes.TrimSpace(line)
			if len(trimmed) > 0 {
				lineNo++
				var doc any
				dec := json.NewDecoder(bytes.NewReader(trimmed))
				dec.UseNumber()
				if uerr := dec.Decode(&doc); uerr != nil {
					if batch != nil {
						pool.Release(batch)
					}
					return fmt.Errorf("jsonfilereader: parse %s line %d: %w", pl.Path, lineNo, uerr)
				}
				if eerr := emitRecord(doc, nil); eerr != nil {
					if batch != nil {
						pool.Release(batch)
					}
					return fmt.Errorf("jsonfilereader: %s line %d: %w", pl.Path, lineNo, eerr)
				}
			}
			if errors.Is(err, io.EOF) {
				break
			}
		}
		return flush()
	}

	// Multi-line JSON document or JSON array.
	data, err := io.ReadAll(rc)
	if err != nil {
		return fmt.Errorf("jsonfilereader: read %s: %w", pl.Path, err)
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return nil
	}
	var root any
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	if err := dec.Decode(&root); err != nil {
		return fmt.Errorf("jsonfilereader: parse %s: %w", pl.Path, err)
	}

	// Check if any column uses an array-expansion path such as "$.items[*].id".
	arrayPrefix, suffixPaths := detectArrayExpansion(r.columns)
	if arrayPrefix != "" {
		arrVal, ok := evalJSONPath(root, arrayPrefix)
		if !ok || arrVal == nil {
			return nil
		}
		items, ok := arrVal.([]any)
		if !ok {
			return fmt.Errorf("jsonfilereader: %s path %q is not an array", pl.Path, arrayPrefix)
		}
		for i, item := range items {
			if err := emitRecord(item, suffixPaths); err != nil {
				if batch != nil {
					pool.Release(batch)
				}
				return fmt.Errorf("jsonfilereader: %s item[%d]: %w", pl.Path, i, err)
			}
		}
		return flush()
	}

	// If root itself is a JSON array, emit each element as a row.
	if items, ok := root.([]any); ok {
		for i, item := range items {
			if err := emitRecord(item, nil); err != nil {
				if batch != nil {
					pool.Release(batch)
				}
				return fmt.Errorf("jsonfilereader: %s element[%d]: %w", pl.Path, i, err)
			}
		}
		return flush()
	}

	if err := emitRecord(root, nil); err != nil {
		if batch != nil {
			pool.Release(batch)
		}
		return fmt.Errorf("jsonfilereader: %s: %w", pl.Path, err)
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

	var sample map[string]any
	if r.singleLine {
		br := bufio.NewReader(rc)
		for {
			line, err := br.ReadBytes('\n')
			trimmed := bytes.TrimSpace(line)
			if len(trimmed) > 0 {
				dec := json.NewDecoder(bytes.NewReader(trimmed))
				dec.UseNumber()
				_ = dec.Decode(&sample)
				break
			}
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return nil, nil, err
			}
		}
	} else {
		data, err := io.ReadAll(rc)
		if err != nil {
			return nil, nil, err
		}
		trimmed := bytes.TrimSpace(data)
		if len(trimmed) > 0 {
			var root any
			dec := json.NewDecoder(bytes.NewReader(trimmed))
			dec.UseNumber()
			if err := dec.Decode(&root); err != nil {
				return nil, nil, err
			}
			switch v := root.(type) {
			case []any:
				if len(v) > 0 {
					sample, _ = v[0].(map[string]any)
				}
			case map[string]any:
				sample = v
			}
		}
	}

	if len(sample) == 0 {
		return []columnar.Field{{Name: "col_0", Type: columnar.TypeString}},
			[]columnSpec{{name: "col_0", path: "$", dataType: columnar.TypeString}}, nil
	}

	keys := make([]string, 0, len(sample))
	for k := range sample {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	fields := make([]columnar.Field, len(keys))
	cols := make([]columnSpec, len(keys))
	for i, k := range keys {
		fields[i] = columnar.Field{Name: k, Type: columnar.TypeString}
		cols[i] = columnSpec{name: k, path: "$." + k, dataType: columnar.TypeString}
	}
	return fields, cols, nil
}

func detectArrayExpansion(cols []columnSpec) (string, []string) {
	var prefix string
	for _, c := range cols {
		if c.isConst {
			continue
		}
		if idx := strings.Index(c.path, "[*]"); idx >= 0 {
			prefix = c.path[:idx]
			break
		}
	}
	if prefix == "" {
		return "", nil
	}
	suffixes := make([]string, len(cols))
	marker := prefix + "[*]"
	for i, c := range cols {
		if c.isConst {
			continue
		}
		if strings.HasPrefix(c.path, marker) {
			rest := strings.TrimPrefix(c.path, marker)
			if rest == "" {
				suffixes[i] = "$"
			} else if strings.HasPrefix(rest, ".") {
				suffixes[i] = "$" + rest
			} else {
				suffixes[i] = "$." + rest
			}
		} else {
			suffixes[i] = c.path
		}
	}
	return prefix, suffixes
}

// evalJSONPath evaluates simple JSONPath expressions such as "$", "$.id",
// "$.user.name", "$.arr[0].label", or bare field names like "id".
func evalJSONPath(doc any, path string) (any, bool) {
	p := strings.TrimSpace(path)
	if p == "" || p == "$" {
		return doc, true
	}
	p = strings.TrimPrefix(p, "$")
	p = strings.TrimPrefix(p, ".")
	if p == "" {
		return doc, true
	}

	cur := doc
	parts := strings.Split(p, ".")
	for _, part := range parts {
		if cur == nil {
			return nil, false
		}
		// Handle optional array indexing like "items[0]" or "[0]".
		key := part
		var idxList []int
		for strings.Contains(key, "[") && strings.HasSuffix(key, "]") {
			open := strings.IndexByte(key, '[')
			closeIdx := strings.IndexByte(key[open:], ']')
			if closeIdx < 0 {
				break
			}
			idxStr := key[open+1 : open+closeIdx]
			idx, err := strconv.Atoi(idxStr)
			if err != nil {
				return nil, false
			}
			idxList = append(idxList, idx)
			key = key[:open] + key[open+closeIdx+1:]
		}
		if key != "" {
			m, ok := cur.(map[string]any)
			if !ok {
				return nil, false
			}
			v, exists := m[key]
			if !exists {
				return nil, false
			}
			cur = v
		}
		for _, idx := range idxList {
			arr, ok := cur.([]any)
			if !ok || idx < 0 || idx >= len(arr) {
				return nil, false
			}
			cur = arr[idx]
		}
	}
	return cur, true
}

func appendAnyValue(cv *columnar.ColumnVector, val any, dateLayout, nullFormat string, hasNullFormat bool) error {
	if val == nil {
		cv.AppendNull()
		return nil
	}
	if s, ok := val.(string); ok && hasNullFormat && s == nullFormat {
		cv.AppendNull()
		return nil
	}

	switch cv.Type {
	case columnar.TypeString:
		switch v := val.(type) {
		case string:
			cv.AppendString(v)
		case json.Number:
			cv.AppendString(v.String())
		case bool:
			cv.AppendString(strconv.FormatBool(v))
		case float64:
			cv.AppendString(strconv.FormatFloat(v, 'f', -1, 64))
		default:
			b, err := json.Marshal(v)
			if err != nil {
				return err
			}
			cv.AppendString(string(b))
		}
	case columnar.TypeBytes:
		switch v := val.(type) {
		case string:
			cv.AppendBytes([]byte(v))
		default:
			b, err := json.Marshal(v)
			if err != nil {
				return err
			}
			cv.AppendBytes(b)
		}
	case columnar.TypeLong:
		switch v := val.(type) {
		case json.Number:
			if i, err := v.Int64(); err == nil {
				cv.AppendInt64(i)
				return nil
			}
			f, err := v.Float64()
			if err != nil {
				return err
			}
			cv.AppendInt64(int64(f))
		case float64:
			cv.AppendInt64(int64(v))
		case int64:
			cv.AppendInt64(v)
		case string:
			if strings.TrimSpace(v) == "" {
				cv.AppendNull()
				return nil
			}
			i, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			if err != nil {
				return err
			}
			cv.AppendInt64(i)
		default:
			return fmt.Errorf("cannot convert %T to long", val)
		}
	case columnar.TypeDouble:
		switch v := val.(type) {
		case json.Number:
			f, err := v.Float64()
			if err != nil {
				return err
			}
			cv.AppendFloat64(f)
		case float64:
			cv.AppendFloat64(v)
		case int64:
			cv.AppendFloat64(float64(v))
		case string:
			if strings.TrimSpace(v) == "" {
				cv.AppendNull()
				return nil
			}
			f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
			if err != nil {
				return err
			}
			cv.AppendFloat64(f)
		default:
			return fmt.Errorf("cannot convert %T to double", val)
		}
	case columnar.TypeBool:
		switch v := val.(type) {
		case bool:
			cv.AppendBool(v)
		case string:
			if strings.TrimSpace(v) == "" {
				cv.AppendNull()
				return nil
			}
			b, err := strconv.ParseBool(strings.TrimSpace(v))
			if err != nil {
				return err
			}
			cv.AppendBool(b)
		case json.Number:
			i, err := v.Int64()
			if err != nil {
				return err
			}
			cv.AppendBool(i != 0)
		default:
			return fmt.Errorf("cannot convert %T to bool", val)
		}
	case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		switch v := val.(type) {
		case string:
			if strings.TrimSpace(v) == "" {
				cv.AppendNull()
				return nil
			}
			us, err := parseTimeMicros(strings.TrimSpace(v), dateLayout)
			if err != nil {
				return err
			}
			cv.AppendInt64(us)
		case json.Number:
			ms, err := v.Int64()
			if err != nil {
				return err
			}
			cv.AppendInt64(ms * 1000)
		default:
			return fmt.Errorf("cannot convert %T to date/timestamp", val)
		}
	}
	return nil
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
			// Support shorthand string column list like ["$.id", "$.name"].
			var pathStr string
			if serr := json.Unmarshal(raw, &pathStr); serr == nil {
				cols = append(cols, columnSpec{
					name:       pathLeafName(pathStr, i),
					path:       pathStr,
					dataType:   columnar.TypeString,
					dateLayout: defaultDateLayout,
				})
				continue
			}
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
			path:       rc.Index,
			dataType:   dt,
			dateLayout: dateLayout,
		}
		if spec.path == "" && spec.name != "" {
			spec.path = "$." + spec.name
		}
		if len(bytes.TrimSpace(rc.Value)) > 0 {
			spec.isConst = true
			if bytes.Equal(bytes.TrimSpace(rc.Value), []byte("null")) {
				spec.constNull = true
			} else {
				var v any
				dec := json.NewDecoder(bytes.NewReader(rc.Value))
				dec.UseNumber()
				if err := dec.Decode(&v); err != nil {
					return nil, false, fmt.Errorf("column[%d] value: %w", i, err)
				}
				spec.constVal = v
			}
		}
		cols = append(cols, spec)
	}
	return cols, false, nil
}

func pathLeafName(p string, idx int) string {
	trimmed := strings.TrimSpace(strings.TrimPrefix(p, "$"))
	trimmed = strings.TrimPrefix(trimmed, ".")
	if trimmed == "" {
		return fmt.Sprintf("col_%d", idx)
	}
	parts := strings.Split(trimmed, ".")
	last := parts[len(parts)-1]
	if br := strings.IndexByte(last, '['); br > 0 {
		last = last[:br]
	}
	if last == "" {
		return fmt.Sprintf("col_%d", idx)
	}
	return last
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
	layouts := []string{
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02",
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

func openMaybeGzip(path string, compress string) (io.ReadCloser, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	br := bufio.NewReaderSize(f, 256*1024)
	useGzip := compress == "gzip" || compress == "gz" || strings.HasSuffix(strings.ToLower(path), ".gz")
	if !useGzip {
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

func (b *bufReadCloser) Close() error { return b.closer.Close() }

type gzipReadCloser struct {
	gz *gzip.Reader
	f  *os.File
}

func (g *gzipReadCloser) Read(p []byte) (int, error) { return g.gz.Read(p) }
func (g *gzipReadCloser) Close() error {
	e1 := g.gz.Close()
	e2 := g.f.Close()
	if e1 != nil {
		return e1
	}
	return e2
}
