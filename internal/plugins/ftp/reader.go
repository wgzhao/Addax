package ftpplugin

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
	"path"
	"sort"
	"strings"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/config"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterReader("ftpreader", func() spi.Reader {
		return &Reader{}
	})
}

type readerRawParam struct {
	Protocol       string            `json:"protocol"`
	Host           string            `json:"host"`
	Port           json.RawMessage   `json:"port"`
	Username       string            `json:"username"`
	Password       string            `json:"password"`
	PrivateKeyPath string            `json:"privateKeyPath"`
	Timeout        int               `json:"timeout"`
	Path           json.RawMessage   `json:"path"`
	FieldDelimiter string            `json:"fieldDelimiter"`
	FileFormat     string            `json:"fileFormat"`
	SkipHeader     config.FlexBool   `json:"skipHeader"`
	NullFormat     *string           `json:"nullFormat"`
	Compress       string            `json:"compress"`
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
	connCfg        connConfig
	dial           func(connConfig) (remoteFS, error)
	rawPaths       []string
	files          []string
	fieldDelimiter string
	fileFormat     string
	skipHeader     bool
	nullFormat     string
	hasNullFormat  bool
	compress       string
	wildcard       bool
	columns        []columnSpec
	schema         *columnar.Schema
}

func (r *Reader) Init(raw json.RawMessage) error {
	var p readerRawParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse ftpreader parameter: %w", err)
	}
	cfg, err := parseConnConfig(p.Protocol, p.Host, p.Port, p.Username, p.Password, p.PrivateKeyPath, p.Timeout)
	if err != nil {
		return fmt.Errorf("ftpreader: %w", err)
	}
	r.connCfg = cfg
	if r.dial == nil {
		r.dial = dialRemoteFS
	}

	rawPaths, err := parseStringOrSlice(p.Path)
	if err != nil {
		return fmt.Errorf("ftpreader: parse path: %w", err)
	}
	if len(rawPaths) == 0 {
		return fmt.Errorf("ftpreader: path is required")
	}
	r.rawPaths = rawPaths

	r.fieldDelimiter = p.FieldDelimiter
	if r.fieldDelimiter == "" {
		r.fieldDelimiter = ","
	}
	r.fileFormat = strings.ToLower(strings.TrimSpace(p.FileFormat))
	r.skipHeader = p.SkipHeader.Bool()
	if p.NullFormat != nil {
		r.nullFormat = *p.NullFormat
		r.hasNullFormat = true
	}
	r.compress = strings.ToLower(strings.TrimSpace(p.Compress))
	if r.compress != "" && r.compress != "gzip" && r.compress != "gz" {
		return fmt.Errorf("ftpreader: unsupported compress %q (supported: gzip/gz)", p.Compress)
	}

	cols, wildcard, err := parseReadColumns(p.Column, javaDateFormatToGo(p.DateFormat))
	if err != nil {
		return fmt.Errorf("ftpreader: %w", err)
	}
	r.wildcard = wildcard
	if !wildcard {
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

	// Wildcard schema requires connecting to peek the first matched file.
	fs, err := r.dial(r.connCfg)
	if err != nil {
		return fmt.Errorf("ftpreader: connect: %w", err)
	}
	defer fs.Close()

	files, err := resolveRemoteFiles(fs, r.rawPaths)
	if err != nil {
		return fmt.Errorf("ftpreader: resolve path: %w", err)
	}
	if len(files) == 0 {
		return fmt.Errorf("ftpreader: no files matched %v", r.rawPaths)
	}
	r.files = files
	fields, inferred, err := r.inferSchema(fs, files[0])
	if err != nil {
		return fmt.Errorf("ftpreader: infer schema: %w", err)
	}
	r.columns = inferred
	r.schema = &columnar.Schema{Fields: fields}
	return nil
}

func (r *Reader) Schema() *columnar.Schema {
	return r.schema
}

func (r *Reader) Plan(_ int) ([]spi.Split, error) {
	if len(r.files) == 0 {
		fs, err := r.dial(r.connCfg)
		if err != nil {
			return nil, fmt.Errorf("ftpreader: connect: %w", err)
		}
		defer fs.Close()
		files, err := resolveRemoteFiles(fs, r.rawPaths)
		if err != nil {
			return nil, fmt.Errorf("ftpreader: resolve path: %w", err)
		}
		if len(files) == 0 {
			return nil, fmt.Errorf("ftpreader: no files matched %v", r.rawPaths)
		}
		r.files = files
	}

	splits := make([]spi.Split, 0, len(r.files))
	for i, f := range r.files {
		payload, err := json.Marshal(splitPayload{Path: f})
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
		return fmt.Errorf("ftpreader: decode split payload: %w", err)
	}

	fs, err := r.dial(r.connCfg)
	if err != nil {
		return fmt.Errorf("ftpreader: connect: %w", err)
	}
	defer fs.Close()

	rawStream, err := fs.Open(pl.Path)
	if err != nil {
		return fmt.Errorf("ftpreader: open %s: %w", pl.Path, err)
	}
	defer rawStream.Close()

	rc, err := wrapMaybeGzip(rawStream, pl.Path, r.compress)
	if err != nil {
		return fmt.Errorf("ftpreader: wrap stream %s: %w", pl.Path, err)
	}
	defer rc.Close()

	recReader := newRecordReader(rc, r.fieldDelimiter, r.fileFormat)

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
			return fmt.Errorf("ftpreader: read header %s: %w", pl.Path, err)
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
				return fmt.Errorf("ftpreader: column %q not found in header of %s", c.name, pl.Path)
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
			return fmt.Errorf("ftpreader: read %s row %d: %w", pl.Path, rowNum+1, err)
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
					return fmt.Errorf("ftpreader: constant col %d: %w", colIdx, err)
				}
				continue
			}
			srcIdx := colIndices[colIdx]
			if srcIdx < 0 || srcIdx >= len(rec) {
				cv.AppendNull()
				continue
			}
			if err := appendParsedValue(cv, rec[srcIdx], spec.dateLayout, r.nullFormat, r.hasNullFormat); err != nil {
				pool.Release(batch)
				return fmt.Errorf("ftpreader: %s row %d col %d: %w", pl.Path, rowNum, colIdx, err)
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

func resolveRemoteFiles(fs remoteFS, patterns []string) ([]string, error) {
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
		if strings.ContainsAny(pat, "*?[") {
			dir := path.Dir(pat)
			basePat := path.Base(pat)
			entries, err := fs.List(dir)
			if err != nil {
				return nil, fmt.Errorf("list %s: %w", dir, err)
			}
			for _, e := range entries {
				if e.IsDir {
					continue
				}
				matched, err := path.Match(basePat, e.Name)
				if err != nil {
					return nil, fmt.Errorf("invalid pattern %q: %w", pat, err)
				}
				if matched {
					addFile(path.Join(dir, e.Name))
				}
			}
			continue
		}

		isDir, exists, err := fs.Stat(pat)
		if err != nil {
			return nil, fmt.Errorf("stat %s: %w", pat, err)
		}
		if !exists {
			return nil, fmt.Errorf("remote path %q does not exist", pat)
		}
		if isDir {
			entries, err := fs.List(pat)
			if err != nil {
				return nil, fmt.Errorf("list %s: %w", pat, err)
			}
			for _, e := range entries {
				if !e.IsDir && !strings.HasPrefix(e.Name, ".") {
					addFile(path.Join(pat, e.Name))
				}
			}
		} else {
			addFile(pat)
		}
	}
	sort.Strings(out)
	return out, nil
}

func (r *Reader) inferSchema(fs remoteFS, remotePath string) ([]columnar.Field, []columnSpec, error) {
	rawStream, err := fs.Open(remotePath)
	if err != nil {
		return nil, nil, err
	}
	defer rawStream.Close()

	rc, err := wrapMaybeGzip(rawStream, remotePath, r.compress)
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
		if r.skipHeader && strings.TrimSpace(v) != "" {
			name = strings.TrimSpace(strings.TrimPrefix(v, "\ufeff"))
		}
		fields[i] = columnar.Field{Name: name, Type: columnar.TypeString}
		cols[i] = columnSpec{name: name, index: i, hasIndex: true, dataType: columnar.TypeString}
	}
	return fields, cols, nil
}

func parseReadColumns(rawCols []json.RawMessage, defaultDateLayout string) ([]columnSpec, bool, error) {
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

type recordReader interface {
	Read() ([]string, error)
}

func newRecordReader(r io.Reader, delim, fileFormat string) recordReader {
	runes := []rune(delim)
	if len(runes) == 1 && (fileFormat == "csv" || delim == ",") {
		cr := csv.NewReader(r)
		cr.Comma = runes[0]
		cr.FieldsPerRecord = -1
		cr.LazyQuotes = true
		return cr
	}
	return &delimLineReader{br: bufio.NewReaderSize(r, 256*1024), delim: delim}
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

func wrapMaybeGzip(r io.Reader, remotePath, compress string) (io.ReadCloser, error) {
	br := bufio.NewReaderSize(r, 256*1024)
	useGzip := compress == "gzip" || compress == "gz" || strings.HasSuffix(strings.ToLower(remotePath), ".gz")
	if !useGzip {
		if hdr, err := br.Peek(2); err == nil && bytes.Equal(hdr, []byte{0x1f, 0x8b}) {
			useGzip = true
		}
	}
	if !useGzip {
		return io.NopCloser(br), nil
	}
	return gzip.NewReader(br)
}
