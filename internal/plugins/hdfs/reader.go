package hdfsplugin

import (
	"bufio"
	"bytes"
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
	"github.com/wgzhao/addax/internal/fileformat"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterReader("hdfsreader", func() spi.Reader {
		return &Reader{}
	})
}

type readerRawParam struct {
	DefaultFS                string            `json:"defaultFS"`
	HdfsSitePath             string            `json:"hdfsSitePath"`
	HadoopConfig             map[string]string `json:"hadoopConfig"`
	Username                 string            `json:"username"`
	HadoopUser               string            `json:"hadoopUser"`
	HaveKerberos             config.FlexBool   `json:"haveKerberos"`
	KerberosKeytabFilePath   string            `json:"kerberosKeytabFilePath"`
	KerberosPrincipal        string            `json:"kerberosPrincipal"`
	KerberosKrb5ConfPath     string            `json:"kerberosKrb5ConfPath"`
	KerberosServicePrincipal string            `json:"kerberosServicePrincipal"`
	KerberosCCachePath       string            `json:"kerberosCCachePath"`
	Path                     json.RawMessage   `json:"path"`
	FileType                 string            `json:"fileType"`
	FieldDelimiter           string            `json:"fieldDelimiter"`
	SkipHeader               config.FlexBool   `json:"skipHeader"`
	NullFormat               *string           `json:"nullFormat"`
	Compress                 string            `json:"compress"`
	DateFormat               string            `json:"dateFormat"`
	Column                   []json.RawMessage `json:"column"`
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
	connCfg        hdfsConnConfig
	openFS         func(hdfsConnConfig) (hdfsFS, error)
	fs             hdfsFS
	rawPaths       []string
	files          []string
	fileType       string
	fieldDelimiter string
	skipHeader     bool
	nullFormat     string
	hasNullFormat  bool
	compress       string
	columns        []columnSpec
	schema         *columnar.Schema
}

func (r *Reader) Init(raw json.RawMessage) error {
	var p readerRawParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse hdfsreader parameter: %w", err)
	}
	user := p.Username
	if user == "" {
		user = p.HadoopUser
	}
	cfg, err := parseHDFSConfig(p.DefaultFS, user, p.HdfsSitePath, p.HadoopConfig)
	if err != nil {
		return fmt.Errorf("hdfsreader: %w", err)
	}
	if p.HaveKerberos.Bool() {
		cfg.Kerberos.Enabled = true
		cfg.Kerberos.KeytabPath = p.KerberosKeytabFilePath
		cfg.Kerberos.Principal = p.KerberosPrincipal
		cfg.Kerberos.Krb5ConfPath = p.KerberosKrb5ConfPath
		cfg.Kerberos.CCachePath = p.KerberosCCachePath
		if strings.TrimSpace(p.KerberosServicePrincipal) != "" {
			cfg.Kerberos.ServicePrincipal = resolveServicePrincipal(p.KerberosServicePrincipal, nil)
		}
		if err := cfg.Kerberos.validate(); err != nil {
			return fmt.Errorf("hdfsreader: %w", err)
		}
	}
	r.connCfg = cfg
	if r.openFS == nil {
		r.openFS = openHDFS
	}

	ft, err := validateFileType(p.FileType)
	if err != nil {
		return fmt.Errorf("hdfsreader: %w", err)
	}
	r.fileType = ft

	rawPaths, err := parseStringOrSlice(p.Path)
	if err != nil {
		return fmt.Errorf("hdfsreader: parse path: %w", err)
	}
	if len(rawPaths) == 0 {
		return fmt.Errorf("hdfsreader: path is required")
	}
	r.rawPaths = rawPaths

	r.fieldDelimiter = p.FieldDelimiter
	if r.fieldDelimiter == "" {
		r.fieldDelimiter = ","
	}
	r.skipHeader = p.SkipHeader.Bool()
	if p.NullFormat != nil {
		r.nullFormat = *p.NullFormat
		r.hasNullFormat = true
	}
	normComp, err := fileformat.NormalizeCompress(p.Compress)
	if err != nil {
		return fmt.Errorf("hdfsreader: %w", err)
	}
	r.compress = normComp

	cols, wildcard, err := parseReadColumns(p.Column, javaDateFormatToGo(p.DateFormat))
	if err != nil {
		return fmt.Errorf("hdfsreader: %w", err)
	}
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

	fs, err := r.ensureFS()
	if err != nil {
		return fmt.Errorf("hdfsreader: %w", err)
	}
	files, err := resolveHDFSFiles(fs, r.connCfg.IsLocal, r.rawPaths)
	if err != nil {
		return fmt.Errorf("hdfsreader: resolve path: %w", err)
	}
	if len(files) == 0 {
		return fmt.Errorf("hdfsreader: no files matched %v", r.rawPaths)
	}
	r.files = files

	fields, inferred, err := r.inferSchema(fs, files[0])
	if err != nil {
		return fmt.Errorf("hdfsreader: infer schema: %w", err)
	}
	r.columns = inferred
	r.schema = &columnar.Schema{Fields: fields}
	return nil
}

func (r *Reader) ensureFS() (hdfsFS, error) {
	if r.fs != nil {
		return r.fs, nil
	}
	fs, err := r.openFS(r.connCfg)
	if err != nil {
		return nil, err
	}
	r.fs = fs
	return fs, nil
}

func (r *Reader) Schema() *columnar.Schema {
	return r.schema
}

func (r *Reader) Plan(_ int) ([]spi.Split, error) {
	if len(r.files) == 0 {
		fs, err := r.ensureFS()
		if err != nil {
			return nil, fmt.Errorf("hdfsreader: %w", err)
		}
		files, err := resolveHDFSFiles(fs, r.connCfg.IsLocal, r.rawPaths)
		if err != nil {
			return nil, fmt.Errorf("hdfsreader: resolve path: %w", err)
		}
		if len(files) == 0 {
			return nil, fmt.Errorf("hdfsreader: no files matched %v", r.rawPaths)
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
		return fmt.Errorf("hdfsreader: decode split payload: %w", err)
	}
	fs, err := r.ensureFS()
	if err != nil {
		return fmt.Errorf("hdfsreader: %w", err)
	}
	rawStream, err := fs.Open(pl.Path)
	if err != nil {
		return fmt.Errorf("hdfsreader: open %s: %w", pl.Path, err)
	}
	defer rawStream.Close()

	if r.fileType == "PARQUET" || r.fileType == "ORC" {
		data, err := io.ReadAll(rawStream)
		if err != nil {
			return fmt.Errorf("hdfsreader: read %s: %w", pl.Path, err)
		}
		ra := bytes.NewReader(data)
		if r.fileType == "PARQUET" {
			return fileformat.ReadParquet(ctx, ra, int64(len(data)), sp.ID, r.schema, pool, sink)
		}
		return fileformat.ReadORC(ctx, ra, int64(len(data)), sp.ID, r.schema, pool, sink)
	}

	rc, err := wrapMaybeGzip(rawStream, pl.Path, r.compress)
	if err != nil {
		return fmt.Errorf("hdfsreader: wrap stream %s: %w", pl.Path, err)
	}
	defer rc.Close()

	recReader := newRecordReader(rc, r.fieldDelimiter, r.fileType)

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
			return fmt.Errorf("hdfsreader: read header %s: %w", pl.Path, err)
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
				return fmt.Errorf("hdfsreader: column %q not found in header of %s", c.name, pl.Path)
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
			return fmt.Errorf("hdfsreader: read %s row %d: %w", pl.Path, rowNum+1, err)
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
					return fmt.Errorf("hdfsreader: constant col %d: %w", colIdx, err)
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
				return fmt.Errorf("hdfsreader: %s row %d col %d: %w", pl.Path, rowNum, colIdx, err)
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
	if r.fs != nil {
		err := r.fs.Close()
		r.fs = nil
		return err
	}
	return nil
}

func resolveHDFSFiles(fs hdfsFS, isLocal bool, patterns []string) ([]string, error) {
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
			infos, err := fs.ReadDir(dir)
			if err != nil {
				return nil, fmt.Errorf("list %s: %w", dir, err)
			}
			for _, info := range infos {
				if info.IsDir() || strings.HasPrefix(info.Name(), ".") || strings.HasPrefix(info.Name(), "_") {
					continue
				}
				matched, err := path.Match(basePat, info.Name())
				if err != nil {
					return nil, fmt.Errorf("invalid pattern %q: %w", pat, err)
				}
				if matched {
					addFile(joinHDFSPath(isLocal, dir, info.Name()))
				}
			}
			continue
		}

		info, err := fs.Stat(pat)
		if err != nil {
			return nil, fmt.Errorf("stat %s: %w", pat, err)
		}
		if info.IsDir() {
			infos, err := fs.ReadDir(pat)
			if err != nil {
				return nil, fmt.Errorf("list %s: %w", pat, err)
			}
			for _, e := range infos {
				if !e.IsDir() && !strings.HasPrefix(e.Name(), ".") && !strings.HasPrefix(e.Name(), "_") {
					addFile(joinHDFSPath(isLocal, pat, e.Name()))
				}
			}
		} else {
			addFile(pat)
		}
	}
	sort.Strings(out)
	return out, nil
}

func (r *Reader) inferSchema(fs hdfsFS, filePath string) ([]columnar.Field, []columnSpec, error) {
	rawStream, err := fs.Open(filePath)
	if err != nil {
		return nil, nil, err
	}
	defer rawStream.Close()

	if r.fileType == "PARQUET" || r.fileType == "ORC" {
		data, err := io.ReadAll(rawStream)
		if err != nil {
			return nil, nil, err
		}
		var schema *columnar.Schema
		if r.fileType == "PARQUET" {
			schema, err = fileformat.InferParquetSchema(bytes.NewReader(data), int64(len(data)))
		} else {
			schema, err = fileformat.InferORCSchema(bytes.NewReader(data), int64(len(data)))
		}
		if err != nil {
			return nil, nil, err
		}
		cols := make([]columnSpec, len(schema.Fields))
		for i, f := range schema.Fields {
			cols[i] = columnSpec{name: f.Name, index: i, hasIndex: true, dataType: f.Type}
		}
		return schema.Fields, cols, nil
	}

	rc, err := wrapMaybeGzip(rawStream, filePath, r.compress)
	if err != nil {
		return nil, nil, err
	}
	defer rc.Close()

	recReader := newRecordReader(rc, r.fieldDelimiter, r.fileType)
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

func newRecordReader(r io.Reader, delim, fileType string) recordReader {
	runes := []rune(delim)
	if len(runes) == 1 && (fileType == "CSV" || delim == ",") {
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

func wrapMaybeGzip(r io.Reader, filePath, compress string) (io.ReadCloser, error) {
	br := bufio.NewReaderSize(r, 256*1024)
	codec := fileformat.DetectCompressFromPath(compress, filePath)
	if codec == "" {
		if hdr, err := br.Peek(2); err == nil && bytes.Equal(hdr, []byte{0x1f, 0x8b}) {
			codec = "gzip"
		}
	}
	return fileformat.WrapReader(io.NopCloser(br), codec, filePath)
}
