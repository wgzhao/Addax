package s3plugin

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

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterReader("s3reader", func() spi.Reader {
		return &Reader{}
	})
}

type readerRawParam struct {
	Endpoint               string            `json:"endpoint"`
	Region                 string            `json:"region"`
	AccessID               string            `json:"accessId"`
	AccessKeyID            string            `json:"accessKeyId"`
	AccessKey              string            `json:"accessKey"`
	SecretAccessKey        string            `json:"secretAccessKey"`
	SessionToken           string            `json:"sessionToken"`
	PathStyleAccessEnabled *bool             `json:"pathStyleAccessEnabled"`
	ForcePathStyle         *bool             `json:"forcePathStyle"`
	Bucket                 string            `json:"bucket"`
	Object                 json.RawMessage   `json:"object"`
	FileFormat             string            `json:"fileFormat"`
	FieldDelimiter         string            `json:"fieldDelimiter"`
	SkipHeader             bool              `json:"skipHeader"`
	NullFormat             *string           `json:"nullFormat"`
	Compress               string            `json:"compress"`
	DateFormat             string            `json:"dateFormat"`
	Column                 []json.RawMessage `json:"column"`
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
	Key string `json:"key"`
}

type Reader struct {
	client         *s3.Client
	bucket         string
	keys           []string
	fieldDelimiter string
	fileFormat     string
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
		return fmt.Errorf("parse s3reader parameter: %w", err)
	}
	r.bucket = strings.TrimSpace(p.Bucket)
	if r.bucket == "" {
		return fmt.Errorf("s3reader: bucket is required")
	}
	objPatterns, err := parseStringOrSlice(p.Object)
	if err != nil {
		return fmt.Errorf("s3reader: parse object: %w", err)
	}
	if len(objPatterns) == 0 {
		return fmt.Errorf("s3reader: object is required")
	}

	pathStyle := p.PathStyleAccessEnabled
	if pathStyle == nil {
		pathStyle = p.ForcePathStyle
	}
	client, err := newS3Client(context.Background(), s3ConnConfig{
		Endpoint:               p.Endpoint,
		Region:                 p.Region,
		AccessID:               firstNonEmpty(p.AccessID, p.AccessKeyID),
		AccessKey:              firstNonEmpty(p.AccessKey, p.SecretAccessKey),
		SessionToken:           p.SessionToken,
		PathStyleAccessEnabled: pathStyle,
	})
	if err != nil {
		return fmt.Errorf("s3reader: %w", err)
	}
	r.client = client

	r.fieldDelimiter = p.FieldDelimiter
	if r.fieldDelimiter == "" {
		r.fieldDelimiter = ","
	}
	r.fileFormat = strings.ToLower(strings.TrimSpace(p.FileFormat))
	r.skipHeader = p.SkipHeader
	if p.NullFormat != nil {
		r.nullFormat = *p.NullFormat
		r.hasNullFormat = true
	}
	r.compress = strings.ToLower(strings.TrimSpace(p.Compress))
	if r.compress != "" && r.compress != "gzip" && r.compress != "gz" {
		return fmt.Errorf("s3reader: unsupported compress %q (supported: gzip/gz)", p.Compress)
	}

	keys, err := r.resolveKeys(context.Background(), objPatterns)
	if err != nil {
		return fmt.Errorf("s3reader: resolve objects: %w", err)
	}
	if len(keys) == 0 {
		return fmt.Errorf("s3reader: no objects matched %v in bucket %q", objPatterns, r.bucket)
	}
	r.keys = keys

	cols, wildcard, err := parseReadColumns(p.Column, javaDateFormatToGo(p.DateFormat))
	if err != nil {
		return fmt.Errorf("s3reader: %w", err)
	}
	if wildcard {
		fields, inferred, err := r.inferSchemaFromFirstObject(context.Background())
		if err != nil {
			return fmt.Errorf("s3reader: infer schema: %w", err)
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
	splits := make([]spi.Split, 0, len(r.keys))
	for i, key := range r.keys {
		payload, err := json.Marshal(splitPayload{Key: key})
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
		return fmt.Errorf("s3reader: decode split payload: %w", err)
	}

	resp, err := r.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(r.bucket),
		Key:    aws.String(pl.Key),
	})
	if err != nil {
		return fmt.Errorf("s3reader: get s3://%s/%s: %w", r.bucket, pl.Key, err)
	}
	defer resp.Body.Close()

	rc, err := wrapMaybeGzip(resp.Body, pl.Key, r.compress)
	if err != nil {
		return fmt.Errorf("s3reader: open stream %s: %w", pl.Key, err)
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
			return fmt.Errorf("s3reader: read header of %s: %w", pl.Key, err)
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
				return fmt.Errorf("s3reader: column %q not found in header of %s", c.name, pl.Key)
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
			return fmt.Errorf("s3reader: read %s row %d: %w", pl.Key, rowNum+1, err)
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
					return fmt.Errorf("s3reader: constant col %d: %w", colIdx, err)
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
				return fmt.Errorf("s3reader: %s row %d col %d: %w", pl.Key, rowNum, colIdx, err)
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

func (r *Reader) resolveKeys(ctx context.Context, patterns []string) ([]string, error) {
	seen := make(map[string]struct{})
	var out []string
	addKey := func(k string) {
		if strings.HasSuffix(k, "/") {
			return
		}
		if _, ok := seen[k]; !ok {
			seen[k] = struct{}{}
			out = append(out, k)
		}
	}

	for _, pat := range patterns {
		pat = strings.TrimPrefix(strings.TrimSpace(pat), "/")
		if pat == "" {
			continue
		}
		if !strings.ContainsAny(pat, "*?[") && !strings.HasSuffix(pat, "/") {
			addKey(pat)
			continue
		}

		prefix := pat
		if idx := strings.IndexAny(pat, "*?["); idx >= 0 {
			prefix = pat[:idx]
		}
		pager := s3.NewListObjectsV2Paginator(r.client, &s3.ListObjectsV2Input{
			Bucket: aws.String(r.bucket),
			Prefix: aws.String(prefix),
		})
		for pager.HasMorePages() {
			page, err := pager.NextPage(ctx)
			if err != nil {
				return nil, err
			}
			for _, obj := range page.Contents {
				k := aws.ToString(obj.Key)
				if strings.HasSuffix(pat, "/") {
					addKey(k)
					continue
				}
				matched, err := path.Match(pat, k)
				if err != nil {
					return nil, fmt.Errorf("invalid object pattern %q: %w", pat, err)
				}
				if matched {
					addKey(k)
				}
			}
		}
	}
	sort.Strings(out)
	return out, nil
}

func (r *Reader) inferSchemaFromFirstObject(ctx context.Context) ([]columnar.Field, []columnSpec, error) {
	resp, err := r.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(r.bucket),
		Key:    aws.String(r.keys[0]),
	})
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()

	rc, err := wrapMaybeGzip(resp.Body, r.keys[0], r.compress)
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

func wrapMaybeGzip(r io.Reader, key, compress string) (io.ReadCloser, error) {
	br := bufio.NewReaderSize(r, 256*1024)
	useGzip := compress == "gzip" || compress == "gz" || strings.HasSuffix(strings.ToLower(key), ".gz")
	if !useGzip {
		if hdr, err := br.Peek(2); err == nil && bytes.Equal(hdr, []byte{0x1f, 0x8b}) {
			useGzip = true
		}
	}
	if !useGzip {
		return io.NopCloser(br), nil
	}
	gz, err := gzip.NewReader(br)
	if err != nil {
		return nil, err
	}
	return gz, nil
}
