package influxdb2

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterReader("influxdb2reader", func() spi.Reader {
		return &Reader{}
	})
	spi.RegisterWriter("influxdb2writer", func() spi.Writer {
		return &Writer{}
	})
}

const maxErrorBodyBytes = 512

type readerParam struct {
	Endpoint string          `json:"endpoint"`
	Token    string          `json:"token"`
	Org      string          `json:"org"`
	Bucket   string          `json:"bucket"`
	Table    json.RawMessage `json:"table"`
	Column   []string        `json:"column"`
	Range    []string        `json:"range"`
	Limit    int             `json:"limit"`
}

type Reader struct {
	endpoint   string
	token      string
	org        string
	bucket     string
	tables     []string
	columns    []string
	wildcard   bool
	rng        []string
	limit      int
	schema     *columnar.Schema
	httpClient *http.Client
}

func (r *Reader) Init(raw json.RawMessage) error {
	var p readerParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse influxdb2reader parameter: %w", err)
	}
	if strings.TrimSpace(p.Endpoint) == "" {
		return fmt.Errorf("influxdb2reader: endpoint is required")
	}
	if strings.TrimSpace(p.Token) == "" {
		return fmt.Errorf("influxdb2reader: token is required")
	}
	if strings.TrimSpace(p.Org) == "" {
		return fmt.Errorf("influxdb2reader: org is required")
	}
	if strings.TrimSpace(p.Bucket) == "" {
		return fmt.Errorf("influxdb2reader: bucket is required")
	}
	if len(p.Range) < 1 || len(p.Range) > 2 {
		return fmt.Errorf("influxdb2reader: range must have 1 or 2 elements")
	}

	tables, err := parseStringOrSlice(p.Table)
	if err != nil {
		return fmt.Errorf("influxdb2reader: parse table: %w", err)
	}

	wildcard := len(p.Column) == 0 || (len(p.Column) == 1 && strings.TrimSpace(p.Column[0]) == "*")
	var cols []string
	var fields []columnar.Field
	if wildcard {
		fields = []columnar.Field{
			{Name: "_time", Type: columnar.TypeTimestampTZ},
			{Name: "_measurement", Type: columnar.TypeString},
			{Name: "data", Type: columnar.TypeString},
		}
	} else {
		for i, c := range p.Column {
			name := strings.TrimSpace(c)
			if name == "" {
				return fmt.Errorf("influxdb2reader: column[%d] is empty", i)
			}
			cols = append(cols, name)
			dt := columnar.TypeString
			if name == "_time" {
				dt = columnar.TypeTimestampTZ
			}
			fields = append(fields, columnar.Field{Name: name, Type: dt})
		}
	}

	r.endpoint = strings.TrimRight(strings.TrimSpace(p.Endpoint), "/")
	r.token = p.Token
	r.org = strings.TrimSpace(p.Org)
	r.bucket = strings.TrimSpace(p.Bucket)
	r.tables = tables
	r.columns = cols
	r.wildcard = wildcard
	r.rng = p.Range
	r.limit = p.Limit
	r.schema = &columnar.Schema{Fields: fields}
	return nil
}

func (r *Reader) buildFluxQuery() string {
	var b strings.Builder
	fmt.Fprintf(&b, "from(bucket: %q)\n", r.bucket)
	if len(r.rng) == 1 {
		fmt.Fprintf(&b, "  |> range(start: %s)\n", strings.TrimSpace(r.rng[0]))
	} else {
		fmt.Fprintf(&b, "  |> range(start: %s, stop: %s)\n", strings.TrimSpace(r.rng[0]), strings.TrimSpace(r.rng[1]))
	}
	if len(r.tables) > 0 {
		conds := make([]string, len(r.tables))
		for i, t := range r.tables {
			conds[i] = fmt.Sprintf("r._measurement == %q", t)
		}
		fmt.Fprintf(&b, "  |> filter(fn: (r) => %s)\n", strings.Join(conds, " or "))
	}
	if r.limit > 0 {
		fmt.Fprintf(&b, "  |> limit(n: %d)\n", r.limit)
	}
	b.WriteString(`  |> pivot(rowKey:["_time"], columnKey: ["_field"], valueColumn: "_value")`)
	return b.String()
}

func (r *Reader) Schema() *columnar.Schema {
	return r.schema
}

func (r *Reader) Plan(_ int) ([]spi.Split, error) {
	return []spi.Split{{ID: "influxdb2-0", Payload: json.RawMessage(`{}`)}}, nil
}

type queryRequest struct {
	Query   string       `json:"query"`
	Type    string       `json:"type"`
	Dialect queryDialect `json:"dialect"`
}

type queryDialect struct {
	Header      bool     `json:"header"`
	Annotations []string `json:"annotations"`
}

func (r *Reader) ReadSplit(
	ctx context.Context,
	sp spi.Split,
	pool *columnar.BoundedPool,
	sink spi.BatchSink,
) error {
	if r.httpClient == nil {
		r.httpClient = &http.Client{}
	}

	reqBody, err := json.Marshal(queryRequest{
		Query: r.buildFluxQuery(),
		Type:  "flux",
		Dialect: queryDialect{
			Header:      true,
			Annotations: []string{"datatype", "group", "default"},
		},
	})
	if err != nil {
		return fmt.Errorf("influxdb2reader: encode query request: %w", err)
	}

	qURL := fmt.Sprintf("%s/api/v2/query?org=%s", r.endpoint, url.QueryEscape(r.org))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, qURL, bytes.NewReader(reqBody))
	if err != nil {
		return fmt.Errorf("influxdb2reader: build request: %w", err)
	}
	req.Header.Set("Authorization", "Token "+r.token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/csv")

	resp, err := r.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("influxdb2reader: query failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg := readErrorSnippet(resp.Body)
		return fmt.Errorf("influxdb2reader: query failed with status %d: %s", resp.StatusCode, msg)
	}

	batch, err := pool.Acquire(ctx)
	if err != nil {
		return err
	}
	batch.SplitID = sp.ID
	maxRows := pool.BatchSize()
	defer func() {
		if batch != nil {
			pool.Release(batch)
		}
	}()

	cr := csv.NewReader(resp.Body)
	cr.FieldsPerRecord = -1

	var headers []string
	var datatypes []string
	var headerIndex map[string]int

	for {
		rec, err := cr.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("influxdb2reader: parse csv stream: %w", err)
		}
		// Blank lines separate annotated CSV tables in InfluxDB query responses.
		if len(rec) == 0 || (len(rec) == 1 && rec[0] == "") {
			headers = nil
			datatypes = nil
			headerIndex = nil
			continue
		}
		if strings.HasPrefix(rec[0], "#") {
			if rec[0] == "#datatype" {
				datatypes = append([]string(nil), rec...)
			}
			continue
		}
		if headers == nil {
			headers = append([]string(nil), rec...)
			headerIndex = make(map[string]int, len(headers))
			for i := 1; i < len(headers); i++ {
				headerIndex[headers[i]] = i
			}
			continue
		}

		// Column 0 is the annotation/error marker column in InfluxDB CSV.
		if headers[1] == "error" || (len(headers) > 1 && headers[1] == "reference" && len(rec) > 1 && rec[1] != "") {
			if idx, ok := headerIndex["error"]; ok && idx < len(rec) && rec[idx] != "" {
				return fmt.Errorf("influxdb2reader: query error: %s", rec[idx])
			}
		}

		if r.wildcard {
			if idx, ok := headerIndex["_time"]; ok && idx < len(rec) && rec[idx] != "" {
				if t, terr := time.Parse(time.RFC3339Nano, rec[idx]); terr == nil {
					batch.Columns[0].AppendInt64(t.UTC().UnixMicro())
				} else {
					batch.Columns[0].AppendNull()
				}
			} else {
				batch.Columns[0].AppendNull()
			}
			if idx, ok := headerIndex["_measurement"]; ok && idx < len(rec) {
				batch.Columns[1].AppendString(rec[idx])
			} else {
				batch.Columns[1].AppendString("")
			}
			clean := map[string]any{}
			for i := 1; i < len(headers) && i < len(rec); i++ {
				k := headers[i]
				if k == "" || k == "result" || k == "table" || k == "_start" || k == "_stop" || k == "_time" || k == "_measurement" {
					continue
				}
				dt := ""
				if i < len(datatypes) {
					dt = datatypes[i]
				}
				clean[k] = parseTypedCSVValue(rec[i], dt)
			}
			encoded, _ := json.Marshal(clean)
			batch.Columns[2].AppendString(string(encoded))
		} else {
			for colIdx, colName := range r.columns {
				idx, ok := headerIndex[colName]
				if !ok || idx >= len(rec) || rec[idx] == "" {
					batch.Columns[colIdx].AppendNull()
					continue
				}
				if colName == "_time" {
					if t, terr := time.Parse(time.RFC3339Nano, rec[idx]); terr == nil {
						batch.Columns[colIdx].AppendInt64(t.UTC().UnixMicro())
					} else {
						batch.Columns[colIdx].AppendNull()
					}
					continue
				}
				batch.Columns[colIdx].AppendString(rec[idx])
			}
		}

		batch.NumRows++
		if batch.NumRows >= maxRows {
			batch.RecomputeBytes()
			if err := sink.Send(ctx, batch); err != nil {
				return err
			}
			batch, err = pool.Acquire(ctx)
			if err != nil {
				return err
			}
			batch.SplitID = sp.ID
		}
	}

	if batch != nil && batch.NumRows > 0 {
		batch.RecomputeBytes()
		if err := sink.Send(ctx, batch); err != nil {
			return err
		}
		batch = nil
	}
	return nil
}

func (r *Reader) Close() error {
	if r.httpClient != nil {
		r.httpClient.CloseIdleConnections()
	}
	return nil
}

func parseTypedCSVValue(raw, datatype string) any {
	if raw == "" {
		return nil
	}
	switch datatype {
	case "long":
		if v, err := strconv.ParseInt(raw, 10, 64); err == nil {
			return v
		}
	case "unsignedLong":
		if v, err := strconv.ParseUint(raw, 10, 64); err == nil {
			return v
		}
	case "double":
		if v, err := strconv.ParseFloat(raw, 64); err == nil {
			return v
		}
	case "boolean":
		if v, err := strconv.ParseBool(raw); err == nil {
			return v
		}
	}
	return raw
}

func readErrorSnippet(r io.Reader) string {
	data, err := io.ReadAll(io.LimitReader(r, maxErrorBodyBytes))
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(data))
}

type writerParam struct {
	Endpoint   string           `json:"endpoint"`
	Token      string           `json:"token"`
	Org        string           `json:"org"`
	Bucket     string           `json:"bucket"`
	Table      string           `json:"table"`
	Column     []string         `json:"column"`
	Tag        []map[string]any `json:"tag"`
	TagColumns []string         `json:"tagColumns"`
	Interval   string           `json:"interval"`
	BatchSize  int              `json:"batchSize"`
}

type Writer struct {
	endpoint   string
	token      string
	org        string
	bucket     string
	table      string
	columns    []string
	constTags  map[string]string
	tagColSet  map[string]bool
	precision  string
	batchSize  int
	httpClient *http.Client
}

func (w *Writer) Init(raw json.RawMessage, _ string) error {
	var p writerParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse influxdb2writer parameter: %w", err)
	}
	if strings.TrimSpace(p.Endpoint) == "" {
		return fmt.Errorf("influxdb2writer: endpoint is required")
	}
	if strings.TrimSpace(p.Token) == "" {
		return fmt.Errorf("influxdb2writer: token is required")
	}
	if strings.TrimSpace(p.Org) == "" {
		return fmt.Errorf("influxdb2writer: org is required")
	}
	if strings.TrimSpace(p.Bucket) == "" {
		return fmt.Errorf("influxdb2writer: bucket is required")
	}
	if strings.TrimSpace(p.Table) == "" {
		return fmt.Errorf("influxdb2writer: table is required")
	}
	if len(p.Column) == 0 {
		return fmt.Errorf("influxdb2writer: column is required")
	}

	seen := map[string]bool{}
	cols := make([]string, 0, len(p.Column))
	for i, c := range p.Column {
		name := strings.TrimSpace(c)
		if name == "" || name == "*" {
			return fmt.Errorf("influxdb2writer: column[%d] %q is invalid", i, c)
		}
		if seen[name] {
			return fmt.Errorf("influxdb2writer: duplicate column %q", name)
		}
		seen[name] = true
		cols = append(cols, name)
	}

	tagColSet := map[string]bool{}
	for _, tc := range p.TagColumns {
		tc = strings.TrimSpace(tc)
		if !seen[tc] {
			return fmt.Errorf("influxdb2writer: tagColumn %q is not in column list", tc)
		}
		tagColSet[tc] = true
	}

	constTags := map[string]string{}
	for _, m := range p.Tag {
		for k, v := range m {
			if v == nil {
				return fmt.Errorf("influxdb2writer: tag %q has null value", k)
			}
			switch val := v.(type) {
			case string:
				constTags[k] = val
			case float64:
				constTags[k] = strconv.FormatFloat(val, 'f', -1, 64)
			case bool:
				constTags[k] = strconv.FormatBool(val)
			default:
				return fmt.Errorf("influxdb2writer: tag %q must be scalar", k)
			}
		}
	}

	prec, err := parsePrecision(p.Interval)
	if err != nil {
		return fmt.Errorf("influxdb2writer: %w", err)
	}
	batchSize := p.BatchSize
	if batchSize <= 0 {
		batchSize = 2048
	}

	w.endpoint = strings.TrimRight(strings.TrimSpace(p.Endpoint), "/")
	w.token = p.Token
	w.org = strings.TrimSpace(p.Org)
	w.bucket = strings.TrimSpace(p.Bucket)
	w.table = strings.TrimSpace(p.Table)
	w.columns = cols
	w.constTags = constTags
	w.tagColSet = tagColSet
	w.precision = prec
	w.batchSize = batchSize
	return nil
}

func parsePrecision(interval string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(interval)) {
	case "", "ms":
		return "ms", nil
	case "s":
		return "s", nil
	case "us":
		return "us", nil
	case "ns":
		return "ns", nil
	default:
		return "", fmt.Errorf("unsupported interval %q (expected s, ms, us, ns)", interval)
	}
}

func (w *Writer) Prepare(_ context.Context, schema *columnar.Schema) error {
	if schema != nil && len(schema.Fields) != len(w.columns)+1 {
		return fmt.Errorf("influxdb2writer: expected %d columns (timestamp + %d configured columns), got %d",
			len(w.columns)+1, len(w.columns), len(schema.Fields))
	}
	w.httpClient = &http.Client{}
	return nil
}

func (w *Writer) OpenSplit(_ context.Context, _ string) (spi.SplitWriter, error) {
	return &influxSplitWriter{parent: w}, nil
}

func (w *Writer) CommitJob(_ context.Context, _ []string) error {
	return nil
}

func (w *Writer) Close() error {
	if w.httpClient != nil {
		w.httpClient.CloseIdleConnections()
	}
	return nil
}

type influxSplitWriter struct {
	parent  *Writer
	buf     bytes.Buffer
	pending int
}

func (s *influxSplitWriter) WriteBatch(ctx context.Context, batch *columnar.Batch) error {
	if len(batch.Columns) != len(s.parent.columns)+1 {
		return fmt.Errorf("influxdb2writer: batch has %d columns, expected %d",
			len(batch.Columns), len(s.parent.columns)+1)
	}

	for row := range batch.NumRows {
		ok, err := s.parent.appendLineProtocol(&s.buf, batch, row)
		if err != nil {
			return fmt.Errorf("influxdb2writer: row %d: %w", row, err)
		}
		if !ok {
			continue
		}
		s.pending++
		if s.pending >= s.parent.batchSize {
			if err := s.flush(ctx); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *influxSplitWriter) Commit(ctx context.Context) error {
	return s.flush(ctx)
}

func (s *influxSplitWriter) Abort(_ context.Context) error {
	s.buf.Reset()
	s.pending = 0
	return nil
}

func (s *influxSplitWriter) flush(ctx context.Context) error {
	if s.pending == 0 {
		return nil
	}
	count := s.pending
	payload := append([]byte(nil), s.buf.Bytes()...)
	s.buf.Reset()
	s.pending = 0

	w := s.parent
	wURL := fmt.Sprintf("%s/api/v2/write?org=%s&bucket=%s&precision=%s",
		w.endpoint,
		url.QueryEscape(w.org),
		url.QueryEscape(w.bucket),
		url.QueryEscape(w.precision),
	)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, wURL, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("influxdb2writer: build write request: %w", err)
	}
	req.Header.Set("Authorization", "Token "+w.token)
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")

	resp, err := w.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("influxdb2writer: write %d points to bucket %q: %w", count, w.bucket, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg := readErrorSnippet(resp.Body)
		return fmt.Errorf("influxdb2writer: write %d points to bucket %q failed with status %d: %s", count, w.bucket, resp.StatusCode, msg)
	}
	return nil
}

func (w *Writer) appendLineProtocol(buf *bytes.Buffer, batch *columnar.Batch, row int) (bool, error) {
	ts, err := extractTimestamp(&batch.Columns[0], row)
	if err != nil {
		return false, err
	}

	tags := make(map[string]string, len(w.constTags)+len(w.tagColSet))
	for k, v := range w.constTags {
		tags[k] = v
	}

	type lpField struct {
		key string
		val string
	}
	fields := make([]lpField, 0, len(w.columns))
	for i, colName := range w.columns {
		cv := &batch.Columns[i+1]
		if cv.IsNull(row) {
			continue
		}
		if w.tagColSet[colName] {
			tags[colName] = cvString(cv, row)
			continue
		}
		switch cv.Type {
		case columnar.TypeLong:
			fields = append(fields, lpField{key: colName, val: strconv.FormatInt(cv.Int64s[row], 10) + "i"})
		case columnar.TypeDouble:
			v := cv.Float64s[row]
			if math.IsNaN(v) || math.IsInf(v, 0) {
				continue
			}
			fields = append(fields, lpField{key: colName, val: strconv.FormatFloat(v, 'f', -1, 64)})
		case columnar.TypeBool:
			fields = append(fields, lpField{key: colName, val: strconv.FormatBool(cv.Bools[row])})
		case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
			fields = append(fields, lpField{key: colName, val: escapeFieldString(time.UnixMicro(cv.Int64s[row]).UTC().Format(time.RFC3339Nano))})
		default:
			fields = append(fields, lpField{key: colName, val: escapeFieldString(string(cv.BytesAt(row)))})
		}
	}

	if len(fields) == 0 {
		// InfluxDB points require at least one field; skip all-null rows.
		return false, nil
	}

	buf.WriteString(escapeMeasurement(w.table))
	if len(tags) > 0 {
		tagKeys := make([]string, 0, len(tags))
		for k := range tags {
			tagKeys = append(tagKeys, k)
		}
		sort.Strings(tagKeys)
		for _, k := range tagKeys {
			buf.WriteByte(',')
			buf.WriteString(escapeTagKeyOrValue(k))
			buf.WriteByte('=')
			buf.WriteString(escapeTagKeyOrValue(tags[k]))
		}
	}

	buf.WriteByte(' ')
	sort.Slice(fields, func(i, j int) bool { return fields[i].key < fields[j].key })
	for i, f := range fields {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.WriteString(escapeTagKeyOrValue(f.key))
		buf.WriteByte('=')
		buf.WriteString(f.val)
	}

	buf.WriteByte(' ')
	switch w.precision {
	case "s":
		buf.WriteString(strconv.FormatInt(ts.Unix(), 10))
	case "us":
		buf.WriteString(strconv.FormatInt(ts.UnixMicro(), 10))
	case "ns":
		buf.WriteString(strconv.FormatInt(ts.UnixNano(), 10))
	default:
		buf.WriteString(strconv.FormatInt(ts.UnixMilli(), 10))
	}
	buf.WriteByte('\n')
	return true, nil
}

func escapeMeasurement(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := range len(s) {
		c := s[i]
		if c == ',' || c == ' ' || c == '\\' {
			b.WriteByte('\\')
		}
		b.WriteByte(c)
	}
	return b.String()
}

func escapeTagKeyOrValue(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := range len(s) {
		c := s[i]
		if c == ',' || c == '=' || c == ' ' || c == '\\' {
			b.WriteByte('\\')
		}
		b.WriteByte(c)
	}
	return b.String()
}

func escapeFieldString(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('"')
	for i := range len(s) {
		c := s[i]
		if c == '"' || c == '\\' {
			b.WriteByte('\\')
		}
		b.WriteByte(c)
	}
	b.WriteByte('"')
	return b.String()
}

func extractTimestamp(cv *columnar.ColumnVector, row int) (time.Time, error) {
	if cv.IsNull(row) {
		return time.Time{}, fmt.Errorf("timestamp column is null")
	}
	switch cv.Type {
	case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		return time.UnixMicro(cv.Int64s[row]).UTC(), nil
	case columnar.TypeLong:
		return time.UnixMilli(cv.Int64s[row]).UTC(), nil
	case columnar.TypeDouble:
		return time.UnixMilli(int64(cv.Float64s[row])).UTC(), nil
	default:
		s := strings.TrimSpace(string(cv.BytesAt(row)))
		for _, layout := range []string{
			time.RFC3339Nano,
			time.RFC3339,
			"2006-01-02 15:04:05.999999999",
			"2006-01-02 15:04:05",
			"2006-01-02",
		} {
			if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
				return t.UTC(), nil
			}
		}
		if ms, err := strconv.ParseInt(s, 10, 64); err == nil {
			return time.UnixMilli(ms).UTC(), nil
		}
		return time.Time{}, fmt.Errorf("cannot parse timestamp %q", s)
	}
}

func cvString(cv *columnar.ColumnVector, row int) string {
	switch cv.Type {
	case columnar.TypeString, columnar.TypeBytes:
		return string(cv.BytesAt(row))
	case columnar.TypeLong:
		return strconv.FormatInt(cv.Int64s[row], 10)
	case columnar.TypeDouble:
		return strconv.FormatFloat(cv.Float64s[row], 'f', -1, 64)
	case columnar.TypeBool:
		return strconv.FormatBool(cv.Bools[row])
	case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		return time.UnixMicro(cv.Int64s[row]).UTC().Format(time.RFC3339Nano)
	default:
		return ""
	}
}

func parseStringOrSlice(raw json.RawMessage) ([]string, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil, nil
	}
	var single string
	if err := json.Unmarshal(raw, &single); err == nil {
		if strings.TrimSpace(single) == "" {
			return nil, nil
		}
		return []string{strings.TrimSpace(single)}, nil
	}
	var list []string
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, err
	}
	return list, nil
}
