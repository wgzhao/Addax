package influxdb2

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	influxdb2 "github.com/influxdata/influxdb-client-go/v2"
	"github.com/influxdata/influxdb-client-go/v2/api/write"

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
	endpoint string
	token    string
	org      string
	bucket   string
	tables   []string
	columns  []string
	wildcard bool
	rng      []string
	limit    int
	schema   *columnar.Schema
	client   influxdb2.Client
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

	r.endpoint = strings.TrimSpace(p.Endpoint)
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

func (r *Reader) ReadSplit(
	ctx context.Context,
	sp spi.Split,
	pool *columnar.BoundedPool,
	sink spi.BatchSink,
) error {
	if r.client == nil {
		r.client = influxdb2.NewClient(r.endpoint, r.token)
	}
	queryAPI := r.client.QueryAPI(r.org)
	res, err := queryAPI.Query(ctx, r.buildFluxQuery())
	if err != nil {
		return fmt.Errorf("influxdb2reader: query failed: %w", err)
	}
	defer res.Close()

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

	for res.Next() {
		rec := res.Record()
		vals := rec.Values()
		if r.wildcard {
			t := rec.Time()
			if t.IsZero() {
				batch.Columns[0].AppendNull()
			} else {
				batch.Columns[0].AppendInt64(t.UTC().UnixMicro())
			}
			batch.Columns[1].AppendString(rec.Measurement())
			clean := map[string]any{}
			for k, v := range vals {
				if k == "result" || k == "table" || k == "_start" || k == "_stop" || k == "_time" || k == "_measurement" {
					continue
				}
				clean[k] = v
			}
			encoded, _ := json.Marshal(clean)
			batch.Columns[2].AppendString(string(encoded))
		} else {
			for colIdx, colName := range r.columns {
				v, ok := vals[colName]
				if !ok || v == nil {
					batch.Columns[colIdx].AppendNull()
					continue
				}
				if colName == "_time" {
					if t, ok := v.(time.Time); ok {
						batch.Columns[colIdx].AppendInt64(t.UTC().UnixMicro())
					} else {
						batch.Columns[colIdx].AppendNull()
					}
					continue
				}
				batch.Columns[colIdx].AppendString(formatFluxValue(v))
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
	if err := res.Err(); err != nil {
		return fmt.Errorf("influxdb2reader: result stream error: %w", err)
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
	if r.client != nil {
		r.client.Close()
	}
	return nil
}

func formatFluxValue(v any) string {
	switch val := v.(type) {
	case string:
		return val
	case int64:
		return strconv.FormatInt(val, 10)
	case uint64:
		return strconv.FormatUint(val, 10)
	case float64:
		return strconv.FormatFloat(val, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(val)
	case time.Time:
		return val.UTC().Format(time.RFC3339Nano)
	default:
		return fmt.Sprintf("%v", val)
	}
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
	endpoint  string
	token     string
	org       string
	bucket    string
	table     string
	columns   []string
	constTags map[string]string
	tagColSet map[string]bool
	precision time.Duration
	batchSize int
	client    influxdb2.Client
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

	w.endpoint = strings.TrimSpace(p.Endpoint)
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

func parsePrecision(interval string) (time.Duration, error) {
	switch strings.ToLower(strings.TrimSpace(interval)) {
	case "", "ms":
		return time.Millisecond, nil
	case "s":
		return time.Second, nil
	case "us":
		return time.Microsecond, nil
	case "ns":
		return time.Nanosecond, nil
	default:
		return 0, fmt.Errorf("unsupported interval %q (expected s, ms, us, ns)", interval)
	}
}

func (w *Writer) Prepare(_ context.Context, schema *columnar.Schema) error {
	if schema != nil && len(schema.Fields) != len(w.columns)+1 {
		return fmt.Errorf("influxdb2writer: expected %d columns (timestamp + %d configured columns), got %d",
			len(w.columns)+1, len(w.columns), len(schema.Fields))
	}
	opts := influxdb2.DefaultOptions().
		SetPrecision(w.precision).
		SetBatchSize(uint(w.batchSize)).
		SetUseGZip(false)
	w.client = influxdb2.NewClientWithOptions(w.endpoint, w.token, opts)
	return nil
}

func (w *Writer) OpenSplit(_ context.Context, _ string) (spi.SplitWriter, error) {
	return &influxSplitWriter{parent: w}, nil
}

func (w *Writer) CommitJob(_ context.Context, _ []string) error {
	return nil
}

func (w *Writer) Close() error {
	if w.client != nil {
		w.client.Close()
	}
	return nil
}

type influxSplitWriter struct {
	parent  *Writer
	pending []*write.Point
}

func (s *influxSplitWriter) WriteBatch(ctx context.Context, batch *columnar.Batch) error {
	if len(batch.Columns) != len(s.parent.columns)+1 {
		return fmt.Errorf("influxdb2writer: batch has %d columns, expected %d",
			len(batch.Columns), len(s.parent.columns)+1)
	}

	for row := range batch.NumRows {
		pt, ok, err := s.parent.rowToPoint(batch, row)
		if err != nil {
			return fmt.Errorf("influxdb2writer: row %d: %w", row, err)
		}
		if !ok {
			continue
		}
		s.pending = append(s.pending, pt)
		if len(s.pending) >= s.parent.batchSize {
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
	s.pending = nil
	return nil
}

func (s *influxSplitWriter) flush(ctx context.Context) error {
	if len(s.pending) == 0 {
		return nil
	}
	pts := s.pending
	s.pending = nil

	writeAPI := s.parent.client.WriteAPIBlocking(s.parent.org, s.parent.bucket)
	if err := writeAPI.WritePoint(ctx, pts...); err != nil {
		return fmt.Errorf("influxdb2writer: write %d points to bucket %q: %w", len(pts), s.parent.bucket, err)
	}
	return nil
}

func (w *Writer) rowToPoint(batch *columnar.Batch, row int) (*write.Point, bool, error) {
	ts, err := extractTimestamp(&batch.Columns[0], row)
	if err != nil {
		return nil, false, err
	}

	tags := make(map[string]string, len(w.constTags)+len(w.tagColSet))
	// Copy constant tags in deterministic order.
	tagKeys := make([]string, 0, len(w.constTags))
	for k := range w.constTags {
		tagKeys = append(tagKeys, k)
	}
	sort.Strings(tagKeys)
	for _, k := range tagKeys {
		tags[k] = w.constTags[k]
	}

	fields := make(map[string]any, len(w.columns))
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
			fields[colName] = cv.Int64s[row]
		case columnar.TypeDouble:
			v := cv.Float64s[row]
			if math.IsNaN(v) || math.IsInf(v, 0) {
				continue
			}
			fields[colName] = v
		case columnar.TypeBool:
			fields[colName] = cv.Bools[row]
		case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
			fields[colName] = time.UnixMicro(cv.Int64s[row]).UTC().Format(time.RFC3339Nano)
		default:
			fields[colName] = string(cv.BytesAt(row))
		}
	}

	if len(fields) == 0 {
		// InfluxDB points require at least one field; skip all-null rows.
		return nil, false, nil
	}
	return write.NewPoint(w.table, tags, fields, ts), true, nil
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
