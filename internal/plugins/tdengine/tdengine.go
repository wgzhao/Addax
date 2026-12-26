package tdengine

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterReader("tdenginereader", func() spi.Reader {
		return &Reader{}
	})
	spi.RegisterWriter("tdenginewriter", func() spi.Writer {
		return &Writer{}
	})
}

// restClient speaks TDengine's pure-Go HTTP REST API (/rest/sql[/<db>]) with zero CGO.
type restClient struct {
	baseURL    string
	database   string
	username   string
	password   string
	httpClient *http.Client
}

type restResponse struct {
	Code       int      `json:"code"`
	Status     string   `json:"status"`
	Desc       string   `json:"desc"`
	Head       []string `json:"head"`
	ColumnMeta [][]any  `json:"column_meta"`
	Data       [][]any  `json:"data"`
	Rows       int      `json:"rows"`
}

func parseTDengineURL(rawURL, dbOverride string) (baseURL, db string, err error) {
	u := strings.TrimSpace(rawURL)
	if u == "" {
		return "", "", fmt.Errorf("endpoint or jdbcUrl is required")
	}
	isJNI := false
	switch {
	case strings.HasPrefix(u, "jdbc:TAOS-RS://"):
		u = "http://" + strings.TrimPrefix(u, "jdbc:TAOS-RS://")
	case strings.HasPrefix(u, "jdbc:TAOS://"):
		u = "http://" + strings.TrimPrefix(u, "jdbc:TAOS://")
		isJNI = true
	case !strings.Contains(u, "://"):
		u = "http://" + u
	}

	parsed, err := url.Parse(u)
	if err != nil {
		return "", "", fmt.Errorf("invalid TDengine url %q: %w", rawURL, err)
	}
	host := parsed.Host
	// If user passed a legacy JNI URL with default native port 6030, map to REST port 6041.
	if isJNI && strings.HasSuffix(host, ":6030") {
		host = strings.TrimSuffix(host, ":6030") + ":6041"
	} else if !strings.Contains(host, ":") {
		host += ":6041"
	}
	baseURL = fmt.Sprintf("%s://%s", parsed.Scheme, host)
	db = strings.Trim(parsed.Path, "/")
	if strings.TrimSpace(dbOverride) != "" {
		db = strings.TrimSpace(dbOverride)
	}
	return baseURL, db, nil
}

func (c *restClient) execSQL(ctx context.Context, sqlStr string) (*restResponse, error) {
	endpoint := strings.TrimRight(c.baseURL, "/") + "/rest/sql"
	if c.database != "" {
		endpoint += "/" + url.PathEscape(c.database)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(sqlStr))
	if err != nil {
		return nil, err
	}
	if c.username != "" {
		req.SetBasicAuth(c.username, c.password)
	}
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, string(body))
	}

	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var res restResponse
	if err := dec.Decode(&res); err != nil {
		return nil, fmt.Errorf("decode TDengine response: %w", err)
	}
	if res.Code != 0 || (res.Status != "" && res.Status != "succ") {
		return nil, fmt.Errorf("TDengine error code=%d desc=%q", res.Code, res.Desc)
	}
	return &res, nil
}

type connBlock struct {
	JDBCURL  json.RawMessage `json:"jdbcUrl"`
	Table    []string        `json:"table"`
	QuerySQL []string        `json:"querySql"`
}

func parseConnBlock(raw json.RawMessage) (connBlock, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return connBlock{}, nil
	}
	if strings.HasPrefix(trimmed, "[") {
		var list []connBlock
		if err := json.Unmarshal(raw, &list); err != nil {
			return connBlock{}, err
		}
		if len(list) > 0 {
			return list[0], nil
		}
		return connBlock{}, nil
	}
	var cb connBlock
	if err := json.Unmarshal(raw, &cb); err != nil {
		return connBlock{}, err
	}
	return cb, nil
}

func firstStringFromRaw(raw json.RawMessage) string {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return strings.TrimSpace(s)
	}
	var list []string
	if err := json.Unmarshal(raw, &list); err == nil && len(list) > 0 {
		return strings.TrimSpace(list[0])
	}
	return ""
}

type readerParam struct {
	Endpoint      string          `json:"endpoint"`
	JDBCURL       json.RawMessage `json:"jdbcUrl"`
	Database      string          `json:"database"`
	Username      string          `json:"username"`
	Password      string          `json:"password"`
	Connection    json.RawMessage `json:"connection"`
	Table         []string        `json:"table"`
	Column        []string        `json:"column"`
	Where         string          `json:"where"`
	QuerySQL      []string        `json:"querySql"`
	BeginDateTime string          `json:"beginDateTime"`
	EndDateTime   string          `json:"endDateTime"`
	SplitInterval string          `json:"splitInterval"`
}

type Reader struct {
	client        *restClient
	tables        []string
	columns       []string
	where         string
	querySQLs     []string
	beginDateTime string
	endDateTime   string
	splitInterval string
	schema        *columnar.Schema
}

func (r *Reader) Init(raw json.RawMessage) error {
	var p readerParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse tdenginereader parameter: %w", err)
	}
	cb, err := parseConnBlock(p.Connection)
	if err != nil {
		return fmt.Errorf("tdenginereader: parse connection: %w", err)
	}

	rawURL := strings.TrimSpace(p.Endpoint)
	if rawURL == "" {
		rawURL = firstStringFromRaw(p.JDBCURL)
	}
	if rawURL == "" {
		rawURL = firstStringFromRaw(cb.JDBCURL)
	}
	baseURL, db, err := parseTDengineURL(rawURL, p.Database)
	if err != nil {
		return fmt.Errorf("tdenginereader: %w", err)
	}

	tables := p.Table
	if len(tables) == 0 {
		tables = cb.Table
	}
	querySQLs := p.QuerySQL
	if len(querySQLs) == 0 {
		querySQLs = cb.QuerySQL
	}
	if len(querySQLs) == 0 && len(tables) == 0 {
		return fmt.Errorf("tdenginereader: table or querySql is required")
	}

	cols := p.Column
	if len(cols) == 0 {
		cols = []string{"*"}
	}

	var fields []columnar.Field
	if len(cols) == 1 && strings.TrimSpace(cols[0]) == "*" {
		// Schema fields are inferred on explicit column list or fallback to a single JSON row if '*'.
		fields = []columnar.Field{{Name: "row", Type: columnar.TypeString}}
	} else {
		for _, c := range cols {
			fields = append(fields, columnar.Field{Name: strings.TrimSpace(c), Type: columnar.TypeString})
		}
	}

	r.client = &restClient{
		baseURL:    baseURL,
		database:   db,
		username:   strings.TrimSpace(p.Username),
		password:   p.Password,
		httpClient: &http.Client{Timeout: 60 * time.Second},
	}
	r.tables = tables
	r.columns = cols
	r.where = strings.TrimSpace(p.Where)
	r.querySQLs = querySQLs
	r.beginDateTime = strings.TrimSpace(p.BeginDateTime)
	r.endDateTime = strings.TrimSpace(p.EndDateTime)
	r.splitInterval = strings.TrimSpace(p.SplitInterval)
	r.schema = &columnar.Schema{Fields: fields}
	return nil
}

func (r *Reader) Schema() *columnar.Schema {
	return r.schema
}

func (r *Reader) Plan(_ int) ([]spi.Split, error) {
	var sqls []string
	if len(r.querySQLs) > 0 {
		sqls = r.querySQLs
	} else {
		colList := strings.Join(r.columns, ", ")
		ranges, err := buildTimeRanges(r.beginDateTime, r.endDateTime, r.splitInterval)
		if err != nil {
			return nil, fmt.Errorf("tdenginereader: %w", err)
		}
		for _, tbl := range r.tables {
			if len(ranges) == 0 {
				q := fmt.Sprintf("SELECT %s FROM %s", colList, tbl)
				if r.where != "" {
					q += " WHERE " + r.where
				}
				sqls = append(sqls, q)
				continue
			}
			for _, rng := range ranges {
				cond := fmt.Sprintf("_c0 >= '%s' AND _c0 < '%s'",
					rng[0].UTC().Format("2006-01-02 15:04:05"),
					rng[1].UTC().Format("2006-01-02 15:04:05"))
				if r.where != "" {
					cond = "(" + r.where + ") AND " + cond
				}
				sqls = append(sqls, fmt.Sprintf("SELECT %s FROM %s WHERE %s", colList, tbl, cond))
			}
		}
	}

	splits := make([]spi.Split, 0, len(sqls))
	for i, q := range sqls {
		payload, _ := json.Marshal(struct {
			SQL string `json:"sql"`
		}{SQL: q})
		splits = append(splits, spi.Split{
			ID:      fmt.Sprintf("tdengine-%04d", i),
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
	var pl struct {
		SQL string `json:"sql"`
	}
	if err := json.Unmarshal(sp.Payload, &pl); err != nil {
		return fmt.Errorf("tdenginereader: decode split: %w", err)
	}

	res, err := r.client.execSQL(ctx, pl.SQL)
	if err != nil {
		return fmt.Errorf("tdenginereader: execute SQL: %w", err)
	}
	if len(res.Data) == 0 {
		return nil
	}

	maxRows := pool.BatchSize()
	wildcard := len(r.columns) == 1 && strings.TrimSpace(r.columns[0]) == "*"

	for start := 0; start < len(res.Data); start += maxRows {
		end := min(start+maxRows, len(res.Data))
		batch, err := pool.Acquire(ctx)
		if err != nil {
			return err
		}
		batch.SplitID = sp.ID
		for _, row := range res.Data[start:end] {
			if wildcard && len(batch.Columns) == 1 {
				encoded, _ := json.Marshal(row)
				batch.Columns[0].AppendString(string(encoded))
			} else {
				for colIdx := range batch.Columns {
					if colIdx >= len(row) || row[colIdx] == nil {
						batch.Columns[colIdx].AppendNull()
					} else {
						batch.Columns[colIdx].AppendString(formatRESTVal(row[colIdx]))
					}
				}
			}
			batch.NumRows++
		}
		batch.RecomputeBytes()
		if err := sink.Send(ctx, batch); err != nil {
			pool.Release(batch)
			return err
		}
	}
	return nil
}

func (r *Reader) Close() error { return nil }

type writerParam struct {
	Endpoint   string          `json:"endpoint"`
	JDBCURL    json.RawMessage `json:"jdbcUrl"`
	Database   string          `json:"database"`
	Username   string          `json:"username"`
	Password   string          `json:"password"`
	Connection json.RawMessage `json:"connection"`
	Table      []string        `json:"table"`
	Column     []string        `json:"column"`
	BatchSize  int             `json:"batchSize"`
	PreSQL     []string        `json:"preSql"`
	PostSQL    []string        `json:"postSql"`
}

type Writer struct {
	client    *restClient
	table     string
	columns   []string
	batchSize int
	preSQL    []string
	postSQL   []string
}

func (w *Writer) Init(raw json.RawMessage, _ string) error {
	var p writerParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse tdenginewriter parameter: %w", err)
	}
	cb, err := parseConnBlock(p.Connection)
	if err != nil {
		return fmt.Errorf("tdenginewriter: parse connection: %w", err)
	}

	rawURL := strings.TrimSpace(p.Endpoint)
	if rawURL == "" {
		rawURL = firstStringFromRaw(p.JDBCURL)
	}
	if rawURL == "" {
		rawURL = firstStringFromRaw(cb.JDBCURL)
	}
	baseURL, db, err := parseTDengineURL(rawURL, p.Database)
	if err != nil {
		return fmt.Errorf("tdenginewriter: %w", err)
	}

	tables := p.Table
	if len(tables) == 0 {
		tables = cb.Table
	}
	if len(tables) == 0 || strings.TrimSpace(tables[0]) == "" {
		return fmt.Errorf("tdenginewriter: table is required")
	}

	batchSize := p.BatchSize
	if batchSize <= 0 {
		batchSize = 1000
	}

	w.client = &restClient{
		baseURL:    baseURL,
		database:   db,
		username:   strings.TrimSpace(p.Username),
		password:   p.Password,
		httpClient: &http.Client{Timeout: 60 * time.Second},
	}
	w.table = strings.TrimSpace(tables[0])
	w.columns = p.Column
	w.batchSize = batchSize
	w.preSQL = p.PreSQL
	w.postSQL = p.PostSQL
	return nil
}

func (w *Writer) Prepare(ctx context.Context, _ *columnar.Schema) error {
	for _, q := range w.preSQL {
		if strings.TrimSpace(q) == "" {
			continue
		}
		if _, err := w.client.execSQL(ctx, q); err != nil {
			return fmt.Errorf("tdenginewriter: preSql %q: %w", q, err)
		}
	}
	return nil
}

func (w *Writer) OpenSplit(_ context.Context, _ string) (spi.SplitWriter, error) {
	return &tdSplitWriter{parent: w}, nil
}

func (w *Writer) CommitJob(ctx context.Context, _ []string) error {
	for _, q := range w.postSQL {
		if strings.TrimSpace(q) == "" {
			continue
		}
		if _, err := w.client.execSQL(ctx, q); err != nil {
			return fmt.Errorf("tdenginewriter: postSql %q: %w", q, err)
		}
	}
	return nil
}

func (w *Writer) Close() error { return nil }

type tdSplitWriter struct {
	parent *Writer
	tuples []string
}

func (s *tdSplitWriter) WriteBatch(ctx context.Context, batch *columnar.Batch) error {
	for row := range batch.NumRows {
		vals := make([]string, len(batch.Columns))
		for colIdx := range batch.Columns {
			vals[colIdx] = formatSQLValue(&batch.Columns[colIdx], row)
		}
		s.tuples = append(s.tuples, "("+strings.Join(vals, ", ")+")")
		if len(s.tuples) >= s.parent.batchSize {
			if err := s.flush(ctx); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *tdSplitWriter) Commit(ctx context.Context) error {
	return s.flush(ctx)
}

func (s *tdSplitWriter) Abort(_ context.Context) error {
	s.tuples = nil
	return nil
}

func (s *tdSplitWriter) flush(ctx context.Context) error {
	if len(s.tuples) == 0 {
		return nil
	}
	tuples := s.tuples
	s.tuples = nil

	var b strings.Builder
	b.WriteString("INSERT INTO ")
	b.WriteString(s.parent.table)
	if len(s.parent.columns) > 0 && !(len(s.parent.columns) == 1 && strings.TrimSpace(s.parent.columns[0]) == "*") {
		b.WriteString(" (")
		b.WriteString(strings.Join(s.parent.columns, ", "))
		b.WriteByte(')')
	}
	b.WriteString(" VALUES ")
	b.WriteString(strings.Join(tuples, ", "))

	if _, err := s.parent.client.execSQL(ctx, b.String()); err != nil {
		return fmt.Errorf("tdenginewriter: insert %d rows: %w", len(tuples), err)
	}
	return nil
}

func formatSQLValue(cv *columnar.ColumnVector, row int) string {
	if cv.IsNull(row) {
		return "NULL"
	}
	switch cv.Type {
	case columnar.TypeLong:
		return strconv.FormatInt(cv.Int64s[row], 10)
	case columnar.TypeDouble:
		return strconv.FormatFloat(cv.Float64s[row], 'f', -1, 64)
	case columnar.TypeBool:
		if cv.Bools[row] {
			return "true"
		}
		return "false"
	case columnar.TypeDate:
		return "'" + time.UnixMicro(cv.Int64s[row]).UTC().Format("2006-01-02") + "'"
	case columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		return "'" + time.UnixMicro(cv.Int64s[row]).UTC().Format("2006-01-02 15:04:05.000000") + "'"
	default:
		escaped := strings.ReplaceAll(string(cv.BytesAt(row)), `\`, `\\`)
		escaped = strings.ReplaceAll(escaped, "'", `\'`)
		return "'" + escaped + "'"
	}
}

func formatRESTVal(v any) string {
	switch val := v.(type) {
	case string:
		return val
	case json.Number:
		return val.String()
	case bool:
		return strconv.FormatBool(val)
	default:
		return fmt.Sprintf("%v", val)
	}
}

func buildTimeRanges(beginStr, endStr, intervalStr string) ([][2]time.Time, error) {
	if beginStr == "" && endStr == "" && intervalStr == "" {
		return nil, nil
	}
	if beginStr == "" || endStr == "" || intervalStr == "" {
		return nil, fmt.Errorf("beginDateTime, endDateTime, and splitInterval must all be set together")
	}
	begin, err := parseDateTime(beginStr)
	if err != nil {
		return nil, fmt.Errorf("parse beginDateTime: %w", err)
	}
	end, err := parseDateTime(endStr)
	if err != nil {
		return nil, fmt.Errorf("parse endDateTime: %w", err)
	}
	if !end.After(begin) {
		return nil, fmt.Errorf("endDateTime must be after beginDateTime")
	}
	step, err := parseSplitInterval(intervalStr)
	if err != nil {
		return nil, err
	}
	var out [][2]time.Time
	for cur := begin; cur.Before(end); cur = cur.Add(step) {
		nxt := cur.Add(step)
		if nxt.After(end) {
			nxt = end
		}
		out = append(out, [2]time.Time{cur, nxt})
	}
	return out, nil
}

func parseDateTime(s string) (time.Time, error) {
	for _, layout := range []string{"2006-01-02 15:04:05", time.RFC3339, "2006-01-02"} {
		if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
			return t.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("unsupported datetime %q", s)
}

func parseSplitInterval(s string) (time.Duration, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	if strings.HasSuffix(s, "d") {
		days, err := strconv.Atoi(strings.TrimSuffix(s, "d"))
		if err != nil || days <= 0 {
			return 0, fmt.Errorf("invalid splitInterval %q", s)
		}
		return time.Duration(days) * 24 * time.Hour, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("invalid splitInterval %q", s)
	}
	return d, nil
}
