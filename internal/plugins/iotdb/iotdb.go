package iotdb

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
	spi.RegisterReader("iotdbreader", func() spi.Reader {
		return &Reader{}
	})
	spi.RegisterWriter("iotdbwriter", func() spi.Writer {
		return &Writer{}
	})
}

// restClient communicates with Apache IoTDB's REST v2 API (pure Go, zero CGO).
type restClient struct {
	baseURL    string
	username   string
	password   string
	httpClient *http.Client
}

func parseIoTDBEndpoint(endpoint, jdbcURL string) (string, string, error) {
	dialect := ""
	if strings.TrimSpace(endpoint) != "" {
		ep := strings.TrimSpace(endpoint)
		if !strings.Contains(ep, "://") {
			ep = "http://" + ep
		}
		return strings.TrimRight(ep, "/"), dialect, nil
	}

	raw := strings.TrimSpace(jdbcURL)
	if raw == "" {
		return "", "", fmt.Errorf("endpoint or connection.jdbcUrl is required")
	}
	cleaned := strings.TrimPrefix(raw, "jdbc:iotdb://")
	if !strings.Contains(cleaned, "://") {
		cleaned = "http://" + cleaned
	}
	u, err := url.Parse(cleaned)
	if err != nil {
		return "", "", fmt.Errorf("invalid jdbcUrl %q: %w", raw, err)
	}
	if d := u.Query().Get("sql_dialect"); d != "" {
		dialect = strings.ToLower(strings.TrimSpace(d))
	}
	host := u.Hostname()
	port := u.Port()
	// Default IoTDB Thrift RPC port 6667 maps to REST v2 port 18080.
	if port == "" || port == "6667" {
		port = "18080"
	}
	return fmt.Sprintf("%s://%s:%s", u.Scheme, host, port), dialect, nil
}

func (c *restClient) postJSON(ctx context.Context, path string, payload any) ([]byte, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.username != "" {
		req.SetBasicAuth(c.username, c.password)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("IoTDB REST %s HTTP %d: %s", path, resp.StatusCode, string(respBytes))
	}
	return respBytes, nil
}

type connObj struct {
	JDBCURL  string   `json:"jdbcUrl"`
	QuerySQL []string `json:"querySql"`
	Table    string   `json:"table"`
	Column   []string `json:"column"`
}

func parseConnObj(raw json.RawMessage) (connObj, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return connObj{}, nil
	}
	if strings.HasPrefix(trimmed, "[") {
		var list []connObj
		if err := json.Unmarshal(raw, &list); err != nil {
			return connObj{}, err
		}
		if len(list) > 0 {
			return list[0], nil
		}
		return connObj{}, nil
	}
	var c connObj
	if err := json.Unmarshal(raw, &c); err != nil {
		return connObj{}, err
	}
	return c, nil
}

type readerParam struct {
	Endpoint           string          `json:"endpoint"`
	Connection         json.RawMessage `json:"connection"`
	Username           string          `json:"username"`
	Password           string          `json:"password"`
	SQLDialect         string          `json:"sqlDialect"`
	Device             string          `json:"device"`
	Measurements       []string        `json:"measurements"`
	Where              string          `json:"where"`
	TimeColumnPosition int             `json:"timeColumnPosition"`
	FetchSize          int             `json:"fetchSize"`
	Table              string          `json:"table"`
	Column             []string        `json:"column"`
	BeginDateTime      string          `json:"beginDateTime"`
	EndDateTime        string          `json:"endDateTime"`
	SplitInterval      string          `json:"splitInterval"`
}

type Reader struct {
	client             *restClient
	dialect            string
	device             string
	measurements       []string
	table              string
	columns            []string
	where              string
	querySQLs          []string
	timeColumnPosition int
	beginDateTime      string
	endDateTime        string
	splitInterval      string
	schema             *columnar.Schema
}

func (r *Reader) Init(raw json.RawMessage) error {
	var p readerParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse iotdbreader parameter: %w", err)
	}
	conn, err := parseConnObj(p.Connection)
	if err != nil {
		return fmt.Errorf("iotdbreader: parse connection: %w", err)
	}
	baseURL, inferredDialect, err := parseIoTDBEndpoint(p.Endpoint, conn.JDBCURL)
	if err != nil {
		return fmt.Errorf("iotdbreader: %w", err)
	}

	dialect := strings.ToLower(strings.TrimSpace(p.SQLDialect))
	if dialect == "" {
		dialect = inferredDialect
	}
	if dialect == "" {
		dialect = "tree"
	}
	if dialect != "tree" && dialect != "table" {
		return fmt.Errorf("iotdbreader: unsupported sqlDialect %q", dialect)
	}

	table := strings.TrimSpace(p.Table)
	if table == "" {
		table = strings.TrimSpace(conn.Table)
	}
	columns := p.Column
	if len(columns) == 0 {
		columns = conn.Column
	}

	if len(conn.QuerySQL) == 0 {
		if dialect == "tree" {
			if strings.TrimSpace(p.Device) == "" {
				return fmt.Errorf("iotdbreader: device is required in tree model")
			}
			if len(p.Measurements) == 0 {
				return fmt.Errorf("iotdbreader: measurements is required in tree model")
			}
		} else if table == "" {
			return fmt.Errorf("iotdbreader: table is required in table model")
		}
	}

	var fields []columnar.Field
	if dialect == "tree" && len(p.Measurements) > 0 && !(len(p.Measurements) == 1 && p.Measurements[0] == "*") {
		total := len(p.Measurements) + 1
		pos := clampPos(p.TimeColumnPosition, total-1)
		fields = make([]columnar.Field, total)
		mIdx := 0
		for i := range total {
			if i == pos {
				fields[i] = columnar.Field{Name: "time", Type: columnar.TypeTimestampTZ}
			} else {
				fields[i] = columnar.Field{Name: p.Measurements[mIdx], Type: columnar.TypeString}
				mIdx++
			}
		}
	} else if dialect == "table" && len(columns) > 0 && !(len(columns) == 1 && columns[0] == "*") {
		for _, c := range columns {
			dt := columnar.TypeString
			if strings.EqualFold(strings.TrimSpace(c), "time") {
				dt = columnar.TypeTimestampTZ
			}
			fields = append(fields, columnar.Field{Name: strings.TrimSpace(c), Type: dt})
		}
	} else {
		fields = []columnar.Field{
			{Name: "time", Type: columnar.TypeTimestampTZ},
			{Name: "data", Type: columnar.TypeString},
		}
	}

	r.client = &restClient{
		baseURL:    baseURL,
		username:   strings.TrimSpace(p.Username),
		password:   p.Password,
		httpClient: &http.Client{Timeout: 60 * time.Second},
	}
	r.dialect = dialect
	r.device = strings.TrimSpace(p.Device)
	r.measurements = p.Measurements
	r.table = table
	r.columns = columns
	r.where = strings.TrimSpace(p.Where)
	r.querySQLs = conn.QuerySQL
	r.timeColumnPosition = p.TimeColumnPosition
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
		ranges, err := buildIoTDBTimeRanges(r.beginDateTime, r.endDateTime, r.splitInterval)
		if err != nil {
			return nil, fmt.Errorf("iotdbreader: %w", err)
		}
		var baseSQL string
		if r.dialect == "tree" {
			baseSQL = fmt.Sprintf("SELECT %s FROM %s", strings.Join(r.measurements, ", "), r.device)
		} else {
			colList := "*"
			if len(r.columns) > 0 {
				colList = strings.Join(r.columns, ", ")
			}
			baseSQL = fmt.Sprintf("SELECT %s FROM %s", colList, r.table)
		}
		if len(ranges) == 0 {
			if r.where != "" {
				baseSQL += " WHERE " + r.where
			}
			sqls = []string{baseSQL}
		} else {
			for _, rng := range ranges {
				cond := fmt.Sprintf("time >= %d AND time < %d", rng[0].UnixMilli(), rng[1].UnixMilli())
				if r.where != "" {
					cond = "(" + r.where + ") AND " + cond
				}
				sqls = append(sqls, baseSQL+" WHERE "+cond)
			}
		}
	}

	splits := make([]spi.Split, 0, len(sqls))
	for i, q := range sqls {
		payload, _ := json.Marshal(struct {
			SQL string `json:"sql"`
		}{SQL: q})
		splits = append(splits, spi.Split{
			ID:      fmt.Sprintf("iotdb-%04d", i),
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
		return fmt.Errorf("iotdbreader: decode split: %w", err)
	}

	if r.dialect == "table" {
		return r.readTableSplit(ctx, sp.ID, pl.SQL, pool, sink)
	}
	return r.readTreeSplit(ctx, sp.ID, pl.SQL, pool, sink)
}

func (r *Reader) readTreeSplit(ctx context.Context, splitID, sqlStr string, pool *columnar.BoundedPool, sink spi.BatchSink) error {
	respBytes, err := r.client.postJSON(ctx, "/rest/v2/query", map[string]any{"sql": sqlStr})
	if err != nil {
		return fmt.Errorf("iotdbreader: tree query: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(respBytes))
	dec.UseNumber()
	var res struct {
		Code        int      `json:"code"`
		Message     string   `json:"message"`
		Expressions []string `json:"expressions"`
		Timestamps  []int64  `json:"timestamps"`
		Values      [][]any  `json:"values"`
	}
	if err := dec.Decode(&res); err != nil {
		return fmt.Errorf("iotdbreader: decode tree response: %w", err)
	}
	if res.Code != 0 && res.Code != 200 {
		return fmt.Errorf("iotdbreader: query error code=%d message=%q", res.Code, res.Message)
	}
	if len(res.Timestamps) == 0 {
		return nil
	}

	maxRows := pool.BatchSize()
	timePos := clampPos(r.timeColumnPosition, len(r.schema.Fields)-1)

	for start := 0; start < len(res.Timestamps); start += maxRows {
		end := min(start+maxRows, len(res.Timestamps))
		batch, err := pool.Acquire(ctx)
		if err != nil {
			return err
		}
		batch.SplitID = splitID
		for rowIdx := start; rowIdx < end; rowIdx++ {
			tsMicro := res.Timestamps[rowIdx] * 1000
			valIdx := 0
			for colIdx := range batch.Columns {
				if colIdx == timePos {
					batch.Columns[colIdx].AppendInt64(tsMicro)
					continue
				}
				if valIdx < len(res.Values) && rowIdx < len(res.Values[valIdx]) && res.Values[valIdx][rowIdx] != nil {
					batch.Columns[colIdx].AppendString(formatAny(res.Values[valIdx][rowIdx]))
				} else {
					batch.Columns[colIdx].AppendNull()
				}
				valIdx++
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

func (r *Reader) readTableSplit(ctx context.Context, splitID, sqlStr string, pool *columnar.BoundedPool, sink spi.BatchSink) error {
	db := ""
	if parts := strings.SplitN(r.table, ".", 2); len(parts) == 2 {
		db = parts[0]
	}
	respBytes, err := r.client.postJSON(ctx, "/rest/table/v1/query", map[string]any{
		"sql":      sqlStr,
		"database": db,
	})
	if err != nil {
		return fmt.Errorf("iotdbreader: table query: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(respBytes))
	dec.UseNumber()
	var res struct {
		Code        int      `json:"code"`
		Message     string   `json:"message"`
		ColumnNames []string `json:"column_names"`
		Dataset     [][]any  `json:"dataset"`
		Values      [][]any  `json:"values"`
	}
	if err := dec.Decode(&res); err != nil {
		return fmt.Errorf("iotdbreader: decode table response: %w", err)
	}
	if res.Code != 0 && res.Code != 200 {
		return fmt.Errorf("iotdbreader: table query error code=%d message=%q", res.Code, res.Message)
	}
	// REST table v1 renamed dataset to values in IoTDB 2.x; accept both.
	dataset := res.Dataset
	if len(dataset) == 0 {
		dataset = res.Values
	}
	if len(dataset) == 0 {
		return nil
	}

	maxRows := pool.BatchSize()
	for start := 0; start < len(dataset); start += maxRows {
		end := min(start+maxRows, len(dataset))
		batch, err := pool.Acquire(ctx)
		if err != nil {
			return err
		}
		batch.SplitID = splitID
		for _, row := range dataset[start:end] {
			for colIdx := range batch.Columns {
				if colIdx >= len(row) || row[colIdx] == nil {
					batch.Columns[colIdx].AppendNull()
					continue
				}
				if batch.Columns[colIdx].Type == columnar.TypeTimestampTZ {
					if ms, ok := anyToInt64(row[colIdx]); ok {
						batch.Columns[colIdx].AppendInt64(ms * 1000)
					} else {
						batch.Columns[colIdx].AppendNull()
					}
				} else {
					batch.Columns[colIdx].AppendString(formatAny(row[colIdx]))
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
	Endpoint           string          `json:"endpoint"`
	Connection         json.RawMessage `json:"connection"`
	Username           string          `json:"username"`
	Password           string          `json:"password"`
	SQLDialect         string          `json:"sqlDialect"`
	Device             string          `json:"device"`
	Measurements       []string        `json:"measurements"`
	ColumnType         []string        `json:"columnType"`
	Table              string          `json:"table"`
	Column             []string        `json:"column"`
	TimeColumnPosition int             `json:"timeColumnPosition"`
	BatchSize          int             `json:"batchSize"`
	PreSQL             []string        `json:"preSql"`
	PostSQL            []string        `json:"postSql"`
}

type Writer struct {
	client             *restClient
	dialect            string
	device             string
	measurements       []string
	columnTypes        []string
	table              string
	columns            []string
	timeColumnPosition int
	batchSize          int
	preSQL             []string
	postSQL            []string
}

func (w *Writer) Init(raw json.RawMessage, _ string) error {
	var p writerParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse iotdbwriter parameter: %w", err)
	}
	conn, err := parseConnObj(p.Connection)
	if err != nil {
		return fmt.Errorf("iotdbwriter: parse connection: %w", err)
	}
	baseURL, inferredDialect, err := parseIoTDBEndpoint(p.Endpoint, conn.JDBCURL)
	if err != nil {
		return fmt.Errorf("iotdbwriter: %w", err)
	}

	dialect := strings.ToLower(strings.TrimSpace(p.SQLDialect))
	if dialect == "" {
		dialect = inferredDialect
	}
	if dialect == "" {
		dialect = "tree"
	}

	if dialect == "tree" {
		if strings.TrimSpace(p.Device) == "" {
			return fmt.Errorf("iotdbwriter: device is required in tree model")
		}
		if len(p.Measurements) == 0 {
			return fmt.Errorf("iotdbwriter: measurements is required in tree model")
		}
		if len(p.ColumnType) > 0 && len(p.ColumnType) != len(p.Measurements) {
			return fmt.Errorf("iotdbwriter: columnType length (%d) must match measurements (%d)",
				len(p.ColumnType), len(p.Measurements))
		}
	} else {
		if strings.TrimSpace(p.Table) == "" {
			return fmt.Errorf("iotdbwriter: table is required in table model")
		}
		if len(p.Column) == 0 {
			return fmt.Errorf("iotdbwriter: column is required in table model")
		}
	}

	batchSize := p.BatchSize
	if batchSize <= 0 {
		batchSize = 1000
	}

	w.client = &restClient{
		baseURL:    baseURL,
		username:   strings.TrimSpace(p.Username),
		password:   p.Password,
		httpClient: &http.Client{Timeout: 60 * time.Second},
	}
	w.dialect = dialect
	w.device = strings.TrimSpace(p.Device)
	w.measurements = p.Measurements
	w.columnTypes = p.ColumnType
	w.table = strings.TrimSpace(p.Table)
	w.columns = p.Column
	w.timeColumnPosition = p.TimeColumnPosition
	w.batchSize = batchSize
	w.preSQL = p.PreSQL
	w.postSQL = p.PostSQL
	return nil
}

func (w *Writer) execNonQuery(ctx context.Context, sqlStr string) error {
	replaced := strings.NewReplacer("${table}", w.table, "${device}", w.device).Replace(sqlStr)
	path := "/rest/v2/nonQuery"
	payload := map[string]any{"sql": replaced}
	if w.dialect == "table" {
		path = "/rest/table/v1/nonQuery"
		if parts := strings.SplitN(w.table, ".", 2); len(parts) == 2 {
			payload["database"] = parts[0]
		}
	}
	respBytes, err := w.client.postJSON(ctx, path, payload)
	if err != nil {
		return err
	}
	var res struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(respBytes, &res); err == nil && res.Code != 0 && res.Code != 200 {
		return fmt.Errorf("IoTDB error code=%d message=%q", res.Code, res.Message)
	}
	return nil
}

func (w *Writer) Prepare(ctx context.Context, schema *columnar.Schema) error {
	if schema != nil {
		if w.dialect == "tree" && len(schema.Fields) != len(w.measurements)+1 {
			return fmt.Errorf("iotdbwriter: tree model expects %d columns (time + %d measurements), got %d",
				len(w.measurements)+1, len(w.measurements), len(schema.Fields))
		}
		if w.dialect == "table" && len(schema.Fields) != len(w.columns) {
			return fmt.Errorf("iotdbwriter: table model expects %d columns, got %d",
				len(w.columns), len(schema.Fields))
		}
	}
	for _, q := range w.preSQL {
		if strings.TrimSpace(q) == "" {
			continue
		}
		if err := w.execNonQuery(ctx, q); err != nil {
			return fmt.Errorf("iotdbwriter: preSql %q: %w", q, err)
		}
	}
	return nil
}

func (w *Writer) OpenSplit(_ context.Context, _ string) (spi.SplitWriter, error) {
	return &iotdbSplitWriter{parent: w}, nil
}

func (w *Writer) CommitJob(ctx context.Context, _ []string) error {
	for _, q := range w.postSQL {
		if strings.TrimSpace(q) == "" {
			continue
		}
		if err := w.execNonQuery(ctx, q); err != nil {
			return fmt.Errorf("iotdbwriter: postSql %q: %w", q, err)
		}
	}
	return nil
}

func (w *Writer) Close() error { return nil }

type iotdbSplitWriter struct {
	parent     *Writer
	timestamps []int64
	colValues  [][]any
	dataTypes  []string
	tableRows  []string
}

func (s *iotdbSplitWriter) WriteBatch(ctx context.Context, batch *columnar.Batch) error {
	if s.parent.dialect == "table" {
		return s.writeTableBatch(ctx, batch)
	}
	return s.writeTreeBatch(ctx, batch)
}

func (s *iotdbSplitWriter) writeTreeBatch(ctx context.Context, batch *columnar.Batch) error {
	numM := len(s.parent.measurements)
	if len(batch.Columns) != numM+1 {
		return fmt.Errorf("iotdbwriter: batch has %d columns, expected %d", len(batch.Columns), numM+1)
	}
	timePos := clampPos(s.parent.timeColumnPosition, len(batch.Columns)-1)
	if len(s.colValues) == 0 {
		s.colValues = make([][]any, numM)
		s.dataTypes = inferIoTDBTypes(batch, timePos, s.parent.columnTypes, numM)
	}

	for row := range batch.NumRows {
		tsMs, err := extractTimeMillis(&batch.Columns[timePos], row)
		if err != nil {
			return fmt.Errorf("iotdbwriter: row %d time: %w", row, err)
		}
		s.timestamps = append(s.timestamps, tsMs)
		mIdx := 0
		for colIdx := range batch.Columns {
			if colIdx == timePos {
				continue
			}
			s.colValues[mIdx] = append(s.colValues[mIdx], extractIoTDBVal(&batch.Columns[colIdx], row))
			mIdx++
		}
		if len(s.timestamps) >= s.parent.batchSize {
			if err := s.flushTree(ctx); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *iotdbSplitWriter) flushTree(ctx context.Context) error {
	if len(s.timestamps) == 0 {
		return nil
	}
	payload := map[string]any{
		"device":       s.parent.device,
		"timestamps":   s.timestamps,
		"measurements": s.parent.measurements,
		"data_types":   s.dataTypes,
		"values":       s.colValues,
		"is_aligned":   false,
	}
	s.timestamps = nil
	s.colValues = make([][]any, len(s.parent.measurements))

	respBytes, err := s.parent.client.postJSON(ctx, "/rest/v2/insertTablet", payload)
	if err != nil {
		return fmt.Errorf("iotdbwriter: insertTablet: %w", err)
	}
	var res struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(respBytes, &res); err == nil && res.Code != 0 && res.Code != 200 {
		return fmt.Errorf("iotdbwriter: insertTablet code=%d message=%q", res.Code, res.Message)
	}
	return nil
}

func (s *iotdbSplitWriter) writeTableBatch(ctx context.Context, batch *columnar.Batch) error {
	for row := range batch.NumRows {
		vals := make([]string, len(batch.Columns))
		for colIdx := range batch.Columns {
			vals[colIdx] = formatTableSQLVal(&batch.Columns[colIdx], row)
		}
		s.tableRows = append(s.tableRows, "("+strings.Join(vals, ", ")+")")
		if len(s.tableRows) >= s.parent.batchSize {
			if err := s.flushTable(ctx); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *iotdbSplitWriter) flushTable(ctx context.Context) error {
	if len(s.tableRows) == 0 {
		return nil
	}
	rows := s.tableRows
	s.tableRows = nil
	sqlStr := fmt.Sprintf("INSERT INTO %s (%s) VALUES %s",
		s.parent.table, strings.Join(s.parent.columns, ", "), strings.Join(rows, ", "))
	return s.parent.execNonQuery(ctx, sqlStr)
}

func (s *iotdbSplitWriter) Commit(ctx context.Context) error {
	if s.parent.dialect == "table" {
		return s.flushTable(ctx)
	}
	return s.flushTree(ctx)
}

func (s *iotdbSplitWriter) Abort(_ context.Context) error {
	s.timestamps = nil
	s.colValues = nil
	s.tableRows = nil
	return nil
}

func inferIoTDBTypes(batch *columnar.Batch, timePos int, explicit []string, numM int) []string {
	if len(explicit) == numM {
		out := make([]string, numM)
		for i, t := range explicit {
			out[i] = strings.ToUpper(strings.TrimSpace(t))
		}
		return out
	}
	out := make([]string, 0, numM)
	for i := range batch.Columns {
		if i == timePos {
			continue
		}
		switch batch.Columns[i].Type {
		case columnar.TypeLong:
			out = append(out, "INT64")
		case columnar.TypeDouble:
			out = append(out, "DOUBLE")
		case columnar.TypeBool:
			out = append(out, "BOOLEAN")
		case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
			out = append(out, "TIMESTAMP")
		case columnar.TypeBytes:
			out = append(out, "BLOB")
		default:
			out = append(out, "TEXT")
		}
	}
	return out
}

func extractTimeMillis(cv *columnar.ColumnVector, row int) (int64, error) {
	if cv.IsNull(row) {
		return 0, fmt.Errorf("time column is null")
	}
	switch cv.Type {
	case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		return cv.Int64s[row] / 1000, nil
	case columnar.TypeLong:
		return cv.Int64s[row], nil
	default:
		s := strings.TrimSpace(string(cv.BytesAt(row)))
		if ms, err := strconv.ParseInt(s, 10, 64); err == nil {
			return ms, nil
		}
		for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02 15:04:05"} {
			if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
				return t.UTC().UnixMilli(), nil
			}
		}
		return 0, fmt.Errorf("cannot parse time %q", s)
	}
}

func extractIoTDBVal(cv *columnar.ColumnVector, row int) any {
	if cv.IsNull(row) {
		return nil
	}
	switch cv.Type {
	case columnar.TypeLong:
		return cv.Int64s[row]
	case columnar.TypeDouble:
		return cv.Float64s[row]
	case columnar.TypeBool:
		return cv.Bools[row]
	case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		return cv.Int64s[row] / 1000
	default:
		return string(cv.BytesAt(row))
	}
}

func formatTableSQLVal(cv *columnar.ColumnVector, row int) string {
	if cv.IsNull(row) {
		return "NULL"
	}
	switch cv.Type {
	case columnar.TypeLong:
		return strconv.FormatInt(cv.Int64s[row], 10)
	case columnar.TypeDouble:
		return strconv.FormatFloat(cv.Float64s[row], 'f', -1, 64)
	case columnar.TypeBool:
		return strconv.FormatBool(cv.Bools[row])
	case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		return strconv.FormatInt(cv.Int64s[row]/1000, 10)
	default:
		return "'" + strings.ReplaceAll(string(cv.BytesAt(row)), "'", "''") + "'"
	}
}

func formatAny(v any) string {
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

func anyToInt64(v any) (int64, bool) {
	switch val := v.(type) {
	case json.Number:
		n, err := val.Int64()
		return n, err == nil
	case int64:
		return val, true
	case float64:
		return int64(val), true
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(val), 10, 64)
		return n, err == nil
	default:
		return 0, false
	}
}

func clampPos(pos, maxVal int) int {
	if pos < 0 {
		return 0
	}
	if pos > maxVal {
		return maxVal
	}
	return pos
}

func buildIoTDBTimeRanges(beginStr, endStr, intervalStr string) ([][2]time.Time, error) {
	if beginStr == "" && endStr == "" && intervalStr == "" {
		return nil, nil
	}
	if beginStr == "" || endStr == "" || intervalStr == "" {
		return nil, fmt.Errorf("beginDateTime, endDateTime, and splitInterval must all be configured together")
	}
	parseTime := func(s string) (time.Time, error) {
		if ms, err := strconv.ParseInt(s, 10, 64); err == nil {
			return time.UnixMilli(ms).UTC(), nil
		}
		for _, layout := range []string{"2006-01-02 15:04:05", time.RFC3339, "2006-01-02"} {
			if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
				return t.UTC(), nil
			}
		}
		return time.Time{}, fmt.Errorf("unsupported datetime %q", s)
	}
	begin, err := parseTime(beginStr)
	if err != nil {
		return nil, err
	}
	end, err := parseTime(endStr)
	if err != nil {
		return nil, err
	}
	if !end.After(begin) {
		return nil, fmt.Errorf("endDateTime must be after beginDateTime")
	}
	step, err := parseIoTDBInterval(intervalStr)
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

func parseIoTDBInterval(s string) (time.Duration, error) {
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
