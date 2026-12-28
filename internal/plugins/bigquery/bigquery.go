package bigquery

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/civil"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/config"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterReader("bigqueryreader", func() spi.Reader {
		return &Reader{}
	})
	spi.RegisterWriter("bigquerywriter", func() spi.Writer {
		return &Writer{}
	})
}

type authConfig struct {
	ProjectID       string
	Location        string
	Endpoint        string
	CredentialsFile string
	CredentialsJSON string
}

func validateAuth(cfg *authConfig) error {
	cfg.ProjectID = strings.TrimSpace(cfg.ProjectID)
	cfg.Location = strings.TrimSpace(cfg.Location)
	cfg.Endpoint = strings.TrimSpace(cfg.Endpoint)
	cfg.CredentialsFile = strings.TrimSpace(cfg.CredentialsFile)
	cfg.CredentialsJSON = strings.TrimSpace(cfg.CredentialsJSON)

	if cfg.ProjectID == "" {
		return fmt.Errorf("projectId is required")
	}
	if cfg.CredentialsFile != "" && cfg.CredentialsJSON != "" {
		return fmt.Errorf("credentialsFile and credentialsJson cannot both be configured")
	}
	if cfg.Endpoint != "" && !strings.Contains(cfg.Endpoint, "://") {
		cfg.Endpoint = "http://" + cfg.Endpoint
	}
	return nil
}

func newBQClient(ctx context.Context, cfg authConfig) (*bigquery.Client, error) {
	var opts []option.ClientOption
	if cfg.Endpoint != "" {
		opts = append(opts, option.WithEndpoint(cfg.Endpoint))
	}
	switch {
	case cfg.CredentialsFile != "":
		opts = append(opts, option.WithAuthCredentialsFile(option.ServiceAccount, cfg.CredentialsFile))
	case cfg.CredentialsJSON != "":
		opts = append(opts, option.WithAuthCredentialsJSON(option.ServiceAccount, []byte(cfg.CredentialsJSON)))
	case cfg.Endpoint != "":
		// Custom endpoint without credentials targets local emulators such as bigquery-emulator.
		opts = append(opts, option.WithoutAuthentication())
	}

	client, err := bigquery.NewClient(ctx, cfg.ProjectID, opts...)
	if err != nil {
		return nil, fmt.Errorf("create BigQuery client: %w", err)
	}
	if cfg.Location != "" {
		client.Location = cfg.Location
	}
	return client, nil
}

type readerParam struct {
	ProjectID          string          `json:"projectId"`
	Dataset            string          `json:"dataset"`
	Table              string          `json:"table"`
	Column             []string        `json:"column"`
	Where              string          `json:"where"`
	QuerySQL           json.RawMessage `json:"querySql"`
	Location           string          `json:"location"`
	CredentialsFile    string          `json:"credentialsFile"`
	CredentialsJSON    string          `json:"credentialsJson"`
	Endpoint           string          `json:"endpoint"`
	PageSize           int64           `json:"pageSize"`
	UseLegacySQL       config.FlexBool `json:"useLegacySql"`
	MaximumBytesBilled int64           `json:"maximumBytesBilled"`
}

type Reader struct {
	auth               authConfig
	dataset            string
	table              string
	columns            []string
	where              string
	querySQLs          []string
	pageSize           int64
	useLegacySQL       bool
	maximumBytesBilled int64
	schema             *columnar.Schema
	client             *bigquery.Client
}

func (r *Reader) Init(raw json.RawMessage) error {
	var p readerParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse bigqueryreader parameter: %w", err)
	}
	auth := authConfig{
		ProjectID:       p.ProjectID,
		Location:        p.Location,
		Endpoint:        p.Endpoint,
		CredentialsFile: p.CredentialsFile,
		CredentialsJSON: p.CredentialsJSON,
	}
	if err := validateAuth(&auth); err != nil {
		return fmt.Errorf("bigqueryreader: %w", err)
	}

	querySQLs, err := parseQuerySQL(p.QuerySQL)
	if err != nil {
		return fmt.Errorf("bigqueryreader: parse querySql: %w", err)
	}

	dataset := strings.TrimSpace(p.Dataset)
	table := strings.TrimSpace(p.Table)
	if len(querySQLs) == 0 {
		if dataset == "" || table == "" {
			return fmt.Errorf("bigqueryreader: dataset and table are required when querySql is not set")
		}
	}

	cols := p.Column
	if len(cols) == 0 {
		cols = []string{"*"}
	}

	pageSize := p.PageSize
	if pageSize <= 0 {
		pageSize = 10000
	}

	r.auth = auth
	r.dataset = dataset
	r.table = table
	r.columns = cols
	r.where = strings.TrimSpace(p.Where)
	r.querySQLs = querySQLs
	r.pageSize = pageSize
	r.useLegacySQL = p.UseLegacySQL.Bool()
	r.maximumBytesBilled = p.MaximumBytesBilled

	// Determine schema field names for the bounded batch pool.
	fieldNames := r.inferFieldNames()
	fields := make([]columnar.Field, len(fieldNames))
	for i, name := range fieldNames {
		fields[i] = columnar.Field{Name: name, Type: columnar.TypeString}
	}
	r.schema = &columnar.Schema{Fields: fields}
	return nil
}

var selectClauseRe = regexp.MustCompile(`(?is)^\s*SELECT\s+(?:DISTINCT\s+)?(.*?)\s+FROM\s+`)

func (r *Reader) inferFieldNames() []string {
	if len(r.querySQLs) > 0 {
		if cols := extractSelectColumns(r.querySQLs[0]); len(cols) > 0 {
			return cols
		}
	}
	if len(r.columns) > 0 && !(len(r.columns) == 1 && strings.TrimSpace(r.columns[0]) == "*") {
		out := make([]string, len(r.columns))
		for i, c := range r.columns {
			out[i] = strings.TrimSpace(c)
		}
		return out
	}
	return []string{"row"}
}

func extractSelectColumns(sqlStr string) []string {
	m := selectClauseRe.FindStringSubmatch(sqlStr)
	if m == nil {
		return nil
	}
	proj := strings.TrimSpace(m[1])
	if proj == "*" {
		return nil
	}
	parts := strings.Split(proj, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		fields := strings.Fields(p)
		name := fields[len(fields)-1]
		name = strings.Trim(name, "`\"")
		out = append(out, name)
	}
	return out
}

func (r *Reader) buildTableSQL() string {
	colExpr := strings.Join(r.columns, ", ")
	sqlStr := fmt.Sprintf("SELECT %s FROM `%s.%s.%s`", colExpr, r.auth.ProjectID, r.dataset, r.table)
	if r.where != "" {
		sqlStr += " WHERE " + r.where
	}
	return sqlStr
}

func (r *Reader) Schema() *columnar.Schema {
	return r.schema
}

func (r *Reader) Plan(_ int) ([]spi.Split, error) {
	sqls := r.querySQLs
	if len(sqls) == 0 {
		sqls = []string{r.buildTableSQL()}
	}
	splits := make([]spi.Split, 0, len(sqls))
	for i, q := range sqls {
		payload, _ := json.Marshal(struct {
			SQL string `json:"sql"`
		}{SQL: q})
		splits = append(splits, spi.Split{
			ID:      fmt.Sprintf("bq-%04d", i),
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
		return fmt.Errorf("bigqueryreader: decode split: %w", err)
	}

	if r.client == nil {
		c, err := newBQClient(ctx, r.auth)
		if err != nil {
			return fmt.Errorf("bigqueryreader: %w", err)
		}
		r.client = c
	}

	q := r.client.Query(pl.SQL)
	if r.dataset != "" {
		q.DefaultDatasetID = r.dataset
	}
	q.UseLegacySQL = r.useLegacySQL
	if r.maximumBytesBilled > 0 {
		q.MaxBytesBilled = r.maximumBytesBilled
	}

	it, err := q.Read(ctx)
	if err != nil {
		return fmt.Errorf("bigqueryreader: execute query: %w", err)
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

	for {
		var row []bigquery.Value
		err := it.Next(&row)
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return fmt.Errorf("bigqueryreader: iterate row: %w", err)
		}

		if len(batch.Columns) == 1 && len(row) > 1 {
			encoded, _ := json.Marshal(row)
			batch.Columns[0].AppendString(string(encoded))
		} else {
			for colIdx := range batch.Columns {
				if colIdx >= len(row) || row[colIdx] == nil {
					batch.Columns[colIdx].AppendNull()
					continue
				}
				batch.Columns[colIdx].AppendString(formatBQValue(row[colIdx]))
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
	if r.client != nil {
		return r.client.Close()
	}
	return nil
}

func formatBQValue(v bigquery.Value) string {
	switch val := v.(type) {
	case string:
		return val
	case int64:
		return strconv.FormatInt(val, 10)
	case float64:
		return strconv.FormatFloat(val, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(val)
	case []byte:
		return string(val)
	case time.Time:
		return val.UTC().Format(time.RFC3339Nano)
	case civil.Date:
		return val.String()
	case civil.Time:
		return val.String()
	case civil.DateTime:
		return val.Date.String() + " " + val.Time.String()
	case *big.Rat:
		if val == nil {
			return ""
		}
		return trimDecimalTrailingZeros(bigquery.NumericString(val))
	default:
		b, err := json.Marshal(val)
		if err == nil {
			return string(b)
		}
		return fmt.Sprintf("%v", val)
	}
}

func trimDecimalTrailingZeros(s string) string {
	if !strings.ContainsRune(s, '.') {
		return s
	}
	s = strings.TrimRight(s, "0")
	return strings.TrimSuffix(s, ".")
}

type writerParam struct {
	ProjectID           string          `json:"projectId"`
	Dataset             string          `json:"dataset"`
	Table               string          `json:"table"`
	Column              []string        `json:"column"`
	Location            string          `json:"location"`
	CredentialsFile     string          `json:"credentialsFile"`
	CredentialsJSON     string          `json:"credentialsJson"`
	Endpoint            string          `json:"endpoint"`
	WriteMode           string          `json:"writeMode"`
	PreSQL              []string        `json:"preSql"`
	PostSQL             []string        `json:"postSql"`
	BatchSize           int             `json:"batchSize"`
	BatchByteSize       int64           `json:"batchByteSize"`
	MaxBadRecords       int64           `json:"maxBadRecords"`
	IgnoreUnknownValues config.FlexBool `json:"ignoreUnknownValues"`
}

type Writer struct {
	auth                authConfig
	dataset             string
	table               string
	columns             []string
	wildcard            bool
	writeMode           string
	preSQL              []string
	postSQL             []string
	batchSize           int
	batchByteSize       int64
	maxBadRecords       int64
	ignoreUnknownValues bool

	client       *bigquery.Client
	resolvedCols []*bigquery.FieldSchema
}

func (w *Writer) Init(raw json.RawMessage, _ string) error {
	var p writerParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse bigquerywriter parameter: %w", err)
	}
	auth := authConfig{
		ProjectID:       p.ProjectID,
		Location:        p.Location,
		Endpoint:        p.Endpoint,
		CredentialsFile: p.CredentialsFile,
		CredentialsJSON: p.CredentialsJSON,
	}
	if err := validateAuth(&auth); err != nil {
		return fmt.Errorf("bigquerywriter: %w", err)
	}
	if strings.TrimSpace(p.Dataset) == "" {
		return fmt.Errorf("bigquerywriter: dataset is required")
	}
	if strings.TrimSpace(p.Table) == "" {
		return fmt.Errorf("bigquerywriter: table is required")
	}
	if len(p.Column) == 0 {
		return fmt.Errorf("bigquerywriter: column is required")
	}

	mode, err := normalizeWriteMode(p.WriteMode)
	if err != nil {
		return fmt.Errorf("bigquerywriter: %w", err)
	}

	batchSize := p.BatchSize
	if batchSize <= 0 {
		batchSize = 10000
	}
	batchByteSize := p.BatchByteSize
	if batchByteSize <= 0 {
		batchByteSize = 32 * 1024 * 1024
	}

	w.auth = auth
	w.dataset = strings.TrimSpace(p.Dataset)
	w.table = strings.TrimSpace(p.Table)
	w.columns = p.Column
	w.wildcard = len(p.Column) == 1 && strings.TrimSpace(p.Column[0]) == "*"
	w.writeMode = mode
	w.preSQL = p.PreSQL
	w.postSQL = p.PostSQL
	w.batchSize = batchSize
	w.batchByteSize = batchByteSize
	w.maxBadRecords = p.MaxBadRecords
	w.ignoreUnknownValues = p.IgnoreUnknownValues.Bool()
	return nil
}

func normalizeWriteMode(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "append", "write_append":
		return "append", nil
	case "truncate", "overwrite", "write_truncate":
		return "truncate", nil
	case "empty", "write_empty":
		return "empty", nil
	default:
		return "", fmt.Errorf("unsupported writeMode %q (expected append, truncate, or empty)", raw)
	}
}

func (w *Writer) execSQL(ctx context.Context, sqlStr string) error {
	q := w.client.Query(sqlStr)
	q.DefaultDatasetID = w.dataset
	job, err := q.Run(ctx)
	if err != nil {
		return err
	}
	status, err := job.Wait(ctx)
	if err != nil {
		return err
	}
	return status.Err()
}

func (w *Writer) Prepare(ctx context.Context, schema *columnar.Schema) error {
	client, err := newBQClient(ctx, w.auth)
	if err != nil {
		return fmt.Errorf("bigquerywriter: %w", err)
	}
	w.client = client

	for _, sqlStr := range w.preSQL {
		if strings.TrimSpace(sqlStr) == "" {
			continue
		}
		if err := w.execSQL(ctx, sqlStr); err != nil {
			return fmt.Errorf("bigquerywriter: preSql %q: %w", sqlStr, err)
		}
	}

	tbl := w.client.Dataset(w.dataset).Table(w.table)
	meta, err := tbl.Metadata(ctx)
	if err != nil {
		return fmt.Errorf("bigquerywriter: fetch metadata for %s.%s: %w", w.dataset, w.table, err)
	}

	if w.wildcard {
		w.resolvedCols = meta.Schema
	} else {
		byLower := make(map[string]*bigquery.FieldSchema, len(meta.Schema))
		for _, f := range meta.Schema {
			byLower[strings.ToLower(f.Name)] = f
		}
		resolved := make([]*bigquery.FieldSchema, 0, len(w.columns))
		for _, c := range w.columns {
			f, ok := byLower[strings.ToLower(strings.TrimSpace(c))]
			if !ok {
				return fmt.Errorf("bigquerywriter: column %q not found in table %s.%s", c, w.dataset, w.table)
			}
			resolved = append(resolved, f)
		}
		w.resolvedCols = resolved
	}

	if schema != nil && len(schema.Fields) != len(w.resolvedCols) {
		return fmt.Errorf("bigquerywriter: input schema has %d columns, target expects %d",
			len(schema.Fields), len(w.resolvedCols))
	}

	fqTable := fmt.Sprintf("`%s.%s.%s`", w.auth.ProjectID, w.dataset, w.table)
	switch w.writeMode {
	case "truncate":
		if err := w.execSQL(ctx, "TRUNCATE TABLE "+fqTable); err != nil {
			return fmt.Errorf("bigquerywriter: truncate %s: %w", fqTable, err)
		}
	case "empty":
		q := w.client.Query("SELECT 1 FROM " + fqTable + " LIMIT 1")
		q.DefaultDatasetID = w.dataset
		it, err := q.Read(ctx)
		if err != nil {
			return fmt.Errorf("bigquerywriter: empty check on %s: %w", fqTable, err)
		}
		var row []bigquery.Value
		if err := it.Next(&row); err == nil {
			return fmt.Errorf("bigquerywriter: target table %s is not empty (writeMode=empty)", fqTable)
		} else if !errors.Is(err, iterator.Done) {
			return fmt.Errorf("bigquerywriter: empty check iterate: %w", err)
		}
	}
	return nil
}

func (w *Writer) OpenSplit(_ context.Context, _ string) (spi.SplitWriter, error) {
	return &bqSplitWriter{parent: w}, nil
}

func (w *Writer) CommitJob(ctx context.Context, _ []string) error {
	for _, sqlStr := range w.postSQL {
		if strings.TrimSpace(sqlStr) == "" {
			continue
		}
		if err := w.execSQL(ctx, sqlStr); err != nil {
			return fmt.Errorf("bigquerywriter: postSql %q: %w", sqlStr, err)
		}
	}
	return nil
}

func (w *Writer) Close() error {
	if w.client != nil {
		return w.client.Close()
	}
	return nil
}

type bqSplitWriter struct {
	parent  *Writer
	buf     bytes.Buffer
	pending int
}

type dirtyRecordError struct {
	count int64
	err   error
}

func (e *dirtyRecordError) Error() string {
	return fmt.Sprintf("%d dirty row(s): %v", e.count, e.err)
}

func (e *dirtyRecordError) Unwrap() error { return e.err }

func (e *dirtyRecordError) FailedRows() int64 { return e.count }

func (s *bqSplitWriter) WriteBatch(ctx context.Context, batch *columnar.Batch) error {
	if len(batch.Columns) != len(s.parent.resolvedCols) {
		return fmt.Errorf("bigquerywriter: batch has %d columns, expected %d",
			len(batch.Columns), len(s.parent.resolvedCols))
	}

	var (
		dirtyCount int64
		lastErr    error
	)
	for row := range batch.NumRows {
		line, err := serializeNDJSONRow(batch, row, s.parent.resolvedCols)
		if err != nil {
			dirtyCount++
			lastErr = fmt.Errorf("bigquerywriter: serialize row %d: %w", row, err)
			continue
		}
		s.buf.Write(line)
		s.buf.WriteByte('\n')
		s.pending++

		if s.pending >= s.parent.batchSize || int64(s.buf.Len()) >= s.parent.batchByteSize {
			if err := s.flush(ctx); err != nil {
				return err
			}
		}
	}
	if dirtyCount > 0 {
		return &dirtyRecordError{count: dirtyCount, err: lastErr}
	}
	return nil
}

func (s *bqSplitWriter) Commit(ctx context.Context) error {
	return s.flush(ctx)
}

func (s *bqSplitWriter) Abort(_ context.Context) error {
	s.buf.Reset()
	s.pending = 0
	return nil
}

func (s *bqSplitWriter) flush(ctx context.Context) error {
	if s.pending == 0 {
		return nil
	}
	data := append([]byte(nil), s.buf.Bytes()...)
	count := s.pending
	s.buf.Reset()
	s.pending = 0

	src := bigquery.NewReaderSource(bytes.NewReader(data))
	src.SourceFormat = bigquery.JSON
	src.MaxBadRecords = s.parent.maxBadRecords
	src.IgnoreUnknownValues = s.parent.ignoreUnknownValues

	loader := s.parent.client.Dataset(s.parent.dataset).Table(s.parent.table).LoaderFrom(src)
	loader.WriteDisposition = bigquery.WriteAppend
	job, err := loader.Run(ctx)
	if err != nil {
		return fmt.Errorf("bigquerywriter: start load job (%d rows): %w", count, err)
	}
	status, err := job.Wait(ctx)
	if err != nil {
		return fmt.Errorf("bigquerywriter: wait load job (%d rows): %w", count, err)
	}
	if err := status.Err(); err != nil {
		return fmt.Errorf("bigquerywriter: load job failed (%d rows): %w", count, err)
	}
	return nil
}

func serializeNDJSONRow(batch *columnar.Batch, row int, fields []*bigquery.FieldSchema) ([]byte, error) {
	obj := make(map[string]any, len(fields))
	for i, f := range fields {
		cv := &batch.Columns[i]
		if cv.IsNull(row) {
			obj[f.Name] = nil
			continue
		}
		val, err := convertColumnForBQ(cv, row, f)
		if err != nil {
			return nil, fmt.Errorf("column %q: %w", f.Name, err)
		}
		obj[f.Name] = val
	}
	return json.Marshal(obj)
}

func convertColumnForBQ(cv *columnar.ColumnVector, row int, f *bigquery.FieldSchema) (any, error) {
	switch f.Type {
	case bigquery.IntegerFieldType, "INT64":
		switch cv.Type {
		case columnar.TypeLong:
			return cv.Int64s[row], nil
		default:
			return strconv.ParseInt(strings.TrimSpace(columnToText(cv, row)), 10, 64)
		}
	case bigquery.FloatFieldType, "FLOAT64":
		switch cv.Type {
		case columnar.TypeDouble:
			return cv.Float64s[row], nil
		default:
			return strconv.ParseFloat(strings.TrimSpace(columnToText(cv, row)), 64)
		}
	case bigquery.BooleanFieldType, "BOOL":
		switch cv.Type {
		case columnar.TypeBool:
			return cv.Bools[row], nil
		default:
			return strconv.ParseBool(strings.TrimSpace(columnToText(cv, row)))
		}
	case bigquery.BytesFieldType:
		if cv.Type == columnar.TypeBytes {
			return base64.StdEncoding.EncodeToString(cv.BytesAt(row)), nil
		}
		return base64.StdEncoding.EncodeToString([]byte(columnToText(cv, row))), nil
	case bigquery.DateFieldType:
		switch cv.Type {
		case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
			return time.UnixMicro(cv.Int64s[row]).UTC().Format("2006-01-02"), nil
		default:
			return columnToText(cv, row), nil
		}
	case bigquery.TimeFieldType:
		switch cv.Type {
		case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
			return time.UnixMicro(cv.Int64s[row]).UTC().Format("15:04:05.000000"), nil
		default:
			return columnToText(cv, row), nil
		}
	case bigquery.DateTimeFieldType:
		switch cv.Type {
		case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
			return time.UnixMicro(cv.Int64s[row]).UTC().Format("2006-01-02 15:04:05.000000"), nil
		default:
			return columnToText(cv, row), nil
		}
	case bigquery.TimestampFieldType:
		switch cv.Type {
		case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
			return time.UnixMicro(cv.Int64s[row]).UTC().Format(time.RFC3339Nano), nil
		default:
			return columnToText(cv, row), nil
		}
	case bigquery.RecordFieldType:
		var parsed any
		if err := json.Unmarshal([]byte(columnToText(cv, row)), &parsed); err != nil {
			return nil, fmt.Errorf("parse JSON for RECORD field: %w", err)
		}
		return parsed, nil
	}

	if f.Repeated {
		var arr any
		if err := json.Unmarshal([]byte(columnToText(cv, row)), &arr); err != nil {
			return nil, fmt.Errorf("parse JSON for ARRAY field: %w", err)
		}
		return arr, nil
	}

	switch cv.Type {
	case columnar.TypeLong:
		return cv.Int64s[row], nil
	case columnar.TypeDouble:
		return cv.Float64s[row], nil
	case columnar.TypeBool:
		return cv.Bools[row], nil
	case columnar.TypeDate:
		return time.UnixMicro(cv.Int64s[row]).UTC().Format("2006-01-02"), nil
	case columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		return time.UnixMicro(cv.Int64s[row]).UTC().Format(time.RFC3339Nano), nil
	default:
		return string(cv.BytesAt(row)), nil
	}
}

func columnToText(cv *columnar.ColumnVector, row int) string {
	switch cv.Type {
	case columnar.TypeString, columnar.TypeBytes:
		return string(cv.BytesAt(row))
	case columnar.TypeLong:
		return strconv.FormatInt(cv.Int64s[row], 10)
	case columnar.TypeDouble:
		return strconv.FormatFloat(cv.Float64s[row], 'f', -1, 64)
	case columnar.TypeBool:
		return strconv.FormatBool(cv.Bools[row])
	case columnar.TypeDate:
		return time.UnixMicro(cv.Int64s[row]).UTC().Format("2006-01-02")
	case columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		return time.UnixMicro(cv.Int64s[row]).UTC().Format(time.RFC3339Nano)
	default:
		return ""
	}
}

func parseQuerySQL(raw json.RawMessage) ([]string, error) {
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
	var out []string
	for _, s := range list {
		if strings.TrimSpace(s) != "" {
			out = append(out, strings.TrimSpace(s))
		}
	}
	return out, nil
}
