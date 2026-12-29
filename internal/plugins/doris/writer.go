package doris

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/plugins/rdbms"
	"github.com/wgzhao/addax/internal/spi"
)

const (
	defaultBatchSize       = 2048
	defaultBatchByteSize   = 32 * 1024 * 1024 // 32 MiB
	defaultConnectTimeout  = 5000             // ms
	defaultSocketTimeout   = 600000           // ms
	defaultHostCooldownMs  = 30000            // ms
	defaultLabelPrefix     = "addax_doris_writer_"
	defaultColSeparator    = "\t"
	defaultLineDelimiter   = "\n"
	defaultMaxPublishWait  = 5 * time.Minute
	minPublishPollTimeout  = time.Second
	maxPublishPollInterval = 5 * time.Second
)

// Doris allows these characters and up to 128 chars in a label; leaving room for task/split/seq suffixes.
var labelPrefixPattern = regexp.MustCompile(`^[-_A-Za-z0-9:]{1,90}$`)

type dorisConnection struct {
	JDBCURL  rdbms.StringList `json:"jdbcUrl"`
	Table    rdbms.StringList `json:"table"`
	Database string           `json:"database"`
}

type dorisConnectionList []dorisConnection

func (c *dorisConnectionList) UnmarshalJSON(data []byte) error {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" || trimmed == "null" {
		*c = nil
		return nil
	}
	if trimmed[0] == '[' {
		var list []dorisConnection
		if err := json.Unmarshal(data, &list); err != nil {
			return err
		}
		*c = list
		return nil
	}
	var single dorisConnection
	if err := json.Unmarshal(data, &single); err != nil {
		return err
	}
	*c = []dorisConnection{single}
	return nil
}

// WriterParam mirrors Addax doriswriter JSON configuration.
type WriterParam struct {
	LoadURL          rdbms.StringList    `json:"loadUrl"`
	Username         string              `json:"username"`
	Password         string              `json:"password"`
	Database         string              `json:"database"`
	Table            rdbms.StringList    `json:"table"`
	JDBCURL          rdbms.StringList    `json:"jdbcUrl"`
	Column           []string            `json:"column"`
	BatchSize        int                 `json:"batchSize"`
	BatchByteSize    int64               `json:"batchByteSize"`
	MaxBatchRows     int                 `json:"maxBatchRows"`
	MaxBatchSize     int64               `json:"maxBatchSize"`
	ConnectTimeout   int                 `json:"connectTimeout"`
	SocketTimeout    int                 `json:"socketTimeout"`
	HostCooldownMs   int                 `json:"hostCooldownMs"`
	LoadProps        map[string]any      `json:"loadProps"`
	PreSQL           []string            `json:"preSql"`
	PostSQL          []string            `json:"postSql"`
	LabelPrefix      string              `json:"labelPrefix"`
	SequentialLabels bool                `json:"sequentialLabels"`
	StrictLoadResult bool                `json:"strictLoadResult"`
	Connection       dorisConnectionList `json:"connection"`
}

// Writer writes columnar batches into Apache Doris via HTTP Stream Load.
type Writer struct {
	param              WriterParam
	jobID              string
	database           string
	table              string
	jdbcURL            string
	columns            []string
	loadURLs           []string
	format             string // "csv" or "json"
	colSep             string
	lineDelim          string
	stripArray         bool
	headers            map[string]string
	batchRows          int
	batchBytes         int64
	labelPrefix        string
	socketTimeout      time.Duration
	cooldown           time.Duration
	maxPublishWait     time.Duration
	publishPollBaseDur time.Duration

	client *http.Client
	db     *sql.DB

	rrIdx     atomic.Uint64
	labelSeq  atomic.Uint64
	coolMu    sync.Mutex
	coolUntil map[string]time.Time
}

func NewWriter() *Writer {
	return &Writer{
		coolUntil:          make(map[string]time.Time),
		maxPublishWait:     defaultMaxPublishWait,
		publishPollBaseDur: time.Second,
	}
}

func (w *Writer) Init(raw json.RawMessage, jobID string) error {
	if err := json.Unmarshal(raw, &w.param); err != nil {
		return fmt.Errorf("parse doris writer parameter: %w", err)
	}
	w.jobID = sanitizeLabelPart(jobID)
	if w.jobID == "" {
		w.jobID = strconv.FormatInt(time.Now().UnixNano(), 10)
	}

	if len(w.param.LoadURL) == 0 {
		return fmt.Errorf("doris writer: loadUrl is required")
	}
	w.loadURLs = make([]string, 0, len(w.param.LoadURL))
	for _, u := range w.param.LoadURL {
		u = strings.TrimSpace(u)
		if u == "" {
			continue
		}
		if !strings.HasPrefix(strings.ToLower(u), "http://") && !strings.HasPrefix(strings.ToLower(u), "https://") {
			u = "http://" + u
		}
		w.loadURLs = append(w.loadURLs, strings.TrimRight(u, "/"))
	}
	if len(w.loadURLs) == 0 {
		return fmt.Errorf("doris writer: loadUrl must contain at least one valid endpoint")
	}

	w.resolveTarget()
	if w.table == "" {
		return fmt.Errorf("doris writer: table is required")
	}
	if w.database == "" {
		return fmt.Errorf("doris writer: database is required (set connection.database, database, db.table, or jdbcUrl)")
	}

	w.batchRows = w.param.BatchSize
	if w.batchRows <= 0 {
		w.batchRows = w.param.MaxBatchRows
	}
	if w.batchRows <= 0 {
		w.batchRows = defaultBatchSize
	}

	w.batchBytes = w.param.BatchByteSize
	if w.batchBytes <= 0 {
		w.batchBytes = w.param.MaxBatchSize
	}
	if w.batchBytes <= 0 {
		w.batchBytes = defaultBatchByteSize
	}

	if err := w.validateLabels(); err != nil {
		return err
	}

	socketTimeout := w.param.SocketTimeout
	if socketTimeout <= 0 {
		socketTimeout = defaultSocketTimeout
	}
	w.socketTimeout = time.Duration(socketTimeout) * time.Millisecond
	cooldownMs := w.param.HostCooldownMs
	if cooldownMs <= 0 {
		cooldownMs = defaultHostCooldownMs
	}
	w.cooldown = time.Duration(cooldownMs) * time.Millisecond

	w.parseLoadProps()

	authHeader := basicAuthHeader(w.param.Username, w.param.Password)
	w.client = &http.Client{
		Timeout: time.Duration(socketTimeout) * time.Millisecond,
		// Doris FE responds with 307 Temporary Redirect to a BE node. Go's default
		// redirect policy strips Authorization across hosts, so preserve auth and
		// Stream Load headers explicitly.
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return fmt.Errorf("stopped after 10 redirects")
			}
			for k, vals := range via[0].Header {
				if _, exists := req.Header[k]; !exists {
					req.Header[k] = vals
				}
			}
			if authHeader != "" {
				req.Header.Set("Authorization", authHeader)
			}
			return nil
		},
	}

	if (len(w.param.PreSQL) > 0 || len(w.param.PostSQL) > 0) && w.jdbcURL == "" {
		return fmt.Errorf("doris writer: preSql/postSql requires connection.jdbcUrl")
	}
	if w.jdbcURL != "" && (len(w.param.PreSQL) > 0 || len(w.param.PostSQL) > 0) {
		d := &Dialect{}
		dsn, err := d.BuildDSN(w.jdbcURL, w.param.Username, w.param.Password)
		if err != nil {
			return fmt.Errorf("doris writer build dsn: %w", err)
		}
		db, err := sql.Open(d.DriverName(), dsn)
		if err != nil {
			return fmt.Errorf("doris writer open db: %w", err)
		}
		w.db = db
	}

	return nil
}

func (w *Writer) validateLabels() error {
	prefix := w.param.LabelPrefix
	if prefix == "" {
		prefix = defaultLabelPrefix
	}
	if !labelPrefixPattern.MatchString(prefix) {
		return fmt.Errorf("doris writer: labelPrefix may only contain letters, digits, '-', '_' and ':' and be at most 90 characters long")
	}
	if w.param.SequentialLabels && !w.param.StrictLoadResult {
		// The lenient check treats an already-visible label as success, so a rerun
		// under the same prefix would succeed without writing any rows.
		return fmt.Errorf("doris writer: sequentialLabels requires strictLoadResult")
	}
	if w.param.SequentialLabels && w.param.LabelPrefix == "" {
		// Labels are unique per database; a shared default prefix collides across runs and jobs.
		return fmt.Errorf("doris writer: sequentialLabels requires a labelPrefix that is different for every run")
	}
	w.labelPrefix = prefix
	return nil
}

func (w *Writer) resolveTarget() {
	if len(w.param.Connection) > 0 {
		c := w.param.Connection[0]
		if len(c.Table) > 0 {
			w.table = strings.TrimSpace(c.Table[0])
		}
		if c.Database != "" {
			w.database = strings.TrimSpace(c.Database)
		}
		if len(c.JDBCURL) > 0 {
			w.jdbcURL = strings.TrimSpace(c.JDBCURL[0])
		}
	}
	if w.table == "" && len(w.param.Table) > 0 {
		w.table = strings.TrimSpace(w.param.Table[0])
	}
	if w.database == "" {
		w.database = strings.TrimSpace(w.param.Database)
	}
	if w.jdbcURL == "" && len(w.param.JDBCURL) > 0 {
		w.jdbcURL = strings.TrimSpace(w.param.JDBCURL[0])
	}
	if parts := strings.SplitN(w.table, ".", 2); len(parts) == 2 {
		if w.database == "" {
			w.database = strings.Trim(parts[0], "` ")
		}
		w.table = strings.Trim(parts[1], "` ")
	} else {
		w.table = strings.Trim(w.table, "` ")
	}
	if w.database == "" && w.jdbcURL != "" {
		w.database = extractDBFromJDBCURL(w.jdbcURL)
	}
}

func (w *Writer) parseLoadProps() {
	w.format = "csv"
	w.colSep = defaultColSeparator
	w.lineDelim = defaultLineDelimiter
	w.stripArray = true
	w.headers = make(map[string]string, len(w.param.LoadProps)+2)

	for k, v := range w.param.LoadProps {
		valStr := fmt.Sprint(v)
		w.headers[k] = valStr
		switch strings.ToLower(strings.TrimSpace(k)) {
		case "format":
			w.format = strings.ToLower(strings.TrimSpace(valStr))
		case "column_separator":
			w.colSep = unescapeDelimiter(valStr)
		case "line_delimiter":
			w.lineDelim = unescapeDelimiter(valStr)
		case "strip_outer_array":
			w.stripArray = strings.EqualFold(strings.TrimSpace(valStr), "true")
		}
	}
	if w.format == "json" {
		if _, ok := w.headers["strip_outer_array"]; !ok {
			w.headers["strip_outer_array"] = "true"
		}
	}
}

func (w *Writer) Prepare(ctx context.Context, schema *columnar.Schema) error {
	if len(w.param.Column) > 0 && !(len(w.param.Column) == 1 && strings.TrimSpace(w.param.Column[0]) == "*") {
		w.columns = make([]string, len(w.param.Column))
		for i, c := range w.param.Column {
			w.columns[i] = strings.Trim(strings.TrimSpace(c), "`")
		}
	} else if schema != nil && len(schema.Fields) > 0 {
		w.columns = make([]string, len(schema.Fields))
		for i, f := range schema.Fields {
			w.columns[i] = f.Name
		}
	}

	if w.db != nil && len(w.param.PreSQL) > 0 {
		d := &Dialect{}
		fullTable := d.QuoteIdent(w.database + "." + w.table)
		for _, sqlStr := range w.param.PreSQL {
			sqlStr = strings.TrimSpace(strings.ReplaceAll(sqlStr, "@table", fullTable))
			if sqlStr == "" {
				continue
			}
			if _, err := w.db.ExecContext(ctx, sqlStr); err != nil {
				return fmt.Errorf("doris writer preSql %q: %w", sqlStr, err)
			}
		}
	}
	return nil
}

func (w *Writer) OpenSplit(_ context.Context, splitID string) (spi.SplitWriter, error) {
	return &streamLoadSplitWriter{
		parent:  w,
		splitID: sanitizeLabelPart(splitID),
	}, nil
}

func (w *Writer) CommitJob(ctx context.Context, _ []string) error {
	if w.db != nil && len(w.param.PostSQL) > 0 {
		d := &Dialect{}
		fullTable := d.QuoteIdent(w.database + "." + w.table)
		for _, sqlStr := range w.param.PostSQL {
			sqlStr = strings.TrimSpace(strings.ReplaceAll(sqlStr, "@table", fullTable))
			if sqlStr == "" {
				continue
			}
			if _, err := w.db.ExecContext(ctx, sqlStr); err != nil {
				return fmt.Errorf("doris writer postSql %q: %w", sqlStr, err)
			}
		}
	}
	return nil
}

func (w *Writer) Close() error {
	if w.db != nil {
		return w.db.Close()
	}
	return nil
}

func (w *Writer) pickLoadURL() string {
	n := uint64(len(w.loadURLs))
	start := w.rrIdx.Add(1) - 1
	now := time.Now()

	w.coolMu.Lock()
	defer w.coolMu.Unlock()
	for i := range n {
		candidate := w.loadURLs[(start+i)%n]
		if until, ok := w.coolUntil[candidate]; !ok || now.After(until) {
			return candidate
		}
	}
	// All nodes are cooling down; fall back to round-robin candidate rather than failing immediately.
	return w.loadURLs[start%n]
}

func (w *Writer) markHostFailed(baseURL string) {
	w.coolMu.Lock()
	w.coolUntil[baseURL] = time.Now().Add(w.cooldown)
	w.coolMu.Unlock()
}

type streamLoadResponse struct {
	TxnID                int64  `json:"TxnId"`
	Label                string `json:"Label"`
	Status               string `json:"Status"`
	ExistingJobStatus    string `json:"ExistingJobStatus"`
	Message              string `json:"Message"`
	NumberTotalRows      *int64 `json:"NumberTotalRows"`
	NumberLoadedRows     *int64 `json:"NumberLoadedRows"`
	NumberFilteredRows   *int64 `json:"NumberFilteredRows"`
	NumberUnselectedRows *int64 `json:"NumberUnselectedRows"`
	ErrorURL             string `json:"ErrorURL"`
}

func (w *Writer) nextLabel(splitID string, splitSeq uint64) string {
	if w.param.SequentialLabels {
		return fmt.Sprintf("%s%s_%d", w.labelPrefix, splitID, splitSeq)
	}
	seq := w.labelSeq.Add(1)
	return fmt.Sprintf("%s%s_%s_%d", w.labelPrefix, w.jobID, splitID, seq)
}

func (w *Writer) sendStreamLoad(ctx context.Context, splitID string, splitSeq uint64, rowCount int64, payload []byte) error {
	label := w.nextLabel(splitID, splitSeq)

	baseURL := w.pickLoadURL()
	endpoint := fmt.Sprintf("%s/api/%s/%s/_stream_load",
		baseURL,
		url.PathEscape(w.database),
		url.PathEscape(w.table),
	)

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, endpoint, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("doris stream load build request: %w", err)
	}
	req.ContentLength = int64(len(payload))
	req.Header.Set("Expect", "100-continue")
	req.Header.Set("label", label)
	if auth := basicAuthHeader(w.param.Username, w.param.Password); auth != "" {
		req.Header.Set("Authorization", auth)
	}
	if len(w.columns) > 0 {
		req.Header.Set("columns", strings.Join(w.columns, ","))
	}
	for k, v := range w.headers {
		req.Header.Set(k, v)
	}

	resp, err := w.client.Do(req)
	if err != nil {
		w.markHostFailed(baseURL)
		return fmt.Errorf("doris stream load request to %s: %w", baseURL, err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		w.markHostFailed(baseURL)
		return fmt.Errorf("doris stream load read response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		w.markHostFailed(baseURL)
		return fmt.Errorf("doris stream load HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var slResp streamLoadResponse
	if err := json.Unmarshal(body, &slResp); err != nil {
		return fmt.Errorf("doris stream load decode response (%s): %w", strings.TrimSpace(string(body)), err)
	}

	if w.param.StrictLoadResult && slResp.Status != "Fail" {
		if err := checkLoadedCompletely(&slResp, label, rowCount, body); err != nil {
			return err
		}
		if slResp.Status == "Publish Timeout" {
			if err := w.waitUntilVisible(ctx, baseURL, label, body); err != nil {
				return err
			}
		}
		return nil
	}

	switch slResp.Status {
	case "Success", "Publish Timeout":
		if slResp.NumberFilteredRows != nil && *slResp.NumberFilteredRows > 0 {
			var total int64
			if slResp.NumberTotalRows != nil {
				total = *slResp.NumberTotalRows
			}
			return fmt.Errorf("doris stream load filtered %d/%d rows (label=%s, errorUrl=%s)",
				*slResp.NumberFilteredRows, total, slResp.Label, slResp.ErrorURL)
		}
		return nil
	case "Label Already Exists":
		if strings.EqualFold(slResp.ExistingJobStatus, "FINISHED") {
			return nil
		}
		return fmt.Errorf("doris stream load label conflict %q (existingStatus=%s): %s",
			slResp.Label, slResp.ExistingJobStatus, slResp.Message)
	default:
		w.markHostFailed(baseURL)
		return fmt.Errorf("doris stream load failed (status=%s, label=%s, errorUrl=%s): %s",
			slResp.Status, slResp.Label, slResp.ErrorURL, slResp.Message)
	}
}

func checkLoadedCompletely(slResp *streamLoadResponse, label string, rows int64, rawBody []byte) error {
	var problems []string
	if slResp.Status != "Success" && slResp.Status != "Publish Timeout" {
		problems = append(problems, fmt.Sprintf("Status is %s", slResp.Status))
	}
	if slResp.Label != label {
		problems = append(problems, fmt.Sprintf("Label is %s", slResp.Label))
	}
	expectRows(&problems, "NumberTotalRows", slResp.NumberTotalRows, rows)
	expectRows(&problems, "NumberLoadedRows", slResp.NumberLoadedRows, rows)
	expectRows(&problems, "NumberFilteredRows", slResp.NumberFilteredRows, 0)
	expectRows(&problems, "NumberUnselectedRows", slResp.NumberUnselectedRows, 0)
	if len(problems) > 0 {
		return fmt.Errorf("doris did not confirm all %d rows of label[%s] as loaded: %s\n%s",
			rows, label, strings.Join(problems, ", "), strings.TrimSpace(string(rawBody)))
	}
	return nil
}

func expectRows(problems *[]string, key string, actual *int64, expected int64) {
	if actual == nil {
		*problems = append(*problems, fmt.Sprintf("%s is <nil> instead of %d", key, expected))
		return
	}
	if *actual != expected {
		*problems = append(*problems, fmt.Sprintf("%s is %d instead of %d", key, *actual, expected))
	}
}

func (w *Writer) waitUntilVisible(ctx context.Context, initialHost, label string, rawLoadResult []byte) error {
	deadline := time.Now().Add(w.maxPublishWait)
	host := initialHost
	var last string
	baseInterval := w.publishPollBaseDur
	if baseInterval <= 0 {
		baseInterval = time.Second
	}

	for attempt := 1; ; attempt++ {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		sleepDur := time.Duration(min(attempt, 5)) * baseInterval
		if sleepDur > maxPublishPollInterval {
			sleepDur = maxPublishPollInterval
		}
		if sleepDur > remaining {
			sleepDur = remaining
		}
		timer := time.NewTimer(sleepDur)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("interrupted while checking the state of label %s: %w", label, ctx.Err())
		case <-timer.C:
		}

		remaining = time.Until(deadline)
		pollTimeout := remaining
		if pollTimeout < minPublishPollTimeout {
			pollTimeout = minPublishPollTimeout
		}
		if w.socketTimeout > 0 && w.socketTimeout < pollTimeout {
			pollTimeout = w.socketTimeout
		}

		state, err := w.getLabelState(ctx, host, label, pollTimeout)
		if err != nil {
			// No usable answer says nothing about the committed load; switch host and retry.
			w.markHostFailed(host)
			host = w.pickLoadURL()
			last = err.Error()
			continue
		}
		if state == "VISIBLE" {
			return nil
		}
		last = "state " + state
		if state != "COMMITTED" && state != "PREPARE" {
			return fmt.Errorf("doris reported label[%s] as committed, but it did not become visible: %s\n%s",
				label, last, strings.TrimSpace(string(rawLoadResult)))
		}
	}

	return fmt.Errorf("all rows of label[%s] are committed, but not visible after %d seconds: %s. They normally become visible later, check the label before loading them again.\n%s",
		label, int(w.maxPublishWait.Seconds()), last, strings.TrimSpace(string(rawLoadResult)))
}

func (w *Writer) getLabelState(ctx context.Context, host, label string, timeout time.Duration) (string, error) {
	pollCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	endpoint := fmt.Sprintf("%s/api/%s/get_load_state?label=%s",
		host,
		url.PathEscape(w.database),
		url.QueryEscape(label),
	)
	req, err := http.NewRequestWithContext(pollCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", err
	}
	if auth := basicAuthHeader(w.param.Username, w.param.Password); auth != "" {
		req.Header.Set("Authorization", auth)
	}

	resp, err := w.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("get_load_state HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var res struct {
		Data string `json:"data"`
	}
	if err := json.Unmarshal(body, &res); err != nil {
		return "", fmt.Errorf("decode get_load_state response (%s): %w", strings.TrimSpace(string(body)), err)
	}
	if res.Data == "" {
		return "", fmt.Errorf("could not get final state of label[%s]: response[%s]", label, strings.TrimSpace(string(body)))
	}
	return res.Data, nil
}

type streamLoadSplitWriter struct {
	parent      *Writer
	splitID     string
	splitSeq    uint64
	buf         bytes.Buffer
	bufferedRow int
}

func (s *streamLoadSplitWriter) WriteBatch(ctx context.Context, batch *columnar.Batch) error {
	if batch.NumRows == 0 {
		return nil
	}
	numCols := len(batch.Columns)
	if len(s.parent.columns) > 0 && numCols < len(s.parent.columns) {
		return fmt.Errorf("doris writer: reader has %d columns, writer expects %d", numCols, len(s.parent.columns))
	}
	if len(s.parent.columns) > 0 {
		numCols = len(s.parent.columns)
	}

	for row := range batch.NumRows {
		if s.parent.format == "json" {
			if err := s.appendJSONRow(batch, row, numCols); err != nil {
				return err
			}
		} else {
			s.appendCSVRow(batch, row, numCols)
		}
		s.bufferedRow++

		if s.bufferedRow >= s.parent.batchRows || int64(s.buf.Len()) >= s.parent.batchBytes {
			if err := s.flush(ctx); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *streamLoadSplitWriter) appendCSVRow(batch *columnar.Batch, row, numCols int) {
	for col := range numCols {
		if col > 0 {
			s.buf.WriteString(s.parent.colSep)
		}
		writeCSVCell(&s.buf, &batch.Columns[col], row)
	}
	s.buf.WriteString(s.parent.lineDelim)
}

func (s *streamLoadSplitWriter) appendJSONRow(batch *columnar.Batch, row, numCols int) error {
	if s.parent.stripArray {
		if s.bufferedRow == 0 {
			s.buf.WriteByte('[')
		} else {
			s.buf.WriteByte(',')
		}
	} else if s.bufferedRow > 0 {
		s.buf.WriteByte('\n')
	}

	obj := make(map[string]any, numCols)
	for col := range numCols {
		colName := s.columnName(batch, col)
		obj[colName] = extractJSONCell(&batch.Columns[col], row)
	}
	encoded, err := json.Marshal(obj)
	if err != nil {
		return fmt.Errorf("doris writer marshal json row: %w", err)
	}
	s.buf.Write(encoded)
	return nil
}

func (s *streamLoadSplitWriter) columnName(batch *columnar.Batch, idx int) string {
	if idx < len(s.parent.columns) {
		return s.parent.columns[idx]
	}
	if batch.Schema != nil && idx < len(batch.Schema.Fields) {
		return batch.Schema.Fields[idx].Name
	}
	return fmt.Sprintf("c%d", idx)
}

func (s *streamLoadSplitWriter) flush(ctx context.Context) error {
	if s.bufferedRow == 0 {
		return nil
	}
	if s.parent.format == "json" && s.parent.stripArray {
		s.buf.WriteByte(']')
	}
	rows := int64(s.bufferedRow)
	payload := make([]byte, s.buf.Len())
	copy(payload, s.buf.Bytes())

	s.buf.Reset()
	s.bufferedRow = 0
	s.splitSeq++

	return s.parent.sendStreamLoad(ctx, s.splitID, s.splitSeq, rows, payload)
}

func (s *streamLoadSplitWriter) Commit(ctx context.Context) error {
	return s.flush(ctx)
}

func (s *streamLoadSplitWriter) Abort(_ context.Context) error {
	s.buf.Reset()
	s.bufferedRow = 0
	return nil
}

func writeCSVCell(buf *bytes.Buffer, cv *columnar.ColumnVector, row int) {
	if cv.IsNull(row) {
		buf.WriteString(`\N`)
		return
	}
	switch cv.Type {
	case columnar.TypeLong:
		buf.WriteString(strconv.FormatInt(cv.Int64s[row], 10))
	case columnar.TypeDouble:
		buf.WriteString(strconv.FormatFloat(cv.Float64s[row], 'f', -1, 64))
	case columnar.TypeBool:
		if cv.Bools[row] {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
	case columnar.TypeDate:
		buf.WriteString(time.UnixMicro(cv.Int64s[row]).UTC().Format("2006-01-02"))
	case columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		buf.WriteString(formatTimestampMicro(cv.Int64s[row]))
	case columnar.TypeBytes:
		buf.Write(cv.BytesAt(row))
	default:
		buf.Write(cv.BytesAt(row))
	}
}

func extractJSONCell(cv *columnar.ColumnVector, row int) any {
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
	case columnar.TypeDate:
		return time.UnixMicro(cv.Int64s[row]).UTC().Format("2006-01-02")
	case columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		return formatTimestampMicro(cv.Int64s[row])
	case columnar.TypeBytes:
		return base64.StdEncoding.EncodeToString(cv.BytesAt(row))
	default:
		return string(cv.BytesAt(row))
	}
}

func formatTimestampMicro(us int64) string {
	t := time.UnixMicro(us).UTC()
	if t.Nanosecond() == 0 {
		return t.Format("2006-01-02 15:04:05")
	}
	return t.Format("2006-01-02 15:04:05.999999")
}

func basicAuthHeader(user, pass string) string {
	if user == "" && pass == "" {
		return ""
	}
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+pass))
}

func extractDBFromJDBCURL(jdbcURL string) string {
	trimmed := strings.TrimSpace(jdbcURL)
	if idx := strings.Index(trimmed, "://"); idx >= 0 {
		trimmed = "http://" + trimmed[idx+3:]
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return ""
	}
	return strings.Trim(u.Path, "/")
}

func sanitizeLabelPart(s string) string {
	var sb strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			sb.WriteRune(r)
		} else {
			sb.WriteByte('_')
		}
	}
	return sb.String()
}

// unescapeDelimiter translates Doris/StarRocks escape sequences like \t, \n, \x01.
func unescapeDelimiter(s string) string {
	if s == "" {
		return s
	}
	if strings.HasPrefix(s, `\x`) && len(s) == 4 {
		if b, err := strconv.ParseUint(s[2:], 16, 8); err == nil {
			return string([]byte{byte(b)})
		}
	}
	replacer := strings.NewReplacer(
		`\t`, "\t",
		`\n`, "\n",
		`\r`, "\r",
		`\\`, `\`,
	)
	return replacer.Replace(s)
}
