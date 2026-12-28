package elasticsearch

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/config"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterWriter("elasticsearchwriter", func() spi.Writer {
		return &Writer{}
	})
}

type writerParam struct {
	Endpoint         string            `json:"endpoint"`
	Username         string            `json:"username"`
	Password         string            `json:"password"`
	AccessID         string            `json:"accessId"`
	AccessKey        string            `json:"accessKey"`
	APIKey           string            `json:"apiKey"`
	BearerToken      string            `json:"bearerToken"`
	Token            string            `json:"token"`
	Headers          map[string]string `json:"headers"`
	Index            string            `json:"index"`
	Cleanup          config.FlexBool   `json:"cleanup"`
	BatchSize        int               `json:"batchSize"`
	TrySize          int               `json:"trySize"`
	RetryIntervalMs  int64             `json:"retryIntervalMs"`
	Timeout          int               `json:"timeout"`
	ConnectTimeout   int               `json:"connectTimeout"`
	Compression      *config.FlexBool  `json:"compression"`
	SSLVerify        *config.FlexBool  `json:"sslVerify"`
	CACert           string            `json:"caCert"`
	IgnoreWriteError config.FlexBool   `json:"ignoreWriteError"`
	Alias            string            `json:"alias"`
	AliasMode        string            `json:"aliasMode"`
	Settings         map[string]any    `json:"settings"`
	Splitter         string            `json:"splitter"`
	Column           []writerColumn    `json:"column"`
	Dynamic          config.FlexBool   `json:"dynamic"`
}

type writerColumn struct {
	Name        string           `json:"name"`
	Type        string           `json:"type"`
	Array       config.FlexBool  `json:"array"`
	Format      string           `json:"format"`
	Analyzer    string           `json:"analyzer"`
	Index       *config.FlexBool `json:"index"`
	DocValues   *config.FlexBool `json:"doc_values"`
	IgnoreAbove *int             `json:"ignore_above"`
}

type Writer struct {
	client           *esClient
	index            string
	cleanup          bool
	batchSize        int
	ignoreWriteError bool
	alias            string
	aliasMode        string
	settings         map[string]any
	splitter         string
	columns          []writerColumn
	dynamic          bool
}

func (w *Writer) Init(raw json.RawMessage, _ string) error {
	var p writerParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse elasticsearchwriter parameter: %w", err)
	}
	endpoints, err := parseEndpoints(p.Endpoint)
	if err != nil {
		return fmt.Errorf("elasticsearchwriter: %w", err)
	}
	if strings.TrimSpace(p.Index) == "" {
		return fmt.Errorf("elasticsearchwriter: index is required")
	}
	if len(p.Column) == 0 {
		return fmt.Errorf("elasticsearchwriter: column is required")
	}
	for i, c := range p.Column {
		if strings.TrimSpace(c.Name) == "" {
			return fmt.Errorf("elasticsearchwriter: column[%d].name is required", i)
		}
		if strings.TrimSpace(c.Type) == "" {
			p.Column[i].Type = "keyword"
		}
	}

	timeoutMs := p.Timeout
	if timeoutMs <= 0 {
		timeoutMs = 600000
	}
	trySize := p.TrySize
	if trySize <= 0 {
		trySize = 5
	}
	retryMs := p.RetryIntervalMs
	if retryMs <= 0 {
		retryMs = 1000
	}

	client, err := newESClient(clientConfig{
		Endpoints:       endpoints,
		Username:        firstNonEmpty(p.Username, p.AccessID),
		Password:        firstNonEmpty(p.Password, p.AccessKey),
		APIKey:          strings.TrimSpace(p.APIKey),
		BearerToken:     firstNonEmpty(p.BearerToken, p.Token),
		Headers:         p.Headers,
		Timeout:         time.Duration(timeoutMs) * time.Millisecond,
		ConnectTimeout:  time.Duration(p.ConnectTimeout) * time.Millisecond,
		Compression:     p.Compression.BoolOr(true),
		SSLVerify:       p.SSLVerify.BoolOr(true),
		CACert:          strings.TrimSpace(p.CACert),
		MaxRetries:      trySize,
		RetryIntervalMs: retryMs,
	})
	if err != nil {
		return err
	}

	batchSize := p.BatchSize
	if batchSize <= 0 {
		batchSize = 1000
	}
	splitter := p.Splitter
	if splitter == "" {
		splitter = ","
	}
	aliasMode := strings.ToLower(strings.TrimSpace(p.AliasMode))
	if aliasMode == "" {
		aliasMode = "append"
	}
	if aliasMode != "append" && aliasMode != "exclusive" {
		return fmt.Errorf("elasticsearchwriter: unsupported aliasMode %q", p.AliasMode)
	}

	w.client = client
	w.index = strings.TrimSpace(p.Index)
	w.cleanup = p.Cleanup.Bool()
	w.batchSize = batchSize
	w.ignoreWriteError = p.IgnoreWriteError.Bool()
	w.alias = strings.TrimSpace(p.Alias)
	w.aliasMode = aliasMode
	w.settings = p.Settings
	w.splitter = splitter
	w.columns = p.Column
	w.dynamic = p.Dynamic.Bool()
	return nil
}

func (w *Writer) Prepare(ctx context.Context, schema *columnar.Schema) error {
	if schema != nil && len(schema.Fields) != len(w.columns) {
		return fmt.Errorf("elasticsearchwriter: schema has %d columns, but writer configured %d",
			len(schema.Fields), len(w.columns))
	}

	idxPath := "/" + url.PathEscape(w.index)
	if w.cleanup {
		status, body, err := w.client.do(ctx, http.MethodDelete, idxPath, nil, "")
		if err != nil {
			return fmt.Errorf("elasticsearchwriter: cleanup index %q: %w", w.index, err)
		}
		if status != http.StatusNotFound && (status < 200 || status >= 300) {
			return fmt.Errorf("elasticsearchwriter: cleanup index %q HTTP %d: %s", w.index, status, truncateString(string(body), 256))
		}
	}

	status, _, err := w.client.do(ctx, http.MethodHead, idxPath, nil, "")
	if err != nil {
		return fmt.Errorf("elasticsearchwriter: check index %q: %w", w.index, err)
	}

	if status == http.StatusNotFound {
		createBody := map[string]any{}
		if len(w.settings) > 0 {
			createBody["settings"] = w.settings
		}
		if !w.dynamic {
			createBody["mappings"] = w.buildMappings()
		}
		payload, err := json.Marshal(createBody)
		if err != nil {
			return err
		}
		st, resp, err := w.client.do(ctx, http.MethodPut, idxPath, payload, "application/json")
		if err != nil {
			return fmt.Errorf("elasticsearchwriter: create index %q: %w", w.index, err)
		}
		if st < 200 || st >= 300 {
			return fmt.Errorf("elasticsearchwriter: create index %q HTTP %d: %s", w.index, st, truncateString(string(resp), 512))
		}
	} else if !w.dynamic {
		payload, err := json.Marshal(w.buildMappings())
		if err != nil {
			return err
		}
		st, resp, err := w.client.do(ctx, http.MethodPut, idxPath+"/_mapping", payload, "application/json")
		if err != nil {
			return fmt.Errorf("elasticsearchwriter: update mapping for %q: %w", w.index, err)
		}
		if st < 200 || st >= 300 {
			return fmt.Errorf("elasticsearchwriter: update mapping for %q HTTP %d: %s", w.index, st, truncateString(string(resp), 512))
		}
	}
	return nil
}

func (w *Writer) buildMappings() map[string]any {
	props := make(map[string]any, len(w.columns))
	for _, col := range w.columns {
		if isIDColumn(col) {
			continue
		}
		prop := map[string]any{
			"type": strings.ToLower(strings.TrimSpace(col.Type)),
		}
		if col.Format != "" {
			prop["format"] = col.Format
		}
		if col.Analyzer != "" {
			prop["analyzer"] = col.Analyzer
		}
		if col.Index != nil {
			prop["index"] = col.Index.Bool()
		}
		if col.DocValues != nil {
			prop["doc_values"] = col.DocValues.Bool()
		}
		if col.IgnoreAbove != nil {
			prop["ignore_above"] = *col.IgnoreAbove
		}
		props[col.Name] = prop
	}
	return map[string]any{"properties": props}
}

func isIDColumn(col writerColumn) bool {
	return strings.EqualFold(col.Type, "id") || strings.EqualFold(col.Name, "pk")
}

func (w *Writer) OpenSplit(_ context.Context, _ string) (spi.SplitWriter, error) {
	return &esSplitWriter{
		parent: w,
	}, nil
}

func (w *Writer) CommitJob(ctx context.Context, _ []string) error {
	if w.alias != "" {
		var actions []map[string]any
		if w.aliasMode == "exclusive" {
			actions = append(actions, map[string]any{
				"remove": map[string]any{
					"index": "*",
					"alias": w.alias,
				},
			})
		}
		actions = append(actions, map[string]any{
			"add": map[string]any{
				"index": w.index,
				"alias": w.alias,
			},
		})
		body, err := json.Marshal(map[string]any{"actions": actions})
		if err != nil {
			return err
		}
		status, resp, err := w.client.do(ctx, http.MethodPost, "/_aliases", body, "application/json")
		if err != nil {
			return fmt.Errorf("elasticsearchwriter: update alias %q: %w", w.alias, err)
		}
		if status < 200 || status >= 300 {
			return fmt.Errorf("elasticsearchwriter: update alias %q HTTP %d: %s", w.alias, status, truncateString(string(resp), 256))
		}
	}
	// Refresh so documents written by this job are immediately searchable.
	refreshPath := fmt.Sprintf("/%s/_refresh", url.PathEscape(w.index))
	status, resp, err := w.client.do(ctx, http.MethodPost, refreshPath, nil, "application/json")
	if err != nil {
		return fmt.Errorf("elasticsearchwriter: refresh index %q: %w", w.index, err)
	}
	if status < 200 || status >= 300 {
		return fmt.Errorf("elasticsearchwriter: refresh index %q HTTP %d: %s", w.index, status, truncateString(string(resp), 256))
	}
	return nil
}

func (w *Writer) Close() error {
	return nil
}

type esSplitWriter struct {
	parent  *Writer
	buf     bytes.Buffer
	pending int
}

func (s *esSplitWriter) WriteBatch(ctx context.Context, batch *columnar.Batch) error {
	if len(batch.Columns) != len(s.parent.columns) {
		return fmt.Errorf("elasticsearchwriter: batch has %d columns, expected %d",
			len(batch.Columns), len(s.parent.columns))
	}

	for row := range batch.NumRows {
		docID, doc, err := s.parent.buildDocument(batch, row)
		if err != nil {
			return err
		}
		meta := map[string]any{
			"_index": s.parent.index,
		}
		if docID != "" {
			meta["_id"] = docID
		}
		actionLine, err := json.Marshal(map[string]any{"index": meta})
		if err != nil {
			return err
		}
		docLine, err := json.Marshal(doc)
		if err != nil {
			return err
		}
		s.buf.Write(actionLine)
		s.buf.WriteByte('\n')
		s.buf.Write(docLine)
		s.buf.WriteByte('\n')
		s.pending++

		if s.pending >= s.parent.batchSize {
			if err := s.flush(ctx); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *esSplitWriter) Commit(ctx context.Context) error {
	return s.flush(ctx)
}

func (s *esSplitWriter) Abort(_ context.Context) error {
	s.buf.Reset()
	s.pending = 0
	return nil
}

func (s *esSplitWriter) flush(ctx context.Context) error {
	if s.pending == 0 {
		return nil
	}
	payload := append([]byte(nil), s.buf.Bytes()...)
	count := s.pending
	s.buf.Reset()
	s.pending = 0

	status, respBytes, err := s.parent.client.do(ctx, http.MethodPost, "/_bulk", payload, "application/x-ndjson")
	if err != nil {
		if s.parent.ignoreWriteError {
			return nil
		}
		return fmt.Errorf("elasticsearchwriter: bulk request (%d docs): %w", count, err)
	}
	if status < 200 || status >= 300 {
		if s.parent.ignoreWriteError {
			return nil
		}
		return fmt.Errorf("elasticsearchwriter: bulk HTTP %d: %s", status, truncateString(string(respBytes), 512))
	}

	var bulkResp struct {
		Errors bool `json:"errors"`
		Items  []map[string]struct {
			Status int `json:"status"`
			Error  any `json:"error"`
		} `json:"items"`
	}
	if err := json.Unmarshal(respBytes, &bulkResp); err != nil {
		return fmt.Errorf("elasticsearchwriter: decode bulk response: %w", err)
	}
	if bulkResp.Errors && !s.parent.ignoreWriteError {
		for _, item := range bulkResp.Items {
			for _, res := range item {
				if res.Error != nil {
					errJSON, _ := json.Marshal(res.Error)
					return fmt.Errorf("elasticsearchwriter: bulk item error (status %d): %s", res.Status, string(errJSON))
				}
			}
		}
		return fmt.Errorf("elasticsearchwriter: bulk reported errors")
	}
	return nil
}

func (w *Writer) buildDocument(batch *columnar.Batch, row int) (string, map[string]any, error) {
	var docID string
	doc := make(map[string]any, len(w.columns))

	for i, colCfg := range w.columns {
		cv := &batch.Columns[i]
		if cv.IsNull(row) {
			if !isIDColumn(colCfg) {
				doc[colCfg.Name] = nil
			}
			continue
		}

		if isIDColumn(colCfg) {
			docID = columnStringValue(cv, row)
			continue
		}

		val, err := w.convertColumnValue(cv, row, colCfg)
		if err != nil {
			return "", nil, fmt.Errorf("elasticsearchwriter: column %q row %d: %w", colCfg.Name, row, err)
		}
		doc[colCfg.Name] = val
	}
	return docID, doc, nil
}

func (w *Writer) convertColumnValue(cv *columnar.ColumnVector, row int, cfg writerColumn) (any, error) {
	esType := strings.ToLower(strings.TrimSpace(cfg.Type))
	if cfg.Array.Bool() {
		raw := columnStringValue(cv, row)
		if raw == "" {
			return []any{}, nil
		}
		parts := strings.Split(raw, w.splitter)
		arr := make([]any, 0, len(parts))
		for _, p := range parts {
			v, err := coerceScalar(p, esType)
			if err != nil {
				return nil, err
			}
			arr = append(arr, v)
		}
		return arr, nil
	}

	switch esType {
	case "object", "nested", "geo_shape":
		raw := columnStringValue(cv, row)
		var parsed any
		if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
			return nil, fmt.Errorf("parse JSON for %s column: %w", esType, err)
		}
		return parsed, nil
	case "binary":
		if cv.Type == columnar.TypeBytes {
			return base64.StdEncoding.EncodeToString(cv.BytesAt(row)), nil
		}
		return base64.StdEncoding.EncodeToString([]byte(columnStringValue(cv, row))), nil
	case "date":
		switch cv.Type {
		case columnar.TypeDate:
			return time.UnixMicro(cv.Int64s[row]).UTC().Format("2006-01-02"), nil
		case columnar.TypeTimestamp, columnar.TypeTimestampTZ:
			return time.UnixMicro(cv.Int64s[row]).UTC().Format(time.RFC3339Nano), nil
		default:
			return columnStringValue(cv, row), nil
		}
	}

	switch cv.Type {
	case columnar.TypeLong:
		return cv.Int64s[row], nil
	case columnar.TypeDouble:
		return jsonDouble(cv.Float64s[row]), nil
	case columnar.TypeBool:
		return cv.Bools[row], nil
	case columnar.TypeDate:
		return time.UnixMicro(cv.Int64s[row]).UTC().Format("2006-01-02"), nil
	case columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		return time.UnixMicro(cv.Int64s[row]).UTC().Format(time.RFC3339Nano), nil
	case columnar.TypeBytes:
		return string(cv.BytesAt(row)), nil
	default:
		return coerceScalar(string(cv.BytesAt(row)), esType)
	}
}

// jsonDouble preserves a trailing .0 for integral floats so ES _source matches Java Double.toString.
type jsonDouble float64

func (d jsonDouble) MarshalJSON() ([]byte, error) {
	b := strconv.AppendFloat(nil, float64(d), 'f', -1, 64)
	for _, c := range b {
		if c == '.' || c == 'e' || c == 'E' {
			return b, nil
		}
	}
	return append(b, '.', '0'), nil
}

func coerceScalar(s string, esType string) (any, error) {
	switch esType {
	case "long", "integer", "short", "byte":
		return strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	case "double", "float", "half_float", "scaled_float":
		return strconv.ParseFloat(strings.TrimSpace(s), 64)
	case "boolean":
		return strconv.ParseBool(strings.TrimSpace(s))
	default:
		return s, nil
	}
}

func columnStringValue(cv *columnar.ColumnVector, row int) string {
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
