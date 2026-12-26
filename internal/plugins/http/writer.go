package httpplugin

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterWriter("httpwriter", func() spi.Writer {
		return &Writer{}
	})
}

type writerRawParam struct {
	URL        string            `json:"url"`
	Connection json.RawMessage   `json:"connection"`
	Method     string            `json:"method"`
	Headers    map[string]string `json:"headers"`
	Username   string            `json:"username"`
	Password   string            `json:"password"`
	Token      string            `json:"token"`
	BatchSize  int               `json:"batchSize"`
	Column     []string          `json:"column"`
	Header     []string          `json:"header"`
	DateFormat string            `json:"dateFormat"`
	Format     string            `json:"format"`
	Timeout    int               `json:"timeout"`
}

type Writer struct {
	url        string
	method     string
	headers    map[string]string
	username   string
	password   string
	token      string
	batchSize  int
	colNames   []string
	dateLayout string
	schema     *columnar.Schema
	client     *http.Client
}

func (w *Writer) Init(raw json.RawMessage, _ string) error {
	var p writerRawParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse httpwriter parameter: %w", err)
	}
	urls, err := extractURLs(p.URL, p.Connection)
	if err != nil {
		return fmt.Errorf("httpwriter: %w", err)
	}
	if len(urls) == 0 {
		return fmt.Errorf("httpwriter: url or connection.url is required")
	}
	w.url = urls[0]

	w.method = strings.ToUpper(strings.TrimSpace(p.Method))
	if w.method == "" {
		w.method = http.MethodPost
	}
	w.headers = p.Headers
	w.username = p.Username
	w.password = p.Password
	w.token = p.Token
	w.batchSize = p.BatchSize
	if w.batchSize <= 0 {
		w.batchSize = 100
	}
	if len(p.Column) > 0 {
		w.colNames = p.Column
	} else if len(p.Header) > 0 {
		w.colNames = p.Header
	}

	df := p.DateFormat
	if df == "" {
		df = p.Format
	}
	w.dateLayout = javaDateFormatToGo(df)

	timeout := time.Duration(p.Timeout) * time.Second
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	w.client = &http.Client{Timeout: timeout}
	return nil
}

func (w *Writer) Prepare(_ context.Context, schema *columnar.Schema) error {
	w.schema = schema
	return nil
}

func (w *Writer) OpenSplit(_ context.Context, _ string) (spi.SplitWriter, error) {
	return &splitWriter{
		parent: w,
		buffer: make([]map[string]any, 0, w.batchSize),
	}, nil
}

func (w *Writer) CommitJob(_ context.Context, _ []string) error {
	return nil
}

func (w *Writer) Close() error {
	return nil
}

type splitWriter struct {
	parent *Writer
	buffer []map[string]any
}

func (s *splitWriter) fieldName(batch *columnar.Batch, colIdx int) string {
	if colIdx < len(s.parent.colNames) && s.parent.colNames[colIdx] != "" {
		return s.parent.colNames[colIdx]
	}
	if batch.Schema != nil && colIdx < len(batch.Schema.Fields) && batch.Schema.Fields[colIdx].Name != "" {
		return batch.Schema.Fields[colIdx].Name
	}
	if s.parent.schema != nil && colIdx < len(s.parent.schema.Fields) && s.parent.schema.Fields[colIdx].Name != "" {
		return s.parent.schema.Fields[colIdx].Name
	}
	return fmt.Sprintf("col_%d", colIdx)
}

func (s *splitWriter) WriteBatch(ctx context.Context, batch *columnar.Batch) error {
	dateLayout := s.parent.dateLayout
	for row := range batch.NumRows {
		rec := make(map[string]any, len(batch.Columns))
		for i := range batch.Columns {
			name := s.fieldName(batch, i)
			col := &batch.Columns[i]
			if col.IsNull(row) {
				rec[name] = nil
				continue
			}
			switch col.Type {
			case columnar.TypeString:
				rec[name] = string(col.BytesAt(row))
			case columnar.TypeBytes:
				rec[name] = base64.StdEncoding.EncodeToString(col.BytesAt(row))
			case columnar.TypeLong:
				rec[name] = col.Int64s[row]
			case columnar.TypeDouble:
				rec[name] = col.Float64s[row]
			case columnar.TypeBool:
				rec[name] = col.Bools[row]
			case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
				rec[name] = time.UnixMicro(col.Int64s[row]).UTC().Format(dateLayout)
			}
		}
		s.buffer = append(s.buffer, rec)
		if len(s.buffer) >= s.parent.batchSize {
			if err := s.flush(ctx); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *splitWriter) Commit(ctx context.Context) error {
	return s.flush(ctx)
}

func (s *splitWriter) Abort(_ context.Context) error {
	s.buffer = s.buffer[:0]
	return nil
}

func (s *splitWriter) flush(ctx context.Context) error {
	if len(s.buffer) == 0 {
		return nil
	}
	var payload []byte
	var err error
	if s.parent.batchSize == 1 && len(s.buffer) == 1 {
		payload, err = json.Marshal(s.buffer[0])
	} else {
		payload, err = json.Marshal(s.buffer)
	}
	if err != nil {
		return fmt.Errorf("httpwriter: marshal payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, s.parent.method, s.parent.url, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("httpwriter: create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range s.parent.headers {
		req.Header.Set(k, v)
	}
	if s.parent.username != "" {
		req.SetBasicAuth(s.parent.username, s.parent.password)
	}
	if s.parent.token != "" && req.Header.Get("Authorization") == "" {
		req.Header.Set("Authorization", "Bearer "+s.parent.token)
	}

	resp, err := s.parent.client.Do(req)
	if err != nil {
		return fmt.Errorf("httpwriter: request failed: %w", err)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("httpwriter: HTTP %d from %s: %s", resp.StatusCode, s.parent.url, string(body))
	}
	s.buffer = s.buffer[:0]
	return nil
}
