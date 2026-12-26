package databend

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/plugins/rdbms"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterReader("databendreader", func() spi.Reader {
		return NewReader()
	})
	spi.RegisterWriter("databendwriter", func() spi.Writer {
		return NewWriter()
	})
}

type endpointConfig struct {
	BaseURL  string
	Database string
}

// parseDatabendEndpoint parses jdbc:databend://host:port/db?ssl=true or http(s)://host:port/db.
func parseDatabendEndpoint(rawURL string) (endpointConfig, error) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return endpointConfig{}, fmt.Errorf("databend jdbcUrl is empty")
	}
	lower := strings.ToLower(trimmed)
	scheme := "http"
	var parseTarget string
	switch {
	case strings.HasPrefix(lower, "jdbc:databend://"):
		parseTarget = "http://" + trimmed[len("jdbc:databend://"):]
	case strings.HasPrefix(lower, "databend://"):
		parseTarget = "http://" + trimmed[len("databend://"):]
	case strings.HasPrefix(lower, "https://"):
		scheme = "https"
		parseTarget = trimmed
	case strings.HasPrefix(lower, "http://"):
		parseTarget = trimmed
	default:
		return endpointConfig{}, fmt.Errorf("unsupported databend url %q", rawURL)
	}

	u, err := url.Parse(parseTarget)
	if err != nil {
		return endpointConfig{}, fmt.Errorf("parse databend url %q: %w", rawURL, err)
	}
	q := u.Query()
	if strings.EqualFold(q.Get("ssl"), "true") || strings.EqualFold(q.Get("tls"), "true") || strings.EqualFold(q.Get("sslmode"), "require") {
		scheme = "https"
	}

	host := u.Host
	if host == "" {
		host = "127.0.0.1:8000"
	} else if !strings.Contains(host, ":") {
		if scheme == "https" {
			host += ":443"
		} else {
			host += ":8000"
		}
	}

	db := strings.Trim(u.Path, "/")
	if db == "" {
		db = "default"
	}
	return endpointConfig{
		BaseURL:  scheme + "://" + host,
		Database: db,
	}, nil
}

type httpClient struct {
	baseURL  string
	database string
	auth     string
	client   *http.Client
}

func newHTTPClient(ep endpointConfig, username, password string) *httpClient {
	auth := ""
	if username != "" || password != "" {
		auth = "Basic " + base64.StdEncoding.EncodeToString([]byte(username+":"+password))
	}
	return &httpClient{
		baseURL:  strings.TrimRight(ep.BaseURL, "/"),
		database: ep.Database,
		auth:     auth,
		client:   &http.Client{Timeout: 5 * time.Minute},
	}
}

type queryRequest struct {
	SQL        string           `json:"sql"`
	Session    *querySession    `json:"session,omitempty"`
	Pagination *queryPagination `json:"pagination,omitempty"`
}

type querySession struct {
	Database string `json:"database,omitempty"`
}

type queryPagination struct {
	WaitTimeSecs   int `json:"wait_time_secs,omitempty"`
	MaxRowsPerPage int `json:"max_rows_per_page,omitempty"`
}

type querySchemaField struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

type queryError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Detail  string `json:"detail"`
}

type queryResponse struct {
	ID       string             `json:"id"`
	Schema   []querySchemaField `json:"schema"`
	Data     [][]any            `json:"data"`
	State    string             `json:"state"`
	Error    *queryError        `json:"error"`
	NextURI  string             `json:"next_uri"`
	FinalURI string             `json:"final_uri"`
}

func (c *httpClient) doQuery(ctx context.Context, sqlStr string, onPage func(*queryResponse) error) error {
	reqBody := queryRequest{
		SQL: sqlStr,
		Session: &querySession{
			Database: c.database,
		},
		Pagination: &queryPagination{
			WaitTimeSecs:   5,
			MaxRowsPerPage: 10000,
		},
	}
	payload, err := json.Marshal(reqBody)
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/v1/query", bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.auth != "" {
		req.Header.Set("Authorization", c.auth)
	}

	resp, err := c.execHTTP(req)
	if err != nil {
		return err
	}
	if onPage != nil {
		if err := onPage(resp); err != nil {
			return err
		}
	}

	for resp.NextURI != "" {
		nextURL := resp.NextURI
		if !strings.HasPrefix(strings.ToLower(nextURL), "http://") && !strings.HasPrefix(strings.ToLower(nextURL), "https://") {
			nextURL = c.baseURL + "/" + strings.TrimLeft(nextURL, "/")
		}
		getReq, err := http.NewRequestWithContext(ctx, http.MethodGet, nextURL, nil)
		if err != nil {
			return err
		}
		if c.auth != "" {
			getReq.Header.Set("Authorization", c.auth)
		}
		resp, err = c.execHTTP(getReq)
		if err != nil {
			return err
		}
		if onPage != nil {
			if err := onPage(resp); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *httpClient) execHTTP(req *http.Request) (*queryResponse, error) {
	httpResp, err := c.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("databend http request: %w", err)
	}
	defer httpResp.Body.Close()

	body, err := io.ReadAll(httpResp.Body)
	if err != nil {
		return nil, fmt.Errorf("databend read response: %w", err)
	}
	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		return nil, fmt.Errorf("databend HTTP %d: %s", httpResp.StatusCode, strings.TrimSpace(string(body)))
	}

	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var qr queryResponse
	if err := dec.Decode(&qr); err != nil {
		return nil, fmt.Errorf("databend decode response (%s): %w", strings.TrimSpace(string(body)), err)
	}
	if qr.Error != nil {
		return nil, fmt.Errorf("databend query error (code=%d): %s", qr.Error.Code, qr.Error.Message)
	}
	if strings.EqualFold(qr.State, "Failed") {
		return nil, fmt.Errorf("databend query failed with state=%q", qr.State)
	}
	return &qr, nil
}

func mapDatabendType(dbType string) columnar.DataType {
	t := strings.TrimSpace(dbType)
	// Unwrap Nullable(...) wrapper.
	for strings.HasPrefix(strings.ToUpper(t), "NULLABLE(") && strings.HasSuffix(t, ")") {
		t = strings.TrimSpace(t[len("NULLABLE(") : len(t)-1])
	}
	upper := strings.ToUpper(t)
	if idx := strings.IndexByte(upper, '('); idx > 0 {
		upper = strings.TrimSpace(upper[:idx])
	}
	switch upper {
	case "INT8", "INT16", "INT32", "INT64", "UINT8", "UINT16", "UINT32", "UINT64",
		"TINYINT", "SMALLINT", "INT", "INTEGER", "BIGINT":
		return columnar.TypeLong
	case "FLOAT32", "FLOAT64", "FLOAT", "DOUBLE":
		return columnar.TypeDouble
	case "BOOL", "BOOLEAN":
		return columnar.TypeBool
	case "DATE":
		return columnar.TypeDate
	case "TIMESTAMP", "DATETIME":
		return columnar.TypeTimestamp
	case "BINARY", "VARBINARY", "BLOB":
		return columnar.TypeBytes
	default:
		return columnar.TypeString
	}
}

func quoteIdent(ident string) string {
	return rdbms.QuoteQualified(ident, "`")
}

func parseFlexibleTime(s string) (time.Time, error) {
	layouts := []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999-07:00",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02",
	}
	for _, l := range layouts {
		if t, err := time.ParseInLocation(l, s, time.UTC); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("unrecognized time %q", s)
}

func appendDatabendValue(cv *columnar.ColumnVector, val any) {
	if val == nil {
		cv.AppendNull()
		return
	}
	switch cv.Type {
	case columnar.TypeLong:
		switch v := val.(type) {
		case json.Number:
			if n, err := v.Int64(); err == nil {
				cv.AppendInt64(n)
			} else if f, err := v.Float64(); err == nil {
				cv.AppendInt64(int64(f))
			} else {
				cv.AppendNull()
			}
		case string:
			if n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil {
				cv.AppendInt64(n)
			} else {
				cv.AppendNull()
			}
		default:
			cv.AppendNull()
		}

	case columnar.TypeDouble:
		switch v := val.(type) {
		case json.Number:
			if f, err := v.Float64(); err == nil {
				cv.AppendFloat64(f)
			} else {
				cv.AppendNull()
			}
		case string:
			if f, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil {
				cv.AppendFloat64(f)
			} else {
				cv.AppendNull()
			}
		default:
			cv.AppendNull()
		}

	case columnar.TypeBool:
		switch v := val.(type) {
		case bool:
			cv.AppendBool(v)
		case string:
			b, err := strconv.ParseBool(strings.TrimSpace(v))
			if err != nil {
				cv.AppendBool(v == "1")
			} else {
				cv.AppendBool(b)
			}
		case json.Number:
			n, _ := v.Int64()
			cv.AppendBool(n != 0)
		default:
			cv.AppendBool(false)
		}

	case columnar.TypeDate, columnar.TypeTimestamp:
		s := fmt.Sprint(val)
		if t, err := parseFlexibleTime(strings.TrimSpace(s)); err == nil {
			wall := time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
			cv.AppendInt64(wall.UnixMicro())
		} else {
			cv.AppendNull()
		}

	case columnar.TypeTimestampTZ:
		s := fmt.Sprint(val)
		if t, err := parseFlexibleTime(strings.TrimSpace(s)); err == nil {
			cv.AppendInt64(t.UTC().UnixMicro())
		} else {
			cv.AppendNull()
		}

	case columnar.TypeBytes:
		cv.AppendString(fmt.Sprint(val))

	default:
		cv.AppendString(fmt.Sprint(val))
	}
}
