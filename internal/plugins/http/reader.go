package httpplugin

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/config"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterReader("httpreader", func() spi.Reader {
		return &Reader{}
	})
}

type readerRawParam struct {
	Method     string            `json:"method"`
	URL        string            `json:"url"`
	Connection json.RawMessage   `json:"connection"`
	Headers    map[string]string `json:"headers"`
	ReqParams  map[string]any    `json:"reqParams"`
	Body       json.RawMessage   `json:"body"`
	Username   string            `json:"username"`
	Password   string            `json:"password"`
	Token      string            `json:"token"`
	AuthConfig *authConfigParam  `json:"authConfig"`
	IsPage     config.FlexBool   `json:"isPage"`
	PageParams *pageParamsConfig `json:"pageParams"`
	ResultKey  string            `json:"resultKey"`
	NullFormat *string           `json:"nullFormat"`
	DateFormat string            `json:"dateFormat"`
	Timeout    int               `json:"timeout"`
	Column     []json.RawMessage `json:"column"`
}

type authConfigParam struct {
	URL       string            `json:"url"`
	Method    string            `json:"method"`
	Headers   map[string]string `json:"headers"`
	Body      json.RawMessage   `json:"body"`
	ResultKey string            `json:"resultKey"`
}

type pageParamsConfig struct {
	PageSize  pageParamEntry `json:"pageSize"`
	PageIndex pageParamEntry `json:"pageIndex"`
}

type pageParamEntry struct {
	Key   string `json:"key"`
	Value int    `json:"value"`
}

type rawColumn struct {
	Index      string          `json:"index"`
	Name       string          `json:"name"`
	Type       string          `json:"type"`
	Value      json.RawMessage `json:"value"`
	Format     string          `json:"format"`
	DateFormat string          `json:"dateFormat"`
}

type columnSpec struct {
	name       string
	path       string
	isConst    bool
	constNull  bool
	constVal   any
	dataType   columnar.DataType
	dateLayout string
}

type splitPayload struct {
	URL string `json:"url"`
}

type Reader struct {
	urls          []string
	method        string
	headers       map[string]string
	reqParams     map[string]any
	body          []byte
	username      string
	password      string
	token         string
	isPage        bool
	pageSizeKey   string
	pageSizeVal   int
	pageIndexKey  string
	pageIndexInit int
	resultKey     string
	nullFormat    string
	hasNullFormat bool
	client        *http.Client
	columns       []columnSpec
	schema        *columnar.Schema
}

func (r *Reader) Init(raw json.RawMessage) error {
	var p readerRawParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse httpreader parameter: %w", err)
	}

	urls, err := extractURLs(p.URL, p.Connection)
	if err != nil {
		return fmt.Errorf("httpreader: %w", err)
	}
	if len(urls) == 0 {
		return fmt.Errorf("httpreader: connection.url or url is required")
	}
	r.urls = urls

	r.method = strings.ToUpper(strings.TrimSpace(p.Method))
	if r.method == "" {
		r.method = http.MethodGet
	}
	r.headers = p.Headers
	r.reqParams = p.ReqParams
	if len(bytes.TrimSpace(p.Body)) > 0 && !bytes.Equal(bytes.TrimSpace(p.Body), []byte("null")) {
		r.body = bytes.TrimSpace(p.Body)
	}
	r.username = p.Username
	r.password = p.Password
	r.token = p.Token
	r.resultKey = strings.TrimSpace(p.ResultKey)

	r.isPage = p.IsPage.Bool()
	if r.isPage {
		r.pageSizeKey = "pageSize"
		r.pageSizeVal = 100
		r.pageIndexKey = "pageIndex"
		r.pageIndexInit = 1
		if p.PageParams != nil {
			if p.PageParams.PageSize.Key != "" {
				r.pageSizeKey = p.PageParams.PageSize.Key
			}
			if p.PageParams.PageSize.Value > 0 {
				r.pageSizeVal = p.PageParams.PageSize.Value
			}
			if p.PageParams.PageIndex.Key != "" {
				r.pageIndexKey = p.PageParams.PageIndex.Key
			}
			if p.PageParams.PageIndex.Value > 0 {
				r.pageIndexInit = p.PageParams.PageIndex.Value
			}
		}
	}

	if p.NullFormat != nil {
		r.nullFormat = *p.NullFormat
		r.hasNullFormat = true
	}

	timeout := time.Duration(p.Timeout) * time.Second
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	r.client = &http.Client{Timeout: timeout}

	if p.AuthConfig != nil && strings.TrimSpace(p.AuthConfig.URL) != "" {
		tok, err := r.fetchAuthToken(p.AuthConfig)
		if err != nil {
			return fmt.Errorf("httpreader: authConfig: %w", err)
		}
		r.token = tok
	}

	cols, err := parseColumns(p.Column, javaDateFormatToGo(p.DateFormat))
	if err != nil {
		return fmt.Errorf("httpreader: %w", err)
	}
	if len(cols) == 0 {
		return fmt.Errorf("httpreader: column is required")
	}
	if len(cols) == 1 && strings.TrimSpace(cols[0].path) == "*" {
		inferred, err := r.inferWildcardColumns(javaDateFormatToGo(p.DateFormat))
		if err != nil {
			return fmt.Errorf("httpreader: infer wildcard columns: %w", err)
		}
		cols = inferred
	}
	r.columns = cols
	fields := make([]columnar.Field, len(cols))
	for i, c := range cols {
		name := c.name
		if name == "" {
			name = pathLeafName(c.path, i)
		}
		fields[i] = columnar.Field{Name: name, Type: c.dataType}
	}
	r.schema = &columnar.Schema{Fields: fields}
	return nil
}

func (r *Reader) fetchAuthToken(ac *authConfigParam) (string, error) {
	method := strings.ToUpper(strings.TrimSpace(ac.Method))
	if method == "" {
		method = http.MethodPost
	}
	var bodyReader io.Reader
	if len(bytes.TrimSpace(ac.Body)) > 0 && !bytes.Equal(bytes.TrimSpace(ac.Body), []byte("null")) {
		bodyReader = bytes.NewReader(ac.Body)
	}
	req, err := http.NewRequest(method, strings.TrimSpace(ac.URL), bodyReader)
	if err != nil {
		return "", err
	}
	if bodyReader != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range ac.Headers {
		req.Header.Set(k, v)
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("HTTP %d from %s: %s", resp.StatusCode, ac.URL, strings.TrimSpace(string(data)))
	}
	var decoded any
	if err := json.Unmarshal(data, &decoded); err != nil {
		return "", fmt.Errorf("parse auth response json: %w", err)
	}
	val, ok := evalJSONPath(decoded, ac.ResultKey)
	if !ok || val == nil {
		return "", fmt.Errorf("token key %q not found in auth response", ac.ResultKey)
	}
	return fmt.Sprint(val), nil
}

func (r *Reader) inferWildcardColumns(defaultDateLayout string) ([]columnSpec, error) {
	items, err := r.fetchPage(context.Background(), r.urls[0], r.pageIndexInit)
	if err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return []columnSpec{{name: "col_0", path: "$", dataType: columnar.TypeString, dateLayout: defaultDateLayout}}, nil
	}
	obj, ok := items[0].(map[string]any)
	if !ok || len(obj) == 0 {
		return []columnSpec{{name: "col_0", path: "$", dataType: columnar.TypeString, dateLayout: defaultDateLayout}}, nil
	}
	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	cols := make([]columnSpec, len(keys))
	for i, k := range keys {
		cols[i] = columnSpec{
			name:       k,
			path:       "$." + k,
			dataType:   columnar.TypeString,
			dateLayout: defaultDateLayout,
		}
	}
	return cols, nil
}

func (r *Reader) Schema() *columnar.Schema {
	return r.schema
}

func (r *Reader) Plan(_ int) ([]spi.Split, error) {
	splits := make([]spi.Split, 0, len(r.urls))
	for i, u := range r.urls {
		payload, err := json.Marshal(splitPayload{URL: u})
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
		return fmt.Errorf("httpreader: decode split payload: %w", err)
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

	pageIndex := r.pageIndexInit
	for {
		if err := ctx.Err(); err != nil {
			if batch != nil {
				pool.Release(batch)
			}
			return err
		}

		items, err := r.fetchPage(ctx, pl.URL, pageIndex)
		if err != nil {
			if batch != nil {
				pool.Release(batch)
			}
			return err
		}
		if len(items) == 0 {
			break
		}

		for _, item := range items {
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
					} else if err := appendAnyValue(cv, spec.constVal, spec.dateLayout, r.nullFormat, r.hasNullFormat); err != nil {
						pool.Release(batch)
						return fmt.Errorf("httpreader: constant col %d: %w", colIdx, err)
					}
					continue
				}
				val, ok := evalJSONPath(item, spec.path)
				if !ok || val == nil {
					cv.AppendNull()
					continue
				}
				if err := appendAnyValue(cv, val, spec.dateLayout, r.nullFormat, r.hasNullFormat); err != nil {
					pool.Release(batch)
					return fmt.Errorf("httpreader: col %d (%s): %w", colIdx, spec.path, err)
				}
			}
			batch.NumRows++
			if batch.NumRows >= batchSize {
				if err := flush(); err != nil {
					return err
				}
			}
		}

		if !r.isPage {
			break
		}
		if len(items) < r.pageSizeVal {
			break
		}
		pageIndex++
	}

	return flush()
}

func (r *Reader) fetchPage(ctx context.Context, rawURL string, pageIndex int) ([]any, error) {
	parsedURL, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("httpreader: invalid url %q: %w", rawURL, err)
	}

	q := parsedURL.Query()
	for k, v := range r.reqParams {
		q.Set(k, fmt.Sprint(v))
	}
	if r.isPage {
		q.Set(r.pageSizeKey, strconv.Itoa(r.pageSizeVal))
		q.Set(r.pageIndexKey, strconv.Itoa(pageIndex))
	}
	parsedURL.RawQuery = q.Encode()

	var bodyReader io.Reader
	if len(r.body) > 0 {
		bodyReader = bytes.NewReader(r.body)
	}

	req, err := http.NewRequestWithContext(ctx, r.method, parsedURL.String(), bodyReader)
	if err != nil {
		return nil, fmt.Errorf("httpreader: create request: %w", err)
	}
	for k, v := range r.headers {
		req.Header.Set(k, v)
	}
	if r.username != "" {
		req.SetBasicAuth(r.username, r.password)
	}
	if r.token != "" && req.Header.Get("Authorization") == "" {
		req.Header.Set("Authorization", "Bearer "+r.token)
	}
	if bodyReader != nil && req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := r.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("httpreader: request %s failed: %w", parsedURL.String(), err)
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("httpreader: read response body: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("httpreader: HTTP %d from %s: %s", resp.StatusCode, parsedURL.String(), string(respBytes))
	}

	trimmed := bytes.TrimSpace(respBytes)
	if len(trimmed) == 0 {
		return nil, nil
	}

	var doc any
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("httpreader: decode JSON response: %w", err)
	}

	target := doc
	if r.resultKey != "" {
		v, ok := evalJSONPath(doc, r.resultKey)
		if !ok || v == nil {
			return nil, nil
		}
		target = v
	}

	switch v := target.(type) {
	case []any:
		return v, nil
	default:
		return []any{v}, nil
	}
}

func (r *Reader) Close() error {
	return nil
}

func extractURLs(topURL string, connRaw json.RawMessage) ([]string, error) {
	var out []string
	if strings.TrimSpace(topURL) != "" {
		out = append(out, strings.TrimSpace(topURL))
	}
	trimmed := bytes.TrimSpace(connRaw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return out, nil
	}
	type connObj struct {
		URL json.RawMessage `json:"url"`
	}
	parseConn := func(c connObj) error {
		uRaw := bytes.TrimSpace(c.URL)
		if len(uRaw) == 0 || bytes.Equal(uRaw, []byte("null")) {
			return nil
		}
		if uRaw[0] == '"' {
			var s string
			if err := json.Unmarshal(uRaw, &s); err != nil {
				return err
			}
			if strings.TrimSpace(s) != "" {
				out = append(out, strings.TrimSpace(s))
			}
			return nil
		}
		var list []string
		if err := json.Unmarshal(uRaw, &list); err != nil {
			return err
		}
		for _, s := range list {
			if strings.TrimSpace(s) != "" {
				out = append(out, strings.TrimSpace(s))
			}
		}
		return nil
	}

	if trimmed[0] == '[' {
		var conns []connObj
		if err := json.Unmarshal(trimmed, &conns); err != nil {
			return nil, fmt.Errorf("parse connection: %w", err)
		}
		for _, c := range conns {
			if err := parseConn(c); err != nil {
				return nil, fmt.Errorf("parse connection url: %w", err)
			}
		}
		return out, nil
	}
	var single connObj
	if err := json.Unmarshal(trimmed, &single); err != nil {
		return nil, fmt.Errorf("parse connection: %w", err)
	}
	if err := parseConn(single); err != nil {
		return nil, fmt.Errorf("parse connection url: %w", err)
	}
	return out, nil
}

func parseColumns(rawCols []json.RawMessage, defaultDateLayout string) ([]columnSpec, error) {
	cols := make([]columnSpec, 0, len(rawCols))
	for i, raw := range rawCols {
		var pathStr string
		if err := json.Unmarshal(raw, &pathStr); err == nil {
			cols = append(cols, columnSpec{
				name:       pathLeafName(pathStr, i),
				path:       pathStr,
				dataType:   columnar.TypeString,
				dateLayout: defaultDateLayout,
			})
			continue
		}
		var rc rawColumn
		if err := json.Unmarshal(raw, &rc); err != nil {
			return nil, fmt.Errorf("column[%d]: %w", i, err)
		}
		dt, err := parseColumnType(rc.Type)
		if err != nil {
			return nil, fmt.Errorf("column[%d]: %w", i, err)
		}
		dateLayout := defaultDateLayout
		if rc.DateFormat != "" {
			dateLayout = javaDateFormatToGo(rc.DateFormat)
		} else if rc.Format != "" {
			dateLayout = javaDateFormatToGo(rc.Format)
		}
		spec := columnSpec{
			name:       rc.Name,
			path:       rc.Index,
			dataType:   dt,
			dateLayout: dateLayout,
		}
		if spec.path == "" && spec.name != "" {
			spec.path = "$." + spec.name
		}
		if len(bytes.TrimSpace(rc.Value)) > 0 {
			spec.isConst = true
			if bytes.Equal(bytes.TrimSpace(rc.Value), []byte("null")) {
				spec.constNull = true
			} else {
				var v any
				dec := json.NewDecoder(bytes.NewReader(rc.Value))
				dec.UseNumber()
				if err := dec.Decode(&v); err != nil {
					return nil, fmt.Errorf("column[%d] value: %w", i, err)
				}
				spec.constVal = v
			}
		}
		cols = append(cols, spec)
	}
	return cols, nil
}

func evalJSONPath(doc any, path string) (any, bool) {
	p := strings.TrimSpace(path)
	if p == "" || p == "$" {
		return doc, true
	}
	p = strings.TrimPrefix(p, "$")
	p = strings.TrimPrefix(p, ".")
	if p == "" {
		return doc, true
	}
	cur := doc
	for _, part := range strings.Split(p, ".") {
		if cur == nil {
			return nil, false
		}
		key := part
		var idxList []int
		for strings.Contains(key, "[") && strings.HasSuffix(key, "]") {
			open := strings.IndexByte(key, '[')
			closeIdx := strings.IndexByte(key[open:], ']')
			if closeIdx < 0 {
				break
			}
			idx, err := strconv.Atoi(key[open+1 : open+closeIdx])
			if err != nil {
				return nil, false
			}
			idxList = append(idxList, idx)
			key = key[:open] + key[open+closeIdx+1:]
		}
		if key != "" {
			m, ok := cur.(map[string]any)
			if !ok {
				return nil, false
			}
			v, exists := m[key]
			if !exists {
				return nil, false
			}
			cur = v
		}
		for _, idx := range idxList {
			arr, ok := cur.([]any)
			if !ok || idx < 0 || idx >= len(arr) {
				return nil, false
			}
			cur = arr[idx]
		}
	}
	return cur, true
}

func appendAnyValue(cv *columnar.ColumnVector, val any, dateLayout, nullFormat string, hasNullFormat bool) error {
	if val == nil {
		cv.AppendNull()
		return nil
	}
	if s, ok := val.(string); ok && hasNullFormat && s == nullFormat {
		cv.AppendNull()
		return nil
	}
	switch cv.Type {
	case columnar.TypeString:
		switch v := val.(type) {
		case string:
			cv.AppendString(v)
		case json.Number:
			cv.AppendString(v.String())
		case bool:
			cv.AppendString(strconv.FormatBool(v))
		case float64:
			cv.AppendString(strconv.FormatFloat(v, 'f', -1, 64))
		default:
			b, err := json.Marshal(v)
			if err != nil {
				return err
			}
			cv.AppendString(string(b))
		}
	case columnar.TypeBytes:
		switch v := val.(type) {
		case string:
			cv.AppendBytes([]byte(v))
		default:
			b, err := json.Marshal(v)
			if err != nil {
				return err
			}
			cv.AppendBytes(b)
		}
	case columnar.TypeLong:
		switch v := val.(type) {
		case json.Number:
			if i, err := v.Int64(); err == nil {
				cv.AppendInt64(i)
				return nil
			}
			f, err := v.Float64()
			if err != nil {
				return err
			}
			cv.AppendInt64(int64(f))
		case float64:
			cv.AppendInt64(int64(v))
		case string:
			i, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			if err != nil {
				return err
			}
			cv.AppendInt64(i)
		default:
			return fmt.Errorf("cannot convert %T to long", val)
		}
	case columnar.TypeDouble:
		switch v := val.(type) {
		case json.Number:
			f, err := v.Float64()
			if err != nil {
				return err
			}
			cv.AppendFloat64(f)
		case float64:
			cv.AppendFloat64(v)
		case string:
			f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
			if err != nil {
				return err
			}
			cv.AppendFloat64(f)
		default:
			return fmt.Errorf("cannot convert %T to double", val)
		}
	case columnar.TypeBool:
		switch v := val.(type) {
		case bool:
			cv.AppendBool(v)
		case string:
			b, err := strconv.ParseBool(strings.TrimSpace(v))
			if err != nil {
				return err
			}
			cv.AppendBool(b)
		default:
			return fmt.Errorf("cannot convert %T to bool", val)
		}
	case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		switch v := val.(type) {
		case string:
			us, err := parseTimeMicros(strings.TrimSpace(v), dateLayout)
			if err != nil {
				return err
			}
			cv.AppendInt64(us)
		case json.Number:
			ms, err := v.Int64()
			if err != nil {
				return err
			}
			cv.AppendInt64(ms * 1000)
		default:
			return fmt.Errorf("cannot convert %T to date/time", val)
		}
	}
	return nil
}

func pathLeafName(p string, idx int) string {
	trimmed := strings.TrimSpace(strings.TrimPrefix(p, "$"))
	trimmed = strings.TrimPrefix(trimmed, ".")
	if trimmed == "" {
		return fmt.Sprintf("col_%d", idx)
	}
	parts := strings.Split(trimmed, ".")
	last := parts[len(parts)-1]
	if br := strings.IndexByte(last, '['); br > 0 {
		last = last[:br]
	}
	if last == "" {
		return fmt.Sprintf("col_%d", idx)
	}
	return last
}

func parseColumnType(t string) (columnar.DataType, error) {
	switch strings.ToLower(strings.TrimSpace(t)) {
	case "", "string", "varchar", "char", "text":
		return columnar.TypeString, nil
	case "long", "int", "integer", "bigint", "smallint", "tinyint", "int64":
		return columnar.TypeLong, nil
	case "double", "float", "float64", "decimal", "numeric":
		return columnar.TypeDouble, nil
	case "bool", "boolean":
		return columnar.TypeBool, nil
	case "date":
		return columnar.TypeDate, nil
	case "timestamp", "datetime":
		return columnar.TypeTimestamp, nil
	case "timestamptz":
		return columnar.TypeTimestampTZ, nil
	case "bytes", "binary":
		return columnar.TypeBytes, nil
	default:
		return columnar.ParseDataType(t)
	}
}

func parseTimeMicros(s, layout string) (int64, error) {
	if layout != "" {
		if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
			return t.UTC().UnixMicro(), nil
		}
	}
	for _, l := range []string{
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02",
		time.RFC3339Nano,
		time.RFC3339,
	} {
		if t, err := time.ParseInLocation(l, s, time.UTC); err == nil {
			return t.UTC().UnixMicro(), nil
		}
	}
	return 0, fmt.Errorf("unsupported date/time value %q", s)
}

func javaDateFormatToGo(fmtStr string) string {
	switch strings.TrimSpace(fmtStr) {
	case "", "yyyy-MM-dd HH:mm:ss":
		return "2006-01-02 15:04:05"
	case "yyyy-MM-dd":
		return "2006-01-02"
	case "yyyy/MM/dd HH:mm:ss":
		return "2006/01/02 15:04:05"
	case "yyyy/MM/dd":
		return "2006/01/02"
	case "yyyyMMdd":
		return "20060102"
	default:
		r := strings.NewReplacer(
			"yyyy", "2006",
			"MM", "01",
			"dd", "02",
			"HH", "15",
			"mm", "04",
			"ss", "05",
			"SSS", "000",
		)
		return r.Replace(fmtStr)
	}
}
