package elasticsearch

import (
	"bytes"
	"context"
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
	spi.RegisterReader("elasticsearchreader", func() spi.Reader {
		return &Reader{}
	})
}

type readerParam struct {
	Endpoint       string            `json:"endpoint"`
	Username       string            `json:"username"`
	Password       string            `json:"password"`
	AccessID       string            `json:"accessId"`
	AccessKey      string            `json:"accessKey"`
	APIKey         string            `json:"apiKey"`
	BearerToken    string            `json:"bearerToken"`
	Token          string            `json:"token"`
	Headers        map[string]string `json:"headers"`
	Index          string            `json:"index"`
	Search         []json.RawMessage `json:"search"`
	Column         []json.RawMessage `json:"column"`
	SearchType     string            `json:"searchType"`
	Scroll         string            `json:"scroll"`
	PIT            string            `json:"pit"`
	BatchSize      int               `json:"batchSize"`
	Timeout        int               `json:"timeout"`
	ConnectTimeout int               `json:"connectTimeout"`
	Compression    *config.FlexBool  `json:"compression"`
	SSLVerify      *config.FlexBool  `json:"sslVerify"`
	CACert         string            `json:"caCert"`
}

type readerColumn struct {
	Name string
	Type columnar.DataType
}

type Reader struct {
	client     *esClient
	index      string
	searchType string
	scroll     string
	pit        string
	batchSize  int
	searches   []json.RawMessage
	columns    []readerColumn
	schema     *columnar.Schema
	logger     spi.Logger
}

func (r *Reader) SetLogger(l spi.Logger) {
	if l != nil {
		r.logger = l
	}
}

func (r *Reader) log() spi.Logger {
	if r.logger != nil {
		return r.logger
	}
	return spi.NopLogger{}
}

type readerSplitPayload struct {
	Search json.RawMessage `json:"search"`
}

func (r *Reader) Init(raw json.RawMessage) error {
	var p readerParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse elasticsearchreader parameter: %w", err)
	}
	endpoints, err := parseEndpoints(p.Endpoint)
	if err != nil {
		return fmt.Errorf("elasticsearchreader: %w", err)
	}
	if strings.TrimSpace(p.Index) == "" {
		return fmt.Errorf("elasticsearchreader: index is required")
	}
	if strings.TrimSpace(p.Scroll) != "" && strings.TrimSpace(p.PIT) != "" {
		return fmt.Errorf("elasticsearchreader: scroll and pit cannot be configured together")
	}
	if len(p.Column) == 0 {
		return fmt.Errorf("elasticsearchreader: column is required")
	}

	cols, fields, err := parseReaderColumns(p.Column)
	if err != nil {
		return fmt.Errorf("elasticsearchreader: %w", err)
	}

	timeoutSec := p.Timeout
	if timeoutSec <= 0 {
		timeoutSec = 60
	}
	client, err := newESClient(clientConfig{
		Endpoints:      endpoints,
		Username:       firstNonEmpty(p.Username, p.AccessID),
		Password:       firstNonEmpty(p.Password, p.AccessKey),
		APIKey:         strings.TrimSpace(p.APIKey),
		BearerToken:    firstNonEmpty(p.BearerToken, p.Token),
		Headers:        p.Headers,
		Timeout:        time.Duration(timeoutSec) * time.Second,
		ConnectTimeout: time.Duration(p.ConnectTimeout) * time.Second,
		Compression:    p.Compression.BoolOr(true),
		SSLVerify:      p.SSLVerify.BoolOr(true),
		CACert:         strings.TrimSpace(p.CACert),
	})
	if err != nil {
		return err
	}

	searches := p.Search
	if len(searches) == 0 {
		searches = []json.RawMessage{json.RawMessage(`{"query":{"match_all":{}}}`)}
	}

	batchSize := p.BatchSize
	if batchSize <= 0 {
		batchSize = 1000
	}
	// ES REST API requires lowercase search_type; lowercase to stay compatible with Java enum names like DFS_QUERY_THEN_FETCH.
	searchType := strings.ToLower(strings.TrimSpace(p.SearchType))
	if searchType == "" {
		searchType = "dfs_query_then_fetch"
	}

	r.client = client
	r.index = strings.TrimSpace(p.Index)
	r.searchType = searchType
	r.scroll = strings.TrimSpace(p.Scroll)
	r.pit = strings.TrimSpace(p.PIT)
	r.batchSize = batchSize
	r.searches = searches
	r.columns = cols
	r.schema = &columnar.Schema{Fields: fields}
	return nil
}

func parseReaderColumns(rawCols []json.RawMessage) ([]readerColumn, []columnar.Field, error) {
	cols := make([]readerColumn, 0, len(rawCols))
	fields := make([]columnar.Field, 0, len(rawCols))
	for i, raw := range rawCols {
		var name string
		if err := json.Unmarshal(raw, &name); err == nil {
			name = strings.TrimSpace(name)
			if name == "" {
				return nil, nil, fmt.Errorf("column[%d] name is empty", i)
			}
			cols = append(cols, readerColumn{Name: name, Type: columnar.TypeString})
			fields = append(fields, columnar.Field{Name: name, Type: columnar.TypeString})
			continue
		}
		var obj struct {
			Name string `json:"name"`
			Type string `json:"type"`
		}
		if err := json.Unmarshal(raw, &obj); err != nil {
			return nil, nil, fmt.Errorf("column[%d]: expected string or {name,type}: %w", i, err)
		}
		if strings.TrimSpace(obj.Name) == "" {
			return nil, nil, fmt.Errorf("column[%d] name is empty", i)
		}
		dt, err := columnar.ParseDataType(obj.Type)
		if err != nil {
			return nil, nil, fmt.Errorf("column[%d]: %w", i, err)
		}
		cols = append(cols, readerColumn{Name: strings.TrimSpace(obj.Name), Type: dt})
		fields = append(fields, columnar.Field{Name: strings.TrimSpace(obj.Name), Type: dt})
	}
	return cols, fields, nil
}

func (r *Reader) Schema() *columnar.Schema {
	return r.schema
}

func (r *Reader) Plan(_ int) ([]spi.Split, error) {
	splits := make([]spi.Split, 0, len(r.searches))
	for i, s := range r.searches {
		payload, err := json.Marshal(readerSplitPayload{Search: s})
		if err != nil {
			return nil, err
		}
		splits = append(splits, spi.Split{
			ID:      fmt.Sprintf("es-search-%04d", i),
			Payload: payload,
		})
	}
	return splits, nil
}

type esSearchResponse struct {
	ScrollID string `json:"_scroll_id"`
	PITID    string `json:"pit_id"`
	Hits     struct {
		Hits []esHit `json:"hits"`
	} `json:"hits"`
}

type esHit struct {
	ID     string         `json:"_id"`
	Index  string         `json:"_index"`
	Score  any            `json:"_score"`
	Source map[string]any `json:"_source"`
	Sort   []any          `json:"sort"`
}

func (r *Reader) ReadSplit(
	ctx context.Context,
	sp spi.Split,
	pool *columnar.BoundedPool,
	sink spi.BatchSink,
) error {
	var pl readerSplitPayload
	if err := json.Unmarshal(sp.Payload, &pl); err != nil {
		return fmt.Errorf("elasticsearchreader: decode split: %w", err)
	}

	var bodyMap map[string]any
	if err := json.Unmarshal(pl.Search, &bodyMap); err != nil {
		return fmt.Errorf("elasticsearchreader: parse search body: %w", err)
	}
	if bodyMap == nil {
		bodyMap = map[string]any{}
	}

	switch {
	case r.pit != "":
		return r.readWithPIT(ctx, sp.ID, bodyMap, pool, sink)
	case r.scroll != "":
		return r.readWithScroll(ctx, sp.ID, bodyMap, pool, sink)
	default:
		return r.readSingleSearch(ctx, sp.ID, bodyMap, pool, sink)
	}
}

func (r *Reader) readSingleSearch(
	ctx context.Context,
	splitID string,
	bodyMap map[string]any,
	pool *columnar.BoundedPool,
	sink spi.BatchSink,
) error {
	reqBytes, err := json.Marshal(bodyMap)
	if err != nil {
		return err
	}
	path := fmt.Sprintf("/%s/_search?search_type=%s", url.PathEscape(r.index), url.QueryEscape(r.searchType))
	status, respBytes, err := r.client.do(ctx, http.MethodPost, path, reqBytes, "application/json")
	if err != nil {
		return fmt.Errorf("elasticsearchreader: search request: %w", err)
	}
	if status < 200 || status >= 300 {
		return fmt.Errorf("elasticsearchreader: search failed HTTP %d: %s", status, truncateString(string(respBytes), 512))
	}
	resp, err := decodeSearchResponse(respBytes)
	if err != nil {
		return err
	}
	if err := r.emitHits(ctx, splitID, resp.Hits.Hits, pool, sink); err != nil {
		return err
	}
	r.log().Info("elasticsearch", "read finished: %d records", len(resp.Hits.Hits))
	return nil
}

func (r *Reader) readWithScroll(
	ctx context.Context,
	splitID string,
	bodyMap map[string]any,
	pool *columnar.BoundedPool,
	sink spi.BatchSink,
) error {
	if _, ok := bodyMap["size"]; !ok {
		bodyMap["size"] = r.batchSize
		r.log().Info("elasticsearch", "using scroll page size batchSize=%d", r.batchSize)
	}
	reqBytes, err := json.Marshal(bodyMap)
	if err != nil {
		return err
	}
	path := fmt.Sprintf("/%s/_search?scroll=%s&search_type=%s",
		url.PathEscape(r.index), url.QueryEscape(r.scroll), url.QueryEscape(r.searchType))
	status, respBytes, err := r.client.do(ctx, http.MethodPost, path, reqBytes, "application/json")
	if err != nil {
		return fmt.Errorf("elasticsearchreader: initial scroll search: %w", err)
	}
	if status < 200 || status >= 300 {
		return fmt.Errorf("elasticsearchreader: scroll search failed HTTP %d: %s", status, truncateString(string(respBytes), 512))
	}

	resp, err := decodeSearchResponse(respBytes)
	if err != nil {
		return err
	}
	scrollID := resp.ScrollID
	defer func() {
		if scrollID != "" {
			clearBody, _ := json.Marshal(map[string]any{"scroll_id": scrollID})
			_, _, _ = r.client.do(context.Background(), http.MethodDelete, "/_search/scroll", clearBody, "application/json")
		}
	}()

	total := 0
	for len(resp.Hits.Hits) > 0 {
		if err := r.emitHits(ctx, splitID, resp.Hits.Hits, pool, sink); err != nil {
			return err
		}
		total += len(resp.Hits.Hits)
		if scrollID == "" {
			break
		}
		nextReq, _ := json.Marshal(map[string]any{
			"scroll":    r.scroll,
			"scroll_id": scrollID,
		})
		status, respBytes, err = r.client.do(ctx, http.MethodPost, "/_search/scroll", nextReq, "application/json")
		if err != nil {
			return fmt.Errorf("elasticsearchreader: scroll next page: %w", err)
		}
		if status < 200 || status >= 300 {
			return fmt.Errorf("elasticsearchreader: scroll page failed HTTP %d: %s", status, truncateString(string(respBytes), 512))
		}
		resp, err = decodeSearchResponse(respBytes)
		if err != nil {
			return err
		}
		if resp.ScrollID != "" {
			scrollID = resp.ScrollID
		}
	}
	r.log().Info("elasticsearch", "read finished: %d records", total)
	return nil
}

func (r *Reader) readWithPIT(
	ctx context.Context,
	splitID string,
	bodyMap map[string]any,
	pool *columnar.BoundedPool,
	sink spi.BatchSink,
) error {
	pitID, isOpenSearch, err := r.openPIT(ctx)
	if err != nil {
		return err
	}
	defer r.closePIT(pitID, isOpenSearch)

	if _, ok := bodyMap["size"]; !ok {
		bodyMap["size"] = r.batchSize
		r.log().Info("elasticsearch", "using pit page size batchSize=%d", r.batchSize)
	}
	if _, ok := bodyMap["sort"]; !ok {
		bodyMap["sort"] = []any{map[string]string{"_shard_doc": "asc"}}
	}

	var searchAfter []any
	total := 0
	pages := 0
	for {
		bodyMap["pit"] = map[string]any{
			"id":         pitID,
			"keep_alive": r.pit,
		}
		if len(searchAfter) > 0 {
			bodyMap["search_after"] = searchAfter
		}
		reqBytes, err := json.Marshal(bodyMap)
		if err != nil {
			return err
		}
		status, respBytes, err := r.client.do(ctx, http.MethodPost, "/_search", reqBytes, "application/json")
		if err != nil {
			return fmt.Errorf("elasticsearchreader: pit search: %w", err)
		}
		if status < 200 || status >= 300 {
			return fmt.Errorf("elasticsearchreader: pit search failed HTTP %d: %s", status, truncateString(string(respBytes), 512))
		}
		resp, err := decodeSearchResponse(respBytes)
		if err != nil {
			return err
		}
		if resp.PITID != "" {
			pitID = resp.PITID
		}
		if len(resp.Hits.Hits) == 0 {
			break
		}
		if err := r.emitHits(ctx, splitID, resp.Hits.Hits, pool, sink); err != nil {
			return err
		}
		total += len(resp.Hits.Hits)
		pages++
		last := resp.Hits.Hits[len(resp.Hits.Hits)-1]
		if len(last.Sort) == 0 {
			break
		}
		searchAfter = last.Sort
	}
	r.log().Info("elasticsearch", "read finished: %d records (%d pit pages)", total, pages)
	return nil
}

func (r *Reader) openPIT(ctx context.Context) (string, bool, error) {
	path := fmt.Sprintf("/%s/_pit?keep_alive=%s", url.PathEscape(r.index), url.QueryEscape(r.pit))
	status, body, err := r.client.do(ctx, http.MethodPost, path, nil, "application/json")
	if err != nil {
		return "", false, fmt.Errorf("elasticsearchreader: open PIT: %w", err)
	}
	if status >= 200 && status < 300 {
		var res struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(body, &res); err == nil && res.ID != "" {
			return res.ID, false, nil
		}
	}
	// Fallback for OpenSearch 2.4+ endpoint.
	osPath := fmt.Sprintf("/%s/_search/point_in_time?keep_alive=%s", url.PathEscape(r.index), url.QueryEscape(r.pit))
	status2, body2, err2 := r.client.do(ctx, http.MethodPost, osPath, nil, "application/json")
	if err2 != nil {
		return "", false, fmt.Errorf("elasticsearchreader: open OpenSearch PIT: %w", err2)
	}
	if status2 >= 200 && status2 < 300 {
		var res struct {
			PITID string `json:"pit_id"`
		}
		if err := json.Unmarshal(body2, &res); err == nil && res.PITID != "" {
			return res.PITID, true, nil
		}
	}
	return "", false, fmt.Errorf("elasticsearchreader: open PIT failed HTTP %d: %s", status, truncateString(string(body), 256))
}

func (r *Reader) closePIT(pitID string, isOpenSearch bool) {
	if pitID == "" {
		return
	}
	if isOpenSearch {
		body, _ := json.Marshal(map[string]any{"pit_id": []string{pitID}})
		_, _, _ = r.client.do(context.Background(), http.MethodDelete, "/_search/point_in_time", body, "application/json")
		return
	}
	body, _ := json.Marshal(map[string]any{"id": pitID})
	_, _, _ = r.client.do(context.Background(), http.MethodDelete, "/_pit", body, "application/json")
}

func decodeSearchResponse(data []byte) (*esSearchResponse, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var resp esSearchResponse
	if err := dec.Decode(&resp); err != nil {
		return nil, fmt.Errorf("elasticsearchreader: decode search response: %w", err)
	}
	return &resp, nil
}

func (r *Reader) emitHits(
	ctx context.Context,
	splitID string,
	hits []esHit,
	pool *columnar.BoundedPool,
	sink spi.BatchSink,
) error {
	if len(hits) == 0 {
		return nil
	}
	maxBatch := pool.BatchSize()
	for start := 0; start < len(hits); start += maxBatch {
		end := min(start+maxBatch, len(hits))
		batch, err := pool.Acquire(ctx)
		if err != nil {
			return err
		}
		batch.SplitID = splitID
		for _, hit := range hits[start:end] {
			for colIdx, col := range r.columns {
				val, ok := extractHitField(hit, col.Name)
				if err := appendESValue(&batch.Columns[colIdx], val, ok); err != nil {
					pool.Release(batch)
					return fmt.Errorf("elasticsearchreader: column %q: %w", col.Name, err)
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

func extractHitField(hit esHit, name string) (any, bool) {
	switch name {
	case "_id":
		return hit.ID, true
	case "_index":
		return hit.Index, true
	case "_score":
		return hit.Score, hit.Score != nil
	default:
		if hit.Source == nil {
			return nil, false
		}
		return resolveNestedField(hit.Source, name)
	}
}

func appendESValue(cv *columnar.ColumnVector, val any, present bool) error {
	if !present || val == nil {
		cv.AppendNull()
		return nil
	}
	switch cv.Type {
	case columnar.TypeString:
		cv.AppendString(formatESValue(val))
	case columnar.TypeBytes:
		cv.AppendBytes([]byte(formatESValue(val)))
	case columnar.TypeLong:
		n, err := toInt64(val)
		if err != nil {
			return err
		}
		cv.AppendInt64(n)
	case columnar.TypeDouble:
		f, err := toFloat64(val)
		if err != nil {
			return err
		}
		cv.AppendFloat64(f)
	case columnar.TypeBool:
		b, err := toBool(val)
		if err != nil {
			return err
		}
		cv.AppendBool(b)
	case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		us, err := toTimeMicros(val)
		if err != nil {
			return err
		}
		cv.AppendInt64(us)
	default:
		cv.AppendString(formatESValue(val))
	}
	return nil
}

func toInt64(v any) (int64, error) {
	switch val := v.(type) {
	case json.Number:
		if i, err := val.Int64(); err == nil {
			return i, nil
		}
		f, err := val.Float64()
		if err != nil {
			return 0, err
		}
		return int64(f), nil
	case float64:
		return int64(val), nil
	case int64:
		return val, nil
	case string:
		return strconv.ParseInt(strings.TrimSpace(val), 10, 64)
	default:
		return 0, fmt.Errorf("cannot convert %T to int64", v)
	}
}

func toFloat64(v any) (float64, error) {
	switch val := v.(type) {
	case json.Number:
		return val.Float64()
	case float64:
		return val, nil
	case int64:
		return float64(val), nil
	case string:
		return strconv.ParseFloat(strings.TrimSpace(val), 64)
	default:
		return 0, fmt.Errorf("cannot convert %T to float64", v)
	}
}

func toBool(v any) (bool, error) {
	switch val := v.(type) {
	case bool:
		return val, nil
	case string:
		return strconv.ParseBool(strings.TrimSpace(val))
	default:
		return false, fmt.Errorf("cannot convert %T to bool", v)
	}
}

func toTimeMicros(v any) (int64, error) {
	switch val := v.(type) {
	case json.Number:
		ms, err := val.Int64()
		if err != nil {
			return 0, err
		}
		return ms * 1000, nil
	case string:
		s := strings.TrimSpace(val)
		layouts := []string{
			time.RFC3339Nano,
			time.RFC3339,
			"2006-01-02 15:04:05.999999999",
			"2006-01-02 15:04:05",
			"2006-01-02",
		}
		for _, layout := range layouts {
			if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
				return t.UTC().UnixMicro(), nil
			}
		}
		if ms, err := strconv.ParseInt(s, 10, 64); err == nil {
			return ms * 1000, nil
		}
		return 0, fmt.Errorf("cannot parse time %q", s)
	default:
		return 0, fmt.Errorf("cannot convert %T to time", v)
	}
}

func (r *Reader) Close() error {
	return nil
}
