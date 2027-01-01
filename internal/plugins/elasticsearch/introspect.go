package elasticsearch

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/wgzhao/addax/internal/config"
	"github.com/wgzhao/addax/internal/spi"
)

const (
	defaultESSampleSize = 1000
	maxESSampleSize     = 10000
	defaultESMaxFields  = 500
	minESStringLength   = 255
	maxESStringLength   = 16383
	esAliasType         = "alias"
)

// Metadata fields are not part of _source; a user field such as _class is a
// normal document field and must stay collectable.
var esReservedFields = map[string]struct{}{
	"_id": {}, "_index": {}, "_type": {}, "_score": {}, "_source": {}, "_routing": {},
	"_version": {}, "_seq_no": {}, "_primary_term": {}, "_field_names": {}, "_ignored": {}, "_meta": {},
}

func init() {
	intro := &Introspector{}
	spi.RegisterIntrospector(intro, "elasticsearchreader", "elasticsearchwriter")
	spi.RegisterDescriptor(spi.PluginDescriptor{
		Name:         "elasticsearchreader",
		Kind:         "reader",
		Family:       "nosql",
		Capabilities: []string{"introspect"},
		Params:       esCommonParams("reader"),
	})
	spi.RegisterDescriptor(spi.PluginDescriptor{
		Name:         "elasticsearchwriter",
		Kind:         "writer",
		Family:       "nosql",
		Capabilities: []string{"introspect"},
		Params:       esCommonParams("writer"),
	})
}

func esCommonParams(kind string) []spi.ParamSpec {
	params := []spi.ParamSpec{
		{Name: "endpoint", Type: "string", Required: true, Description: "Elasticsearch HTTP endpoint(s), comma-separated"},
		{Name: "index", Type: "string", Required: kind == "writer", Description: "Index name or alias"},
		{Name: "username", Type: "string", Description: "Basic auth username"},
		{Name: "password", Type: "string", Secret: true, Description: "Basic auth password"},
		{Name: "apiKey", Type: "string", Secret: true, Description: "Elasticsearch API key"},
		{Name: "bearerToken", Type: "string", Secret: true, Description: "Bearer token"},
		{Name: "sslVerify", Type: "bool", Default: true, Description: "Verify TLS certificates"},
		{Name: "caCert", Type: "string", Description: "Optional PEM CA certificate path"},
	}
	return params
}

// Introspector implements spi.Introspector for Elasticsearch using its REST API
// (GET /, GET /_cat/indices, GET /_alias, GET /{index}/_mapping, POST /{index}/_search).
//
// Field rules follow addax-admin: the reader addresses _source by top-level key,
// so only top-level fields are collectable. Object, nested, flattened and array
// values are emitted as a single JSON-text column; subfields are not columns.
// Mapping is combined with a document sample because a mapping type may not
// describe what _source actually holds (for example a long field carrying
// strings), and a sampled type would make the target writer fail.
type Introspector struct{}

type inspectParam struct {
	Endpoint    string            `json:"endpoint"`
	Endpoints   []string          `json:"endpoints"`
	URL         string            `json:"url"`
	Username    string            `json:"username"`
	Password    string            `json:"password"`
	AccessID    string            `json:"accessId"`
	AccessKey   string            `json:"accessKey"`
	APIKey      string            `json:"apiKey"`
	BearerToken string            `json:"bearerToken"`
	Token       string            `json:"token"`
	Headers     map[string]string `json:"headers"`
	Timeout     int               `json:"timeout"`
	SSLVerify   *config.FlexBool  `json:"sslVerify"`
	CACert      string            `json:"caCert"`
}

type inspectOptions struct {
	sampleSize int
	maxFields  int
}

func parseInspectParam(rawParam json.RawMessage) (inspectParam, error) {
	var p inspectParam
	if len(strings.TrimSpace(string(rawParam))) > 0 {
		if err := json.Unmarshal(rawParam, &p); err != nil {
			return p, fmt.Errorf("parse elasticsearch inspect parameter: %w", err)
		}
	}
	return p, nil
}

// parseInspectOptions reads optional sampling limits from the datasource config.
// Values are accepted as numbers or numeric strings because migrated admin
// configs store plugin options as strings.
func parseInspectOptions(rawParam json.RawMessage) inspectOptions {
	opts := inspectOptions{sampleSize: defaultESSampleSize, maxFields: defaultESMaxFields}
	trimmed := strings.TrimSpace(string(rawParam))
	if trimmed == "" {
		return opts
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal([]byte(trimmed), &m); err != nil {
		return opts
	}
	if v := parseFlexibleInt(m["sampleSize"]); v > 0 {
		opts.sampleSize = min(v, maxESSampleSize)
	}
	if v := parseFlexibleInt(m["maxFields"]); v > 0 {
		opts.maxFields = v
	}
	return opts
}

func parseFlexibleInt(raw json.RawMessage) int {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" {
		return 0
	}
	if unquoted, err := strconv.Unquote(s); err == nil {
		s = strings.TrimSpace(unquoted)
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		return 0
	}
	return n
}

func buildInspectClientFrom(p inspectParam) (*esClient, error) {
	// Accept endpoint (string), endpoints ([]string from migrated addax-admin
	// configs), or url (string).
	var rawEps []string
	if strings.TrimSpace(p.Endpoint) != "" {
		rawEps = append(rawEps, p.Endpoint)
	}
	for _, ep := range p.Endpoints {
		if s := strings.TrimSpace(ep); s != "" {
			rawEps = append(rawEps, s)
		}
	}
	if len(rawEps) == 0 && strings.TrimSpace(p.URL) != "" {
		rawEps = append(rawEps, p.URL)
	}
	if len(rawEps) == 0 {
		return nil, fmt.Errorf("elasticsearch introspect: endpoint is required")
	}
	endpoints, err := parseEndpoints(strings.Join(rawEps, ","))
	if err != nil {
		return nil, err
	}

	username := strings.TrimSpace(p.Username)
	if username == "" {
		username = strings.TrimSpace(p.AccessID)
	}
	password := p.Password
	if password == "" {
		password = p.AccessKey
	}
	bearer := strings.TrimSpace(p.BearerToken)
	if bearer == "" {
		bearer = strings.TrimSpace(p.Token)
	}
	sslVerify := true
	if p.SSLVerify != nil {
		sslVerify = bool(*p.SSLVerify)
	}
	timeout := 15 * time.Second
	if p.Timeout > 0 {
		timeout = time.Duration(p.Timeout) * time.Second
	}

	return newESClient(clientConfig{
		Endpoints:       endpoints,
		Username:        username,
		Password:        password,
		APIKey:          strings.TrimSpace(p.APIKey),
		BearerToken:     bearer,
		Headers:         p.Headers,
		Timeout:         timeout,
		SSLVerify:       sslVerify,
		CACert:          strings.TrimSpace(p.CACert),
		MaxRetries:      2,
		RetryIntervalMs: 250,
	})
}

func buildInspectClient(rawParam json.RawMessage) (*esClient, error) {
	p, err := parseInspectParam(rawParam)
	if err != nil {
		return nil, err
	}
	return buildInspectClientFrom(p)
}

func (i *Introspector) TestConnection(ctx context.Context, rawParam json.RawMessage) error {
	cl, err := buildInspectClient(rawParam)
	if err != nil {
		return err
	}
	status, body, err := cl.do(ctx, http.MethodGet, "/", nil, "")
	if err != nil {
		return fmt.Errorf("elasticsearch ping failed: %w", err)
	}
	if status < 200 || status >= 300 {
		return fmt.Errorf("elasticsearch ping HTTP %d: %s", status, truncateString(string(body), 256))
	}
	return nil
}

func (i *Introspector) ListSchemas(ctx context.Context, rawParam json.RawMessage) ([]string, error) {
	if err := i.TestConnection(ctx, rawParam); err != nil {
		return nil, err
	}
	// Elasticsearch indices are flat; expose a single logical "default" namespace.
	return []string{"default"}, nil
}

type esIndexInfo struct {
	health string
	docs   *int64
}

func (i *Introspector) ListTables(ctx context.Context, rawParam json.RawMessage, _ string) ([]spi.TableBrief, error) {
	cl, err := buildInspectClient(rawParam)
	if err != nil {
		return nil, err
	}

	indices, err := listESIndices(ctx, cl)
	if err != nil {
		return nil, err
	}
	aliases := listESAliases(ctx, cl, indices)

	out := make([]spi.TableBrief, 0, len(indices)+len(aliases))
	for name, info := range indices {
		var parts []string
		if info.health != "" {
			parts = append(parts, "health="+info.health)
		}
		if info.docs != nil {
			parts = append(parts, "docs="+strconv.FormatInt(*info.docs, 10))
		}
		out = append(out, spi.TableBrief{
			Name:           name,
			Type:           "INDEX",
			Comment:        strings.Join(parts, " "),
			ApproxRowCount: info.docs,
		})
	}
	for name, docs := range aliases {
		if _, isIndex := indices[name]; isIndex {
			continue
		}
		out = append(out, spi.TableBrief{
			Name:           name,
			Type:           "ALIAS",
			Comment:        "Elasticsearch alias",
			ApproxRowCount: docs,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func listESIndices(ctx context.Context, cl *esClient) (map[string]esIndexInfo, error) {
	status, body, err := cl.do(ctx, http.MethodGet, "/_cat/indices?format=json&h=index,docs.count,health", nil, "")
	if err == nil && status >= 200 && status < 300 {
		var rows []struct {
			Index     string          `json:"index"`
			DocsCount json.RawMessage `json:"docs.count"`
			Health    json.RawMessage `json:"health"`
		}
		if json.Unmarshal(body, &rows) == nil {
			out := make(map[string]esIndexInfo, len(rows))
			for _, r := range rows {
				name := strings.TrimSpace(r.Index)
				if name == "" || strings.HasPrefix(name, ".") {
					continue
				}
				out[name] = esIndexInfo{
					health: rawJSONText(r.Health),
					docs:   rawJSONInt64(r.DocsCount),
				}
			}
			return out, nil
		}
	}

	// _cat requires monitor privileges. Mapping keys are enough to offer the
	// index as a table; the row count is optional metadata.
	status, body, err = cl.do(ctx, http.MethodGet, "/_mapping", nil, "")
	if err != nil {
		return nil, fmt.Errorf("elasticsearch list indices failed: %w", err)
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("elasticsearch list indices HTTP %d: %s", status, truncateString(string(body), 256))
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, fmt.Errorf("decode _mapping response: %w", err)
	}
	out := make(map[string]esIndexInfo, len(raw))
	for name := range raw {
		if name == "" || strings.HasPrefix(name, ".") {
			continue
		}
		out[name] = esIndexInfo{}
	}
	return out, nil
}

func listESAliases(ctx context.Context, cl *esClient, indices map[string]esIndexInfo) map[string]*int64 {
	aliases := map[string]*int64{}
	status, body, err := cl.do(ctx, http.MethodGet, "/_alias", nil, "")
	if err != nil || status < 200 || status >= 300 {
		return aliases
	}
	var root map[string]struct {
		Aliases map[string]json.RawMessage `json:"aliases"`
	}
	if err := json.Unmarshal(body, &root); err != nil {
		return aliases
	}
	for index, entry := range root {
		if index == "" || strings.HasPrefix(index, ".") {
			continue
		}
		var docs *int64
		if info, ok := indices[index]; ok && info.docs != nil {
			n := *info.docs
			docs = &n
		}
		for alias := range entry.Aliases {
			alias = strings.TrimSpace(alias)
			if alias == "" {
				continue
			}
			current, exists := aliases[alias]
			if docs == nil {
				if !exists {
					aliases[alias] = nil
				}
				continue
			}
			if current == nil {
				n := *docs
				aliases[alias] = &n
				continue
			}
			sum := *current + *docs
			aliases[alias] = &sum
		}
	}
	return aliases
}

func rawJSONText(raw json.RawMessage) string {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" {
		return ""
	}
	if unquoted, err := strconv.Unquote(s); err == nil {
		return unquoted
	}
	return s
}

func rawJSONInt64(raw json.RawMessage) *int64 {
	s := strings.TrimSpace(rawJSONText(raw))
	if s == "" || strings.EqualFold(s, "null") {
		return nil
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 {
		return nil
	}
	return &n
}

func (i *Introspector) DescribeTable(ctx context.Context, rawParam json.RawMessage, _, table string) (*spi.TableMetadata, error) {
	index := strings.TrimSpace(table)
	if index == "" {
		return nil, fmt.Errorf("elasticsearch describe: index name is required")
	}
	opts := parseInspectOptions(rawParam)
	cl, err := buildInspectClient(rawParam)
	if err != nil {
		return nil, err
	}

	mapping, err := readESMapping(ctx, cl, index)
	if err != nil {
		return nil, err
	}
	if mapping.allSourceDisabled {
		return nil, fmt.Errorf("elasticsearch describe: index %q has _source disabled; elasticsearchreader cannot read documents", index)
	}
	samples, err := sampleESDocuments(ctx, cl, index, opts.sampleSize)
	if err != nil {
		return nil, err
	}

	return &spi.TableMetadata{
		Name:    index,
		Type:    "INDEX",
		Columns: inferESColumns(mapping, samples, opts.maxFields),
	}, nil
}

type esMappingInfo struct {
	properties        map[string]esProperty
	allSourceDisabled bool
}

type esProperty struct {
	Type        string
	AliasPath   string
	ObjectLike  bool
	Conflicting bool
	Unresolved  bool
}

func readESMapping(ctx context.Context, cl *esClient, index string) (*esMappingInfo, error) {
	path := "/" + url.PathEscape(index) + "/_mapping"
	status, body, err := cl.do(ctx, http.MethodGet, path, nil, "")
	if err != nil {
		return nil, fmt.Errorf("elasticsearch get mapping %q failed: %w", index, err)
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("elasticsearch get mapping %q HTTP %d: %s", index, status, truncateString(string(body), 256))
	}

	var rawMap map[string]json.RawMessage
	if err := json.Unmarshal(body, &rawMap); err != nil {
		return nil, fmt.Errorf("decode mapping response for %q: %w", index, err)
	}
	order, err := orderedObjectKeys(body)
	if err != nil {
		return nil, fmt.Errorf("decode mapping response for %q: %w", index, err)
	}
	if len(rawMap) == 0 {
		return nil, fmt.Errorf("elasticsearch describe: index or alias %q not found", index)
	}

	info := &esMappingInfo{properties: make(map[string]esProperty)}
	disabled := 0
	for _, indexName := range order {
		var entry struct {
			Mappings struct {
				Source     json.RawMessage            `json:"_source"`
				Properties map[string]json.RawMessage `json:"properties"`
			} `json:"mappings"`
		}
		if err := json.Unmarshal(rawMap[indexName], &entry); err != nil {
			return nil, fmt.Errorf("decode mapping response for %q: %w", index, err)
		}
		if esSourceDisabled(entry.Mappings.Source) {
			disabled++
		}
		for name, rawProp := range entry.Mappings.Properties {
			mergeESProperty(info.properties, name, parseESProperty(rawProp))
		}
	}
	info.allSourceDisabled = disabled > 0 && disabled == len(rawMap)
	resolveESAliases(info.properties)
	return info, nil
}

// orderedObjectKeys returns the top-level object keys in document order so
// alias mapping merges resolve conflicting fields deterministically, matching
// the response order used by addax-admin.
func orderedObjectKeys(raw []byte) ([]string, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return nil, fmt.Errorf("expected JSON object")
	}
	var keys []string
	seen := make(map[string]struct{})
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		key, ok := keyTok.(string)
		if !ok {
			return nil, fmt.Errorf("expected object key")
		}
		var value json.RawMessage
		if err := dec.Decode(&value); err != nil {
			return nil, err
		}
		if _, exists := seen[key]; !exists {
			seen[key] = struct{}{}
			keys = append(keys, key)
		}
	}
	return keys, nil
}

func esSourceDisabled(raw json.RawMessage) bool {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" {
		return false
	}
	if s == "false" {
		return true
	}
	var obj struct {
		Enabled *bool `json:"enabled"`
	}
	if err := json.Unmarshal([]byte(s), &obj); err != nil {
		return false
	}
	return obj.Enabled != nil && !*obj.Enabled
}

func parseESProperty(raw json.RawMessage) esProperty {
	var node struct {
		Type       string          `json:"type"`
		Path       string          `json:"path"`
		Properties json.RawMessage `json:"properties"`
	}
	_ = json.Unmarshal(raw, &node)
	prop := esProperty{
		Type:      strings.TrimSpace(node.Type),
		AliasPath: strings.TrimSpace(node.Path),
	}
	propsRaw := strings.TrimSpace(string(node.Properties))
	hasProps := propsRaw != "" && propsRaw != "null"
	prop.ObjectLike = hasProps ||
		prop.Type == "object" || prop.Type == "nested" || prop.Type == "flattened"
	if prop.Type == "" {
		if prop.ObjectLike {
			prop.Type = "object"
		} else {
			prop.Type = "unknown"
		}
	}
	return prop
}

func mergeESProperty(properties map[string]esProperty, name string, prop esProperty) {
	existing, ok := properties[name]
	if !ok {
		properties[name] = prop
		return
	}
	if existing.Type != prop.Type || existing.ObjectLike != prop.ObjectLike {
		existing.Conflicting = true
		existing.ObjectLike = existing.ObjectLike || prop.ObjectLike
		properties[name] = existing
	}
}

func resolveESAliases(properties map[string]esProperty) {
	for name, prop := range properties {
		if prop.Type != esAliasType {
			continue
		}
		target, ok := properties[prop.AliasPath]
		if !ok || target.Conflicting {
			// An alias to a nested subfield cannot be read from _source by its
			// top-level name.
			prop.Unresolved = true
			properties[name] = prop
			continue
		}
		prop.Type = target.Type
		prop.ObjectLike = target.ObjectLike
		prop.Conflicting = target.Conflicting
		properties[name] = prop
	}
}

func sampleESDocuments(ctx context.Context, cl *esClient, index string, limit int) ([]map[string]any, error) {
	if limit <= 0 {
		limit = defaultESSampleSize
	}
	if limit > maxESSampleSize {
		limit = maxESSampleSize
	}
	reqBody, err := json.Marshal(map[string]any{
		"size":             limit,
		"track_total_hits": false,
		"query":            map[string]any{"match_all": map[string]any{}},
		"sort":             []string{"_doc"},
	})
	if err != nil {
		return nil, fmt.Errorf("encode elasticsearch sample request: %w", err)
	}
	path := "/" + url.PathEscape(index) + "/_search"
	status, body, err := cl.do(ctx, http.MethodPost, path, reqBody, "application/json")
	if err != nil {
		return nil, fmt.Errorf("elasticsearch sample %q failed: %w", index, err)
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("elasticsearch sample %q HTTP %d: %s", index, status, truncateString(string(body), 256))
	}

	var resp struct {
		Hits struct {
			Hits []struct {
				Source json.RawMessage `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("decode elasticsearch sample response for %q: %w", index, err)
	}
	if len(resp.Hits.Hits) == 0 {
		return nil, nil
	}

	samples := make([]map[string]any, 0, len(resp.Hits.Hits))
	withoutSource := 0
	for _, hit := range resp.Hits.Hits {
		src := strings.TrimSpace(string(hit.Source))
		if src == "" || src == "null" {
			withoutSource++
			continue
		}
		dec := json.NewDecoder(strings.NewReader(src))
		dec.UseNumber()
		var doc map[string]any
		if err := dec.Decode(&doc); err != nil || doc == nil {
			withoutSource++
			continue
		}
		samples = append(samples, doc)
	}
	if withoutSource == len(resp.Hits.Hits) {
		return nil, fmt.Errorf("elasticsearch index %q returned no _source; elasticsearchreader cannot read documents (check _source settings)", index)
	}
	return samples, nil
}

type esSampleStat struct {
	types           map[string]int
	present         int
	nullCount       int
	maxStringLength int
}

func collectESStats(samples []map[string]any) map[string]*esSampleStat {
	stats := make(map[string]*esSampleStat, 16)
	for _, doc := range samples {
		for name, value := range doc {
			if !isAddressableESField(name) {
				continue
			}
			stat := stats[name]
			if stat == nil {
				stat = &esSampleStat{types: make(map[string]int)}
				stats[name] = stat
			}
			if value == nil {
				stat.nullCount++
				stat.types["null"]++
				continue
			}
			stat.present++
			stat.types[labelJSONValue(value)]++
			if s, ok := value.(string); ok {
				if l := utf8.RuneCountInString(s); l > stat.maxStringLength {
					stat.maxStringLength = l
				}
			}
		}
	}
	return stats
}

func labelJSONValue(value any) string {
	switch v := value.(type) {
	case nil:
		return "null"
	case string:
		return "string"
	case bool:
		return "boolean"
	case json.Number:
		if strings.ContainsAny(string(v), ".eE") {
			if _, err := v.Float64(); err == nil {
				return "double"
			}
			return "unknown"
		}
		if _, err := v.Float64(); err == nil {
			return "long"
		}
		return "unknown"
	case map[string]any:
		return "object"
	case []any:
		return "array"
	default:
		return "unknown"
	}
}

func inferESColumns(mapping *esMappingInfo, samples []map[string]any, maxFields int) []spi.ColumnMetadata {
	if maxFields <= 0 {
		maxFields = defaultESMaxFields
	}
	stats := collectESStats(samples)
	cols := make([]spi.ColumnMetadata, 0, len(mapping.properties))

	propNames := make([]string, 0, len(mapping.properties))
	for name := range mapping.properties {
		propNames = append(propNames, name)
	}
	sort.Strings(propNames)

	for _, name := range propNames {
		prop := mapping.properties[name]
		if !isAddressableESField(name) || prop.Unresolved {
			continue
		}
		if len(cols) >= maxFields {
			break
		}
		stat := stats[name]
		delete(stats, name)
		portable := portableESType(prop, stat)
		if portable != "text" && hasCompositeRuntime(stat) {
			portable = "text"
		}
		cols = append(cols, buildESColumn(name, portable, prop.Type, stat))
	}

	sampledOnly := make([]string, 0, len(stats))
	for name := range stats {
		sampledOnly = append(sampledOnly, name)
	}
	sort.Strings(sampledOnly)
	for _, name := range sampledOnly {
		if !isAddressableESField(name) {
			continue
		}
		if len(cols) >= maxFields {
			break
		}
		stat := stats[name]
		portable := inferFromSample(stat)
		cols = append(cols, buildESColumn(name, portable, dominantESLabel(stat), stat))
	}

	sort.Slice(cols, func(i, j int) bool { return cols[i].Name < cols[j].Name })
	return cols
}

func portableESType(prop esProperty, stat *esSampleStat) string {
	if prop.ObjectLike {
		return "text"
	}
	switch strings.ToLower(strings.TrimSpace(prop.Type)) {
	case "date", "date_nanos":
		// _source keeps the original date text, so the reader emits strings.
		return "string"
	case "byte", "short", "integer", "token_count":
		return numericESOrRuntime(stat, "int", "bigint", "double")
	case "long":
		return numericESOrRuntime(stat, "bigint", "bigint", "double")
	case "unsigned_long":
		return numericESOrRuntime(stat, "decimal", "decimal", "double")
	case "half_float", "float", "double", "scaled_float", "rank_feature":
		return numericESOrRuntime(stat, "double", "double", "double")
	case "boolean":
		if statHas(stat, "string") || statHas(stat, "object") || statHas(stat, "array") {
			return inferFromSample(stat)
		}
		return "boolean"
	case "keyword", "constant_keyword", "wildcard", "ip", "binary",
		"completion", "search_as_you_type":
		if stat != nil && stat.present > 0 && !statHas(stat, "string") {
			return inferFromSample(stat)
		}
		return "string"
	case "text", "match_only_text":
		return "text"
	case "object", "nested", "flattened", "geo_point", "geo_shape", "shape",
		"dense_vector", "sparse_vector", "histogram", "aggregate_metric_double":
		return "text"
	case "rank_features":
		return "text"
	default:
		return "text"
	}
}

// numericESOrRuntime follows the runtime shape, not only the mapping: when the
// documents carry strings the reader produces string values, and declaring a
// numeric target column would fail at write time.
func numericESOrRuntime(stat *esSampleStat, numeric, integer, floating string) string {
	if stat == nil || stat.present == 0 {
		return numeric
	}
	if statHas(stat, "string") || statHas(stat, "object") || statHas(stat, "array") || statHas(stat, "boolean") {
		return inferFromSample(stat)
	}
	if statHas(stat, "double") {
		return floating
	}
	if statHas(stat, "long") {
		return integer
	}
	return numeric
}

func statHas(stat *esSampleStat, label string) bool {
	return stat != nil && stat.types[label] > 0
}

func hasCompositeRuntime(stat *esSampleStat) bool {
	return statHas(stat, "object") || statHas(stat, "array")
}

func inferFromSample(stat *esSampleStat) string {
	if stat == nil {
		return "string"
	}
	labels := make(map[string]struct{}, len(stat.types))
	for label := range stat.types {
		if label != "null" {
			labels[label] = struct{}{}
		}
	}
	if len(labels) == 0 {
		return "string"
	}
	all := func(want ...string) bool {
		for label := range labels {
			found := false
			for _, w := range want {
				if label == w {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		return true
	}
	switch {
	case all("long"):
		return "bigint"
	case all("double"):
		return "double"
	case all("boolean"):
		return "boolean"
	case all("string"):
		return "string"
	default:
		return "text"
	}
}

func dominantESLabel(stat *esSampleStat) string {
	if stat == nil || len(stat.types) == 0 {
		return "string"
	}
	keys := make([]string, 0, len(stat.types))
	for label := range stat.types {
		if label != "null" {
			keys = append(keys, label)
		}
	}
	if len(keys) == 0 {
		return "string"
	}
	sort.Strings(keys)
	best := "string"
	count := -1
	for _, label := range keys {
		if stat.types[label] > count {
			count = stat.types[label]
			best = label
		}
	}
	return best
}

func buildESColumn(name, portable, native string, stat *esSampleStat) spi.ColumnMetadata {
	if native == "" {
		native = "unknown"
	}
	col := spi.ColumnMetadata{
		Name:          name,
		RawType:       portable,
		CanonicalType: canonicalESType(portable),
		Nullable:      true,
		Comment:       "Elasticsearch " + native,
	}
	switch portable {
	case "string":
		col.Length = esStringLength(stat)
	case "decimal":
		col.Precision = 38
		col.Scale = 10
	}
	return col
}

func canonicalESType(portable string) string {
	switch portable {
	case "int":
		return "int"
	case "bigint":
		return "long"
	case "double":
		return "double"
	case "decimal":
		return "decimal"
	case "boolean":
		return "bool"
	default:
		return "string"
	}
}

func esStringLength(stat *esSampleStat) int64 {
	if stat == nil {
		return minESStringLength
	}
	length := int64(stat.maxStringLength)
	if length < minESStringLength {
		length = minESStringLength
	}
	if length > maxESStringLength {
		length = maxESStringLength
	}
	return length
}

func isAddressableESField(name string) bool {
	if name == "" || strings.TrimSpace(name) == "" || len(name) > 255 {
		return false
	}
	if _, reserved := esReservedFields[name]; reserved {
		return false
	}
	// The reader addresses _source by top-level key; a dot or wildcard is
	// ambiguous when used as an include pattern.
	if strings.ContainsAny(name, ".*") {
		return false
	}
	for i := 0; i < len(name); i++ {
		if name[i] < 0x20 {
			return false
		}
	}
	return true
}
