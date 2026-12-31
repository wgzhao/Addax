package elasticsearch

import (
	"context"
	"encoding/json"
	"fmt"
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
// (GET /, GET /_cat/indices, GET /{index}/_mapping).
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

func buildInspectClient(rawParam json.RawMessage) (*esClient, error) {
	var p inspectParam
	if len(strings.TrimSpace(string(rawParam))) > 0 {
		if err := json.Unmarshal(rawParam, &p); err != nil {
			return nil, fmt.Errorf("parse elasticsearch inspect parameter: %w", err)
		}
	}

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

func (i *Introspector) ListTables(ctx context.Context, rawParam json.RawMessage, _ string) ([]spi.TableBrief, error) {
	cl, err := buildInspectClient(rawParam)
	if err != nil {
		return nil, err
	}
	status, body, err := cl.do(ctx, http.MethodGet, "/_cat/indices?format=json&h=index,docs.count,health", nil, "")
	if err != nil {
		return nil, fmt.Errorf("elasticsearch list indices failed: %w", err)
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("elasticsearch list indices HTTP %d: %s", status, truncateString(string(body), 256))
	}

	var rows []struct {
		Index     string `json:"index"`
		DocsCount string `json:"docs.count"`
		Health    string `json:"health"`
	}
	if err := json.Unmarshal(body, &rows); err != nil {
		return nil, fmt.Errorf("decode _cat/indices response: %w", err)
	}

	out := make([]spi.TableBrief, 0, len(rows))
	for _, r := range rows {
		name := strings.TrimSpace(r.Index)
		if name == "" || strings.HasPrefix(name, ".") {
			continue
		}
		comment := ""
		if r.Health != "" || r.DocsCount != "" {
			comment = fmt.Sprintf("health=%s docs=%s", r.Health, r.DocsCount)
		}
		brief := spi.TableBrief{
			Name:    name,
			Type:    "INDEX",
			Comment: comment,
		}
		if dc := strings.TrimSpace(r.DocsCount); dc != "" {
			if n, err := strconv.ParseInt(dc, 10, 64); err == nil && n >= 0 {
				brief.ApproxRowCount = &n
			}
		}
		out = append(out, brief)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (i *Introspector) DescribeTable(ctx context.Context, rawParam json.RawMessage, _, table string) (*spi.TableMetadata, error) {
	index := strings.TrimSpace(table)
	if index == "" {
		return nil, fmt.Errorf("elasticsearch describe: index name is required")
	}
	cl, err := buildInspectClient(rawParam)
	if err != nil {
		return nil, err
	}
	path := "/" + url.PathEscape(index) + "/_mapping"
	status, body, err := cl.do(ctx, http.MethodGet, path, nil, "")
	if err != nil {
		return nil, fmt.Errorf("elasticsearch get mapping %q failed: %w", index, err)
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("elasticsearch get mapping %q HTTP %d: %s", index, status, truncateString(string(body), 256))
	}

	var rawMap map[string]struct {
		Mappings struct {
			Properties map[string]esFieldMapping `json:"properties"`
		} `json:"mappings"`
	}
	if err := json.Unmarshal(body, &rawMap); err != nil {
		return nil, fmt.Errorf("decode mapping response for %q: %w", index, err)
	}

	colMap := make(map[string]spi.ColumnMetadata)
	for _, entry := range rawMap {
		flattenESProperties("", entry.Mappings.Properties, colMap)
	}
	cols := make([]spi.ColumnMetadata, 0, len(colMap))
	for _, c := range colMap {
		cols = append(cols, c)
	}
	sort.Slice(cols, func(i, j int) bool { return cols[i].Name < cols[j].Name })

	return &spi.TableMetadata{
		Name:    index,
		Type:    "INDEX",
		Columns: cols,
	}, nil
}

type esFieldMapping struct {
	Type       string                    `json:"type"`
	Properties map[string]esFieldMapping `json:"properties"`
}

func flattenESProperties(prefix string, props map[string]esFieldMapping, out map[string]spi.ColumnMetadata) {
	for name, field := range props {
		full := name
		if prefix != "" {
			full = prefix + "." + name
		}
		if len(field.Properties) > 0 {
			flattenESProperties(full, field.Properties, out)
			continue
		}
		rawType := strings.TrimSpace(field.Type)
		if rawType == "" {
			rawType = "object"
		}
		if _, exists := out[full]; !exists {
			out[full] = spi.ColumnMetadata{
				Name:          full,
				RawType:       rawType,
				CanonicalType: mapESCanonicalType(rawType).String(),
				Nullable:      true,
			}
		}
	}
}

func mapESCanonicalType(esType string) columnar.DataType {
	switch strings.ToLower(strings.TrimSpace(esType)) {
	case "long", "integer", "short", "byte", "unsigned_long":
		return columnar.TypeLong
	case "double", "float", "half_float", "scaled_float":
		return columnar.TypeDouble
	case "boolean":
		return columnar.TypeBool
	case "date", "date_nanos":
		return columnar.TypeTimestampTZ
	default:
		return columnar.TypeString
	}
}
