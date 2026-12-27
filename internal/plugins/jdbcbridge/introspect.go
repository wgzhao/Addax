package jdbcbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/wgzhao/addax/internal/plugins/rdbms"
	"github.com/wgzhao/addax/internal/spi"
)

// Introspector implements spi.Introspector by delegating metadata discovery to
// the shared addax-jdbc-bridge JVM daemon's /v1/inspect endpoint.
type Introspector struct {
	pluginName string
}

type inspectParam struct {
	readerParam
	JDBCURL rdbms.StringList `json:"jdbcUrl"`
}

func (p *inspectParam) resolveJDBCURL() (string, error) {
	if len(p.Connection) > 0 && len(p.Connection[0].JDBCURL) > 0 {
		if u := strings.TrimSpace(p.Connection[0].JDBCURL[0]); u != "" {
			return u, nil
		}
	}
	if len(p.JDBCURL) > 0 {
		if u := strings.TrimSpace(p.JDBCURL[0]); u != "" {
			return u, nil
		}
	}
	return "", fmt.Errorf("jdbcUrl (or connection.jdbcUrl) is required")
}

type inspectRequest struct {
	Action      string `json:"action"`
	JDBCURL     string `json:"jdbcUrl"`
	DriverClass string `json:"driverClass,omitempty"`
	Username    string `json:"username"`
	Password    string `json:"password"`
	Schema      string `json:"schema,omitempty"`
	Table       string `json:"table,omitempty"`
}

type schemasResponse struct {
	Schemas []string `json:"schemas"`
}

type tablesResponse struct {
	Tables []spi.TableBrief `json:"tables"`
}

func (i *Introspector) prepare(ctx context.Context, rawParam json.RawMessage) (*bridgeClient, *inspectParam, string, error) {
	var p inspectParam
	if len(strings.TrimSpace(string(rawParam))) > 0 {
		if err := json.Unmarshal(rawParam, &p); err != nil {
			return nil, nil, "", fmt.Errorf("parse %s inspect parameter: %w", i.pluginName, err)
		}
	}
	jdbcURL, err := p.resolveJDBCURL()
	if err != nil {
		return nil, nil, "", fmt.Errorf("%s: %w", i.pluginName, err)
	}
	cl := newBridgeClient(p.BridgeEndpoint, 0, defaultAutoStartConfig(p.AutoStartBridge.BoolPtr(), p.BridgeDriversDir))
	if err := cl.ensureRunning(ctx); err != nil {
		return nil, nil, "", fmt.Errorf("%s: %w", i.pluginName, err)
	}
	return cl, &p, jdbcURL, nil
}

func (i *Introspector) TestConnection(ctx context.Context, rawParam json.RawMessage) error {
	cl, p, jdbcURL, err := i.prepare(ctx, rawParam)
	if err != nil {
		return err
	}
	req := inspectRequest{
		Action:      "test",
		JDBCURL:     jdbcURL,
		DriverClass: p.DriverClass,
		Username:    p.Username,
		Password:    p.Password,
	}
	return cl.postJSON(ctx, "/v1/inspect", req, nil)
}

func (i *Introspector) ListSchemas(ctx context.Context, rawParam json.RawMessage) ([]string, error) {
	cl, p, jdbcURL, err := i.prepare(ctx, rawParam)
	if err != nil {
		return nil, err
	}
	req := inspectRequest{
		Action:      "schemas",
		JDBCURL:     jdbcURL,
		DriverClass: p.DriverClass,
		Username:    p.Username,
		Password:    p.Password,
	}
	var resp schemasResponse
	if err := cl.postJSON(ctx, "/v1/inspect", req, &resp); err != nil {
		return nil, err
	}
	return resp.Schemas, nil
}

func (i *Introspector) ListTables(ctx context.Context, rawParam json.RawMessage, schema string) ([]spi.TableBrief, error) {
	cl, p, jdbcURL, err := i.prepare(ctx, rawParam)
	if err != nil {
		return nil, err
	}
	req := inspectRequest{
		Action:      "tables",
		JDBCURL:     jdbcURL,
		DriverClass: p.DriverClass,
		Username:    p.Username,
		Password:    p.Password,
		Schema:      strings.TrimSpace(schema),
	}
	var resp tablesResponse
	if err := cl.postJSON(ctx, "/v1/inspect", req, &resp); err != nil {
		return nil, err
	}
	return resp.Tables, nil
}

func (i *Introspector) DescribeTable(ctx context.Context, rawParam json.RawMessage, schema, table string) (*spi.TableMetadata, error) {
	table = strings.TrimSpace(table)
	if table == "" {
		return nil, fmt.Errorf("%s: table name is required", i.pluginName)
	}
	cl, p, jdbcURL, err := i.prepare(ctx, rawParam)
	if err != nil {
		return nil, err
	}
	req := inspectRequest{
		Action:      "describe",
		JDBCURL:     jdbcURL,
		DriverClass: p.DriverClass,
		Username:    p.Username,
		Password:    p.Password,
		Schema:      strings.TrimSpace(schema),
		Table:       table,
	}
	var resp spi.TableMetadata
	if err := cl.postJSON(ctx, "/v1/inspect", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func bridgeReaderParams() []spi.ParamSpec {
	return append(rdbms.StandardReaderParams(),
		spi.ParamSpec{Name: "driverClass", Type: "string", Description: "Optional JDBC driver class name"},
		spi.ParamSpec{Name: "bridgeEndpoint", Type: "string", Default: defaultBridgeEndpoint, Description: "addax-jdbc-bridge HTTP or unix:// endpoint"},
		spi.ParamSpec{Name: "autoStartBridge", Type: "bool", Default: true, Description: "Automatically start addax-jdbc-bridge when unreachable"},
		spi.ParamSpec{Name: "bridgeDriversDir", Type: "string", Description: "Directory containing vendor JDBC driver JARs"},
	)
}

func bridgeWriterParams() []spi.ParamSpec {
	return append(rdbms.StandardWriterParams(),
		spi.ParamSpec{Name: "driverClass", Type: "string", Description: "Optional JDBC driver class name"},
		spi.ParamSpec{Name: "bridgeEndpoint", Type: "string", Default: defaultBridgeEndpoint, Description: "addax-jdbc-bridge HTTP or unix:// endpoint"},
		spi.ParamSpec{Name: "autoStartBridge", Type: "bool", Default: true, Description: "Automatically start addax-jdbc-bridge when unreachable"},
		spi.ParamSpec{Name: "bridgeDriversDir", Type: "string", Description: "Directory containing vendor JDBC driver JARs"},
	)
}
