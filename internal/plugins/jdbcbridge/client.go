package jdbcbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

const defaultBridgeEndpoint = "http://127.0.0.1:17654"

func init() {
	// Register generic bridge plugins and transparent aliases for long-tail JDBC sources.
	readerNames := []string{
		"jdbcbridgereader",
		"rdbmsreader",
		"dmreader",
		"kingbasereader",
		"db2reader",
		"sybasereader",
		"oceanbasereader",
		"hanareader",
	}
	writerNames := []string{
		"jdbcbridgewriter",
		"rdbmswriter",
		"dmwriter",
		"kingbasewriter",
		"db2writer",
		"sybasewriter",
		"oceanbasewriter",
		"hanawriter",
	}
	for _, name := range readerNames {
		n := name
		spi.RegisterReader(n, func() spi.Reader { return &Reader{pluginName: n} })
		spi.RegisterIntrospector(&Introspector{pluginName: n}, n)
		spi.RegisterDescriptor(spi.PluginDescriptor{
			Name:         n,
			Kind:         "reader",
			Family:       "bridge",
			Capabilities: []string{"introspect", "split_pk", "jdbc_bridge"},
			Params:       bridgeReaderParams(),
		})
	}
	for _, name := range writerNames {
		n := name
		spi.RegisterWriter(n, func() spi.Writer { return &Writer{pluginName: n} })
		spi.RegisterIntrospector(&Introspector{pluginName: n}, n)
		spi.RegisterDescriptor(spi.PluginDescriptor{
			Name:         n,
			Kind:         "writer",
			Family:       "bridge",
			Capabilities: []string{"introspect", "jdbc_bridge"},
			Params:       bridgeWriterParams(),
		})
	}
}

// bridgeClient talks to the shared addax-jdbc-bridge JVM daemon over HTTP
// (either Unix Domain Socket `unix:///path/to.sock` or local TCP `http://host:port`).
type bridgeClient struct {
	baseURL   string
	httpCl    *http.Client
	autoStart bridgeAutoStartConfig
}

func newBridgeClient(endpoint string, timeout time.Duration, autoCfg bridgeAutoStartConfig) *bridgeClient {
	ep := strings.TrimSpace(endpoint)
	if ep == "" {
		ep = strings.TrimSpace(os.Getenv("ADDAX_JDBC_BRIDGE"))
	}
	if ep == "" {
		ep = defaultBridgeEndpoint
	}
	if timeout <= 0 {
		timeout = 5 * time.Minute
	}

	if strings.HasPrefix(ep, "unix://") {
		sockPath := strings.TrimPrefix(ep, "unix://")
		tr := &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", sockPath)
			},
		}
		return &bridgeClient{
			baseURL:   "http://unix",
			httpCl:    &http.Client{Transport: tr, Timeout: timeout},
			autoStart: autoCfg,
		}
	}

	return &bridgeClient{
		baseURL:   strings.TrimRight(ep, "/"),
		httpCl:    &http.Client{Timeout: timeout},
		autoStart: autoCfg,
	}
}

const maxThrottleRetries = 3

func (c *bridgeClient) postJSON(ctx context.Context, path string, reqBody any, respBody any) error {
	payload, err := json.Marshal(reqBody)
	if err != nil {
		return err
	}
	backoff := 200 * time.Millisecond
	for attempt := 0; attempt <= maxThrottleRetries; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, bytes.NewReader(payload))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := c.httpCl.Do(req)
		if err != nil {
			return fmt.Errorf("jdbc-bridge request %s: %w", path, err)
		}
		data, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			return fmt.Errorf("jdbc-bridge read %s response: %w", path, readErr)
		}
		if resp.StatusCode == http.StatusTooManyRequests && attempt < maxThrottleRetries {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
				backoff *= 2
				continue
			}
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("jdbc-bridge %s returned HTTP %d: %s", path, resp.StatusCode, strings.TrimSpace(string(data)))
		}
		if respBody != nil && len(bytes.TrimSpace(data)) > 0 {
			if err := json.Unmarshal(data, respBody); err != nil {
				return fmt.Errorf("jdbc-bridge decode %s response: %w", path, err)
			}
		}
		return nil
	}
	return fmt.Errorf("jdbc-bridge %s throttled after %d retries", path, maxThrottleRetries)
}

func (c *bridgeClient) postStream(ctx context.Context, path string, reqBody any) (io.ReadCloser, error) {
	payload, err := json.Marshal(reqBody)
	if err != nil {
		return nil, err
	}
	backoff := 200 * time.Millisecond
	for attempt := 0; attempt <= maxThrottleRetries; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, bytes.NewReader(payload))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := c.httpCl.Do(req)
		if err != nil {
			return nil, fmt.Errorf("jdbc-bridge stream %s: %w", path, err)
		}
		if resp.StatusCode == http.StatusTooManyRequests && attempt < maxThrottleRetries {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(backoff):
				backoff *= 2
				continue
			}
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			data, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			return nil, fmt.Errorf("jdbc-bridge %s returned HTTP %d: %s", path, resp.StatusCode, strings.TrimSpace(string(data)))
		}
		return resp.Body, nil
	}
	return nil, fmt.Errorf("jdbc-bridge stream %s throttled after %d retries", path, maxThrottleRetries)
}

type schemaFieldDTO struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

func dtoToSchema(fields []schemaFieldDTO) *columnar.Schema {
	out := make([]columnar.Field, len(fields))
	for i, f := range fields {
		dt, err := columnar.ParseDataType(f.Type)
		if err != nil {
			dt = columnar.TypeString
		}
		out[i] = columnar.Field{Name: f.Name, Type: dt}
	}
	return &columnar.Schema{Fields: out}
}
