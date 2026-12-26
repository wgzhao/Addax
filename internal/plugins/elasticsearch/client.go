package elasticsearch

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"time"
)

type clientConfig struct {
	Endpoints       []string
	Username        string
	Password        string
	APIKey          string
	BearerToken     string
	Headers         map[string]string
	Timeout         time.Duration
	ConnectTimeout  time.Duration
	Compression     bool
	SSLVerify       bool
	CACert          string
	MaxRetries      int
	RetryIntervalMs int64
}

type esClient struct {
	cfg        clientConfig
	httpClient *http.Client
	endpointIx atomic.Uint64
}

func parseEndpoints(raw string) ([]string, error) {
	parts := strings.Split(raw, ",")
	var out []string
	for _, p := range parts {
		ep := strings.TrimSpace(p)
		if ep == "" {
			continue
		}
		if !strings.Contains(ep, "://") {
			ep = "http://" + ep
		}
		u, err := url.Parse(ep)
		if err != nil {
			return nil, fmt.Errorf("invalid endpoint %q: %w", p, err)
		}
		if u.User != nil {
			return nil, fmt.Errorf("endpoint %q must not embed credentials; use username/password instead", p)
		}
		out = append(out, strings.TrimRight(ep, "/"))
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("endpoint is required")
	}
	return out, nil
}

func newESClient(cfg clientConfig) (*esClient, error) {
	if len(cfg.Endpoints) == 0 {
		return nil, fmt.Errorf("elasticsearch: at least one endpoint is required")
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 60 * time.Second
	}
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = 3
	}
	if cfg.RetryIntervalMs <= 0 {
		cfg.RetryIntervalMs = 500
	}

	tlsCfg := &tls.Config{
		InsecureSkipVerify: !cfg.SSLVerify, //nolint:gosec // user-controlled sslVerify flag
	}
	if cfg.CACert != "" {
		pemBytes, err := os.ReadFile(cfg.CACert)
		if err != nil {
			return nil, fmt.Errorf("elasticsearch: read caCert %q: %w", cfg.CACert, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("elasticsearch: parse caCert %q: no valid PEM certificates", cfg.CACert)
		}
		tlsCfg.RootCAs = pool
	}

	transport := &http.Transport{
		TLSClientConfig:     tlsCfg,
		MaxIdleConns:        64,
		MaxIdleConnsPerHost: 16,
		IdleConnTimeout:     90 * time.Second,
	}

	return &esClient{
		cfg: cfg,
		httpClient: &http.Client{
			Transport: transport,
			Timeout:   cfg.Timeout,
		},
	}, nil
}

func (c *esClient) nextEndpoint() string {
	idx := c.endpointIx.Add(1) - 1
	return c.cfg.Endpoints[idx%uint64(len(c.cfg.Endpoints))]
}

func (c *esClient) do(ctx context.Context, method, path string, body []byte, contentType string) (int, []byte, error) {
	var lastErr error
	attempts := max(c.cfg.MaxRetries, 1)

	for attempt := range attempts {
		ep := c.nextEndpoint()
		fullURL := ep + path

		var reqBody io.Reader
		var encodedBody []byte
		if len(body) > 0 {
			if c.cfg.Compression {
				var buf bytes.Buffer
				gz := gzip.NewWriter(&buf)
				if _, err := gz.Write(body); err != nil {
					return 0, nil, err
				}
				if err := gz.Close(); err != nil {
					return 0, nil, err
				}
				encodedBody = buf.Bytes()
				reqBody = bytes.NewReader(encodedBody)
			} else {
				reqBody = bytes.NewReader(body)
			}
		}

		req, err := http.NewRequestWithContext(ctx, method, fullURL, reqBody)
		if err != nil {
			return 0, nil, err
		}
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		req.Header.Set("Accept", "application/json")
		if c.cfg.Compression {
			if len(body) > 0 {
				req.Header.Set("Content-Encoding", "gzip")
			}
			req.Header.Set("Accept-Encoding", "gzip")
		}
		c.applyAuth(req)
		for k, v := range c.cfg.Headers {
			req.Header.Set(k, v)
		}

		resp, err := c.httpClient.Do(req)
		if err != nil {
			lastErr = err
			if attempt+1 < attempts {
				c.sleepBackoff(ctx, attempt)
				continue
			}
			return 0, nil, err
		}

		respBytes, readErr := readResponseBody(resp)
		_ = resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			if attempt+1 < attempts {
				c.sleepBackoff(ctx, attempt)
				continue
			}
			return resp.StatusCode, nil, readErr
		}

		if (resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500) && attempt+1 < attempts {
			lastErr = fmt.Errorf("HTTP %d: %s", resp.StatusCode, truncateString(string(respBytes), 256))
			c.sleepBackoff(ctx, attempt)
			continue
		}
		return resp.StatusCode, respBytes, nil
	}
	return 0, nil, lastErr
}

func (c *esClient) applyAuth(req *http.Request) {
	switch {
	case c.cfg.APIKey != "":
		val := c.cfg.APIKey
		if strings.Contains(val, ":") {
			val = base64.StdEncoding.EncodeToString([]byte(val))
		}
		req.Header.Set("Authorization", "ApiKey "+val)
	case c.cfg.BearerToken != "":
		req.Header.Set("Authorization", "Bearer "+c.cfg.BearerToken)
	case c.cfg.Username != "":
		req.SetBasicAuth(c.cfg.Username, c.cfg.Password)
	}
}

func (c *esClient) sleepBackoff(ctx context.Context, attempt int) {
	delay := time.Duration(c.cfg.RetryIntervalMs) * time.Millisecond * (1 << min(attempt, 5))
	if delay > 10*time.Second {
		delay = 10 * time.Second
	}
	t := time.NewTimer(delay)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

func readResponseBody(resp *http.Response) ([]byte, error) {
	var r io.Reader = resp.Body
	if strings.EqualFold(resp.Header.Get("Content-Encoding"), "gzip") {
		gz, err := gzip.NewReader(resp.Body)
		if err != nil {
			return nil, err
		}
		defer gz.Close()
		r = gz
	}
	return io.ReadAll(r)
}

func truncateString(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen] + "..."
}

func boolOrDefault(v *bool, def bool) bool {
	if v == nil {
		return def
	}
	return *v
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

// resolveNestedField walks a dotted path (e.g. "meta.origin") in a decoded JSON map.
func resolveNestedField(doc map[string]any, path string) (any, bool) {
	if v, ok := doc[path]; ok {
		return v, true
	}
	parts := strings.Split(path, ".")
	var cur any = doc
	for _, p := range parts {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		next, exists := m[p]
		if !exists {
			return nil, false
		}
		cur = next
	}
	return cur, true
}

func formatESValue(v any) string {
	if v == nil {
		return ""
	}
	switch val := v.(type) {
	case string:
		return val
	case json.Number:
		return val.String()
	case bool:
		if val {
			return "true"
		}
		return "false"
	default:
		b, err := json.Marshal(val)
		if err != nil {
			return fmt.Sprintf("%v", val)
		}
		return string(b)
	}
}
