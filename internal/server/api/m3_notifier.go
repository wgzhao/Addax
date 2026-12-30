package api

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/smtp"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
)

// AlertNotifier dispatches alert messages to external channels (WeCom,
// DingTalk, Feishu, SMTP, and generic Webhook).
type AlertNotifier struct {
	Client *http.Client
}

// NewAlertNotifier returns an AlertNotifier with sensible HTTP timeouts.
func NewAlertNotifier() *AlertNotifier {
	return &AlertNotifier{
		Client: &http.Client{Timeout: 10 * time.Second},
	}
}

// Send dispatches a notification to the specified channel type using its
// decrypted JSON configuration.
func (n *AlertNotifier) Send(
	ctx context.Context,
	channelType string,
	configJSON string,
	title string,
	message string,
	payload json.RawMessage,
) (int, string, error) {
	switch strings.ToUpper(strings.TrimSpace(channelType)) {
	case store.AlertChannelWeCom:
		return n.sendWeCom(ctx, configJSON, title, message)
	case store.AlertChannelDingTalk:
		return n.sendDingTalk(ctx, configJSON, title, message)
	case store.AlertChannelFeishu:
		return n.sendFeishu(ctx, configJSON, title, message)
	case store.AlertChannelSMTP:
		return n.sendSMTP(ctx, configJSON, title, message)
	case store.AlertChannelWebhook:
		return n.sendWebhook(ctx, configJSON, title, message, payload)
	default:
		return 0, "", fmt.Errorf("unsupported alert channel type %q", channelType)
	}
}

func (n *AlertNotifier) sendWeCom(ctx context.Context, configJSON, title, message string) (int, string, error) {
	var cfg struct {
		WebhookURL string `json:"webhookUrl"`
		URL        string `json:"url"`
	}
	if err := json.Unmarshal([]byte(configJSON), &cfg); err != nil {
		return 0, "", fmt.Errorf("invalid wecom config: %w", err)
	}
	target := firstAlertStr(cfg.WebhookURL, cfg.URL)
	if target == "" {
		return 0, "", errors.New("wecom webhookUrl is required")
	}
	body := map[string]any{
		"msgtype": "markdown",
		"markdown": map[string]string{
			"content": fmt.Sprintf("### %s\n%s", title, message),
		},
	}
	return n.postJSON(ctx, target, body, nil)
}

func (n *AlertNotifier) sendDingTalk(ctx context.Context, configJSON, title, message string) (int, string, error) {
	var cfg struct {
		WebhookURL string `json:"webhookUrl"`
		URL        string `json:"url"`
		Secret     string `json:"secret"`
	}
	if err := json.Unmarshal([]byte(configJSON), &cfg); err != nil {
		return 0, "", fmt.Errorf("invalid dingtalk config: %w", err)
	}
	target := firstAlertStr(cfg.WebhookURL, cfg.URL)
	if target == "" {
		return 0, "", errors.New("dingtalk webhookUrl is required")
	}
	if secret := strings.TrimSpace(cfg.Secret); secret != "" {
		ts := strconv.FormatInt(time.Now().UnixMilli(), 10)
		mac := hmac.New(sha256.New, []byte(secret))
		mac.Write([]byte(ts + "\n" + secret))
		sign := url.QueryEscape(base64.StdEncoding.EncodeToString(mac.Sum(nil)))
		sep := "?"
		if strings.Contains(target, "?") {
			sep = "&"
		}
		target = fmt.Sprintf("%s%stimestamp=%s&sign=%s", target, sep, ts, sign)
	}
	body := map[string]any{
		"msgtype": "markdown",
		"markdown": map[string]string{
			"title": title,
			"text":  fmt.Sprintf("### %s\n\n%s", title, message),
		},
	}
	return n.postJSON(ctx, target, body, nil)
}

func (n *AlertNotifier) sendFeishu(ctx context.Context, configJSON, title, message string) (int, string, error) {
	var cfg struct {
		WebhookURL string `json:"webhookUrl"`
		URL        string `json:"url"`
		Secret     string `json:"secret"`
	}
	if err := json.Unmarshal([]byte(configJSON), &cfg); err != nil {
		return 0, "", fmt.Errorf("invalid feishu config: %w", err)
	}
	target := firstAlertStr(cfg.WebhookURL, cfg.URL)
	if target == "" {
		return 0, "", errors.New("feishu webhookUrl is required")
	}
	body := map[string]any{
		"msg_type": "text",
		"content": map[string]string{
			"text": fmt.Sprintf("[%s]\n%s", title, message),
		},
	}
	if secret := strings.TrimSpace(cfg.Secret); secret != "" {
		ts := strconv.FormatInt(time.Now().Unix(), 10)
		mac := hmac.New(sha256.New, []byte(ts+"\n"+secret))
		body["timestamp"] = ts
		body["sign"] = base64.StdEncoding.EncodeToString(mac.Sum(nil))
	}
	return n.postJSON(ctx, target, body, nil)
}

func (n *AlertNotifier) sendWebhook(ctx context.Context, configJSON, title, message string, payload json.RawMessage) (int, string, error) {
	var cfg struct {
		WebhookURL string            `json:"webhookUrl"`
		URL        string            `json:"url"`
		Secret     string            `json:"secret"`
		Headers    map[string]string `json:"headers"`
	}
	if err := json.Unmarshal([]byte(configJSON), &cfg); err != nil {
		return 0, "", fmt.Errorf("invalid webhook config: %w", err)
	}
	target := firstAlertStr(cfg.WebhookURL, cfg.URL)
	if target == "" {
		return 0, "", errors.New("webhook url is required")
	}
	body := map[string]any{
		"title":     title,
		"message":   message,
		"timestamp": time.Now().UnixMilli(),
	}
	if len(payload) > 0 && json.Valid(payload) {
		body["payload"] = json.RawMessage(payload)
	}
	headers := make(map[string]string, len(cfg.Headers)+1)
	for k, v := range cfg.Headers {
		headers[k] = v
	}
	if secret := strings.TrimSpace(cfg.Secret); secret != "" {
		raw, _ := json.Marshal(body)
		mac := hmac.New(sha256.New, []byte(secret))
		mac.Write(raw)
		headers["X-Addax-Signature"] = "sha256=" + hex.EncodeToString(mac.Sum(nil))
	}
	return n.postJSON(ctx, target, body, headers)
}

func (n *AlertNotifier) sendSMTP(ctx context.Context, configJSON, title, message string) (int, string, error) {
	var cfg struct {
		Host     string   `json:"host"`
		Port     int      `json:"port"`
		Username string   `json:"username"`
		Password string   `json:"password"`
		From     string   `json:"from"`
		To       []string `json:"to"`
		UseTLS   bool     `json:"useTls"`
	}
	if err := json.Unmarshal([]byte(configJSON), &cfg); err != nil {
		return 0, "", fmt.Errorf("invalid smtp config: %w", err)
	}
	if strings.TrimSpace(cfg.Host) == "" || len(cfg.To) == 0 {
		return 0, "", errors.New("smtp host and to recipients are required")
	}
	if cfg.Port <= 0 {
		cfg.Port = 587
	}
	from := firstAlertStr(cfg.From, cfg.Username, "addax-server@localhost")
	addr := net.JoinHostPort(strings.TrimSpace(cfg.Host), strconv.Itoa(cfg.Port))

	msg := fmt.Sprintf(
		"From: %s\r\nTo: %s\r\nSubject: %s\r\nMIME-Version: 1.0\r\nContent-Type: text/plain; charset=UTF-8\r\n\r\n%s\r\n",
		from, strings.Join(cfg.To, ", "), title, message,
	)

	var smtpAuth smtp.Auth
	if strings.TrimSpace(cfg.Username) != "" {
		smtpAuth = smtp.PlainAuth("", cfg.Username, cfg.Password, strings.TrimSpace(cfg.Host))
	}

	dialer := &net.Dialer{Timeout: 10 * time.Second}
	var (
		conn net.Conn
		err  error
	)
	if cfg.UseTLS || cfg.Port == 465 {
		tlsDialer := &tls.Dialer{
			NetDialer: dialer,
			Config:    &tls.Config{ServerName: strings.TrimSpace(cfg.Host), MinVersion: tls.VersionTLS12},
		}
		conn, err = tlsDialer.DialContext(ctx, "tcp", addr)
	} else {
		conn, err = dialer.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return 0, "", fmt.Errorf("smtp dial %s: %w", addr, err)
	}
	defer conn.Close()

	c, err := smtp.NewClient(conn, strings.TrimSpace(cfg.Host))
	if err != nil {
		return 0, "", fmt.Errorf("smtp client: %w", err)
	}
	defer c.Close()

	if !cfg.UseTLS && cfg.Port != 465 {
		if ok, _ := c.Extension("STARTTLS"); ok {
			_ = c.StartTLS(&tls.Config{ServerName: strings.TrimSpace(cfg.Host), MinVersion: tls.VersionTLS12})
		}
	}
	if smtpAuth != nil {
		if err := c.Auth(smtpAuth); err != nil {
			return 0, "", fmt.Errorf("smtp auth: %w", err)
		}
	}
	if err := c.Mail(from); err != nil {
		return 0, "", fmt.Errorf("smtp mail from: %w", err)
	}
	for _, rcpt := range cfg.To {
		if rcpt = strings.TrimSpace(rcpt); rcpt != "" {
			if err := c.Rcpt(rcpt); err != nil {
				return 0, "", fmt.Errorf("smtp rcpt %s: %w", rcpt, err)
			}
		}
	}
	w, err := c.Data()
	if err != nil {
		return 0, "", fmt.Errorf("smtp data: %w", err)
	}
	if _, err := w.Write([]byte(msg)); err != nil {
		_ = w.Close()
		return 0, "", err
	}
	if err := w.Close(); err != nil {
		return 0, "", err
	}
	_ = c.Quit()
	return 250, "OK", nil
}

func (n *AlertNotifier) postJSON(ctx context.Context, targetURL string, body any, headers map[string]string) (int, string, error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return 0, "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(raw))
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	client := n.Client
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()

	respBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	respText := strings.TrimSpace(string(respBytes))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp.StatusCode, respText, fmt.Errorf("HTTP %d: %s", resp.StatusCode, respText)
	}
	return resp.StatusCode, respText, nil
}

func firstAlertStr(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
