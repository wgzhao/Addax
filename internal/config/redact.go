package config

import (
	"bytes"
	"encoding/json"
	"net/url"
	"strings"
)

const redactedMask = "******"

var sensitiveKeySubstrings = []string{
	"password",
	"passwd",
	"secret",
	"token",
	"apikey",
	"api_key",
	"privatekey",
	"private_key",
	"credential",
	"accesskey",
	"access_key",
}

// RedactedJSON returns a pretty-printed JSON representation of cfg.Job with
// passwords, tokens, keys, and embedded URL credentials masked as "******".
func RedactedJSON(cfg *JobConfig) string {
	if cfg == nil {
		return "{}"
	}
	raw, err := json.Marshal(cfg.Job)
	if err != nil {
		return "{}"
	}
	var generic any
	if err := json.Unmarshal(raw, &generic); err != nil {
		return "{}"
	}
	sanitized := redactValue("", generic)
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(sanitized); err != nil {
		return "{}"
	}
	return strings.TrimRight(buf.String(), "\n")
}

func redactValue(key string, val any) any {
	if val == nil {
		return nil
	}
	switch x := val.(type) {
	case map[string]any:
		res := make(map[string]any, len(x))
		for k, v := range x {
			if isSensitiveKey(k) {
				if v != nil && v != "" {
					res[k] = redactedMask
				} else {
					res[k] = v
				}
				continue
			}
			res[k] = redactValue(k, v)
		}
		return res
	case []any:
		res := make([]any, len(x))
		for i, item := range x {
			res[i] = redactValue(key, item)
		}
		return res
	case string:
		if isURLKey(key) || strings.Contains(x, "://") {
			return redactURLString(x)
		}
		return x
	default:
		return val
	}
}

func isSensitiveKey(key string) bool {
	lower := strings.ToLower(strings.TrimSpace(key))
	if lower == "pwd" || lower == "auth" {
		return true
	}
	// Do not mask keytab file paths or Kerberos flags.
	if strings.Contains(lower, "keytab") || strings.Contains(lower, "kerberos") {
		return false
	}
	for _, sub := range sensitiveKeySubstrings {
		if strings.Contains(lower, sub) {
			return true
		}
	}
	return false
}

func isURLKey(key string) bool {
	lower := strings.ToLower(strings.TrimSpace(key))
	return lower == "jdbcurl" || lower == "url" || lower == "uri" || lower == "dsn" || lower == "endpoint"
}

func redactURLString(raw string) string {
	// Strip optional "jdbc:" prefix for standard URL parsing, then re-attach.
	prefix := ""
	work := raw
	if strings.HasPrefix(strings.ToLower(work), "jdbc:") {
		prefix = work[:5]
		work = work[5:]
	}
	u, err := url.Parse(work)
	if err != nil || u.Scheme == "" {
		return raw
	}
	changed := false
	if u.User != nil {
		if _, hasPwd := u.User.Password(); hasPwd {
			u.User = url.UserPassword(u.User.Username(), redactedMask)
			changed = true
		}
	}
	q := u.Query()
	for k := range q {
		if isSensitiveKey(k) {
			q.Set(k, redactedMask)
			changed = true
		}
	}
	if changed {
		u.RawQuery = q.Encode()
		// url.UserPassword percent-encodes nothing for '*', keep readable mask.
		return prefix + u.String()
	}
	return raw
}
