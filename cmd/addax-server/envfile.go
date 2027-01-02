package main

import (
	"bytes"
	"flag"
	"fmt"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
)

// envSource resolves configuration values with precedence:
// process environment > static env file.
// Keeping file entries out of os.Environ prevents server secrets (e.g.
// ADDAX_SECRET_KEY, ADDAX_DSN) from leaking into spawned addax child processes.
type envSource struct {
	path   string
	values map[string]string
}

var sensitiveEnvKeys = map[string]bool{
	"ADDAX_DSN":                 true,
	"ADDAX_SECRET_KEY":          true,
	"ADDAX_SECRET_KEY_PREVIOUS": true,
	"ADDAX_JWT_SECRET":          true,
	"ADDAX_WORKER_TOKEN":        true,
	"ADDAX_ADMIN_PASSWORD":      true,
	"DB_PASSWORD":               true,
	"PGPASSWORD":                true,
	"ALERT_SECRET_KEY":          true,
	"JWT_SECRET":                true,
}

func loadEnvSource(explicitPath string, logger *log.Logger) (*envSource, error) {
	vals, path, err := loadEnvFile(strings.TrimSpace(explicitPath))
	if err != nil {
		return nil, err
	}
	src := &envSource{path: path, values: vals}
	if path != "" && logger != nil {
		logger.Printf("INFO: loaded server env file: %s (%d entries)", path, len(vals))
		if runtime.GOOS != "windows" && src.hasSensitiveValues() {
			if info, statErr := os.Stat(path); statErr == nil && info.Mode().Perm()&0o077 != 0 {
				logger.Printf("WARN: server env file %s has permissive mode %#o; recommend chmod 600", path, info.Mode().Perm())
			}
		}
	}
	return src, nil
}

func (e *envSource) hasSensitiveValues() bool {
	if e == nil {
		return false
	}
	for k, v := range e.values {
		if sensitiveEnvKeys[k] && strings.TrimSpace(v) != "" {
			return true
		}
	}
	return false
}

func (e *envSource) lookup(key string) (string, bool) {
	if v, ok := os.LookupEnv(key); ok {
		return v, true
	}
	if e != nil && e.values != nil {
		if v, ok := e.values[key]; ok {
			return v, true
		}
	}
	return "", false
}

func (e *envSource) get(key string) string {
	v, _ := e.lookup(key)
	return strings.TrimSpace(v)
}

// resolveString applies precedence: explicit CLI flag > process env > env file > defaultVal.
func (e *envSource) resolveString(fs *flag.FlagSet, envKey, flagName, defaultVal string) string {
	if flagSetWasPassed(fs, flagName) {
		return strings.TrimSpace(defaultVal)
	}
	if raw, ok := e.lookup(envKey); ok {
		if s := strings.TrimSpace(raw); s != "" {
			return s
		}
	}
	return strings.TrimSpace(defaultVal)
}

// resolveInt applies precedence: explicit CLI flag > process env > env file > defaultVal.
func (e *envSource) resolveInt(fs *flag.FlagSet, envKey, flagName string, defaultVal int, logger *log.Logger) int {
	if flagSetWasPassed(fs, flagName) {
		return defaultVal
	}
	if raw, ok := e.lookup(envKey); ok {
		if s := strings.TrimSpace(raw); s != "" {
			parsed, err := strconv.Atoi(s)
			if err == nil {
				return parsed
			}
			if logger != nil {
				logger.Printf("WARN: invalid %s=%q, using default %d", envKey, s, defaultVal)
			}
		}
	}
	return defaultVal
}

// resolveBool applies precedence: explicit CLI flag > process env > env file > defaultVal.
func (e *envSource) resolveBool(fs *flag.FlagSet, envKey, flagName string, defaultVal bool, logger *log.Logger) bool {
	if flagSetWasPassed(fs, flagName) {
		return defaultVal
	}
	if raw, ok := e.lookup(envKey); ok {
		if s := strings.TrimSpace(raw); s != "" {
			parsed, err := strconv.ParseBool(s)
			if err == nil {
				return parsed
			}
			if logger != nil {
				logger.Printf("WARN: invalid %s=%q, using default %t", envKey, s, defaultVal)
			}
		}
	}
	return defaultVal
}

func (e *envSource) buildAdminSourcePGDSN() string {
	host := firstNonEmpty(e.get("DB_HOST"), e.get("PGHOST"))
	port := firstNonEmpty(e.get("DB_PORT"), e.get("PGPORT"), "5432")
	dbName := firstNonEmpty(e.get("DB_NAME"), e.get("PGDATABASE"))
	user := firstNonEmpty(e.get("DB_USERNAME"), e.get("PGUSER"))
	pass := firstNonEmpty(e.get("DB_PASSWORD"), e.get("PGPASSWORD"))
	if host == "" || dbName == "" || user == "" {
		return ""
	}
	u := &url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(user, pass),
		Host:     host + ":" + port,
		Path:     "/" + dbName,
		RawQuery: "sslmode=disable",
	}
	return u.String()
}

func flagSetWasPassed(fs *flag.FlagSet, name string) bool {
	if fs == nil {
		return false
	}
	found := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == name {
			found = true
		}
	})
	return found
}

// loadEnvFile reads an explicit KEY=VALUE file, or auto-discovers
// <bin>/../conf/server.env, <bin>/conf/server.env, and ./conf/server.env.
// Missing auto-discovered files are ignored so SQLite zero-config keeps working.
func loadEnvFile(explicitPath string) (map[string]string, string, error) {
	path := explicitPath
	if path == "" {
		path = discoverServerEnvFile()
		if path == "" {
			return nil, "", nil
		}
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, "", fmt.Errorf("read env file %s: %w", path, err)
	}
	vals, err := parseEnvFile(data)
	if err != nil {
		return nil, "", fmt.Errorf("parse env file %s: %w", path, err)
	}
	return vals, path, nil
}

func discoverServerEnvFile() string {
	var candidates []string
	if exe, err := os.Executable(); err == nil {
		exeDir := filepath.Dir(exe)
		candidates = append(candidates,
			filepath.Join(exeDir, "..", "conf", "server.env"),
			filepath.Join(exeDir, "conf", "server.env"),
		)
	}
	if cwd, err := os.Getwd(); err == nil {
		candidates = append(candidates, filepath.Join(cwd, "conf", "server.env"))
	}
	for _, p := range candidates {
		if info, err := os.Stat(p); err == nil && !info.IsDir() {
			return p
		}
	}
	return ""
}

// parseEnvFile parses a pure static KEY=VALUE file compatible with .env and
// systemd EnvironmentFile syntax without invoking a shell or expanding $VAR.
func parseEnvFile(data []byte) (map[string]string, error) {
	// Strip optional UTF-8 BOM produced by Windows editors.
	data = bytes.TrimPrefix(data, []byte{0xEF, 0xBB, 0xBF})

	out := make(map[string]string)
	lines := strings.Split(string(data), "\n")
	for idx, rawLine := range lines {
		lineNo := idx + 1
		line := strings.TrimRight(rawLine, "\r")
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		if strings.HasPrefix(trimmed, "export ") || strings.HasPrefix(trimmed, "export\t") {
			trimmed = strings.TrimSpace(trimmed[len("export"):])
		}
		eq := strings.IndexByte(trimmed, '=')
		if eq <= 0 {
			return nil, fmt.Errorf("line %d: expected KEY=VALUE", lineNo)
		}
		key := strings.TrimSpace(trimmed[:eq])
		if !isValidEnvKey(key) {
			return nil, fmt.Errorf("line %d: invalid key %q", lineNo, key)
		}
		valRaw := strings.TrimLeft(trimmed[eq+1:], " \t")
		val, err := parseEnvValue(valRaw)
		if err != nil {
			return nil, fmt.Errorf("line %d (%s): %w", lineNo, key, err)
		}
		out[key] = val
	}
	return out, nil
}

func isValidEnvKey(key string) bool {
	if key == "" {
		return false
	}
	for i := 0; i < len(key); i++ {
		c := key[i]
		isLetter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isLetter {
			return false
		}
		if !isLetter && !isDigit {
			return false
		}
	}
	return true
}

func parseEnvValue(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	quote := raw[0]
	if quote == '"' || quote == '\'' {
		var buf strings.Builder
		escaped := false
		for i := 1; i < len(raw); i++ {
			c := raw[i]
			if quote == '"' {
				if escaped {
					switch c {
					case '"', '\\':
						buf.WriteByte(c)
					case 'n':
						buf.WriteByte('\n')
					case 'r':
						buf.WriteByte('\r')
					case 't':
						buf.WriteByte('\t')
					default:
						buf.WriteByte('\\')
						buf.WriteByte(c)
					}
					escaped = false
					continue
				}
				if c == '\\' {
					escaped = true
					continue
				}
			}
			if c == quote {
				rest := strings.TrimSpace(raw[i+1:])
				if rest != "" && !strings.HasPrefix(rest, "#") {
					return "", fmt.Errorf("unexpected trailing characters after closing quote")
				}
				return buf.String(), nil
			}
			buf.WriteByte(c)
		}
		return "", fmt.Errorf("unterminated quoted value")
	}

	// Unquoted values only treat '#' as a comment when preceded by whitespace so
	// passwords and URLs containing '#' remain intact.
	for i := 0; i < len(raw); i++ {
		if raw[i] == '#' && i > 0 && (raw[i-1] == ' ' || raw[i-1] == '\t') {
			raw = raw[:i]
			break
		}
	}
	return strings.TrimSpace(raw), nil
}

// redactDSN masks credentials in postgres:// and postgresql:// URLs so startup
// logs and summaries never persist plaintext passwords.
func redactDSN(dsn string) string {
	trimmed := strings.TrimSpace(dsn)
	lower := strings.ToLower(trimmed)
	if !strings.HasPrefix(lower, "postgres://") && !strings.HasPrefix(lower, "postgresql://") {
		return trimmed
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		if strings.HasPrefix(lower, "postgresql://") {
			return "postgresql://[REDACTED]"
		}
		return "postgres://[REDACTED]"
	}
	if u.User != nil {
		if _, hasPass := u.User.Password(); hasPass {
			u.User = url.UserPassword(u.User.Username(), "REDACTED")
		}
	}
	return u.String()
}
