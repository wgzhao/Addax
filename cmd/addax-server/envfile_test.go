package main

import (
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseEnvFile(t *testing.T) {
	input := "\xEF\xBB\xBF" + strings.Join([]string{
		"# comment line",
		"",
		"  # indented comment",
		"ADDAX_LISTEN=:9090 # listen port",
		"export ADDAX_AUTH_ENABLED=true",
		`ADDAX_DSN="postgres://addax:p#ss$w0rd@db.internal:5432/addax?sslmode=disable" # trailing comment`,
		`ADDAX_SECRET_KEY='literal\nvalue$here'`,
		`PASS_HASH=abc#def`,
		`QUOTED_ESCAPES="a\"b\\c\nd"`,
		"EMPTY=",
	}, "\n")

	got, err := parseEnvFile([]byte(input))
	if err != nil {
		t.Fatalf("parseEnvFile failed: %v", err)
	}

	wants := map[string]string{
		"ADDAX_LISTEN":       ":9090",
		"ADDAX_AUTH_ENABLED": "true",
		"ADDAX_DSN":          "postgres://addax:p#ss$w0rd@db.internal:5432/addax?sslmode=disable",
		"ADDAX_SECRET_KEY":   `literal\nvalue$here`,
		"PASS_HASH":          "abc#def",
		"QUOTED_ESCAPES":     "a\"b\\c\nd",
		"EMPTY":              "",
	}
	for k, want := range wants {
		if got[k] != want {
			t.Errorf("key %s = %q, want %q", k, got[k], want)
		}
	}
	if len(got) != len(wants) {
		t.Errorf("len(got) = %d, want %d: %#v", len(got), len(wants), got)
	}
}

func TestParseEnvFileErrors(t *testing.T) {
	cases := []struct {
		name  string
		input string
	}{
		{"missing equals", "ADDAX_DSN"},
		{"invalid key", "1INVALID=foo"},
		{"unterminated double quote", `ADDAX_DSN="postgres://host`},
		{"unterminated single quote", `ADDAX_DSN='postgres://host`},
		{"trailing garbage", `ADDAX_DSN="value" extra`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseEnvFile([]byte(tc.input)); err == nil {
				t.Fatalf("expected error for %q, got nil", tc.input)
			}
		})
	}
}

func TestEnvSourcePrecedence(t *testing.T) {
	dir := t.TempDir()
	envPath := filepath.Join(dir, "server.env")
	content := strings.Join([]string{
		"ADDAX_LISTEN=:7001",
		"ADDAX_DSN=postgres://from-file/db",
		"ADDAX_AUTH_ENABLED=true",
		"ADDAX_LOCAL_WORKER=false",
		"ADDAX_LOG_RETENTION_DAYS=90",
		"ADDAX_SECRET_KEY=file-secret",
	}, "\n")
	if err := os.WriteFile(envPath, []byte(content), 0o600); err != nil {
		t.Fatalf("write env file: %v", err)
	}

	src, err := loadEnvSource(envPath, nil)
	if err != nil {
		t.Fatalf("loadEnvSource: %v", err)
	}

	// File values must not pollute os.Environ (avoid leaking secrets to child processes).
	if _, leaked := os.LookupEnv("ADDAX_SECRET_KEY"); leaked {
		t.Fatalf("ADDAX_SECRET_KEY leaked into process environment")
	}

	// Process env beats env file.
	t.Setenv("ADDAX_LISTEN", ":8002")
	t.Setenv("ADDAX_AUTH_ENABLED", "false")

	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	listen := fs.String("listen", ":8080", "")
	dsn := fs.String("dsn", "", "")
	auth := fs.Bool("auth", false, "")
	localWorker := fs.Bool("local-worker", true, "")
	logDays := fs.Int("log-retention-days", 180, "")
	if err := fs.Parse([]string{"--dsn=postgres://from-cli/db", "--local-worker=true"}); err != nil {
		t.Fatalf("parse flags: %v", err)
	}

	if got := src.resolveString(fs, "ADDAX_LISTEN", "listen", *listen); got != ":8002" {
		t.Errorf("listen = %q, want :8002 (process env)", got)
	}
	if got := src.resolveString(fs, "ADDAX_DSN", "dsn", *dsn); got != "postgres://from-cli/db" {
		t.Errorf("dsn = %q, want postgres://from-cli/db (CLI)", got)
	}
	if got := src.resolveBool(fs, "ADDAX_AUTH_ENABLED", "auth", *auth, nil); got != false {
		t.Errorf("auth = %v, want false (process env)", got)
	}
	if got := src.resolveBool(fs, "ADDAX_LOCAL_WORKER", "local-worker", *localWorker, nil); got != true {
		t.Errorf("local-worker = %v, want true (CLI)", got)
	}
	if got := src.resolveInt(fs, "ADDAX_LOG_RETENTION_DAYS", "log-retention-days", *logDays, nil); got != 90 {
		t.Errorf("log-retention-days = %d, want 90 (env file)", got)
	}
}

func TestRedactDSN(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"./data/addax-server.db", "./data/addax-server.db"},
		{"postgres://addax:secret@127.0.0.1:5432/addax?sslmode=disable", "postgres://addax:REDACTED@127.0.0.1:5432/addax?sslmode=disable"},
		{"postgresql://addax@127.0.0.1:5432/addax", "postgresql://addax@127.0.0.1:5432/addax"},
		{"postgres://addax:p%40ss@127.0.0.1:5432/addax", "postgres://addax:REDACTED@127.0.0.1:5432/addax"},
		{"postgres://bad url with :// and %zz", "postgres://[REDACTED]"},
	}
	for _, tc := range cases {
		if got := redactDSN(tc.in); got != tc.want {
			t.Errorf("redactDSN(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}
