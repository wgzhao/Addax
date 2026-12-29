package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEncryptDecryptAndResolveEncrypted(t *testing.T) {
	plain := "S3cr3t!Pass@2026"
	enc, err := EncryptPassword(plain)
	if err != nil {
		t.Fatalf("EncryptPassword: %v", err)
	}
	got, err := DecryptPassword(enc)
	if err != nil {
		t.Fatalf("DecryptPassword: %v", err)
	}
	if got != plain {
		t.Fatalf("DecryptPassword = %q, want %q", got, plain)
	}

	// Verify ResolveEncrypted replaces multiple tokens and leaves other text intact.
	enc2, _ := EncryptPassword("second-pwd")
	input := `{"password":"${enc:` + enc + `}","other":"${enc:` + enc2 + `}","keep":"plain"}`
	resolved, err := ResolveEncrypted(input)
	if err != nil {
		t.Fatalf("ResolveEncrypted: %v", err)
	}
	want := `{"password":"S3cr3t!Pass@2026","other":"second-pwd","keep":"plain"}`
	if resolved != want {
		t.Fatalf("ResolveEncrypted = %q, want %q", resolved, want)
	}

	// Invalid ciphertext must fail fast.
	if _, err := ResolveEncrypted(`{"password":"${enc:not-valid-ciphertext}"}`); err == nil {
		t.Fatal("expected error for invalid encrypted token")
	}
	// Unterminated token must fail fast.
	if _, err := ResolveEncrypted(`{"password":"${enc:abc`); err == nil {
		t.Fatal("expected error for unterminated encrypted token")
	}
}

func TestParseParamAndDefineFlags(t *testing.T) {
	pVars, err := ParseParamFlags([]string{
		`-Ddt=20260101 -Dwhere='status = 1 AND name = "ok"'`,
		`env=prod`,
	})
	if err != nil {
		t.Fatalf("ParseParamFlags: %v", err)
	}
	if pVars["dt"] != "20260101" {
		t.Fatalf("dt = %q, want 20260101", pVars["dt"])
	}
	if pVars["where"] != `status = 1 AND name = "ok"` {
		t.Fatalf("where = %q", pVars["where"])
	}
	if pVars["env"] != "prod" {
		t.Fatalf("env = %q, want prod", pVars["env"])
	}

	dVars, err := ParseDefineFlags([]string{"host=10.0.0.1", "query=a=b"})
	if err != nil {
		t.Fatalf("ParseDefineFlags: %v", err)
	}
	if dVars["host"] != "10.0.0.1" || dVars["query"] != "a=b" {
		t.Fatalf("unexpected dVars: %#v", dVars)
	}

	if _, err := ParseParamFlags([]string{"missing_equals"}); err == nil {
		t.Fatal("expected error for param without '='")
	}
	if _, err := ParseParamFlags([]string{`-Dbad="unterminated`}); err == nil {
		t.Fatal("expected error for unterminated quote")
	}
}

func TestExpandVariablesPrecedence(t *testing.T) {
	t.Setenv("ADDAX_TEST_ENV", "from-env")
	t.Setenv("ADDAX_TEST_OVERRIDE", "from-env")

	vars := map[string]string{
		"ADDAX_TEST_OVERRIDE": "from-cli",
		"shell_inject":        "$(echo pwned)",
	}
	in := `env=${ADDAX_TEST_ENV}, ovr=${ADDAX_TEST_OVERRIDE}, def=${MISSING:-fallback}, keep=${UNSET_VAR}, enc=${enc:AAAA}, raw=${shell_inject}`
	got := ExpandVariables(in, vars)
	want := `env=from-env, ovr=from-cli, def=fallback, keep=${UNSET_VAR}, enc=${enc:AAAA}, raw=$(echo pwned)`
	if got != want {
		t.Fatalf("ExpandVariables = %q, want %q", got, want)
	}
}

func TestStripJSONCAndYAMLJobLoading(t *testing.T) {
	dir := t.TempDir()

	// JSONC with // comments, /* block comments */, trailing commas, and URLs in strings.
	jsonc := `{
  // single line comment
  "job": {
    "setting": {
      "parallelism": 3, /* trailing comma */
    },
    "content": {
      "reader": {
        "name": "httpreader",
        "parameter": {
          "url": "http://example.com/api/*not-a-comment*/",
          "token": "${API_TOKEN}",
        },
      },
      "writer": {
        "name": "streamwriter",
        "parameter": { "print": false },
      },
    },
  },
}`
	jsoncPath := filepath.Join(dir, "job.jsonc")
	if err := os.WriteFile(jsoncPath, []byte(jsonc), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadFileWithOptions(jsoncPath, LoadOptions{
		Vars: map[string]string{"API_TOKEN": "tok-123"},
	})
	if err != nil {
		t.Fatalf("LoadFileWithOptions JSONC: %v", err)
	}
	if cfg.Job.Setting.Parallelism != 3 {
		t.Fatalf("parallelism = %d, want 3", cfg.Job.Setting.Parallelism)
	}
	if !strings.Contains(string(cfg.Job.Content[0].Reader.Parameter), "http://example.com/api/*not-a-comment*/") {
		t.Fatalf("URL mangled by StripJSONC: %s", cfg.Job.Content[0].Reader.Parameter)
	}
	if !strings.Contains(string(cfg.Job.Content[0].Reader.Parameter), "tok-123") {
		t.Fatalf("variable not expanded: %s", cfg.Job.Content[0].Reader.Parameter)
	}

	// YAML job file with ${enc:...} secret.
	encPwd, err := EncryptPassword("yaml-secret")
	if err != nil {
		t.Fatal(err)
	}
	yamlJob := `
job:
  setting:
    parallelism: 2
  content:
    - reader:
        name: streamreader
        parameter:
          password: "${enc:` + encPwd + `}"
          sliceRecordCount: 10
      writer:
        name: streamwriter
        parameter:
          print: false
`
	yamlPath := filepath.Join(dir, "job.yaml")
	if err := os.WriteFile(yamlPath, []byte(yamlJob), 0o644); err != nil {
		t.Fatal(err)
	}
	ycfg, err := LoadFileWithOptions(yamlPath, LoadOptions{})
	if err != nil {
		t.Fatalf("LoadFileWithOptions YAML: %v", err)
	}
	if ycfg.Job.Setting.Parallelism != 2 {
		t.Fatalf("YAML parallelism = %d, want 2", ycfg.Job.Setting.Parallelism)
	}
	if !strings.Contains(string(ycfg.Job.Content[0].Reader.Parameter), "yaml-secret") {
		t.Fatalf("YAML secret not decrypted: %s", ycfg.Job.Content[0].Reader.Parameter)
	}
}

func TestCoreConfigPrecedenceAndFlatSchema(t *testing.T) {
	dir := t.TempDir()

	coreJSON := `{
  "parallelism": 5,
  "maxMemoryMB": 128,
  "reportIntervalMs": 3000,
  "server": {
    "address": "http://127.0.0.1:8080",
    "timeout": 15
  },
  "rateLimit": {
    "bytesPerSec": 1048576,
    "rowsPerSec": 5000
  },
  "column": {
    "datetimeFormat": "yyyy-MM-dd HH:mm:ss",
    "dateFormat": "yyyy-MM-dd",
    "timeFormat": "HH:mm:ss",
    "timeZone": "Asia/Shanghai",
    "encoding": "utf-8"
  }
}`
	corePath := filepath.Join(dir, "core.json")
	if err := os.WriteFile(corePath, []byte(coreJSON), 0o644); err != nil {
		t.Fatal(err)
	}

	jobJSON := `{
  "job": {
    "setting": {
      "rateLimit": { "rowsPerSec": 2000 },
      "speed": { "channel": 99, "byte": 123 }
    },
    "content": {
      "reader": { "name": "streamreader", "parameter": {} },
      "writer": { "name": "streamwriter", "parameter": {} }
    }
  }
}`
	jobPath := filepath.Join(dir, "job.json")
	if err := os.WriteFile(jobPath, []byte(jobJSON), 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. Job + flat core.json (no CLI overrides): legacy job.setting.speed is ignored
	//    and rateLimit.rowsPerSec must NOT derive/override parallelism.
	cfg, err := LoadFileWithOptions(jobPath, LoadOptions{CoreConfigPath: corePath})
	if err != nil {
		t.Fatalf("LoadFileWithOptions: %v", err)
	}
	if cfg.Job.Setting.Parallelism != 5 {
		t.Fatalf("parallelism = %d, want 5 from core.json parallelism", cfg.Job.Setting.Parallelism)
	}
	if cfg.Job.Setting.RateLimit.BytesPerSec != 1048576 {
		t.Fatalf("rateLimit.bytesPerSec = %d, want 1048576 from core.json", cfg.Job.Setting.RateLimit.BytesPerSec)
	}
	if cfg.Job.Setting.RateLimit.RowsPerSec != 2000 {
		t.Fatalf("rateLimit.rowsPerSec = %d, want 2000 from job.json", cfg.Job.Setting.RateLimit.RowsPerSec)
	}
	if cfg.MaxMemoryMB != 128 {
		t.Fatalf("MaxMemoryMB = %d, want 128 from core.json maxMemoryMB", cfg.MaxMemoryMB)
	}
	if cfg.ReportInterval != 3000 {
		t.Fatalf("ReportInterval = %d, want 3000 from core.json reportIntervalMs", cfg.ReportInterval)
	}
	if cfg.Core.Column.TimeZone != "Asia/Shanghai" || cfg.Core.Server.Address != "http://127.0.0.1:8080" || cfg.Core.Server.Timeout != 15 {
		t.Fatalf("core metadata mismatch: %+v", cfg.Core)
	}

	// 2. CLI overrides beat Job and core.json.
	repOvr := 500
	cfg2, err := LoadFileWithOptions(jobPath, LoadOptions{
		CoreConfigPath:         corePath,
		ParallelismOverride:    8,
		SpeedByteOverride:      2048,
		SpeedRecordOverride:    100,
		MaxMemoryMBOverride:    32,
		ReportIntervalOverride: &repOvr,
	})
	if err != nil {
		t.Fatalf("LoadFileWithOptions with CLI overrides: %v", err)
	}
	if cfg2.Job.Setting.Parallelism != 8 ||
		cfg2.Job.Setting.RateLimit.BytesPerSec != 2048 ||
		cfg2.Job.Setting.RateLimit.RowsPerSec != 100 ||
		cfg2.MaxMemoryMB != 32 ||
		cfg2.ReportInterval != 500 {
		t.Fatalf("CLI override precedence failed: %+v", cfg2)
	}
}

func TestSettingFallbackLocationsAndFormatting(t *testing.T) {
	dir := t.TempDir()
	corePath := filepath.Join(dir, "core.json")
	if err := os.WriteFile(corePath, []byte(`{"parallelism":5}`), 0o644); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		body string
	}{
		{
			name: "setting inside job.content",
			body: `{
  "job": {
    "content": {
      "reader": { "name": "streamreader", "parameter": {} },
      "writer": { "name": "streamwriter", "parameter": {} },
      "setting": {
        "batchSize": 20480, "rateLimit": { "bytesPerSec": -1 }, "parallelism": 2
      }
    }
  }
}`,
		},
		{
			name: "setting at top level",
			body: `{
  "setting": {
    "batchSize": 20480, "rateLimit": { "bytesPerSec": -1 }, "parallelism": 2
  },
  "job": {
    "content": {
      "reader": { "name": "streamreader", "parameter": {} },
      "writer": { "name": "streamwriter", "parameter": {} }
    }
  }
}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(dir, tc.name+".json")
			if err := os.WriteFile(p, []byte(tc.body), 0o644); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadFileWithOptions(p, LoadOptions{CoreConfigPath: corePath})
			if err != nil {
				t.Fatalf("LoadFileWithOptions: %v", err)
			}
			if cfg.Job.Setting.Parallelism != 2 {
				t.Fatalf("parallelism = %d, want 2", cfg.Job.Setting.Parallelism)
			}
			if cfg.Job.Setting.RateLimit.BytesPerSec != -1 {
				t.Fatalf("rateLimit.bytesPerSec = %d, want -1", cfg.Job.Setting.RateLimit.BytesPerSec)
			}
			if cfg.Job.Setting.BatchSize != 20480 {
				t.Fatalf("batchSize = %d, want 20480", cfg.Job.Setting.BatchSize)
			}
			pretty := RedactedJSON(cfg)
			if strings.Contains(pretty, "\t") {
				t.Fatalf("RedactedJSON should use 2-space indentation, found tab:\n%s", pretty)
			}
			if !strings.Contains(pretty, `"content": {`) {
				t.Fatalf("RedactedJSON should serialize single content as object, got:\n%s", pretty)
			}
		})
	}
}
