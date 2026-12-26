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
      "speed": { "channel": 3, }, /* trailing comma */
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
	if cfg.Job.Setting.Speed.Channel != 3 {
		t.Fatalf("channel = %d, want 3", cfg.Job.Setting.Speed.Channel)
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
    speed:
      channel: 2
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
	if ycfg.Job.Setting.Speed.Channel != 2 {
		t.Fatalf("YAML channel = %d, want 2", ycfg.Job.Setting.Speed.Channel)
	}
	if !strings.Contains(string(ycfg.Job.Content[0].Reader.Parameter), "yaml-secret") {
		t.Fatalf("YAML secret not decrypted: %s", ycfg.Job.Content[0].Reader.Parameter)
	}
}

func TestCoreConfigPrecedenceAndDeprecatedFields(t *testing.T) {
	dir := t.TempDir()

	// Mirrors Java Addax conf/core.json including deprecated entry.jvm and polling fields.
	coreJSON := `{
  "entry": {
    "jvm": "-Xms32M -Xmx1G",
    "environment": {}
  },
  "common": {
    "column": {
      "datetimeFormat": "yyyy-MM-dd HH:mm:ss",
      "timeZone": "Asia/Shanghai",
      "encoding": "utf-8"
    }
  },
  "core": {
    "server": { "address": "http://127.0.0.1:8080", "timeout": 15 },
    "transport": {
      "channel": {
        "speed": { "byte": 1048576, "record": 5000 },
        "flowControlInterval": 20,
        "capacity": 512,
        "byteCapacity": 134217728
      }
    },
    "container": {
      "job": { "reportInterval": 3000, "sleepInterval": 3000 },
      "taskGroup": { "channel": 5 }
    }
  }
}`
	corePath := filepath.Join(dir, "core.json")
	if err := os.WriteFile(corePath, []byte(coreJSON), 0o644); err != nil {
		t.Fatal(err)
	}

	jobJSON := `{
  "job": {
    "setting": {
      "speed": { "record": 2000 }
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

	// 1. Job + core.json (no CLI overrides).
	cfg, err := LoadFileWithOptions(jobPath, LoadOptions{CoreConfigPath: corePath})
	if err != nil {
		t.Fatalf("LoadFileWithOptions: %v", err)
	}
	if cfg.Job.Setting.Speed.Channel != 1 {
		t.Fatalf("channel = %d, want 1 (core.json taskGroup.channel must not override unset job channel)", cfg.Job.Setting.Speed.Channel)
	}
	if cfg.Job.Setting.Speed.Byte != 1048576 {
		t.Fatalf("speed.byte = %d, want 1048576 from core.json", cfg.Job.Setting.Speed.Byte)
	}
	if cfg.Job.Setting.Speed.Record != 2000 {
		t.Fatalf("speed.record = %d, want 2000 from job.json", cfg.Job.Setting.Speed.Record)
	}
	if cfg.MaxMemoryMB != 128 {
		t.Fatalf("MaxMemoryMB = %d, want 128 from core.json byteCapacity", cfg.MaxMemoryMB)
	}
	if cfg.ReportInterval != 3000 {
		t.Fatalf("ReportInterval = %d, want 3000 from core.json", cfg.ReportInterval)
	}
	if cfg.Core.Common.Column.TimeZone != "Asia/Shanghai" || cfg.Core.Core.Server.Timeout != 15 {
		t.Fatalf("core metadata mismatch: %+v", cfg.Core)
	}

	// 2. CLI overrides beat Job and core.json.
	repOvr := 500
	cfg2, err := LoadFileWithOptions(jobPath, LoadOptions{
		CoreConfigPath:         corePath,
		ChannelOverride:        8,
		SpeedByteOverride:      2048,
		SpeedRecordOverride:    100,
		MaxMemoryMBOverride:    32,
		ReportIntervalOverride: &repOvr,
	})
	if err != nil {
		t.Fatalf("LoadFileWithOptions with CLI overrides: %v", err)
	}
	if cfg2.Job.Setting.Speed.Channel != 8 ||
		cfg2.Job.Setting.Speed.Byte != 2048 ||
		cfg2.Job.Setting.Speed.Record != 100 ||
		cfg2.MaxMemoryMB != 32 ||
		cfg2.ReportInterval != 500 {
		t.Fatalf("CLI override precedence failed: %+v", cfg2)
	}
}

func TestSettingFallbackLocationsAndFormatting(t *testing.T) {
	dir := t.TempDir()
	corePath := filepath.Join(dir, "core.json")
	if err := os.WriteFile(corePath, []byte(`{"core":{"container":{"taskGroup":{"channel":5}}}}`), 0o644); err != nil {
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
        "speed": { "batchSize": 20480, "bytes": -1, "channel": 2 }
      }
    }
  }
}`,
		},
		{
			name: "setting at top level",
			body: `{
  "setting": {
    "speed": { "batchSize": 20480, "bytes": -1, "channel": 2 }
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
			if cfg.Job.Setting.Speed.Channel != 2 {
				t.Fatalf("channel = %d, want 2", cfg.Job.Setting.Speed.Channel)
			}
			if cfg.Job.Setting.Speed.Byte != -1 {
				t.Fatalf("byte = %d, want -1", cfg.Job.Setting.Speed.Byte)
			}
			if cfg.Job.Setting.Speed.BatchSize != 20480 {
				t.Fatalf("batchSize = %d, want 20480", cfg.Job.Setting.Speed.BatchSize)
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
