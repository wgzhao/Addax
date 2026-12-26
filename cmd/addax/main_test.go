package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCLIVersionListPluginsAndEncrypt(t *testing.T) {
	var out, errBuf bytes.Buffer
	if code := runCLI([]string{"--version"}, &out, &errBuf); code != 0 {
		t.Fatalf("--version exited %d: %s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "Addax ") {
		t.Fatalf("unexpected --version output: %q", out.String())
	}

	out.Reset()
	errBuf.Reset()
	if code := runCLI([]string{"--list-plugins"}, &out, &errBuf); code != 0 {
		t.Fatalf("--list-plugins exited %d: %s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "streamreader") || !strings.Contains(out.String(), "mysqlwriter") {
		t.Fatalf("unexpected --list-plugins output: %q", out.String())
	}

	out.Reset()
	errBuf.Reset()
	if code := runCLI([]string{"--encrypt", "my-pass"}, &out, &errBuf); code != 0 {
		t.Fatalf("--encrypt exited %d: %s", code, errBuf.String())
	}
	if !strings.HasPrefix(strings.TrimSpace(out.String()), "${enc:") {
		t.Fatalf("unexpected --encrypt output: %q", out.String())
	}
}

func TestCLICheckDryRunAndAttachedParams(t *testing.T) {
	dir := t.TempDir()
	jobPath := filepath.Join(dir, "job.jsonc")
	job := `{
  // test job
  "job": {
    "setting": { "speed": { "channel": 2 } },
    "content": {
      "reader": {
        "name": "streamreader",
        "parameter": {
          "sliceRecordCount": ${ROWS},
          "column": [
            { "type": "long", "value": "1" },
            { "type": "string", "value": "${TAG}" }
          ]
        }
      },
      "writer": {
        "name": "streamwriter",
        "parameter": { "print": false }
      }
    }
  }
}`
	if err := os.WriteFile(jobPath, []byte(job), 0o644); err != nil {
		t.Fatal(err)
	}

	// Test --check with attached Java-style -p"-DROWS=10" and -DTAG=ok after job path.
	var out, errBuf bytes.Buffer
	code := runCLI([]string{jobPath, "--check", `-p-DROWS=10`, `-DTAG=ok`}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("--check exited %d: %s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "CHECK OK:") {
		t.Fatalf("unexpected --check output: %q", out.String())
	}

	// Test --dry-run.
	out.Reset()
	errBuf.Reset()
	code = runCLI([]string{"--dry-run", "-p", "-DROWS=10 -DTAG=ok", jobPath}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("--dry-run exited %d: %s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "DRY-RUN OK:") || !strings.Contains(out.String(), "Splits (2):") {
		t.Fatalf("unexpected --dry-run output: %q", out.String())
	}
}
