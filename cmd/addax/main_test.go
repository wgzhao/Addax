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
    "setting": { "parallelism": 2 },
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

	// Test --dry-run with --parallelism override.
	out.Reset()
	errBuf.Reset()
	code = runCLI([]string{"--dry-run", "--parallelism", "3", "-p", "-DROWS=10 -DTAG=ok", jobPath}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("--dry-run exited %d: %s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "DRY-RUN OK:") || !strings.Contains(out.String(), "parallelism=3") || !strings.Contains(out.String(), "Splits (3):") {
		t.Fatalf("unexpected --dry-run output: %q", out.String())
	}

	// Ensure removed --channel flag is rejected.
	out.Reset()
	errBuf.Reset()
	code = runCLI([]string{"--channel", "2", jobPath}, &out, &errBuf)
	if code != 2 {
		t.Fatalf("expected exit 2 for removed --channel flag, got %d (stderr=%q)", code, errBuf.String())
	}
}

func TestCLIJobLogFilePersistence(t *testing.T) {
	dir := t.TempDir()
	logDir := filepath.Join(dir, "logs")
	jobPath := filepath.Join(dir, "mysql2hdfs.json")
	job := `{
  "job": {
    "setting": { "parallelism": 1 },
    "content": {
      "reader": {
        "name": "streamreader",
        "parameter": {
          "sliceRecordCount": 5,
          "column": [{ "type": "long", "value": "1" }]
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

	var out, errBuf bytes.Buffer
	code := runCLI([]string{"--log-dir", logDir, jobPath}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("run exited %d: %s", code, errBuf.String())
	}
	entries, err := os.ReadDir(logDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", logDir, err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected 1 log file in %s, got %d", logDir, len(entries))
	}
	name := entries[0].Name()
	if !strings.HasPrefix(name, "addax_mysql2hdfs_") || !strings.HasSuffix(name, ".log") {
		t.Fatalf("unexpected log filename: %q", name)
	}
	data, err := os.ReadFile(filepath.Join(logDir, name))
	if err != nil {
		t.Fatal(err)
	}
	logText := string(data)
	for _, want := range []string{":: Addax version ::", "resolved job configuration", "Job start  at", "Number of rec"} {
		if !strings.Contains(logText, want) {
			t.Fatalf("log file missing %q:\n%s", want, logText)
		}
	}
	if !strings.Contains(errBuf.String(), "Number of rec") {
		t.Fatalf("console stderr missing summary:\n%s", errBuf.String())
	}

	// Verify --no-log-file creates no files.
	disabledDir := filepath.Join(dir, "disabled-logs")
	out.Reset()
	errBuf.Reset()
	code = runCLI([]string{"--log-dir", disabledDir, "--no-log-file", jobPath}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("--no-log-file run exited %d: %s", code, errBuf.String())
	}
	if _, err := os.Stat(disabledDir); !os.IsNotExist(err) {
		t.Fatalf("expected %s not to be created when --no-log-file is set", disabledDir)
	}

	// Verify -L debug emits DEBUG diagnostics.
	out.Reset()
	errBuf.Reset()
	code = runCLI([]string{"-L", "debug", "--no-log-file", jobPath}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("-L debug exited %d: %s", code, errBuf.String())
	}
	if !strings.Contains(errBuf.String(), "DEBUG") || !strings.Contains(errBuf.String(), "starting split=") {
		t.Fatalf("-L debug missing DEBUG diagnostics:\n%s", errBuf.String())
	}

	// Verify -L error suppresses INFO output on successful run.
	out.Reset()
	errBuf.Reset()
	code = runCLI([]string{"-L", "error", "--no-log-file", jobPath}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("-L error exited %d: %s", code, errBuf.String())
	}
	if strings.Contains(errBuf.String(), "INFO") {
		t.Fatalf("-L error unexpectedly emitted INFO logs:\n%s", errBuf.String())
	}

	// Verify invalid -L fails fast with exit code 2.
	out.Reset()
	errBuf.Reset()
	code = runCLI([]string{"-L", "verbose", "--no-log-file", jobPath}, &out, &errBuf)
	if code != 2 {
		t.Fatalf("invalid -L exited %d, want 2", code)
	}
}
