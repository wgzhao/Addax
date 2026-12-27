package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestOpenJobLogFileExplicitName(t *testing.T) {
	dir := t.TempDir()
	f, fullPath, err := openJobLogFile(dir, "test.crm_customer_50_20261226.log", "/tmp/job.json", false)
	if err != nil {
		t.Fatalf("openJobLogFile failed: %v", err)
	}
	defer f.Close()

	want := filepath.Join(dir, "test.crm_customer_50_20261226.log")
	if fullPath != want {
		t.Fatalf("log path = %q, want %q", fullPath, want)
	}
	if _, err := os.Stat(want); err != nil {
		t.Fatalf("expected log file to exist at %s: %v", want, err)
	}
}

func TestOpenJobLogFileAbsoluteExplicitName(t *testing.T) {
	dir := t.TempDir()
	absName := filepath.Join(dir, "nested", "custom.log")
	f, fullPath, err := openJobLogFile("", absName, "/tmp/job.json", false)
	if err != nil {
		t.Fatalf("openJobLogFile failed: %v", err)
	}
	defer f.Close()

	if fullPath != absName {
		t.Fatalf("log path = %q, want %q", fullPath, absName)
	}
	if _, err := os.Stat(absName); err != nil {
		t.Fatalf("expected log file to exist at %s: %v", absName, err)
	}
}

func TestOpenJobLogFileDefaultName(t *testing.T) {
	dir := t.TempDir()
	f, fullPath, err := openJobLogFile(dir, "", "/opt/jobs/crm_customer.json", false)
	if err != nil {
		t.Fatalf("openJobLogFile failed: %v", err)
	}
	defer f.Close()

	base := filepath.Base(fullPath)
	if !strings.HasPrefix(base, "addax_crm_customer_") || !strings.HasSuffix(base, ".log") {
		t.Fatalf("unexpected default log file name %q", base)
	}
}

func TestOpenJobLogFileTruncatesExisting(t *testing.T) {
	dir := t.TempDir()
	name := "rerun.log"
	target := filepath.Join(dir, name)
	if err := os.WriteFile(target, []byte("previous run output\n"), 0o644); err != nil {
		t.Fatalf("seed existing log: %v", err)
	}

	f, _, err := openJobLogFile(dir, name, "/tmp/job.json", false)
	if err != nil {
		t.Fatalf("openJobLogFile failed: %v", err)
	}
	if _, err := f.WriteString("current run\n"); err != nil {
		t.Fatalf("write new log: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close log: %v", err)
	}

	got, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("read log: %v", err)
	}
	if string(got) != "current run\n" {
		t.Fatalf("log content = %q, want %q", string(got), "current run\n")
	}
}
