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
