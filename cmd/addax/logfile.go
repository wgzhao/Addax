package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// openJobLogFile creates a per-run log file under the resolved log directory.
// When explicitFileName is provided (e.g. via -Dlog.file.name=...), it is used
// directly instead of generating an auto-timestamped file name.
// Returns (nil, "", nil) when file logging is explicitly disabled.
func openJobLogFile(explicitDir, explicitFileName, jobPath string, disable bool) (*os.File, string, error) {
	if disable {
		return nil, "", nil
	}

	explicitFileName = strings.TrimSpace(explicitFileName)
	var fullPath string
	if explicitFileName != "" && filepath.IsAbs(explicitFileName) {
		fullPath = explicitFileName
	} else {
		dir := strings.TrimSpace(explicitDir)
		if dir == "" {
			dir = strings.TrimSpace(os.Getenv("ADDAX_LOG_DIR"))
		}
		if strings.EqualFold(dir, "none") || strings.EqualFold(dir, "off") {
			return nil, "", nil
		}
		if dir == "" {
			dir = resolveDefaultLogDir()
		}
		name := explicitFileName
		if name == "" {
			name = buildLogFileName(jobPath, time.Now(), os.Getpid())
		}
		fullPath = filepath.Join(dir, name)
	}

	if err := os.MkdirAll(filepath.Dir(fullPath), 0o755); err != nil {
		return nil, "", fmt.Errorf("create log dir %s: %w", filepath.Dir(fullPath), err)
	}

	f, err := os.OpenFile(fullPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, "", fmt.Errorf("open log file %s: %w", fullPath, err)
	}
	return f, fullPath, nil
}

// resolveDefaultLogDir prefers <addax_home>/log when running from an installed
// bin/ layout (alongside conf/ or log/), otherwise falls back to ./log.
func resolveDefaultLogDir() string {
	if exe, err := os.Executable(); err == nil {
		exeDir := filepath.Dir(exe)
		if filepath.Base(exeDir) == "bin" {
			parent := filepath.Dir(exeDir)
			for _, marker := range []string{"log", "conf"} {
				if info, err := os.Stat(filepath.Join(parent, marker)); err == nil && info.IsDir() {
					return filepath.Join(parent, "log")
				}
			}
		}
	}
	return "log"
}

func buildLogFileName(jobPath string, now time.Time, pid int) string {
	base := filepath.Base(jobPath)
	ext := filepath.Ext(base)
	stem := strings.TrimSuffix(base, ext)
	stem = sanitizeLogStem(stem)
	if stem == "" {
		stem = "job"
	}
	return fmt.Sprintf("addax_%s_%s_%d.log", stem, now.Format("20060102_150405"), pid)
}

func sanitizeLogStem(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_', r == '-':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	return strings.Trim(b.String(), "_")
}
