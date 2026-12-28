package config

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

// CoreConfig represents Addax Go's flat conf/core.json configuration.
// It intentionally drops Java Addax's deeply nested core.container / core.transport
// layout while keeping the server section for addax-admin statistics reporting.
type CoreConfig struct {
	Parallelism      int             `json:"parallelism"`
	MaxMemoryMB      int             `json:"maxMemoryMB"`
	ReportIntervalMs int             `json:"reportIntervalMs"`
	Server           ServerConfig    `json:"server"`
	RateLimit        RateLimitConfig `json:"rateLimit"`
	Column           ColumnConfig    `json:"column"`
}

type ServerConfig struct {
	Address string `json:"address"`
	Timeout int    `json:"timeout"` // seconds
}

type RateLimitConfig struct {
	BytesPerSec int64 `json:"bytesPerSec"` // <= 0 means unlimited
	RowsPerSec  int64 `json:"rowsPerSec"`  // <= 0 means unlimited
}

type ColumnConfig struct {
	DateTimeFormat string   `json:"datetimeFormat"`
	DateFormat     string   `json:"dateFormat"`
	TimeFormat     string   `json:"timeFormat"`
	ExtraFormats   []string `json:"extraFormats,omitempty"`
	TimeZone       string   `json:"timeZone"`
	Encoding       string   `json:"encoding"`
}

// DefaultCoreConfig returns built-in zero-config defaults.
func DefaultCoreConfig() *CoreConfig {
	return &CoreConfig{
		Parallelism:      5,
		MaxMemoryMB:      64,
		ReportIntervalMs: 10000, // 10s
		Server: ServerConfig{
			Timeout: 5,
		},
		RateLimit: RateLimitConfig{
			BytesPerSec: 0,
			RowsPerSec:  0,
		},
		Column: ColumnConfig{
			DateTimeFormat: "yyyy-MM-dd HH:mm:ss",
			DateFormat:     "yyyy-MM-dd",
			TimeFormat:     "HH:mm:ss",
			ExtraFormats:   []string{"yyyyMMdd"},
			TimeZone:       "UTC",
			Encoding:       "utf-8",
		},
	}
}

// LoadCoreConfig loads conf/core.json when explicitly specified or discovered
// alongside the binary (<bin>/../conf/core.json) or working directory
// (./conf/core.json). Missing auto-discovered files fall back to defaults.
func LoadCoreConfig(explicitPath string) (*CoreConfig, string, error) {
	cfg := DefaultCoreConfig()

	path := explicitPath
	if path == "" {
		path = discoverCoreConfig()
		if path == "" {
			return cfg, "", nil
		}
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return nil, "", fmt.Errorf("read core config %s: %w", path, err)
	}
	if err := json.Unmarshal(StripJSONC(data), cfg); err != nil {
		return nil, "", fmt.Errorf("parse core config %s: %w", path, err)
	}
	return cfg, path, nil
}

func discoverCoreConfig() string {
	var candidates []string
	if exe, err := os.Executable(); err == nil {
		exeDir := filepath.Dir(exe)
		candidates = append(candidates,
			filepath.Join(exeDir, "..", "conf", "core.json"),
			filepath.Join(exeDir, "conf", "core.json"),
		)
	}
	if cwd, err := os.Getwd(); err == nil {
		candidates = append(candidates, filepath.Join(cwd, "conf", "core.json"))
	}
	for _, p := range candidates {
		if info, err := os.Stat(p); err == nil && !info.IsDir() {
			return p
		}
	}
	return ""
}
