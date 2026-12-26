package config

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

// CoreConfig represents the supported subset of Java Addax's conf/core.json.
// Deprecated fields (entry.jvm, entry.environment, flowControlInterval,
// capacity, sleepInterval) are silently ignored.
type CoreConfig struct {
	Common CommonSection `json:"common"`
	Core   CoreSection   `json:"core"`
}

type CommonSection struct {
	Column CommonColumnConfig `json:"column"`
}

type CommonColumnConfig struct {
	DateTimeFormat string   `json:"datetimeFormat"`
	TimeFormat     string   `json:"timeFormat"`
	DateFormat     string   `json:"dateFormat"`
	ExtraFormats   []string `json:"extraFormats"`
	TimeZone       string   `json:"timeZone"`
	Encoding       string   `json:"encoding"`
}

type CoreSection struct {
	Server    ServerConfig    `json:"server"`
	Transport TransportConfig `json:"transport"`
	Container ContainerConfig `json:"container"`
}

type ServerConfig struct {
	Address string `json:"address"`
	Timeout int    `json:"timeout"`
}

type TransportConfig struct {
	Channel TransportChannelConfig `json:"channel"`
}

type TransportChannelConfig struct {
	Speed        SpeedSpec `json:"speed"`
	ByteCapacity int64     `json:"byteCapacity"`
}

type ContainerConfig struct {
	Job       ContainerJobConfig       `json:"job"`
	TaskGroup ContainerTaskGroupConfig `json:"taskGroup"`
}

type ContainerJobConfig struct {
	ReportInterval int `json:"reportInterval"` // milliseconds
}

type ContainerTaskGroupConfig struct {
	Channel int `json:"channel"`
}

// DefaultCoreConfig returns built-in zero-config defaults.
func DefaultCoreConfig() *CoreConfig {
	return &CoreConfig{
		Common: CommonSection{
			Column: CommonColumnConfig{
				DateTimeFormat: "yyyy-MM-dd HH:mm:ss",
				TimeFormat:     "HH:mm:ss",
				DateFormat:     "yyyy-MM-dd",
				ExtraFormats:   []string{"yyyyMMdd"},
				TimeZone:       "UTC",
				Encoding:       "utf-8",
			},
		},
		Core: CoreSection{
			Server: ServerConfig{
				Timeout: 5,
			},
			Transport: TransportConfig{
				Channel: TransportChannelConfig{
					Speed:        SpeedSpec{Byte: -1, Record: -1},
					ByteCapacity: 64 * 1024 * 1024, // 64 MiB
				},
			},
			Container: ContainerConfig{
				Job: ContainerJobConfig{
					ReportInterval: 10000, // 10s
				},
				TaskGroup: ContainerTaskGroupConfig{
					Channel: 1,
				},
			},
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
