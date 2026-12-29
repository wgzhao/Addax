package config

import (
	"encoding/json"
	"fmt"
	"os"
)

// JobConfig mirrors Addax's standard JSON job structure so existing job files
// can be executed directly for apples-to-apples benchmarking.
type JobConfig struct {
	Job     JobSpec      `json:"job"`
	Setting *SettingSpec `json:"setting,omitempty"` // fallback if setting is placed at top level

	// Resolved runtime settings merged using:
	// CLI flags > Job file > conf/core.json > built-in defaults.
	Core           *CoreConfig `json:"-"`
	CoreConfigPath string      `json:"-"`
	MaxMemoryMB    int         `json:"-"`
	ReportInterval int         `json:"-"` // milliseconds; <= 0 disables periodic progress
}

type JobSpec struct {
	Setting SettingSpec `json:"setting"`
	Content ContentList `json:"content"`
}

type SettingSpec struct {
	Parallelism      int             `json:"parallelism,omitempty"`
	RateLimit        RateLimitConfig `json:"rateLimit,omitempty"`
	MaxMemoryMB      int             `json:"maxMemoryMB,omitempty"`
	ReportIntervalMs *int            `json:"reportIntervalMs,omitempty"`
	BatchSize        int             `json:"batchSize,omitempty"`
	ErrorLimit       ErrorLimitSpec  `json:"errorLimit"`
}

type ErrorLimitSpec struct {
	Record     *int64   `json:"record"`
	Percentage *float64 `json:"percentage"`
}

type ContentSpec struct {
	Reader      PluginSpec        `json:"reader"`
	Writer      PluginSpec        `json:"writer"`
	Transformer []TransformerSpec `json:"transformer,omitempty"`
	Setting     *SettingSpec      `json:"setting,omitempty"` // fallback if setting is nested under content
}

type TransformerSpec struct {
	Name      string          `json:"name"`
	Parameter json.RawMessage `json:"parameter"`
}

type PluginSpec struct {
	Name      string          `json:"name"`
	Parameter json.RawMessage `json:"parameter"`
}

// LoadOptions controls variable substitution, conf/core.json loading, and
// CLI-level overrides.
type LoadOptions struct {
	Vars                   map[string]string
	CoreConfigPath         string
	ParallelismOverride    int
	SpeedByteOverride      int64
	SpeedRecordOverride    int64
	MaxMemoryMBOverride    int
	ReportIntervalOverride *int // milliseconds; nil means not overridden
}

// ContentList accepts both Addax's single-object "content": {...} form and the
// legacy array "content": [{...}] form.
type ContentList []ContentSpec

func (c *ContentList) UnmarshalJSON(data []byte) error {
	// Trim leading whitespace to distinguish object vs array.
	for _, b := range data {
		if b == ' ' || b == '\t' || b == '\r' || b == '\n' {
			continue
		}
		if b == '[' {
			var list []ContentSpec
			if err := json.Unmarshal(data, &list); err != nil {
				return err
			}
			*c = list
			return nil
		}
		var single ContentSpec
		if err := json.Unmarshal(data, &single); err != nil {
			return err
		}
		*c = []ContentSpec{single}
		return nil
	}
	return fmt.Errorf("empty content field")
}

// MarshalJSON emits a single content entry as an object (modern Addax format)
// while still supporting multi-entry slices if present.
func (c ContentList) MarshalJSON() ([]byte, error) {
	if len(c) == 1 {
		return json.Marshal(c[0])
	}
	return json.Marshal([]ContentSpec(c))
}

// LoadFile loads a job file with default options (auto-discovering conf/core.json
// and expanding environment variables and ${enc:...} secrets).
func LoadFile(path string) (*JobConfig, error) {
	return LoadFileWithOptions(path, LoadOptions{})
}

// LoadFileWithOptions reads, expands variables/secrets, parses JSON/JSONC/YAML,
// and merges CLI > Job > conf/core.json > defaults.
func LoadFileWithOptions(path string, opts LoadOptions) (*JobConfig, error) {
	coreCfg, corePath, err := LoadCoreConfig(opts.CoreConfigPath)
	if err != nil {
		return nil, err
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read job file %s: %w", path, err)
	}

	expanded := ExpandVariables(string(raw), opts.Vars)
	decrypted, err := ResolveEncrypted(expanded)
	if err != nil {
		return nil, fmt.Errorf("decrypt secrets in %s: %w", path, err)
	}

	jsonBytes, err := ParseJobBytes([]byte(decrypted), path)
	if err != nil {
		return nil, fmt.Errorf("parse job file %s: %w", path, err)
	}

	var cfg JobConfig
	if err := json.Unmarshal(jsonBytes, &cfg); err != nil {
		return nil, fmt.Errorf("parse job json %s: %w", path, err)
	}
	if len(cfg.Job.Content) == 0 {
		return nil, fmt.Errorf("job.content must not be empty")
	}

	cfg.Core = coreCfg
	cfg.CoreConfigPath = corePath
	normalizeSettingLocations(&cfg)
	mergePrecedence(&cfg, coreCfg, opts)
	return &cfg, nil
}

// normalizeSettingLocations merges setting blocks placed at top level or inside
// job.content[0] into job.setting. Legacy fields such as job.setting.speed are
// silently ignored by JSON unmarshaling.
func normalizeSettingLocations(cfg *JobConfig) {
	mergeSetting := func(src *SettingSpec) {
		if src == nil {
			return
		}
		dst := &cfg.Job.Setting
		if dst.Parallelism <= 0 && src.Parallelism > 0 {
			dst.Parallelism = src.Parallelism
		}
		if dst.RateLimit.BytesPerSec == 0 && src.RateLimit.BytesPerSec != 0 {
			dst.RateLimit.BytesPerSec = src.RateLimit.BytesPerSec
		}
		if dst.RateLimit.RowsPerSec == 0 && src.RateLimit.RowsPerSec != 0 {
			dst.RateLimit.RowsPerSec = src.RateLimit.RowsPerSec
		}
		if dst.MaxMemoryMB <= 0 && src.MaxMemoryMB > 0 {
			dst.MaxMemoryMB = src.MaxMemoryMB
		}
		if dst.ReportIntervalMs == nil && src.ReportIntervalMs != nil {
			dst.ReportIntervalMs = src.ReportIntervalMs
		}
		if dst.BatchSize <= 0 && src.BatchSize > 0 {
			dst.BatchSize = src.BatchSize
		}
		if dst.ErrorLimit.Record == nil && src.ErrorLimit.Record != nil {
			dst.ErrorLimit.Record = src.ErrorLimit.Record
		}
		if dst.ErrorLimit.Percentage == nil && src.ErrorLimit.Percentage != nil {
			dst.ErrorLimit.Percentage = src.ErrorLimit.Percentage
		}
	}

	if len(cfg.Job.Content) > 0 && cfg.Job.Content[0].Setting != nil {
		mergeSetting(cfg.Job.Content[0].Setting)
		cfg.Job.Content[0].Setting = nil
	}
	if cfg.Setting != nil {
		mergeSetting(cfg.Setting)
		cfg.Setting = nil
	}
}

func mergePrecedence(cfg *JobConfig, coreCfg *CoreConfig, opts LoadOptions) {
	// Precedence for all aligned fields:
	//   CLI flags > job.setting.<field> > core.json.<field> > built-in defaults.
	// rateLimit only throttles throughput and never implicitly changes parallelism.
	if opts.ParallelismOverride > 0 {
		cfg.Job.Setting.Parallelism = opts.ParallelismOverride
	} else if cfg.Job.Setting.Parallelism <= 0 {
		if coreCfg != nil && coreCfg.Parallelism > 0 {
			cfg.Job.Setting.Parallelism = coreCfg.Parallelism
		} else {
			cfg.Job.Setting.Parallelism = 1
		}
	}

	if opts.SpeedByteOverride > 0 {
		cfg.Job.Setting.RateLimit.BytesPerSec = opts.SpeedByteOverride
	} else if cfg.Job.Setting.RateLimit.BytesPerSec == 0 && coreCfg != nil && coreCfg.RateLimit.BytesPerSec > 0 {
		cfg.Job.Setting.RateLimit.BytesPerSec = coreCfg.RateLimit.BytesPerSec
	}

	if opts.SpeedRecordOverride > 0 {
		cfg.Job.Setting.RateLimit.RowsPerSec = opts.SpeedRecordOverride
	} else if cfg.Job.Setting.RateLimit.RowsPerSec == 0 && coreCfg != nil && coreCfg.RateLimit.RowsPerSec > 0 {
		cfg.Job.Setting.RateLimit.RowsPerSec = coreCfg.RateLimit.RowsPerSec
	}

	if opts.MaxMemoryMBOverride > 0 {
		cfg.MaxMemoryMB = opts.MaxMemoryMBOverride
	} else if cfg.Job.Setting.MaxMemoryMB > 0 {
		cfg.MaxMemoryMB = cfg.Job.Setting.MaxMemoryMB
	} else if coreCfg != nil && coreCfg.MaxMemoryMB > 0 {
		cfg.MaxMemoryMB = coreCfg.MaxMemoryMB
	} else {
		cfg.MaxMemoryMB = 64
	}

	if opts.ReportIntervalOverride != nil {
		cfg.ReportInterval = *opts.ReportIntervalOverride
	} else if cfg.Job.Setting.ReportIntervalMs != nil {
		cfg.ReportInterval = *cfg.Job.Setting.ReportIntervalMs
	} else if coreCfg != nil {
		cfg.ReportInterval = coreCfg.ReportIntervalMs
	} else {
		cfg.ReportInterval = 10000
	}
}
