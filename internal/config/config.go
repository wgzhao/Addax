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
	Speed          SpeedSpec      `json:"speed"`
	ErrorLimit     ErrorLimitSpec `json:"errorLimit"`
	ReportInterval *int           `json:"reportInterval,omitempty"`
}

type SpeedSpec struct {
	Channel   int   `json:"channel"`
	Byte      int64 `json:"byte"`
	Bytes     int64 `json:"bytes,omitempty"` // alias for byte in legacy Addax jobs
	Record    int64 `json:"record"`
	BatchSize int   `json:"batchSize,omitempty"`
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
	ChannelOverride        int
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
// job.content[0] into job.setting, and normalizes legacy speed.bytes -> speed.byte.
func normalizeSettingLocations(cfg *JobConfig) {
	mergeSetting := func(src *SettingSpec) {
		if src == nil {
			return
		}
		dst := &cfg.Job.Setting
		if dst.Speed.Channel <= 0 && src.Speed.Channel > 0 {
			dst.Speed.Channel = src.Speed.Channel
		}
		if dst.Speed.Byte == 0 {
			if src.Speed.Byte != 0 {
				dst.Speed.Byte = src.Speed.Byte
			} else if src.Speed.Bytes != 0 {
				dst.Speed.Byte = src.Speed.Bytes
			}
		}
		if dst.Speed.Record == 0 && src.Speed.Record != 0 {
			dst.Speed.Record = src.Speed.Record
		}
		if dst.Speed.BatchSize <= 0 && src.Speed.BatchSize > 0 {
			dst.Speed.BatchSize = src.Speed.BatchSize
		}
		if dst.ErrorLimit.Record == nil && src.ErrorLimit.Record != nil {
			dst.ErrorLimit.Record = src.ErrorLimit.Record
		}
		if dst.ErrorLimit.Percentage == nil && src.ErrorLimit.Percentage != nil {
			dst.ErrorLimit.Percentage = src.ErrorLimit.Percentage
		}
		if dst.ReportInterval == nil && src.ReportInterval != nil {
			dst.ReportInterval = src.ReportInterval
		}
	}

	if cfg.Job.Setting.Speed.Byte == 0 && cfg.Job.Setting.Speed.Bytes != 0 {
		cfg.Job.Setting.Speed.Byte = cfg.Job.Setting.Speed.Bytes
	}
	cfg.Job.Setting.Speed.Bytes = 0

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
	// Capture job/CLI-level global speed limits before core.json fallback so we
	// can derive channel count from global-limit / per-channel-limit (matching
	// Java JobContainer.adjustChannelNumber) when channel is not explicitly set.
	jobByteLimit := cfg.Job.Setting.Speed.Byte
	if opts.SpeedByteOverride > 0 {
		jobByteLimit = opts.SpeedByteOverride
	}
	jobRecordLimit := cfg.Job.Setting.Speed.Record
	if opts.SpeedRecordOverride > 0 {
		jobRecordLimit = opts.SpeedRecordOverride
	}

	// Channel precedence:
	//   CLI -channel > job.setting.speed.channel > byte/record speed derivation
	//   > core.container.taskGroup.channel (global default) > 1.
	if opts.ChannelOverride > 0 {
		cfg.Job.Setting.Speed.Channel = opts.ChannelOverride
	} else if cfg.Job.Setting.Speed.Channel <= 0 {
		derived := deriveChannelFromSpeed(jobByteLimit, jobRecordLimit, coreCfg)
		switch {
		case derived > 0:
			cfg.Job.Setting.Speed.Channel = derived
		case coreCfg != nil && coreCfg.Core.Container.TaskGroup.Channel > 0:
			cfg.Job.Setting.Speed.Channel = coreCfg.Core.Container.TaskGroup.Channel
		default:
			cfg.Job.Setting.Speed.Channel = 1
		}
	}

	// Speed byte limit: CLI > Job > core.json > unlimited (-1 / 0).
	if opts.SpeedByteOverride > 0 {
		cfg.Job.Setting.Speed.Byte = opts.SpeedByteOverride
	} else if cfg.Job.Setting.Speed.Byte == 0 && coreCfg != nil && coreCfg.Core.Transport.Channel.Speed.Byte > 0 {
		cfg.Job.Setting.Speed.Byte = coreCfg.Core.Transport.Channel.Speed.Byte
	}

	// Speed record limit: CLI > Job > core.json > unlimited (-1 / 0).
	if opts.SpeedRecordOverride > 0 {
		cfg.Job.Setting.Speed.Record = opts.SpeedRecordOverride
	} else if cfg.Job.Setting.Speed.Record == 0 && coreCfg != nil && coreCfg.Core.Transport.Channel.Speed.Record > 0 {
		cfg.Job.Setting.Speed.Record = coreCfg.Core.Transport.Channel.Speed.Record
	}

	// MaxMemoryMB: CLI > core.json byteCapacity > default (64 MB).
	if opts.MaxMemoryMBOverride > 0 {
		cfg.MaxMemoryMB = opts.MaxMemoryMBOverride
	} else if coreCfg != nil && coreCfg.Core.Transport.Channel.ByteCapacity > 0 {
		mb := int(coreCfg.Core.Transport.Channel.ByteCapacity / (1024 * 1024))
		if mb < 1 {
			mb = 1
		}
		cfg.MaxMemoryMB = mb
	} else {
		cfg.MaxMemoryMB = 64
	}

	// ReportInterval (ms): CLI > Job > core.json > default (10000 ms).
	if opts.ReportIntervalOverride != nil {
		cfg.ReportInterval = *opts.ReportIntervalOverride
	} else if cfg.Job.Setting.ReportInterval != nil {
		cfg.ReportInterval = *cfg.Job.Setting.ReportInterval
	} else if coreCfg != nil {
		cfg.ReportInterval = coreCfg.Core.Container.Job.ReportInterval
	} else {
		cfg.ReportInterval = 10000
	}
}

// deriveChannelFromSpeed computes channel concurrency from global byte/record
// speed limits divided by core.json's per-channel limits, mirroring Java
// JobContainer.adjustChannelNumber. Returns 0 if neither limit applies.
func deriveChannelFromSpeed(jobByte, jobRecord int64, coreCfg *CoreConfig) int {
	if coreCfg == nil {
		return 0
	}
	chByte := coreCfg.Core.Transport.Channel.Speed.Byte
	chRecord := coreCfg.Core.Transport.Channel.Speed.Record

	derived := 0
	if jobByte > 0 && chByte > 0 {
		n := max(int(jobByte/chByte), 1)
		derived = n
	}
	if jobRecord > 0 && chRecord > 0 {
		n := max(int(jobRecord/chRecord), 1)
		if derived == 0 || n < derived {
			derived = n
		}
	}
	return derived
}
