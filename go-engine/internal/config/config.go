package config

import (
	"encoding/json"
	"fmt"
	"os"
)

// JobConfig mirrors Addax's standard JSON job structure so existing job files
// can be executed directly for apples-to-apples benchmarking.
type JobConfig struct {
	Job JobSpec `json:"job"`
}

type JobSpec struct {
	Setting SettingSpec `json:"setting"`
	Content ContentList `json:"content"`
}

type SettingSpec struct {
	Speed      SpeedSpec      `json:"speed"`
	ErrorLimit ErrorLimitSpec `json:"errorLimit"`
}

type SpeedSpec struct {
	Channel int   `json:"channel"`
	Byte    int64 `json:"byte"`
	Record  int64 `json:"record"`
}

type ErrorLimitSpec struct {
	Record     *int64   `json:"record"`
	Percentage *float64 `json:"percentage"`
}

type ContentSpec struct {
	Reader PluginSpec `json:"reader"`
	Writer PluginSpec `json:"writer"`
}

type PluginSpec struct {
	Name      string          `json:"name"`
	Parameter json.RawMessage `json:"parameter"`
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

func LoadFile(path string) (*JobConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read job file %s: %w", path, err)
	}
	var cfg JobConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse job json %s: %w", path, err)
	}
	if len(cfg.Job.Content) == 0 {
		return nil, fmt.Errorf("job.content must not be empty")
	}
	if cfg.Job.Setting.Speed.Channel <= 0 {
		cfg.Job.Setting.Speed.Channel = 1
	}
	return &cfg, nil
}
