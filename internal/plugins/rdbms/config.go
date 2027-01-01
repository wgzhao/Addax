package rdbms

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/wgzhao/addax/internal/config"
)

// StringList accepts either a single JSON string or a JSON array of strings.
type StringList []string

func (s *StringList) UnmarshalJSON(data []byte) error {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" || trimmed == "null" {
		*s = nil
		return nil
	}
	if trimmed[0] == '[' {
		var list []string
		if err := json.Unmarshal(data, &list); err != nil {
			return err
		}
		*s = list
		return nil
	}
	var single string
	if err := json.Unmarshal(data, &single); err != nil {
		return err
	}
	*s = []string{single}
	return nil
}

type ConnectionConfig struct {
	JDBCURL  StringList `json:"jdbcUrl"`
	Table    StringList `json:"table"`
	QuerySQL StringList `json:"querySql"`
}

// ConnectionList accepts either a single connection object or an array of them.
type ConnectionList []ConnectionConfig

func (c *ConnectionList) UnmarshalJSON(data []byte) error {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" || trimmed == "null" {
		*c = nil
		return nil
	}
	if trimmed[0] == '[' {
		var list []ConnectionConfig
		if err := json.Unmarshal(data, &list); err != nil {
			return err
		}
		*c = list
		return nil
	}
	var single ConnectionConfig
	if err := json.Unmarshal(data, &single); err != nil {
		return err
	}
	*c = []ConnectionConfig{single}
	return nil
}

// FlexBool aliases config.FlexBool for backward compatibility with rdbms callers.
type FlexBool = config.FlexBool

type ReaderParam struct {
	Username         string         `json:"username"`
	Password         string         `json:"password"`
	Column           []string       `json:"column"`
	Where            string         `json:"where"`
	SplitPk          string         `json:"splitPk"`
	SplitMode        string         `json:"splitMode"` // "range" (default); legacy "sample" is deprecated and falls back to range
	AutoPk           FlexBool       `json:"autoPk"`
	AutoKey          FlexBool       `json:"autoKey"` // alias for autoPk
	PreSQL           []string       `json:"preSql"`
	Session          []string       `json:"session"`
	FetchSize        int            `json:"fetchSize"`
	SplitCount       int            `json:"splitCount"`
	SplitsPerChannel int            `json:"splitsPerChannel"`
	PlanTimeout      int            `json:"planTimeout"` // seconds per planning step (default 60)
	Connection       ConnectionList `json:"connection"`
}

type WriterParam struct {
	Username   string         `json:"username"`
	Password   string         `json:"password"`
	Column     []string       `json:"column"`
	WriteMode  string         `json:"writeMode"`
	PreSQL     []string       `json:"preSql"`
	PostSQL    []string       `json:"postSql"`
	Session    []string       `json:"session"`
	BatchSize  int            `json:"batchSize"`
	Connection ConnectionList `json:"connection"`
}

func (p *ReaderParam) PrimaryJDBCURL() (string, error) {
	if len(p.Connection) == 0 || len(p.Connection[0].JDBCURL) == 0 {
		return "", fmt.Errorf("connection.jdbcUrl is required")
	}
	return p.Connection[0].JDBCURL[0], nil
}

func (p *WriterParam) PrimaryJDBCURLAndTable() (string, string, error) {
	if len(p.Connection) == 0 || len(p.Connection[0].JDBCURL) == 0 {
		return "", "", fmt.Errorf("connection.jdbcUrl is required")
	}
	if len(p.Connection[0].Table) == 0 {
		return "", "", fmt.Errorf("connection.table is required")
	}
	return p.Connection[0].JDBCURL[0], p.Connection[0].Table[0], nil
}
