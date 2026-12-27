package jdbcbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/config"
	"github.com/wgzhao/addax/internal/plugins/rdbms"
	"github.com/wgzhao/addax/internal/spi"
)

type writerParam struct {
	rdbms.WriterParam
	DriverClass      string           `json:"driverClass"`
	BridgeEndpoint   string           `json:"bridgeEndpoint"`
	AutoStartBridge  *config.FlexBool `json:"autoStartBridge"`
	BridgeDriversDir string           `json:"bridgeDriversDir"`
}

type execRequest struct {
	JDBCURL     string   `json:"jdbcUrl"`
	DriverClass string   `json:"driverClass,omitempty"`
	Username    string   `json:"username"`
	Password    string   `json:"password"`
	SQLs        []string `json:"sqls"`
}

type writeRequest struct {
	JDBCURL     string   `json:"jdbcUrl"`
	DriverClass string   `json:"driverClass,omitempty"`
	Username    string   `json:"username"`
	Password    string   `json:"password"`
	Table       string   `json:"table"`
	Columns     []string `json:"columns"`
	WriteMode   string   `json:"writeMode,omitempty"`
	Rows        [][]any  `json:"rows"`
}

type Writer struct {
	pluginName string
	param      writerParam
	client     *bridgeClient
	jdbcURL    string
	table      string
	columns    []string
}

func (w *Writer) Init(raw json.RawMessage, _ string) error {
	if err := json.Unmarshal(raw, &w.param); err != nil {
		return fmt.Errorf("parse %s parameter: %w", w.pluginName, err)
	}
	jdbcURL, table, err := w.param.PrimaryJDBCURLAndTable()
	if err != nil {
		return fmt.Errorf("%s: %w", w.pluginName, err)
	}
	w.jdbcURL = jdbcURL
	w.table = table
	w.columns = w.param.Column
	w.client = newBridgeClient(w.param.BridgeEndpoint, 0, defaultAutoStartConfig(w.param.AutoStartBridge.BoolPtr(), w.param.BridgeDriversDir))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := w.client.ensureRunning(ctx); err != nil {
		return fmt.Errorf("%s: %w", w.pluginName, err)
	}
	return nil
}

func (w *Writer) Prepare(ctx context.Context, schema *columnar.Schema) error {
	if len(w.param.PreSQL) > 0 {
		sqls := make([]string, 0, len(w.param.PreSQL))
		for _, s := range w.param.PreSQL {
			s = strings.TrimSpace(strings.ReplaceAll(s, "@table", w.table))
			if s != "" {
				sqls = append(sqls, s)
			}
		}
		if len(sqls) > 0 {
			if err := w.client.postJSON(ctx, "/v1/exec", execRequest{
				JDBCURL:     w.jdbcURL,
				DriverClass: w.param.DriverClass,
				Username:    w.param.Username,
				Password:    w.param.Password,
				SQLs:        sqls,
			}, nil); err != nil {
				return fmt.Errorf("%s preSql: %w", w.pluginName, err)
			}
		}
	}
	if len(w.columns) == 0 || (len(w.columns) == 1 && strings.TrimSpace(w.columns[0]) == "*") {
		w.columns = make([]string, len(schema.Fields))
		for i, f := range schema.Fields {
			w.columns[i] = f.Name
		}
	}
	return nil
}

func (w *Writer) OpenSplit(_ context.Context, _ string) (spi.SplitWriter, error) {
	return &bridgeSplitWriter{parent: w}, nil
}

func (w *Writer) CommitJob(ctx context.Context, _ []string) error {
	if len(w.param.PostSQL) == 0 {
		return nil
	}
	sqls := make([]string, 0, len(w.param.PostSQL))
	for _, s := range w.param.PostSQL {
		s = strings.TrimSpace(strings.ReplaceAll(s, "@table", w.table))
		if s != "" {
			sqls = append(sqls, s)
		}
	}
	if len(sqls) == 0 {
		return nil
	}
	return w.client.postJSON(ctx, "/v1/exec", execRequest{
		JDBCURL:     w.jdbcURL,
		DriverClass: w.param.DriverClass,
		Username:    w.param.Username,
		Password:    w.param.Password,
		SQLs:        sqls,
	}, nil)
}

func (w *Writer) Close() error { return nil }

type bridgeSplitWriter struct {
	parent *Writer
}

func (s *bridgeSplitWriter) WriteBatch(ctx context.Context, batch *columnar.Batch) error {
	if batch.NumRows == 0 {
		return nil
	}
	numCols := len(s.parent.columns)
	rows := make([][]any, batch.NumRows)
	for r := range batch.NumRows {
		row := make([]any, numCols)
		for c := range numCols {
			col := &batch.Columns[c]
			if col.IsNull(r) {
				row[c] = nil
				continue
			}
			switch col.Type {
			case columnar.TypeLong:
				row[c] = col.Int64s[r]
			case columnar.TypeDouble:
				row[c] = col.Float64s[r]
			case columnar.TypeBool:
				row[c] = col.Bools[r]
			case columnar.TypeDate:
				row[c] = time.UnixMicro(col.Int64s[r]).UTC().Format("2006-01-02")
			case columnar.TypeTimestamp, columnar.TypeTimestampTZ:
				row[c] = time.UnixMicro(col.Int64s[r]).UTC().Format("2006-01-02 15:04:05.000000")
			default:
				row[c] = string(col.BytesAt(r))
			}
		}
		rows[r] = row
	}
	return s.parent.client.postJSON(ctx, "/v1/write", writeRequest{
		JDBCURL:     s.parent.jdbcURL,
		DriverClass: s.parent.param.DriverClass,
		Username:    s.parent.param.Username,
		Password:    s.parent.param.Password,
		Table:       s.parent.table,
		Columns:     s.parent.columns,
		WriteMode:   s.parent.param.WriteMode,
		Rows:        rows,
	}, nil)
}

func (s *bridgeSplitWriter) Commit(_ context.Context) error { return nil }
func (s *bridgeSplitWriter) Abort(_ context.Context) error  { return nil }
