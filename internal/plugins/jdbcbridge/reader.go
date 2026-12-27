package jdbcbridge

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/config"
	"github.com/wgzhao/addax/internal/plugins/rdbms"
	"github.com/wgzhao/addax/internal/spi"
)

type readerParam struct {
	rdbms.ReaderParam
	DriverClass      string           `json:"driverClass"`
	BridgeEndpoint   string           `json:"bridgeEndpoint"`
	AutoStartBridge  *config.FlexBool `json:"autoStartBridge"`
	BridgeDriversDir string           `json:"bridgeDriversDir"`
}

type probeRequest struct {
	JDBCURL     string   `json:"jdbcUrl"`
	DriverClass string   `json:"driverClass,omitempty"`
	Username    string   `json:"username"`
	Password    string   `json:"password"`
	Table       string   `json:"table,omitempty"`
	QuerySQL    string   `json:"querySql,omitempty"`
	Column      []string `json:"column,omitempty"`
	Where       string   `json:"where,omitempty"`
	SplitPk     string   `json:"splitPk,omitempty"`
	Concurrency int      `json:"concurrency,omitempty"`
}

type probeSplitDTO struct {
	ID    string `json:"id"`
	Query string `json:"query"`
}

type probeResponse struct {
	Schema []schemaFieldDTO `json:"schema"`
	Splits []probeSplitDTO  `json:"splits"`
}

type readRequest struct {
	JDBCURL     string `json:"jdbcUrl"`
	DriverClass string `json:"driverClass,omitempty"`
	Username    string `json:"username"`
	Password    string `json:"password"`
	Query       string `json:"query"`
	FetchSize   int    `json:"fetchSize,omitempty"`
}

type readerSplitPayload struct {
	JDBCURL string `json:"jdbcUrl"`
	Query   string `json:"query"`
}

type Reader struct {
	pluginName string
	param      readerParam
	client     *bridgeClient
	schema     *columnar.Schema
	splits     []spi.Split
}

func (r *Reader) Init(raw json.RawMessage) error {
	if err := json.Unmarshal(raw, &r.param); err != nil {
		return fmt.Errorf("parse %s parameter: %w", r.pluginName, err)
	}
	jdbcURL, err := r.param.PrimaryJDBCURL()
	if err != nil {
		return fmt.Errorf("%s: %w", r.pluginName, err)
	}
	r.client = newBridgeClient(r.param.BridgeEndpoint, 0, defaultAutoStartConfig(r.param.AutoStartBridge.BoolPtr(), r.param.BridgeDriversDir))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := r.client.ensureRunning(ctx); err != nil {
		return fmt.Errorf("%s: %w", r.pluginName, err)
	}

	conn := r.param.Connection[0]
	req := probeRequest{
		JDBCURL:     jdbcURL,
		DriverClass: r.param.DriverClass,
		Username:    r.param.Username,
		Password:    r.param.Password,
		Column:      r.param.Column,
		Where:       r.param.Where,
		SplitPk:     r.param.SplitPk,
	}
	if len(conn.QuerySQL) > 0 {
		req.QuerySQL = conn.QuerySQL[0]
	} else if len(conn.Table) > 0 {
		req.Table = conn.Table[0]
	} else {
		return fmt.Errorf("%s: either connection.table or connection.querySql is required", r.pluginName)
	}

	var resp probeResponse
	if err := r.client.postJSON(ctx, "/v1/probe", req, &resp); err != nil {
		return fmt.Errorf("%s probe: %w", r.pluginName, err)
	}
	r.schema = dtoToSchema(resp.Schema)
	return nil
}

func (r *Reader) Schema() *columnar.Schema { return r.schema }

func (r *Reader) Plan(concurrency int) ([]spi.Split, error) {
	if concurrency < 1 {
		concurrency = 1
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var splits []spi.Split
	seq := 0
	for _, conn := range r.param.Connection {
		for _, jdbcURL := range conn.JDBCURL {
			if len(conn.QuerySQL) > 0 {
				for _, q := range conn.QuerySQL {
					pl, _ := json.Marshal(readerSplitPayload{JDBCURL: jdbcURL, Query: q})
					splits = append(splits, spi.Split{ID: fmt.Sprintf("split-%04d", seq), Payload: pl})
					seq++
				}
				continue
			}
			for _, table := range conn.Table {
				var resp probeResponse
				err := r.client.postJSON(ctx, "/v1/probe", probeRequest{
					JDBCURL:     jdbcURL,
					DriverClass: r.param.DriverClass,
					Username:    r.param.Username,
					Password:    r.param.Password,
					Table:       table,
					Column:      r.param.Column,
					Where:       r.param.Where,
					SplitPk:     r.param.SplitPk,
					Concurrency: concurrency,
				}, &resp)
				if err != nil {
					return nil, fmt.Errorf("%s plan %s: %w", r.pluginName, table, err)
				}
				if len(resp.Splits) == 0 {
					cols := "*"
					if len(r.param.Column) > 0 {
						cols = strings.Join(r.param.Column, ", ")
					}
					q := fmt.Sprintf("SELECT %s FROM %s", cols, table)
					if w := strings.TrimSpace(r.param.Where); w != "" {
						q += " WHERE " + w
					}
					pl, _ := json.Marshal(readerSplitPayload{JDBCURL: jdbcURL, Query: q})
					splits = append(splits, spi.Split{ID: fmt.Sprintf("split-%04d", seq), Payload: pl})
					seq++
					continue
				}
				for _, sp := range resp.Splits {
					pl, _ := json.Marshal(readerSplitPayload{JDBCURL: jdbcURL, Query: sp.Query})
					splits = append(splits, spi.Split{ID: fmt.Sprintf("split-%04d", seq), Payload: pl})
					seq++
				}
			}
		}
	}
	return splits, nil
}

func (r *Reader) ReadSplit(
	ctx context.Context,
	sp spi.Split,
	pool *columnar.BoundedPool,
	sink spi.BatchSink,
) error {
	var pl readerSplitPayload
	if err := json.Unmarshal(sp.Payload, &pl); err != nil {
		return fmt.Errorf("%s decode split: %w", r.pluginName, err)
	}
	stream, err := r.client.postStream(ctx, "/v1/read", readRequest{
		JDBCURL:     pl.JDBCURL,
		DriverClass: r.param.DriverClass,
		Username:    r.param.Username,
		Password:    r.param.Password,
		Query:       pl.Query,
		FetchSize:   r.param.FetchSize,
	})
	if err != nil {
		return err
	}
	defer stream.Close()

	scanner := bufio.NewScanner(stream)
	scanner.Buffer(make([]byte, 64*1024), 32*1024*1024)

	batchSize := pool.BatchSize()
	var batch *columnar.Batch

	flush := func() error {
		if batch == nil || batch.NumRows == 0 {
			return nil
		}
		batch.SplitID = sp.ID
		batch.RecomputeBytes()
		if err := sink.Send(ctx, batch); err != nil {
			pool.Release(batch)
			batch = nil
			return err
		}
		batch = nil
		return nil
	}

	numCols := len(r.schema.Fields)
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		var row []any
		dec := json.NewDecoder(bytes.NewReader(line))
		dec.UseNumber()
		if err := dec.Decode(&row); err != nil {
			if batch != nil {
				pool.Release(batch)
			}
			return fmt.Errorf("%s decode row json: %w", r.pluginName, err)
		}
		if batch == nil {
			batch, err = pool.Acquire(ctx)
			if err != nil {
				return err
			}
		}
		for i := range numCols {
			if i >= len(row) || row[i] == nil {
				batch.Columns[i].AppendNull()
				continue
			}
			appendBridgeValue(&batch.Columns[i], row[i])
		}
		batch.NumRows++
		if batch.NumRows >= batchSize {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := scanner.Err(); err != nil {
		if batch != nil {
			pool.Release(batch)
		}
		return fmt.Errorf("%s read stream: %w", r.pluginName, err)
	}
	return flush()
}

func (r *Reader) Close() error { return nil }

func appendBridgeValue(cv *columnar.ColumnVector, v any) {
	switch cv.Type {
	case columnar.TypeLong:
		switch x := v.(type) {
		case json.Number:
			if n, err := x.Int64(); err == nil {
				cv.AppendInt64(n)
				return
			}
			if f, err := x.Float64(); err == nil {
				cv.AppendInt64(int64(f))
				return
			}
		case string:
			if n, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64); err == nil {
				cv.AppendInt64(n)
				return
			}
		}
		cv.AppendNull()
	case columnar.TypeDouble:
		switch x := v.(type) {
		case json.Number:
			if f, err := x.Float64(); err == nil {
				cv.AppendFloat64(f)
				return
			}
		case string:
			if f, err := strconv.ParseFloat(strings.TrimSpace(x), 64); err == nil {
				cv.AppendFloat64(f)
				return
			}
		}
		cv.AppendNull()
	case columnar.TypeBool:
		switch x := v.(type) {
		case bool:
			cv.AppendBool(x)
			return
		case string:
			if b, err := strconv.ParseBool(strings.TrimSpace(x)); err == nil {
				cv.AppendBool(b)
				return
			}
		case json.Number:
			if n, err := x.Int64(); err == nil {
				cv.AppendBool(n != 0)
				return
			}
		}
		cv.AppendNull()
	case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		switch x := v.(type) {
		case json.Number:
			if n, err := x.Int64(); err == nil {
				cv.AppendInt64(n)
				return
			}
		case string:
			for _, l := range []string{"2006-01-02 15:04:05.999999", "2006-01-02 15:04:05", "2006-01-02", time.RFC3339Nano} {
				if t, err := time.ParseInLocation(l, strings.TrimSpace(x), time.UTC); err == nil {
					cv.AppendInt64(t.UTC().UnixMicro())
					return
				}
			}
		}
		cv.AppendNull()
	case columnar.TypeBytes:
		cv.AppendBytes([]byte(fmt.Sprint(v)))
	default:
		if n, ok := v.(json.Number); ok {
			cv.AppendString(n.String())
		} else {
			cv.AppendString(fmt.Sprint(v))
		}
	}
}
