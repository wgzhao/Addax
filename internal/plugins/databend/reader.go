package databend

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/plugins/rdbms"
	"github.com/wgzhao/addax/internal/spi"
)

type splitPayload struct {
	Query string `json:"query"`
	Table string `json:"table,omitempty"`
}

// Reader reads data from Databend via its HTTP SQL API (/v1/query).
type Reader struct {
	param              rdbms.ReaderParam
	client             *httpClient
	schema             *columnar.Schema
	selects            []string
	defaultSplitFactor int
	logger             spi.Logger
}

func (r *Reader) SetLogger(l spi.Logger) {
	if l != nil {
		r.logger = l
	}
}

func (r *Reader) log() spi.Logger {
	if r.logger != nil {
		return r.logger
	}
	return spi.NopLogger{}
}

// SetDefaultSplitFactor sets the per-channel split multiplier from conf/core.json
// (core.container.taskGroup.channel) for single-table split planning.
func (r *Reader) SetDefaultSplitFactor(factor int) {
	if factor > 0 {
		r.defaultSplitFactor = factor
	}
}

func NewReader() *Reader {
	return &Reader{}
}

func (r *Reader) Init(raw json.RawMessage) error {
	if err := json.Unmarshal(raw, &r.param); err != nil {
		return fmt.Errorf("parse databend reader parameter: %w", err)
	}
	jdbcURL, err := r.param.PrimaryJDBCURL()
	if err != nil {
		return fmt.Errorf("databend reader: %w", err)
	}
	ep, err := parseDatabendEndpoint(jdbcURL)
	if err != nil {
		return fmt.Errorf("databend reader: %w", err)
	}
	r.client = newHTTPClient(ep, r.param.Username, r.param.Password)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for _, s := range r.param.Session {
		if strings.TrimSpace(s) == "" {
			continue
		}
		if err := r.client.doQuery(ctx, s, nil); err != nil {
			return fmt.Errorf("databend reader session sql %q: %w", s, err)
		}
	}

	return r.discoverSchema(ctx)
}

func (r *Reader) Schema() *columnar.Schema {
	return r.schema
}

func (r *Reader) discoverSchema(ctx context.Context) error {
	conn := r.param.Connection[0]
	var probeSQL string
	if len(conn.QuerySQL) > 0 {
		probeSQL = fmt.Sprintf("SELECT * FROM (%s) AS _addax_probe WHERE 1=0",
			strings.TrimSuffix(strings.TrimSpace(conn.QuerySQL[0]), ";"))
	} else {
		if len(conn.Table) == 0 {
			return fmt.Errorf("databend reader: either connection.table or connection.querySql is required")
		}
		cols := r.param.Column
		if len(cols) == 0 {
			cols = []string{"*"}
		}
		r.selects = make([]string, len(cols))
		for i, c := range cols {
			c = strings.TrimSpace(c)
			if c == "*" || strings.ContainsAny(c, " ()") {
				r.selects[i] = c
			} else {
				r.selects[i] = quoteIdent(c)
			}
		}
		probeSQL = fmt.Sprintf("SELECT %s FROM %s WHERE 1=0",
			strings.Join(r.selects, ", "),
			quoteIdent(conn.Table[0]),
		)
	}

	var fields []columnar.Field
	err := r.client.doQuery(ctx, probeSQL, func(qr *queryResponse) error {
		if len(fields) == 0 && len(qr.Schema) > 0 {
			fields = make([]columnar.Field, len(qr.Schema))
			for i, sf := range qr.Schema {
				fields[i] = columnar.Field{
					Name: sf.Name,
					Type: mapDatabendType(sf.Type),
				}
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("databend reader probe schema (%s): %w", probeSQL, err)
	}
	if len(fields) == 0 {
		return fmt.Errorf("databend reader: probe query returned empty schema")
	}
	r.schema = &columnar.Schema{Fields: fields}
	return nil
}

func (r *Reader) Plan(concurrency int) ([]spi.Split, error) {
	if concurrency < 1 {
		concurrency = 1
	}
	// Align split count calculation with rdbms.Reader: single-table jobs default
	// to concurrency * 1 unless overridden via splitsPerChannel; multi-table jobs
	// distribute via ceil(total/tables).
	totalTables := 0
	for _, conn := range r.param.Connection {
		if len(conn.QuerySQL) > 0 {
			continue
		}
		totalTables += len(conn.Table)
	}

	var eachTableSplits int
	if r.param.SplitCount > 0 {
		eachTableSplits = r.param.SplitCount
	} else if totalTables <= 1 {
		factor := r.param.SplitsPerChannel
		if factor <= 0 {
			factor = r.defaultSplitFactor
		}
		if factor <= 0 {
			factor = 1
		}
		eachTableSplits = concurrency * factor
	} else {
		splitsPerCh := r.param.SplitsPerChannel
		if splitsPerCh <= 0 {
			splitsPerCh = 1
		}
		eachTableSplits = (concurrency*splitsPerCh + totalTables - 1) / totalTables
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var splits []spi.Split
	seq := 0
	addSplit := func(table, query string) {
		payload, _ := json.Marshal(splitPayload{Query: query, Table: table})
		splits = append(splits, spi.Split{
			ID:      fmt.Sprintf("split-%04d", seq),
			Payload: payload,
		})
		seq++
	}

	for _, conn := range r.param.Connection {
		if len(conn.QuerySQL) > 0 {
			for _, q := range conn.QuerySQL {
				addSplit("", strings.TrimSuffix(strings.TrimSpace(q), ";"))
			}
			continue
		}

		selectExpr := strings.Join(r.selects, ", ")
		for _, table := range conn.Table {
			quotedTable := quoteIdent(table)
			if strings.TrimSpace(r.param.SplitPk) != "" && eachTableSplits > 1 {
				queries, ok := r.planRangeSplits(ctx, quotedTable, selectExpr, eachTableSplits)
				if ok {
					for _, q := range queries {
						addSplit(table, q)
					}
					continue
				}
			}

			query := fmt.Sprintf("SELECT %s FROM %s", selectExpr, quotedTable)
			if w := strings.TrimSpace(r.param.Where); w != "" {
				query += " WHERE " + w
			}
			addSplit(table, query)
		}
	}
	return splits, nil
}

func (r *Reader) planRangeSplits(ctx context.Context, quotedTable, selectExpr string, targetSplits int) ([]string, bool) {
	pk := quoteIdent(r.param.SplitPk)
	minMaxSQL := fmt.Sprintf("SELECT MIN(%s), MAX(%s) FROM %s", pk, pk, quotedTable)
	where := strings.TrimSpace(r.param.Where)
	if where != "" {
		minMaxSQL += " WHERE " + where
	}

	var minVal, maxVal int64
	var gotRow bool
	err := r.client.doQuery(ctx, minMaxSQL, func(qr *queryResponse) error {
		if !gotRow && len(qr.Data) > 0 && len(qr.Data[0]) >= 2 {
			if qr.Data[0][0] == nil || qr.Data[0][1] == nil {
				return nil
			}
			v1, err1 := strconv.ParseInt(strings.TrimSpace(fmt.Sprint(qr.Data[0][0])), 10, 64)
			v2, err2 := strconv.ParseInt(strings.TrimSpace(fmt.Sprint(qr.Data[0][1])), 10, 64)
			if err1 == nil && err2 == nil {
				minVal, maxVal, gotRow = v1, v2, true
			}
		}
		return nil
	})
	if err != nil {
		r.log().Warn("databend", "splitPk min/max query failed (%s): %v; falling back to single split", minMaxSQL, err)
		return nil, false
	}
	if !gotRow || minVal >= maxVal {
		r.log().Warn("databend", "splitPk %q on %s yielded non-splittable bounds; falling back to single split", r.param.SplitPk, quotedTable)
		return nil, false
	}

	span := maxVal - minVal + 1
	numSplits := int64(targetSplits)
	if span < numSplits {
		numSplits = span
	}
	if numSplits <= 1 {
		return nil, false
	}

	step := span / numSplits
	rem := span % numSplits
	queries := make([]string, 0, numSplits)
	cur := minVal
	for i := range numSplits {
		size := step
		if i < rem {
			size++
		}
		upper := cur + size
		var cond string
		if i == numSplits-1 {
			cond = fmt.Sprintf("(%s >= %d AND %s <= %d)", pk, cur, pk, maxVal)
		} else {
			cond = fmt.Sprintf("(%s >= %d AND %s < %d)", pk, cur, pk, upper)
		}
		if where != "" {
			cond = fmt.Sprintf("(%s) AND %s", where, cond)
		}
		queries = append(queries, fmt.Sprintf("SELECT %s FROM %s WHERE %s", selectExpr, quotedTable, cond))
		cur = upper
	}
	r.log().Info("databend", "split table=%s key=%s range=[%d,%d] -> %d split(s)", quotedTable, r.param.SplitPk, minVal, maxVal, len(queries))
	return queries, true
}

func (r *Reader) ReadSplit(
	ctx context.Context,
	sp spi.Split,
	pool *columnar.BoundedPool,
	sink spi.BatchSink,
) error {
	var pl splitPayload
	if err := json.Unmarshal(sp.Payload, &pl); err != nil {
		return fmt.Errorf("decode databend split payload: %w", err)
	}

	numCols := len(r.schema.Fields)
	batchSize := pool.BatchSize()
	var batch *columnar.Batch

	flush := func() error {
		if batch == nil || batch.NumRows == 0 {
			return nil
		}
		batch.RecomputeBytes()
		if err := sink.Send(ctx, batch); err != nil {
			pool.Release(batch)
			batch = nil
			return err
		}
		batch = nil
		return nil
	}

	err := r.client.doQuery(ctx, pl.Query, func(qr *queryResponse) error {
		for _, row := range qr.Data {
			if batch == nil {
				var err error
				batch, err = pool.Acquire(ctx)
				if err != nil {
					return err
				}
				batch.SplitID = sp.ID
			}
			for i := range numCols {
				var cell any
				if i < len(row) {
					cell = row[i]
				}
				appendDatabendValue(&batch.Columns[i], cell)
			}
			batch.NumRows++
			if batch.NumRows >= batchSize {
				if err := flush(); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		if batch != nil {
			pool.Release(batch)
		}
		return fmt.Errorf("databend read split %s: %w", sp.ID, err)
	}
	return flush()
}

func (r *Reader) Close() error { return nil }
