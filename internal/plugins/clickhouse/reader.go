package clickhouse

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/plugins/rdbms"
	"github.com/wgzhao/addax/internal/spi"
)

type readerSplitPayload struct {
	Query string `json:"query"`
	Table string `json:"table,omitempty"`
}

// Reader reads data from ClickHouse via clickhouse-go/v2 (HTTP or native TCP).
// It uses DESCRIBE for schema discovery so empty result sets over ClickHouse's
// HTTP protocol still yield full column metadata.
type Reader struct {
	dialect            *Dialect
	driverName         string
	param              rdbms.ReaderParam
	db                 *sql.DB
	schema             *columnar.Schema
	selects            []string
	decimalScales      []int32 // >= 0 for Decimal* columns, -1 otherwise
	defaultSplitFactor int
	logger             spi.Logger
}

func (r *Reader) SetLogger(l spi.Logger) {
	if l != nil {
		r.logger = l
	}
}

// SetDefaultSplitFactor sets the per-channel split multiplier from conf/core.json
// (core.container.taskGroup.channel) for single-table split planning.
func (r *Reader) SetDefaultSplitFactor(factor int) {
	if factor > 0 {
		r.defaultSplitFactor = factor
	}
}

func (r *Reader) log() spi.Logger {
	if r.logger != nil {
		return r.logger
	}
	return spi.NopLogger{}
}

func NewReader() *Reader {
	d := &Dialect{}
	return &Reader{
		dialect:    d,
		driverName: d.DriverName(),
	}
}

func (r *Reader) Init(raw json.RawMessage) error {
	if err := json.Unmarshal(raw, &r.param); err != nil {
		return fmt.Errorf("parse clickhouse reader parameter: %w", err)
	}
	jdbcURL, err := r.param.PrimaryJDBCURL()
	if err != nil {
		return fmt.Errorf("clickhouse reader: %w", err)
	}
	dsn, err := r.dialect.BuildDSN(jdbcURL, r.param.Username, r.param.Password)
	if err != nil {
		return fmt.Errorf("clickhouse reader build dsn: %w", err)
	}

	db, err := sql.Open(r.driverName, dsn)
	if err != nil {
		return fmt.Errorf("clickhouse reader open db: %w", err)
	}
	db.SetMaxOpenConns(32)
	db.SetMaxIdleConns(8)
	db.SetConnMaxLifetime(10 * time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return fmt.Errorf("clickhouse reader ping failed: %w", err)
	}
	r.db = db

	for _, s := range r.param.Session {
		if strings.TrimSpace(s) == "" {
			continue
		}
		if _, err := r.db.ExecContext(ctx, s); err != nil {
			return fmt.Errorf("clickhouse reader session sql %q: %w", s, err)
		}
	}

	return r.discoverSchema(ctx)
}

func (r *Reader) Schema() *columnar.Schema {
	return r.schema
}

func (r *Reader) discoverSchema(ctx context.Context) error {
	conn := r.param.Connection[0]
	var describeSQL string
	if len(conn.QuerySQL) > 0 {
		q := strings.TrimSuffix(strings.TrimSpace(conn.QuerySQL[0]), ";")
		describeSQL = fmt.Sprintf("DESCRIBE (%s)", q)
	} else {
		if len(conn.Table) == 0 {
			return fmt.Errorf("clickhouse reader: either connection.table or connection.querySql is required")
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
				r.selects[i] = r.dialect.QuoteIdent(c)
			}
		}
		if len(r.selects) == 1 && r.selects[0] == "*" {
			describeSQL = fmt.Sprintf("DESCRIBE TABLE %s", r.dialect.QuoteIdent(conn.Table[0]))
		} else {
			describeSQL = fmt.Sprintf("DESCRIBE (SELECT %s FROM %s)",
				strings.Join(r.selects, ", "),
				r.dialect.QuoteIdent(conn.Table[0]),
			)
		}
	}

	described, err := describeColumns(ctx, r.db, describeSQL)
	if err != nil {
		return fmt.Errorf("clickhouse reader discover schema (%s): %w", describeSQL, err)
	}
	if len(described) == 0 {
		return fmt.Errorf("clickhouse reader: schema discovery returned 0 columns (%s)", describeSQL)
	}

	fields := make([]columnar.Field, len(described))
	scales := make([]int32, len(described))
	for i, c := range described {
		fields[i] = columnar.Field{
			Name: c.Name,
			Type: r.dialect.MapSQLType(c.Type),
		}
		scales[i] = parseClickHouseDecimalScale(c.Type)
	}
	r.schema = &columnar.Schema{Fields: fields}
	r.decimalScales = scales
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
	splitSeq := 0
	addSplit := func(table, query string) {
		payload, _ := json.Marshal(readerSplitPayload{Query: query, Table: table})
		splits = append(splits, spi.Split{
			ID:      fmt.Sprintf("split-%04d", splitSeq),
			Payload: payload,
		})
		splitSeq++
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
			quotedTable := r.dialect.QuoteIdent(table)
			if strings.TrimSpace(r.param.SplitPk) != "" && eachTableSplits > 1 {
				rangeQueries, ok := r.planRangeSplits(ctx, quotedTable, selectExpr, eachTableSplits)
				if ok {
					for _, q := range rangeQueries {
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
	pk := r.dialect.QuoteIdent(r.param.SplitPk)
	minMaxSQL := fmt.Sprintf("SELECT toInt64OrNull(toString(min(%s))), toInt64OrNull(toString(max(%s))) FROM %s", pk, pk, quotedTable)
	where := strings.TrimSpace(r.param.Where)
	if where != "" {
		minMaxSQL += " WHERE " + where
	}

	// clickhouse-go/v2 returns *int64 for Nullable(Int64) columns such as
	// toInt64OrNull(...), which database/sql's sql.NullInt64 cannot scan.
	var rawMin, rawMax any
	if err := r.db.QueryRowContext(ctx, minMaxSQL).Scan(&rawMin, &rawMax); err != nil {
		r.log().Warn("clickhouse", "splitPk min/max query failed (%s): %v; falling back to single split", minMaxSQL, err)
		return nil, false
	}
	minVal, okMin := anyToInt64(rawMin)
	maxVal, okMax := anyToInt64(rawMax)
	if !okMin || !okMax || minVal >= maxVal {
		r.log().Warn("clickhouse", "splitPk %q on %s yielded non-splittable bounds (min=%v max=%v); falling back to single split", r.param.SplitPk, quotedTable, derefValue(rawMin), derefValue(rawMax))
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
	r.log().Info("clickhouse", "split table=%s key=%s range=[%d,%d] -> %d split(s)", quotedTable, r.param.SplitPk, minVal, maxVal, len(queries))
	return queries, true
}

func anyToInt64(val any) (int64, bool) {
	val = derefValue(val)
	if val == nil {
		return 0, false
	}
	switch v := val.(type) {
	case int64:
		return v, true
	case int32:
		return int64(v), true
	case int16:
		return int64(v), true
	case int8:
		return int64(v), true
	case int:
		return int64(v), true
	case uint64:
		return int64(v), true
	case uint32:
		return int64(v), true
	case uint16:
		return int64(v), true
	case uint8:
		return int64(v), true
	case []byte:
		n, err := strconv.ParseInt(strings.TrimSpace(string(v)), 10, 64)
		return n, err == nil
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		return n, err == nil
	default:
		return 0, false
	}
}

func (r *Reader) ReadSplit(
	ctx context.Context,
	sp spi.Split,
	pool *columnar.BoundedPool,
	sink spi.BatchSink,
) error {
	var pl readerSplitPayload
	if err := json.Unmarshal(sp.Payload, &pl); err != nil {
		return fmt.Errorf("decode clickhouse split payload: %w", err)
	}

	rows, err := r.db.QueryContext(ctx, pl.Query)
	if err != nil {
		return fmt.Errorf("clickhouse query split %s: %w", sp.ID, err)
	}
	defer rows.Close()

	numCols := len(r.schema.Fields)
	rawVals := make([]any, numCols)
	scanArgs := make([]any, numCols)
	for i := range numCols {
		scanArgs[i] = &rawVals[i]
	}

	batchSize := pool.BatchSize()
	var batch *columnar.Batch

	flushBatch := func() error {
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

	for rows.Next() {
		if batch == nil {
			batch, err = pool.Acquire(ctx)
			if err != nil {
				return err
			}
			batch.SplitID = sp.ID
		}

		if err := rows.Scan(scanArgs...); err != nil {
			pool.Release(batch)
			return fmt.Errorf("clickhouse scan row in split %s: %w", sp.ID, err)
		}

		for i := range numCols {
			scale := int32(-1)
			if i < len(r.decimalScales) {
				scale = r.decimalScales[i]
			}
			appendClickHouseValue(&batch.Columns[i], rawVals[i], scale)
		}
		batch.NumRows++

		if batch.NumRows >= batchSize {
			if err := flushBatch(); err != nil {
				return err
			}
		}
	}

	if err := rows.Err(); err != nil {
		if batch != nil {
			pool.Release(batch)
		}
		return fmt.Errorf("clickhouse iterate rows in split %s: %w", sp.ID, err)
	}
	return flushBatch()
}

func (r *Reader) Close() error {
	if r.db != nil {
		return r.db.Close()
	}
	return nil
}

func derefValue(val any) any {
	if val == nil {
		return nil
	}
	rv := reflect.ValueOf(val)
	for rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return nil
		}
		rv = rv.Elem()
	}
	return rv.Interface()
}

func appendClickHouseValue(cv *columnar.ColumnVector, val any, decimalScale int32) {
	val = derefValue(val)
	if val == nil {
		cv.AppendNull()
		return
	}

	switch cv.Type {
	case columnar.TypeLong:
		switch v := val.(type) {
		case int64:
			cv.AppendInt64(v)
		case int32:
			cv.AppendInt64(int64(v))
		case int16:
			cv.AppendInt64(int64(v))
		case int8:
			cv.AppendInt64(int64(v))
		case int:
			cv.AppendInt64(int64(v))
		case uint64:
			cv.AppendInt64(int64(v))
		case uint32:
			cv.AppendInt64(int64(v))
		case uint16:
			cv.AppendInt64(int64(v))
		case uint8:
			cv.AppendInt64(int64(v))
		case []byte:
			if n, err := strconv.ParseInt(string(v), 10, 64); err == nil {
				cv.AppendInt64(n)
			} else {
				cv.AppendNull()
			}
		case string:
			if n, err := strconv.ParseInt(v, 10, 64); err == nil {
				cv.AppendInt64(n)
			} else {
				cv.AppendNull()
			}
		default:
			cv.AppendNull()
		}

	case columnar.TypeDouble:
		switch v := val.(type) {
		case float64:
			cv.AppendFloat64(v)
		case float32:
			cv.AppendFloat64(float64(v))
		case int64:
			cv.AppendFloat64(float64(v))
		case []byte:
			if f, err := strconv.ParseFloat(string(v), 64); err == nil {
				cv.AppendFloat64(f)
			} else {
				cv.AppendNull()
			}
		case string:
			if f, err := strconv.ParseFloat(v, 64); err == nil {
				cv.AppendFloat64(f)
			} else {
				cv.AppendNull()
			}
		default:
			cv.AppendNull()
		}

	case columnar.TypeBool:
		switch v := val.(type) {
		case bool:
			cv.AppendBool(v)
		case uint8:
			cv.AppendBool(v != 0)
		case int64:
			cv.AppendBool(v != 0)
		case string:
			b, _ := strconv.ParseBool(v)
			cv.AppendBool(b)
		default:
			cv.AppendBool(false)
		}

	case columnar.TypeDate, columnar.TypeTimestamp:
		switch v := val.(type) {
		case time.Time:
			wall := time.Date(v.Year(), v.Month(), v.Day(), v.Hour(), v.Minute(), v.Second(), v.Nanosecond(), time.UTC)
			cv.AppendInt64(wall.UnixMicro())
		case string:
			if t, err := parseFlexibleTime(v); err == nil {
				wall := time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
				cv.AppendInt64(wall.UnixMicro())
			} else {
				cv.AppendNull()
			}
		case int64:
			cv.AppendInt64(v)
		default:
			cv.AppendNull()
		}

	case columnar.TypeTimestampTZ:
		switch v := val.(type) {
		case time.Time:
			cv.AppendInt64(v.UTC().UnixMicro())
		case string:
			if t, err := parseFlexibleTime(v); err == nil {
				cv.AppendInt64(t.UTC().UnixMicro())
			} else {
				cv.AppendNull()
			}
		case int64:
			cv.AppendInt64(v)
		default:
			cv.AppendNull()
		}

	case columnar.TypeBytes:
		switch v := val.(type) {
		case []byte:
			cv.AppendBytes(v)
		case string:
			cv.AppendString(v)
		default:
			cv.AppendString(fmt.Sprint(v))
		}

	default:
		if decimalScale >= 0 {
			switch v := val.(type) {
			case interface{ StringFixed(int32) string }:
				cv.AppendString(v.StringFixed(decimalScale))
				return
			case string:
				// clickhouse-go/v2's database/sql driver invokes decimal.Decimal.Value(),
				// which returns a string with trailing zeros stripped (e.g. "0" for 0.00).
				cv.AppendString(formatFixedDecimal(v, decimalScale))
				return
			case []byte:
				cv.AppendString(formatFixedDecimal(string(v), decimalScale))
				return
			}
		}
		switch v := val.(type) {
		case string:
			cv.AppendString(v)
		case []byte:
			cv.AppendBytes(v)
		case time.Time:
			cv.AppendString(v.UTC().Format("2006-01-02 15:04:05"))
		default:
			cv.AppendString(fmt.Sprint(v))
		}
	}
}

func formatFixedDecimal(s string, scale int32) string {
	s = strings.TrimSpace(s)
	if scale <= 0 || s == "" {
		return s
	}
	dot := strings.IndexByte(s, '.')
	if dot < 0 {
		return s + "." + strings.Repeat("0", int(scale))
	}
	fracLen := len(s) - dot - 1
	if fracLen < int(scale) {
		return s + strings.Repeat("0", int(scale)-fracLen)
	}
	return s
}

// parseClickHouseDecimalScale extracts the fixed scale from ClickHouse Decimal
// types (e.g. "Decimal(10, 2)" -> 2, "Nullable(Decimal64(4))" -> 4). Returns -1
// for non-decimal types.
func parseClickHouseDecimalScale(chType string) int32 {
	t := strings.ToUpper(unwrapClickHouseType(chType))
	idx := strings.IndexByte(t, '(')
	if idx <= 0 || !strings.HasSuffix(t, ")") {
		return -1
	}
	base := strings.TrimSpace(t[:idx])
	args := strings.TrimSpace(t[idx+1 : len(t)-1])
	switch base {
	case "DECIMAL":
		parts := strings.Split(args, ",")
		if len(parts) != 2 {
			return -1
		}
		if s, err := strconv.Atoi(strings.TrimSpace(parts[1])); err == nil && s >= 0 {
			return int32(s)
		}
	case "DECIMAL32", "DECIMAL64", "DECIMAL128", "DECIMAL256":
		if s, err := strconv.Atoi(strings.TrimSpace(args)); err == nil && s >= 0 {
			return int32(s)
		}
	}
	return -1
}

func parseFlexibleTime(s string) (time.Time, error) {
	layouts := []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999-07:00",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02",
	}
	for _, l := range layouts {
		if t, err := time.ParseInLocation(l, strings.TrimSpace(s), time.UTC); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("unrecognized time %q", s)
}
