package rdbms

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

const (
	defaultInitTimeout = 15 * time.Second
	defaultPlanTimeout = 60 * time.Second
)

type Reader struct {
	dialect             Dialect
	param               ReaderParam
	db                  *sql.DB
	dbsMu               sync.Mutex
	dbs                 map[string]*sql.DB // per-jdbcUrl pools for multi-DB / sharded reads
	schema              *columnar.Schema
	selects             []string // resolved column expressions
	decoders            []func(val any) (any, error)
	defaultSplitFactor  int
	planTimeoutOverride time.Duration
	logger              spi.Logger
}

func (r *Reader) planTimeout() time.Duration {
	if r.planTimeoutOverride > 0 {
		return r.planTimeoutOverride
	}
	if r.param.PlanTimeout > 0 {
		return time.Duration(r.param.PlanTimeout) * time.Second
	}
	return defaultPlanTimeout
}

// SetLogger attaches the engine's leveled logger to this RDBMS reader.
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

// SetDefaultSplitFactor sets the default per-worker split multiplier for
// single-table split planning.
func (r *Reader) SetDefaultSplitFactor(factor int) {
	if factor > 0 {
		r.defaultSplitFactor = factor
	}
}

type readerSplitPayload struct {
	JDBCURL string `json:"jdbcUrl,omitempty"`
	Query   string `json:"query"`
	Table   string `json:"table,omitempty"`
}

func NewReader(d Dialect) *Reader {
	return &Reader{
		dialect: d,
		dbs:     make(map[string]*sql.DB),
	}
}

// maskJdbcURL strips credentials and password query parameters from a JDBC URL
// so it can be logged without leaking secrets.
func maskJdbcURL(u string) string {
	out := u
	if i := strings.Index(out, "://"); i >= 0 {
		rest := out[i+3:]
		slash := strings.Index(rest, "/")
		at := strings.Index(rest, "@")
		if at >= 0 && (slash < 0 || at < slash) {
			out = out[:i+3] + rest[at+1:]
		}
	}
	if j := strings.Index(strings.ToLower(out), "password="); j >= 0 {
		end := strings.IndexAny(out[j:], "& ")
		if end < 0 {
			end = len(out) - j
		}
		out = out[:j] + "password=***" + out[j+end:]
	}
	return out
}

func (r *Reader) openDB(ctx context.Context, jdbcURL string) (*sql.DB, error) {
	r.dbsMu.Lock()
	if existing, ok := r.dbs[jdbcURL]; ok {
		r.dbsMu.Unlock()
		return existing, nil
	}
	r.dbsMu.Unlock()

	dsn, err := r.dialect.BuildDSN(jdbcURL, r.param.Username, r.param.Password)
	if err != nil {
		return nil, fmt.Errorf("%s reader build dsn: %w", r.dialect.Name(), err)
	}
	db, err := sql.Open(r.dialect.DriverName(), dsn)
	if err != nil {
		return nil, fmt.Errorf("%s reader open db: %w", r.dialect.Name(), err)
	}
	db.SetMaxOpenConns(32)
	db.SetMaxIdleConns(8)
	db.SetConnMaxLifetime(10 * time.Minute)
	if cfg, ok := r.dialect.(DBConfigurer); ok {
		cfg.ConfigureDB(db, false)
	}
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("%s reader ping failed: %w", r.dialect.Name(), err)
	}
	for _, s := range r.param.Session {
		if strings.TrimSpace(s) == "" {
			continue
		}
		if _, err := db.ExecContext(ctx, s); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("%s reader session sql %q: %w", r.dialect.Name(), s, err)
		}
	}

	r.dbsMu.Lock()
	defer r.dbsMu.Unlock()
	if r.dbs == nil {
		r.dbs = make(map[string]*sql.DB)
	}
	if existing, ok := r.dbs[jdbcURL]; ok {
		_ = db.Close()
		return existing, nil
	}
	r.dbs[jdbcURL] = db
	// Log every newly established connection pool the way Java plugins did, so
	// multi-URL jobs are traceable from the log alone.
	r.log().Info(r.dialect.Name(), "connected to %s", maskJdbcURL(jdbcURL))
	return db, nil
}

func (r *Reader) Init(raw json.RawMessage) error {
	if err := json.Unmarshal(raw, &r.param); err != nil {
		return fmt.Errorf("parse %s reader parameter: %w", r.dialect.Name(), err)
	}
	jdbcURL, err := r.param.PrimaryJDBCURL()
	if err != nil {
		return fmt.Errorf("%s reader: %w", r.dialect.Name(), err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), defaultInitTimeout)
	defer cancel()
	db, err := r.openDB(ctx, jdbcURL)
	if err != nil {
		return err
	}
	r.db = db

	if err := r.discoverSchema(ctx); err != nil {
		return err
	}
	// Java readers logged discovered column counts at INFO so operators could
	// verify the probed schema before any data moved.
	r.log().Info(r.dialect.Name(), "schema discovered: %d column(s)", len(r.schema.Fields))
	return nil
}

func (r *Reader) Schema() *columnar.Schema {
	return r.schema
}

func (r *Reader) mapColumnType(ct *sql.ColumnType) columnar.DataType {
	if tm, ok := r.dialect.(ColumnTypeMapper); ok {
		return tm.MapColumnType(ct)
	}
	return r.dialect.MapSQLType(ct.DatabaseTypeName())
}

func (r *Reader) discoverSchema(ctx context.Context) error {
	var probeSQL string
	conn := r.param.Connection[0]
	if len(conn.QuerySQL) > 0 {
		// Omit AS before subquery alias because Oracle rejects AS on table aliases.
		probeSQL = fmt.Sprintf("SELECT * FROM (%s) _addax_probe WHERE 1=0", strings.TrimSuffix(strings.TrimSpace(conn.QuerySQL[0]), ";"))
	} else {
		if len(conn.Table) == 0 {
			return fmt.Errorf("%s reader: either connection.table or connection.querySql is required", r.dialect.Name())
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
		probeSQL = fmt.Sprintf("SELECT %s FROM %s WHERE 1=0",
			strings.Join(r.selects, ", "),
			r.dialect.QuoteIdent(conn.Table[0]),
		)
	}

	r.log().Debug(r.dialect.Name(), "probing schema with: %s", probeSQL)
	rows, err := r.db.QueryContext(ctx, probeSQL)
	if err != nil {
		return fmt.Errorf("%s reader probe schema (%s): %w", r.dialect.Name(), probeSQL, err)
	}
	defer rows.Close()

	colTypes, err := rows.ColumnTypes()
	if err != nil {
		return fmt.Errorf("%s reader column types: %w", r.dialect.Name(), err)
	}
	fields := make([]columnar.Field, len(colTypes))
	var decoders []func(val any) (any, error)
	valDec, hasValDec := r.dialect.(ColumnValueDecoder)
	for i, ct := range colTypes {
		dbType := ct.DatabaseTypeName()
		fields[i] = columnar.Field{
			Name: ct.Name(),
			Type: r.mapColumnType(ct),
		}
		if hasValDec {
			if fn := valDec.ColumnDecoder(dbType); fn != nil {
				if decoders == nil {
					decoders = make([]func(val any) (any, error), len(colTypes))
				}
				decoders[i] = fn
			}
		}
	}
	r.schema = &columnar.Schema{Fields: fields}
	r.decoders = decoders
	return nil
}

func (r *Reader) Plan(concurrency int) ([]spi.Split, error) {
	if concurrency < 1 {
		concurrency = 1
	}
	// Single-table split count defaults to concurrency * 1 (1:1 with workers)
	// unless overridden via splitsPerChannel; multi-table jobs distribute via ceil(total/tables).
	totalTables := 0
	for _, conn := range r.param.Connection {
		if len(conn.QuerySQL) > 0 {
			continue
		}
		urlCount := len(conn.JDBCURL)
		if urlCount == 0 {
			urlCount = 1
		}
		totalTables += urlCount * len(conn.Table)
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

	planTimeout := r.planTimeout()

	// Counters for the plan summary INFO log emitted at the end of Plan().
	plannedTables := 0
	plannedQueries := 0

	var splits []spi.Split
	splitSeq := 0
	addSplit := func(jdbcURL, table, query string) {
		payload, _ := json.Marshal(readerSplitPayload{JDBCURL: jdbcURL, Query: query, Table: table})
		splits = append(splits, spi.Split{
			ID:      fmt.Sprintf("split-%04d", splitSeq),
			Payload: payload,
		})
		splitSeq++
	}

	for _, conn := range r.param.Connection {
		urls := conn.JDBCURL
		if len(urls) == 0 {
			if primary, err := r.param.PrimaryJDBCURL(); err == nil {
				urls = []string{primary}
			}
		}
		for _, jdbcURL := range urls {
			openCtx, openCancel := context.WithTimeout(context.Background(), defaultInitTimeout)
			db, err := r.openDB(openCtx, jdbcURL)
			openCancel()
			if err != nil {
				return nil, err
			}
			if len(conn.QuerySQL) > 0 {
				for _, q := range conn.QuerySQL {
					addSplit(jdbcURL, "", strings.TrimSuffix(strings.TrimSpace(q), ";"))
					plannedQueries++
				}
				continue
			}

			selectExpr := strings.Join(r.selects, ", ")
			for _, table := range conn.Table {
				plannedTables++
				quotedTable := r.dialect.QuoteIdent(table)
				splitPk := strings.TrimSpace(r.param.SplitPk)
				knownNotNull := false
				if splitPk == "" && (r.param.AutoPk || r.param.AutoKey) && eachTableSplits > 1 {
					pkCtx, pkCancel := context.WithTimeout(context.Background(), planTimeout)
					splitPk, knownNotNull, err = r.detectPrimaryKey(pkCtx, db, table)
					pkCancel()
					if err != nil {
						return nil, err
					}
					if splitPk != "" {
						keyKind := "UNI"
						if knownNotNull {
							keyKind = "PRI"
						}
						r.log().Info(r.dialect.Name(), "autoPk selected %q (%s) for table %s", splitPk, keyKind, table)
					} else {
						r.log().Warn(r.dialect.Name(), "autoPk found no single-column primary/unique key for table %s; falling back to single split", table)
					}
				}
				if splitPk != "" && eachTableSplits > 1 {
					// Give each table its own planning timeout so one slow table never starves later tables.
					planCtx, planCancel := context.WithTimeout(context.Background(), planTimeout)
					rangeQueries, ok, err := r.planSplitsForTable(planCtx, db, quotedTable, selectExpr, splitPk, knownNotNull, eachTableSplits)
					planCancel()
					if err != nil {
						return nil, err
					}
					if ok {
						for _, q := range rangeQueries {
							addSplit(jdbcURL, table, q)
						}
						r.log().Info(r.dialect.Name(), "table %s split into %d range split(s) via splitPk=%s",
							quotedTable, len(rangeQueries), splitPk)
						continue
					}
					r.log().Info(r.dialect.Name(), "table=%s splitPk=%s is not splittable; using single split", quotedTable, splitPk)
				}

				query := fmt.Sprintf("SELECT %s FROM %s", selectExpr, quotedTable)
				if w := strings.TrimSpace(r.param.Where); w != "" {
					query += " WHERE " + w
				}
				addSplit(jdbcURL, table, query)
			}
		}
	}

	// Java readers logged the split plan summary so operators could compare
	// planned concurrency against the actual worker count without -L debug.
	r.log().Info(r.dialect.Name(), "plan completed: %d table(s), %d query(s) -> %d split(s) (concurrency=%d splitsPerTable=%d)",
		plannedTables, plannedQueries, len(splits), concurrency, eachTableSplits)
	return splits, nil
}

func (r *Reader) planRangeSplits(
	ctx context.Context,
	quotedTable string,
	selectExpr string,
	targetSplits int,
) ([]string, bool, error) {
	pk := r.dialect.QuoteIdent(r.param.SplitPk)
	minMaxSQL := fmt.Sprintf("SELECT MIN(%s), MAX(%s) FROM %s", pk, pk, quotedTable)
	where := strings.TrimSpace(r.param.Where)
	if where != "" {
		minMaxSQL += " WHERE " + where
	}

	var minVal, maxVal sql.NullInt64
	if err := r.db.QueryRowContext(ctx, minMaxSQL).Scan(&minVal, &maxVal); err != nil {
		// Non-integer splitPk or unsupported range falls back gracefully to a single split.
		return nil, false, nil
	}
	if !minVal.Valid || !maxVal.Valid || minVal.Int64 >= maxVal.Int64 {
		return nil, false, nil
	}

	span := maxVal.Int64 - minVal.Int64 + 1
	numSplits := int64(targetSplits)
	if span < numSplits {
		numSplits = span
	}
	if numSplits <= 1 {
		return nil, false, nil
	}

	step := span / numSplits
	rem := span % numSplits

	queries := make([]string, 0, numSplits)
	cur := minVal.Int64
	for i := range numSplits {
		size := step
		if i < rem {
			size++
		}
		upper := cur + size
		var cond string
		if i == numSplits-1 {
			cond = fmt.Sprintf("(%s >= %d AND %s <= %d)", pk, cur, pk, maxVal.Int64)
		} else {
			cond = fmt.Sprintf("(%s >= %d AND %s < %d)", pk, cur, pk, upper)
		}
		if where != "" {
			cond = fmt.Sprintf("(%s) AND %s", where, cond)
		}
		queries = append(queries, fmt.Sprintf("SELECT %s FROM %s WHERE %s", selectExpr, quotedTable, cond))
		cur = upper
	}
	// Preserve rows whose splitPk is NULL; range predicates (pk >= lo AND pk < hi)
	// exclude NULLs in SQL three-valued logic.
	nullCond := fmt.Sprintf("%s IS NULL", pk)
	if where != "" {
		nullCond = fmt.Sprintf("(%s) AND %s", where, nullCond)
	}
	queries = append(queries, fmt.Sprintf("SELECT %s FROM %s WHERE %s", selectExpr, quotedTable, nullCond))
	return queries, true, nil
}

func (r *Reader) ReadSplit(
	ctx context.Context,
	sp spi.Split,
	pool *columnar.BoundedPool,
	sink spi.BatchSink,
) error {
	var pl readerSplitPayload
	if err := json.Unmarshal(sp.Payload, &pl); err != nil {
		return fmt.Errorf("decode rdbms split payload: %w", err)
	}

	db := r.db
	if pl.JDBCURL != "" {
		var err error
		db, err = r.openDB(ctx, pl.JDBCURL)
		if err != nil {
			return fmt.Errorf("open db for split %s: %w", sp.ID, err)
		}
	}
	// Java RDBMS readers logged the per-split SQL at DEBUG; keep the same
	// traceability for slow-query diagnosis without dumping every row.
	r.log().Debug(r.dialect.Name(), "split %s executing: %s", sp.ID, pl.Query)
	rows, err := db.QueryContext(ctx, pl.Query)
	if err != nil {
		return fmt.Errorf("query split %s: %w", sp.ID, err)
	}
	defer rows.Close()

	numCols := len(r.schema.Fields)
	// Reuse scan targets across rows to minimize heap allocations.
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
		err := sink.Send(ctx, batch)
		if err != nil {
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
			return fmt.Errorf("scan row in split %s: %w", sp.ID, err)
		}

		for i := range numCols {
			val := rawVals[i]
			if r.decoders != nil && r.decoders[i] != nil {
				var err error
				val, err = r.decoders[i](val)
				if err != nil {
					pool.Release(batch)
					return fmt.Errorf("decode col %q in split %s: %w", r.schema.Fields[i].Name, sp.ID, err)
				}
			}
			appendScannedValue(&batch.Columns[i], val)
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
		return fmt.Errorf("iterate rows in split %s: %w", sp.ID, err)
	}
	return flushBatch()
}

func (r *Reader) Close() error {
	r.dbsMu.Lock()
	defer r.dbsMu.Unlock()
	var firstErr error
	closed := make(map[*sql.DB]bool)
	for _, db := range r.dbs {
		if db != nil && !closed[db] {
			closed[db] = true
			if err := db.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	if r.db != nil && !closed[r.db] {
		if err := r.db.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func DefaultMapSQLType(dbType string) columnar.DataType {
	t := strings.ToUpper(strings.TrimSpace(dbType))
	switch {
	case strings.Contains(t, "POINT"), strings.Contains(t, "GEOMETRY"), strings.Contains(t, "POLYGON"), strings.Contains(t, "LINESTRING"):
		// Match spatial types before "INT" so POINT/MULTIPOINT never map to TypeLong.
		return columnar.TypeString
	case strings.Contains(t, "INT"), strings.Contains(t, "SERIAL"), t == "BIGINT", t == "SMALLINT", t == "TINYINT":
		return columnar.TypeLong
	case strings.Contains(t, "FLOAT"), strings.Contains(t, "DOUBLE"), strings.Contains(t, "REAL"), t == "FLOAT4", t == "FLOAT8":
		return columnar.TypeDouble
	case strings.Contains(t, "BOOL"), t == "BIT":
		return columnar.TypeBool
	case strings.Contains(t, "TIMESTAMPTZ"), strings.Contains(t, "WITH TIME ZONE"):
		return columnar.TypeTimestampTZ
	case strings.Contains(t, "TIMESTAMP"), strings.Contains(t, "DATETIME"):
		return columnar.TypeTimestamp
	case t == "DATE":
		return columnar.TypeDate
	case strings.Contains(t, "BLOB"), strings.Contains(t, "BINARY"), t == "BYTEA":
		return columnar.TypeBytes
	default:
		// DECIMAL/NUMERIC/VARCHAR/TEXT/JSON/UUID/TIME/TIMETZ preserve exact representation as string.
		return columnar.TypeString
	}
}

func appendScannedValue(cv *columnar.ColumnVector, val any) {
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
		case uint:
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
		case int64:
			cv.AppendBool(v != 0)
		case []byte:
			cv.AppendBool(len(v) > 0 && v[0] != 0 && v[0] != '0' && v[0] != 'f' && v[0] != 'F')
		case string:
			b, _ := strconv.ParseBool(v)
			cv.AppendBool(b)
		default:
			cv.AppendBool(false)
		}

	case columnar.TypeDate, columnar.TypeTimestamp:
		// Naive civil date/timestamp: preserve wall-clock components in UTC microseconds
		// so host local timezone never shifts naive timestamps.
		switch v := val.(type) {
		case time.Time:
			wall := time.Date(v.Year(), v.Month(), v.Day(), v.Hour(), v.Minute(), v.Second(), v.Nanosecond(), time.UTC)
			cv.AppendInt64(wall.UnixMicro())
		case []byte:
			if t, err := parseFlexibleTime(string(v)); err == nil {
				wall := time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
				cv.AppendInt64(wall.UnixMicro())
			} else {
				cv.AppendNull()
			}
		case string:
			if t, err := parseFlexibleTime(v); err == nil {
				wall := time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
				cv.AppendInt64(wall.UnixMicro())
			} else {
				cv.AppendNull()
			}
		case int64:
			cv.AppendInt64(normalizeEpochMicros(v))
		default:
			cv.AppendNull()
		}

	case columnar.TypeTimestampTZ:
		// Aware instant: preserve absolute UTC microseconds.
		switch v := val.(type) {
		case time.Time:
			cv.AppendInt64(v.UTC().UnixMicro())
		case []byte:
			if t, err := parseFlexibleTime(string(v)); err == nil {
				cv.AppendInt64(t.UTC().UnixMicro())
			} else {
				cv.AppendNull()
			}
		case string:
			if t, err := parseFlexibleTime(v); err == nil {
				cv.AppendInt64(t.UTC().UnixMicro())
			} else {
				cv.AppendNull()
			}
		case int64:
			cv.AppendInt64(normalizeEpochMicros(v))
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

	default: // TypeString
		switch v := val.(type) {
		case string:
			cv.AppendString(v)
		case []byte:
			cv.AppendBytes(v)
		case time.Time:
			cv.AppendString(v.Format("2006-01-02 15:04:05"))
		default:
			cv.AppendString(fmt.Sprint(v))
		}
	}
}

func normalizeEpochMicros(v int64) int64 {
	abs := v
	if abs < 0 {
		abs = -abs
	}
	switch {
	case abs < 1e11: // seconds
		return v * 1_000_000
	case abs < 1e14: // milliseconds (e.g. SQLite JDBC integer epoch)
		return v * 1_000
	default: // already microseconds
		return v
	}
}

func parseFlexibleTime(s string) (time.Time, error) {
	layouts := []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999-07:00",
		"2006-01-02 15:04:05.999999999-07",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02",
	}
	for _, l := range layouts {
		if t, err := time.ParseInLocation(l, s, time.UTC); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("unrecognized time %q", s)
}
