package rdbms

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/wgzhao/addax/internal/columnar"
)

type logEntry struct {
	level     string
	component string
	msg       string
}

type captureLogger struct {
	mu      sync.Mutex
	entries []logEntry
}

func (l *captureLogger) add(level, component, format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.entries = append(l.entries, logEntry{
		level:     level,
		component: component,
		msg:       fmt.Sprintf(format, args...),
	})
}

func (l *captureLogger) Debug(c, f string, a ...any) { l.add("DEBUG", c, f, a...) }
func (l *captureLogger) Info(c, f string, a ...any)  { l.add("INFO", c, f, a...) }
func (l *captureLogger) Warn(c, f string, a ...any)  { l.add("WARN", c, f, a...) }
func (l *captureLogger) Error(c, f string, a ...any) { l.add("ERROR", c, f, a...) }

func (l *captureLogger) hasEntry(level string, substrs ...string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, e := range l.entries {
		if e.level != level {
			continue
		}
		ok := true
		for _, s := range substrs {
			if !strings.Contains(e.msg, s) {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	return false
}

type stubQueryFunc func(ctx context.Context, query string) (driver.Rows, error)

type stubConnector struct {
	query stubQueryFunc
}

func (c stubConnector) Connect(context.Context) (driver.Conn, error) {
	return stubConn{query: c.query}, nil
}

func (c stubConnector) Driver() driver.Driver { return stubDriver{} }

type stubDriver struct{}

func (stubDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("not implemented")
}

type stubConn struct {
	query stubQueryFunc
}

func (stubConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not implemented") }
func (stubConn) Close() error                        { return nil }
func (stubConn) Begin() (driver.Tx, error)           { return nil, errors.New("not implemented") }

func (c stubConn) Ping(context.Context) error { return nil }

func (c stubConn) QueryContext(ctx context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	return c.query(ctx, query)
}

type stubRows struct {
	cols     []string
	colTypes []string
	data     [][]driver.Value
	idx      int
}

func (r *stubRows) Columns() []string { return r.cols }
func (r *stubRows) Close() error      { return nil }
func (r *stubRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.data) {
		return io.EOF
	}
	copy(dest, r.data[r.idx])
	r.idx++
	return nil
}

func (r *stubRows) ColumnTypeDatabaseTypeName(index int) string {
	if index < len(r.colTypes) {
		return r.colTypes[index]
	}
	return "TEXT"
}

func (r *stubRows) ColumnTypeNullable(int) (nullable, ok bool) {
	return true, true
}

func TestPlanTimeoutConfigAndDefault(t *testing.T) {
	r := NewReader(testSQLiteDialect{})
	if got := r.planTimeout(); got != 60*time.Second {
		t.Fatalf("default planTimeout = %s, want 60s", got)
	}

	var p ReaderParam
	if err := json.Unmarshal([]byte(`{"planTimeout": 120}`), &p); err != nil {
		t.Fatalf("unmarshal ReaderParam: %v", err)
	}
	r.param = p
	if got := r.planTimeout(); got != 120*time.Second {
		t.Fatalf("configured planTimeout = %s, want 120s", got)
	}

	r.param.PlanTimeout = -5
	if got := r.planTimeout(); got != 60*time.Second {
		t.Fatalf("negative planTimeout should fall back to 60s, got %s", got)
	}
}

func TestSplitPlannersPropagateQueryErrorsAndLogDiagnostics(t *testing.T) {
	type plannerCase struct {
		name string
		run  func(r *Reader, ctx context.Context, db *sql.DB) ([]string, bool, error)
	}
	planners := []plannerCase{
		{
			name: "int",
			run: func(r *Reader, ctx context.Context, db *sql.DB) ([]string, bool, error) {
				return r.planIntRangeSplits(ctx, db, `"orders"`, `"id"`, `"id"`, 4)
			},
		},
		{
			name: "numeric",
			run: func(r *Reader, ctx context.Context, db *sql.DB) ([]string, bool, error) {
				return r.planNumericRangeSplits(ctx, db, `"orders"`, `"id"`, `"id"`, 4)
			},
		},
		{
			name: "time",
			run: func(r *Reader, ctx context.Context, db *sql.DB) ([]string, bool, error) {
				return r.planTimeRangeSplits(ctx, db, `"orders"`, `"dt"`, `"dt"`, columnar.TypeDate, 4)
			},
		},
		{
			name: "string",
			run: func(r *Reader, ctx context.Context, db *sql.DB) ([]string, bool, error) {
				return r.planStringRangeSplits(ctx, db, `"orders"`, `"code"`, `"code"`, 4)
			},
		},
	}

	sqlErr := errors.New("db query failed: permission denied")
	errKinds := []struct {
		name    string
		queryFn stubQueryFunc
		wantErr error
		wantMsg string
	}{
		{
			name: "timeout",
			queryFn: func(ctx context.Context, _ string) (driver.Rows, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
			wantErr: context.DeadlineExceeded,
			wantMsg: "deadline exceeded",
		},
		{
			name: "sql error",
			queryFn: func(_ context.Context, _ string) (driver.Rows, error) {
				return nil, sqlErr
			},
			wantErr: sqlErr,
			wantMsg: "permission denied",
		},
	}

	for _, pc := range planners {
		for _, ek := range errKinds {
			t.Run(pc.name+"/"+ek.name, func(t *testing.T) {
				db := sql.OpenDB(stubConnector{query: ek.queryFn})
				defer db.Close()

				lg := &captureLogger{}
				r := NewReader(testSQLiteDialect{})
				r.SetLogger(lg)
				r.param.Where = "status = 1"

				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
				defer cancel()

				_, ok, err := pc.run(r, ctx, db)
				if err == nil {
					t.Fatalf("expected error from %s planner on %s, got nil (ok=%v)", pc.name, ek.name, ok)
				}
				if !errors.Is(err, ek.wantErr) {
					t.Fatalf("expected errors.Is(%v), got %v", ek.wantErr, err)
				}
				if !lg.hasEntry("ERROR", `"orders"`, "SELECT MIN(", "WHERE status = 1", ek.wantMsg) {
					t.Fatalf("expected ERROR log with table/sql/error diagnostics, got %+v", lg.entries)
				}
			})
		}
	}

	t.Run("probeSplitPkMeta propagates timeout error", func(t *testing.T) {
		db := sql.OpenDB(stubConnector{query: func(ctx context.Context, _ string) (driver.Rows, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}})
		defer db.Close()

		lg := &captureLogger{}
		r := NewReader(testSQLiteDialect{})
		r.SetLogger(lg)

		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()

		_, _, _, err := r.probeSplitPkMeta(ctx, db, `"orders"`, `"id"`)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded, got %v", err)
		}
		if !lg.hasEntry("ERROR", `"orders"`, "WHERE 1=0") {
			t.Fatalf("expected ERROR log for probeSplitPkMeta, got %+v", lg.entries)
		}
	})

	t.Run("detectPrimaryKey fails fast on context timeout but warns on metadata error", func(t *testing.T) {
		timeoutDB := sql.OpenDB(stubConnector{query: func(ctx context.Context, _ string) (driver.Rows, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}})
		defer timeoutDB.Close()

		lg := &captureLogger{}
		r := NewReader(testSQLiteDialect{})
		r.SetLogger(lg)

		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		if _, _, err := r.detectPrimaryKey(ctx, timeoutDB, "orders"); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded from detectPrimaryKey, got %v", err)
		}
		if !lg.hasEntry("ERROR", "orders") {
			t.Fatalf("expected ERROR log on detectPrimaryKey timeout, got %+v", lg.entries)
		}

		metaErrDB := sql.OpenDB(stubConnector{query: func(_ context.Context, _ string) (driver.Rows, error) {
			return nil, errors.New("insufficient privileges")
		}})
		defer metaErrDB.Close()
		lg2 := &captureLogger{}
		r.SetLogger(lg2)
		if pk, _, err := r.detectPrimaryKey(context.Background(), metaErrDB, "orders"); err != nil || pk != "" {
			t.Fatalf("expected warn fallback for metadata error, got pk=%q err=%v", pk, err)
		}
		if !lg2.hasEntry("WARN", "orders", "insufficient privileges") {
			t.Fatalf("expected WARN log on metadata error, got %+v", lg2.entries)
		}
	})
}

func TestSplitPlannersHandleEmptyNullAndNonSplittableCleanly(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "empty.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	_, err = db.Exec(`
		CREATE TABLE t_empty (id INTEGER, num DECIMAL, dt DATE, code TEXT);
		CREATE TABLE t_nulls (id INTEGER, num DECIMAL, dt DATE, code TEXT);
		INSERT INTO t_nulls VALUES (NULL, NULL, NULL, NULL), (NULL, NULL, NULL, NULL);
		CREATE TABLE t_single (id INTEGER, num DECIMAL, dt DATE, code TEXT);
		INSERT INTO t_single VALUES (42, 42, '2026-01-01', 'only');
		CREATE TABLE t_bool (flag BOOL);
		INSERT INTO t_bool VALUES (0), (1);
	`)
	if err != nil {
		t.Fatal(err)
	}

	tables := []string{"t_empty", "t_nulls", "t_single"}
	for _, tbl := range tables {
		for _, col := range []string{"id", "num", "dt", "code"} {
			t.Run(tbl+"/"+col, func(t *testing.T) {
				lg := &captureLogger{}
				r := NewReader(testSQLiteDialect{})
				r.SetLogger(lg)
				r.db = db
				r.dbs["jdbc:sqlite:"+dbPath] = db
				r.selects = []string{r.dialect.QuoteIdent(col)}
				r.param.SplitPk = col
				r.param.Connection = ConnectionList{{JDBCURL: StringList{"jdbc:sqlite:" + dbPath}, Table: StringList{tbl}}}

				splits, err := r.Plan(4)
				if err != nil {
					t.Fatalf("Plan failed unexpectedly: %v", err)
				}
				if len(splits) != 1 {
					t.Fatalf("got %d splits, want 1", len(splits))
				}
				if !lg.hasEntry("INFO", tbl) {
					t.Fatalf("expected INFO log explaining single-split fallback, got %+v", lg.entries)
				}
			})
		}
	}

	t.Run("sql.ErrNoRows treated as empty table across planners", func(t *testing.T) {
		noRowsDB := sql.OpenDB(stubConnector{query: func(_ context.Context, _ string) (driver.Rows, error) {
			return &stubRows{cols: []string{"mn", "mx"}}, nil
		}})
		defer noRowsDB.Close()

		r := NewReader(testSQLiteDialect{})
		if _, ok, err := r.planIntRangeSplits(context.Background(), noRowsDB, `"t"`, `"id"`, `"id"`, 4); err != nil || ok {
			t.Fatalf("int: got ok=%v err=%v, want false, nil", ok, err)
		}
		if _, ok, err := r.planNumericRangeSplits(context.Background(), noRowsDB, `"t"`, `"id"`, `"id"`, 4); err != nil || ok {
			t.Fatalf("numeric: got ok=%v err=%v, want false, nil", ok, err)
		}
		if _, ok, err := r.planTimeRangeSplits(context.Background(), noRowsDB, `"t"`, `"dt"`, `"dt"`, columnar.TypeDate, 4); err != nil || ok {
			t.Fatalf("time: got ok=%v err=%v, want false, nil", ok, err)
		}
		if _, ok, err := r.planStringRangeSplits(context.Background(), noRowsDB, `"t"`, `"code"`, `"code"`, 4); err != nil || ok {
			t.Fatalf("string: got ok=%v err=%v, want false, nil", ok, err)
		}
	})

	t.Run("unsupported column type warns and falls back without MIN/MAX", func(t *testing.T) {
		lg := &captureLogger{}
		r := NewReader(testSQLiteDialect{})
		r.SetLogger(lg)
		queries, ok, err := r.planSplitsForTable(context.Background(), db, `"t_bool"`, `"flag"`, "flag", false, 4)
		if err != nil || ok || len(queries) != 0 {
			t.Fatalf("got queries=%v ok=%v err=%v, want nil, false, nil", queries, ok, err)
		}
		if !lg.hasEntry("WARN", "unsupported type=bool") {
			t.Fatalf("expected WARN log for unsupported type, got %+v", lg.entries)
		}
	})
}

func TestPlanPerTableTimeoutBudgetAndFailFast(t *testing.T) {
	t.Run("each table gets its own timeout budget", func(t *testing.T) {
		var mu sync.Mutex
		var minMaxDeadlines []time.Time
		db := sql.OpenDB(stubConnector{query: func(ctx context.Context, query string) (driver.Rows, error) {
			if strings.Contains(query, "WHERE 1=0") {
				return &stubRows{cols: []string{"id"}, colTypes: []string{"BIGINT"}}, nil
			}
			if strings.Contains(query, "MIN(") {
				dl, ok := ctx.Deadline()
				if !ok {
					t.Error("expected deadline on MIN/MAX query context")
				}
				// Simulate the first table consuming part of its budget.
				if strings.Contains(query, `"t1"`) {
					time.Sleep(40 * time.Millisecond)
				}
				mu.Lock()
				minMaxDeadlines = append(minMaxDeadlines, dl)
				mu.Unlock()
				return &stubRows{
					cols: []string{"mn", "mx"},
					data: [][]driver.Value{{int64(1), int64(100)}},
				}, nil
			}
			return &stubRows{}, nil
		}})
		defer db.Close()

		r := NewReader(testSQLiteDialect{})
		r.dbs["jdbc:sqlite:stub"] = db
		r.selects = []string{`"id"`}
		r.param = ReaderParam{
			SplitPk:    "id",
			Connection: ConnectionList{{JDBCURL: StringList{"jdbc:sqlite:stub"}, Table: StringList{"t1", "t2"}}},
		}
		r.planTimeoutOverride = 2 * time.Second

		splits, err := r.Plan(4)
		if err != nil {
			t.Fatalf("Plan failed: %v", err)
		}
		if len(splits) < 4 {
			t.Fatalf("expected splits for both tables, got %d", len(splits))
		}
		if len(minMaxDeadlines) != 2 {
			t.Fatalf("expected 2 MIN/MAX deadlines, got %d", len(minMaxDeadlines))
		}
		diff := minMaxDeadlines[1].Sub(minMaxDeadlines[0])
		if diff < 30*time.Millisecond {
			t.Fatalf("expected table 2 to receive a fresh deadline after table 1 took 40ms, got diff=%s", diff)
		}
	})

	t.Run("Plan fails fast when MIN/MAX exceeds planTimeout", func(t *testing.T) {
		db := sql.OpenDB(stubConnector{query: func(ctx context.Context, query string) (driver.Rows, error) {
			if strings.Contains(query, "WHERE 1=0") {
				return &stubRows{cols: []string{"id"}, colTypes: []string{"BIGINT"}}, nil
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}})
		defer db.Close()

		lg := &captureLogger{}
		r := NewReader(testSQLiteDialect{})
		r.SetLogger(lg)
		r.dbs["jdbc:sqlite:stub"] = db
		r.selects = []string{`"id"`}
		r.param = ReaderParam{
			SplitPk:    "id",
			Connection: ConnectionList{{JDBCURL: StringList{"jdbc:sqlite:stub"}, Table: StringList{"big_tbl"}}},
		}
		r.planTimeoutOverride = 30 * time.Millisecond

		_, err := r.Plan(4)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded from Plan(), got %v", err)
		}
		if !lg.hasEntry("ERROR", `"big_tbl"`, "SELECT MIN(") {
			t.Fatalf("expected ERROR log from Plan() timeout, got %+v", lg.entries)
		}
	})
}
