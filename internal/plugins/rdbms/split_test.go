package rdbms_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"

	_ "modernc.org/sqlite"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/plugins/rdbms"
	"github.com/wgzhao/addax/internal/plugins/sqlite"
)

type rowCollector struct {
	pool *columnar.BoundedPool
	rows int
}

func (c *rowCollector) Send(_ context.Context, b *columnar.Batch) error {
	c.rows += b.NumRows
	c.pool.Release(b)
	return nil
}

func TestSplitPkStringDateSkewAndMultiDB(t *testing.T) {
	dir := t.TempDir()
	db1Path := filepath.Join(dir, "db1.sqlite")
	db2Path := filepath.Join(dir, "db2.sqlite")

	// Seed db1 with string keys, date keys, skewed int keys, and NULLs.
	db1, err := sql.Open("sqlite", db1Path)
	if err != nil {
		t.Fatal(err)
	}
	defer db1.Close()
	_, err = db1.Exec(`
		CREATE TABLE items (id INTEGER, code TEXT, dt DATE, val TEXT);
		INSERT INTO items VALUES
			(1, 'a01', '2026-01-01', 'v1'),
			(2, 'a02', '2026-01-03', 'v2'),
			(3, 'b01', '2026-01-05', 'v3'),
			(4, 'b02', '2026-01-07', 'v4'),
			(5, 'c01', '2026-01-09', 'v5'),
			(6, 'c02', '2026-01-11', 'v6'),
			(1000000, 'd01', '2026-01-13', 'v7'),
			(NULL, NULL, NULL, 'v_null');
	`)
	if err != nil {
		t.Fatal(err)
	}

	// Seed db2 for multi-DB concurrent read test.
	db2, err := sql.Open("sqlite", db2Path)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	_, err = db2.Exec(`
		CREATE TABLE items (id INTEGER, code TEXT, dt DATE, val TEXT);
		INSERT INTO items VALUES (10, 'x01', '2026-02-01', 'db2_v1'), (11, 'x02', '2026-02-02', 'db2_v2');
	`)
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name      string
		param     map[string]any
		wantRows  int
		minSplits int
	}{
		{
			name: "string splitPk",
			param: map[string]any{
				"column":           []string{"id", "code", "dt", "val"},
				"splitPk":          "code",
				"splitsPerChannel": 2,
				"connection":       []map[string]any{{"jdbcUrl": []string{"jdbc:sqlite:" + db1Path}, "table": []string{"items"}}},
			},
			wantRows:  8,
			minSplits: 4,
		},
		{
			name: "date splitPk",
			param: map[string]any{
				"column":           []string{"id", "code", "dt", "val"},
				"splitPk":          "dt",
				"splitsPerChannel": 2,
				"connection":       []map[string]any{{"jdbcUrl": []string{"jdbc:sqlite:" + db1Path}, "table": []string{"items"}}},
			},
			wantRows:  8,
			minSplits: 3,
		},
		{
			name: "deprecated sample splitMode falls back to int range",
			param: map[string]any{
				"column":           []string{"id", "code", "dt", "val"},
				"splitPk":          "id",
				"splitMode":        "sample",
				"splitsPerChannel": 2,
				"connection":       []map[string]any{{"jdbcUrl": []string{"jdbc:sqlite:" + db1Path}, "table": []string{"items"}}},
			},
			wantRows:  8,
			minSplits: 3,
		},
		{
			name: "multi-DB concurrent read",
			param: map[string]any{
				"column": []string{"id", "code", "dt", "val"},
				"connection": []map[string]any{
					{"jdbcUrl": []string{"jdbc:sqlite:" + db1Path, "jdbc:sqlite:" + db2Path}, "table": []string{"items"}},
				},
			},
			wantRows:  10,
			minSplits: 2,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, _ := json.Marshal(tc.param)
			r := rdbms.NewReader(&sqlite.Dialect{})
			if err := r.Init(raw); err != nil {
				t.Fatalf("Init: %v", err)
			}
			defer r.Close()

			splits, err := r.Plan(2)
			if err != nil {
				t.Fatalf("Plan: %v", err)
			}
			if len(splits) < tc.minSplits {
				t.Fatalf("got %d splits, want >= %d", len(splits), tc.minSplits)
			}
			pool := columnar.NewBoundedPool(r.Schema(), 4, 16)
			col := &rowCollector{pool: pool}
			for _, sp := range splits {
				if err := r.ReadSplit(context.Background(), sp, pool, col); err != nil {
					t.Fatalf("ReadSplit %s: %v", sp.ID, err)
				}
			}
			if col.rows != tc.wantRows {
				t.Fatalf("total rows = %d, want %d (splits=%d)", col.rows, tc.wantRows, len(splits))
			}
			_ = fmt.Sprintf("verified %s: %d splits, %d rows", tc.name, len(splits), col.rows)
		})
	}
}

func TestAutoPkDetectionAndSplitting(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "autopk.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// 1. Single integer PK table.
	// 2. Composite PK table (should NOT split on composite PK).
	// 3. Text PK + integer UNIQUE index (should prefer integer UNIQUE key).
	// 4. Second table with different PK name (order_id) for multi-table autoPk.
	stmts := []string{
		`CREATE TABLE t_single_pk (id INTEGER PRIMARY KEY, name TEXT)`,
		`CREATE TABLE t_comp_pk (a INTEGER, b INTEGER, val TEXT, PRIMARY KEY (a, b))`,
		`CREATE TABLE t_multi_cand (uuid TEXT PRIMARY KEY, seq_no INTEGER UNIQUE, note TEXT)`,
		`CREATE TABLE t_orders (order_id INTEGER PRIMARY KEY, name TEXT)`,
	}
	for _, s := range stmts {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("exec %q: %v", s, err)
		}
	}
	for i := 1; i <= 20; i++ {
		if _, err := db.Exec(`INSERT INTO t_single_pk VALUES (?, ?)`, i, fmt.Sprintf("u%d", i)); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO t_comp_pk VALUES (?, ?, ?)`, i, i*10, "v"); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO t_multi_cand VALUES (?, ?, ?)`, fmt.Sprintf("uuid-%03d", i), i*100, "n"); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO t_orders VALUES (?, ?)`, i+1000, fmt.Sprintf("o%d", i)); err != nil {
			t.Fatal(err)
		}
	}

	runCase := func(t *testing.T, param map[string]any, wantRows, minSplits, maxSplits int) string {
		t.Helper()
		raw, _ := json.Marshal(param)
		r := rdbms.NewReader(&sqlite.Dialect{})
		if err := r.Init(raw); err != nil {
			t.Fatalf("Init: %v", err)
		}
		defer r.Close()
		splits, err := r.Plan(4)
		if err != nil {
			t.Fatalf("Plan: %v", err)
		}
		if len(splits) < minSplits || (maxSplits > 0 && len(splits) > maxSplits) {
			t.Fatalf("got %d splits, want [%d, %d]", len(splits), minSplits, maxSplits)
		}
		pool := columnar.NewBoundedPool(r.Schema(), 4, 16)
		col := &rowCollector{pool: pool}
		for _, sp := range splits {
			if err := r.ReadSplit(context.Background(), sp, pool, col); err != nil {
				t.Fatalf("ReadSplit %s: %v", sp.ID, err)
			}
		}
		if col.rows != wantRows {
			t.Fatalf("rows = %d, want %d", col.rows, wantRows)
		}
		return string(splits[0].Payload)
	}

	t.Run("autoPk stringified true works", func(t *testing.T) {
		// concurrency=4, default splitsPerChannel=1 => 4*1=4 splits (no IS NULL for PK).
		p := runCase(t, map[string]any{
			"column":     []string{"id", "name"},
			"autoPk":     "true",
			"connection": []map[string]any{{"jdbcUrl": []string{"jdbc:sqlite:" + dbPath}, "table": []string{"t_single_pk"}}},
		}, 20, 4, 4)
		if !containsStr(p, `WHERE \"id\"`) {
			t.Fatalf("expected split query to use id, got %s", p)
		}
	})

	t.Run("autoPk single integer PK omits IS NULL split", func(t *testing.T) {
		// concurrency=4, default splitsPerChannel=1 => 4*1=4 splits (no IS NULL for PK).
		p := runCase(t, map[string]any{
			"column":     []string{"id", "name"},
			"autoPk":     true,
			"connection": []map[string]any{{"jdbcUrl": []string{"jdbc:sqlite:" + dbPath}, "table": []string{"t_single_pk"}}},
		}, 20, 4, 4)
		if !containsStr(p, `WHERE \"id\"`) {
			t.Fatalf("expected split query to use id, got %s", p)
		}
	})

	t.Run("autoPk skips composite PK", func(t *testing.T) {
		runCase(t, map[string]any{
			"column":     []string{"a", "b", "val"},
			"autoPk":     true,
			"connection": []map[string]any{{"jdbcUrl": []string{"jdbc:sqlite:" + dbPath}, "table": []string{"t_comp_pk"}}},
		}, 20, 1, 1)
	})

	t.Run("autoKey alias prefers numeric unique over text PK", func(t *testing.T) {
		p := runCase(t, map[string]any{
			"column":     []string{"uuid", "seq_no", "note"},
			"autoKey":    true,
			"connection": []map[string]any{{"jdbcUrl": []string{"jdbc:sqlite:" + dbPath}, "table": []string{"t_multi_cand"}}},
		}, 20, 4, 0)
		if !containsStr(p, `WHERE \"seq_no\"`) {
			t.Fatalf("expected numeric unique key seq_no to be chosen, got %s", p)
		}
	})

	t.Run("autoPk per-table in multi-table job", func(t *testing.T) {
		// 2 tables with concurrency=4 => ceil(4/2)=2 splits per table => 4 splits total.
		runCase(t, map[string]any{
			"column":     []string{"*"},
			"autoPk":     true,
			"connection": []map[string]any{{"jdbcUrl": []string{"jdbc:sqlite:" + dbPath}, "table": []string{"t_single_pk", "t_orders"}}},
		}, 40, 4, 4)
	})
}

func TestSplitPkNumericMappedAsString(t *testing.T) {
	// Mimics Oracle/PostgreSQL/MySQL dialects that map NUMBER/NUMERIC/DECIMAL/UNSIGNED BIGINT
	// to columnar.TypeString for precision preservation.
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "numstr.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	stmts := []string{
		`CREATE TABLE ora_clob (id NUMBER PRIMARY KEY, name TEXT, payload TEXT)`,
		`CREATE TABLE dec_frac (id DECIMAL PRIMARY KEY, name TEXT)`,
	}
	for _, s := range stmts {
		if _, err := db.Exec(s); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 20; i++ {
		if _, err := db.Exec(`INSERT INTO ora_clob VALUES (?, ?, ?)`, i, fmt.Sprintf("n%d", i), "clob"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(`INSERT INTO dec_frac VALUES (1.5, 'a'), (2.5, 'b'), (3.5, 'c')`); err != nil {
		t.Fatal(err)
	}

	d := &oracleNumberLikeDialect{}
	raw, _ := json.Marshal(map[string]any{
		"column":     []string{"id", "name", "payload"},
		"autoPk":     true,
		"where":      "1=1",
		"connection": []map[string]any{{"jdbcUrl": []string{"jdbc:sqlite:" + dbPath}, "table": []string{"ora_clob"}}},
	})
	r := rdbms.NewReader(d)
	if err := r.Init(raw); err != nil {
		t.Fatalf("Init: %v", err)
	}
	defer r.Close()
	splits, err := r.Plan(5)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if len(splits) != 5 {
		t.Fatalf("got %d splits, want 5", len(splits))
	}
	for _, sp := range splits {
		if containsStr(string(sp.Payload), `\"id\" >= '`) || containsStr(string(sp.Payload), `\"id\" < '`) {
			t.Fatalf("numeric column must NOT use quoted string boundaries: %s", string(sp.Payload))
		}
	}
	pool := columnar.NewBoundedPool(r.Schema(), 4, 16)
	col := &rowCollector{pool: pool}
	for _, sp := range splits {
		if err := r.ReadSplit(context.Background(), sp, pool, col); err != nil {
			t.Fatalf("ReadSplit %s: %v", sp.ID, err)
		}
	}
	if col.rows != 20 {
		t.Fatalf("ora_clob rows = %d, want 20", col.rows)
	}

	// Fractional DECIMAL falls back to single split rather than emitting invalid string boundaries.
	rawDec, _ := json.Marshal(map[string]any{
		"column":     []string{"id", "name"},
		"splitPk":    "id",
		"connection": []map[string]any{{"jdbcUrl": []string{"jdbc:sqlite:" + dbPath}, "table": []string{"dec_frac"}}},
	})
	rDec := rdbms.NewReader(d)
	if err := rDec.Init(rawDec); err != nil {
		t.Fatalf("Init dec_frac: %v", err)
	}
	defer rDec.Close()
	decSplits, err := rDec.Plan(4)
	if err != nil {
		t.Fatalf("Plan dec_frac: %v", err)
	}
	if len(decSplits) != 1 {
		t.Fatalf("fractional DECIMAL should fall back to 1 split, got %d: %s", len(decSplits), string(decSplits[0].Payload))
	}
}

type oracleNumberLikeDialect struct {
	sqlite.Dialect
}

func (d *oracleNumberLikeDialect) MapSQLType(dbType string) columnar.DataType {
	switch dbType {
	case "NUMBER", "DECIMAL", "NUMERIC":
		return columnar.TypeString
	default:
		return d.Dialect.MapSQLType(dbType)
	}
}

func containsStr(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && indexStr(s, sub) >= 0)
}

func indexStr(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
