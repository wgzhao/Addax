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
			minSplits: 3,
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
			name: "skewed integer sample splitMode",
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
