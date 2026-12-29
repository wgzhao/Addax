package rdbms

import (
	"context"
	"database/sql"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	_ "modernc.org/sqlite"
)

func assertStrictlyIncreasingInRange(t *testing.T, minStr, maxStr string, points []string) {
	t.Helper()
	prev := minStr
	for _, cur := range points {
		if cur <= prev {
			t.Fatalf("expected split point %q to be strictly greater than %q", cur, prev)
		}
		if cur >= maxStr {
			t.Fatalf("expected split point %q to be strictly less than %q", cur, maxStr)
		}
		prev = cur
	}
}

func TestCalculateStringSplitPoints(t *testing.T) {
	t.Run("first char diff by one numeric preserves leading zeros", func(t *testing.T) {
		minStr, maxStr := "00000001", "19999999"
		points := calculateStringSplitPoints(minStr, maxStr, 39)
		if len(points) != 39 {
			t.Fatalf("got %d points, want 39", len(points))
		}
		assertStrictlyIncreasingInRange(t, minStr, maxStr, points)
		for _, p := range points {
			if len(p) != 8 {
				t.Fatalf("point %q length = %d, want 8", p, len(p))
			}
		}
	})

	t.Run("first char diff by one general strings", func(t *testing.T) {
		minStr, maxStr := "0abc123", "1xyz789"
		points := calculateStringSplitPoints(minStr, maxStr, 39)
		if len(points) != 39 {
			t.Fatalf("got %d points, want 39", len(points))
		}
		assertStrictlyIncreasingInRange(t, minStr, maxStr, points)
	})

	t.Run("first char diff smaller than split count", func(t *testing.T) {
		minStr, maxStr := "0a", "9z"
		points := calculateStringSplitPoints(minStr, maxStr, 39)
		if len(points) != 39 {
			t.Fatalf("got %d points, want 39", len(points))
		}
		assertStrictlyIncreasingInRange(t, minStr, maxStr, points)
	})

	t.Run("equal length numeric with prefix preserves leading zeros", func(t *testing.T) {
		minStr, maxStr := "ORD_0001", "ORD_1000"
		points := calculateStringSplitPoints(minStr, maxStr, 9)
		if len(points) != 9 {
			t.Fatalf("got %d points, want 9", len(points))
		}
		assertStrictlyIncreasingInRange(t, minStr, maxStr, points)
		if points[0] != "ORD_0100" || points[8] != "ORD_0900" {
			t.Fatalf("got boundary points (%q, %q), want (ORD_0100, ORD_0900)", points[0], points[8])
		}
	})

	t.Run("small numeric range caps at available interior values", func(t *testing.T) {
		points := calculateStringSplitPoints("000", "005", 39)
		want := []string{"001", "002", "003", "004"}
		if !reflect.DeepEqual(points, want) {
			t.Fatalf("got %v, want %v", points, want)
		}
		assertStrictlyIncreasingInRange(t, "000", "005", points)
	})

	t.Run("adjacent numeric strings return nil", func(t *testing.T) {
		if points := calculateStringSplitPoints("000", "001", 39); len(points) != 0 {
			t.Fatalf("expected empty points, got %v", points)
		}
	})

	t.Run("strict prefix strings", func(t *testing.T) {
		points := calculateStringSplitPoints("abc", "abc0000", 5)
		want := []string{"abc0", "abc00", "abc000"}
		if !reflect.DeepEqual(points, want) {
			t.Fatalf("got %v, want %v", points, want)
		}
		assertStrictlyIncreasingInRange(t, "abc", "abc0000", points)
	})

	t.Run("uuid strings with hyphens", func(t *testing.T) {
		minStr := "00000000-0000-0000-0000-000000000000"
		maxStr := "1fffffff-ffff-ffff-ffff-ffffffffffff"
		points := calculateStringSplitPoints(minStr, maxStr, 39)
		if len(points) != 39 {
			t.Fatalf("got %d points, want 39", len(points))
		}
		assertStrictlyIncreasingInRange(t, minStr, maxStr, points)
	})

	t.Run("short strings extend window instead of duplicating", func(t *testing.T) {
		points := calculateStringSplitPoints("a", "c", 39)
		if len(points) != 39 {
			t.Fatalf("got %d points, want 39", len(points))
		}
		assertStrictlyIncreasingInRange(t, "a", "c", points)
	})

	t.Run("unicode strings produce valid strictly increasing utf8", func(t *testing.T) {
		minStr, maxStr := "订单_0001", "订单_0100"
		points := calculateStringSplitPoints(minStr, maxStr, 9)
		if len(points) != 9 {
			t.Fatalf("got %d points, want 9", len(points))
		}
		assertStrictlyIncreasingInRange(t, minStr, maxStr, points)

		minCJK, maxCJK := "一", "十"
		cjkPoints := calculateStringSplitPoints(minCJK, maxCJK, 8)
		if len(cjkPoints) != 8 {
			t.Fatalf("got %d CJK points, want 8", len(cjkPoints))
		}
		assertStrictlyIncreasingInRange(t, minCJK, maxCJK, cjkPoints)
	})

	t.Run("long strings exceeding window cap", func(t *testing.T) {
		minStr := "0" + strings.Repeat("a", 80)
		maxStr := "1" + strings.Repeat("z", 80)
		points := calculateStringSplitPoints(minStr, maxStr, 15)
		if len(points) != 15 {
			t.Fatalf("got %d points, want 15", len(points))
		}
		assertStrictlyIncreasingInRange(t, minStr, maxStr, points)
	})

	t.Run("degenerate inputs return nil", func(t *testing.T) {
		cases := []struct {
			minStr, maxStr string
			n              int
		}{
			{"abc", "abc", 10},
			{"xyz", "abc", 10},
			{"abc", "xyz", 0},
			{"abc", "xyz", -1},
			{"a", "a0", 5},
		}
		for _, tc := range cases {
			if pts := calculateStringSplitPoints(tc.minStr, tc.maxStr, tc.n); len(pts) != 0 {
				t.Fatalf("expected nil for (%q, %q, %d), got %v", tc.minStr, tc.maxStr, tc.n, pts)
			}
		}
	})
}

type fakeNamedDialect struct {
	testSQLiteDialect
	name string
}

func (d fakeNamedDialect) Name() string { return d.name }

func TestPlanStringRangeSplitsSQLiteEndToEndAndMySQLBackslash(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "str_split.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	_, err = db.Exec(`CREATE TABLE orders (code TEXT, val INTEGER);`)
	if err != nil {
		t.Fatal(err)
	}
	inserted := []string{
		"00000001", "00000002", "00000500", "01234567",
		"09999999", "10000000", "12345678", "19999999",
		"O'Brien_1", "O'Brien_9",
	}
	for i, code := range inserted {
		if _, err := db.Exec(`INSERT INTO orders VALUES (?, ?)`, code, i); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(`INSERT INTO orders VALUES (NULL, 999)`); err != nil {
		t.Fatal(err)
	}

	r := NewReader(testSQLiteDialect{})
	queries, ok, err := r.planSplitsForTable(context.Background(), db, `"orders"`, `"code", "val"`, "code", false, 8)
	if err != nil {
		t.Fatalf("planSplitsForTable: %v", err)
	}
	if !ok {
		t.Fatal("expected ok=true for string splitPk")
	}
	// 8 range splits + 1 IS NULL split.
	if len(queries) != 9 {
		t.Fatalf("got %d queries, want 9: %v", len(queries), queries)
	}

	seen := make(map[int]int)
	total := 0
	for _, q := range queries {
		rows, err := db.Query(q)
		if err != nil {
			t.Fatalf("query %s failed: %v", q, err)
		}
		for rows.Next() {
			var code sql.NullString
			var val int
			if err := rows.Scan(&code, &val); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			seen[val]++
			total++
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		rows.Close()
	}
	if total != len(inserted)+1 {
		t.Fatalf("total rows = %d, want %d (seen=%v)", total, len(inserted)+1, seen)
	}
	for val, count := range seen {
		if count != 1 {
			t.Fatalf("row val=%d appeared %d times, want 1", val, count)
		}
	}

	// Verify MySQL falls back to single split when a boundary contains backslash.
	_, err = db.Exec(`CREATE TABLE win_paths (p TEXT); INSERT INTO win_paths VALUES ('C:\data\0001'), ('C:\data\9999');`)
	if err != nil {
		t.Fatal(err)
	}
	rMySQL := NewReader(fakeNamedDialect{name: "mysql"})
	_, ok, err = rMySQL.planStringRangeSplits(context.Background(), db, `"win_paths"`, `"p"`, `"p"`, 4)
	if err != nil {
		t.Fatalf("mysql planStringRangeSplits err: %v", err)
	}
	if ok {
		t.Fatal("expected MySQL backslash boundary to fall back to single split")
	}

	// Verify single quote in prefix is properly escaped for SQLite.
	_, err = db.Exec(`CREATE TABLE quotes (k TEXT); INSERT INTO quotes VALUES ('O''Brien_001'), ('O''Brien_050'), ('O''Brien_100');`)
	if err != nil {
		t.Fatal(err)
	}
	qList, ok, err := r.planStringRangeSplits(context.Background(), db, `"quotes"`, `"k"`, `"k"`, 4)
	if err != nil {
		t.Fatalf("quotes planStringRangeSplits err: %v", err)
	}
	if !ok || len(qList) != 4 {
		t.Fatalf("expected 4 quoted splits, got ok=%v len=%d", ok, len(qList))
	}
	quoteRows := 0
	for _, q := range qList {
		rows, err := db.Query(q)
		if err != nil {
			t.Fatalf("quoted query %s failed: %v", q, err)
		}
		for rows.Next() {
			var k string
			if err := rows.Scan(&k); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			quoteRows++
		}
		rows.Close()
	}
	if quoteRows != 3 {
		t.Fatalf("got %d quote rows, want 3", quoteRows)
	}
}
