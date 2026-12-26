package sqlite

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/plugins/rdbms"
	"github.com/wgzhao/addax/internal/spi"
)

func TestRegistration(t *testing.T) {
	if _, err := spi.NewReader("sqlitereader"); err != nil {
		t.Fatalf("sqlitereader not registered: %v", err)
	}
	if _, err := spi.NewWriter("sqlitewriter"); err != nil {
		t.Fatalf("sqlitewriter not registered: %v", err)
	}
}

func TestBuildDSN(t *testing.T) {
	d := &Dialect{}

	tests := []struct {
		name string
		jdbc string
		want string
	}{
		{
			name: "memory",
			jdbc: "jdbc:sqlite::memory:",
			want: ":memory:",
		},
		{
			name: "absolute path",
			jdbc: "jdbc:sqlite:/tmp/test.db",
			want: "/tmp/test.db?_pragma=busy_timeout(30000)",
		},
		{
			name: "file uri with query",
			jdbc: "jdbc:sqlite:file:/tmp/test.db?mode=ro",
			want: "file:/tmp/test.db?mode=ro&_pragma=busy_timeout(30000)",
		},
		{
			name: "sqlite scheme",
			jdbc: "sqlite:///tmp/test.db",
			want: "/tmp/test.db?_pragma=busy_timeout(30000)",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := d.BuildDSN(tc.jdbc, "", "")
			if err != nil {
				t.Fatalf("BuildDSN failed: %v", err)
			}
			if got != tc.want {
				t.Errorf("got %q, want %q", got, tc.want)
			}
		})
	}

	if _, err := d.BuildDSN("", "", ""); err == nil {
		t.Error("expected error for empty jdbcUrl")
	}
}

func TestBuildInsertSQL(t *testing.T) {
	d := &Dialect{}

	ins, err := d.BuildInsertSQL("users", []string{"id", "name"}, 2, rdbms.WriteMode{Kind: rdbms.WriteModeInsert})
	if err != nil {
		t.Fatalf("insert failed: %v", err)
	}
	if want := `INSERT INTO "users" ("id", "name") VALUES (?,?),(?,?)`; ins != want {
		t.Errorf("got %q, want %q", ins, want)
	}

	rep, err := d.BuildInsertSQL("users", []string{"id", "name"}, 1, rdbms.WriteMode{Kind: rdbms.WriteModeReplace})
	if err != nil {
		t.Fatalf("replace failed: %v", err)
	}
	if want := `INSERT OR REPLACE INTO "users" ("id", "name") VALUES (?,?)`; rep != want {
		t.Errorf("got %q, want %q", rep, want)
	}

	ups, err := d.BuildInsertSQL("users", []string{"id", "name"}, 1, rdbms.WriteMode{
		Kind:       rdbms.WriteModeUpdate,
		UpdateKeys: []string{"id"},
	})
	if err != nil {
		t.Fatalf("update failed: %v", err)
	}
	if want := `INSERT INTO "users" ("id", "name") VALUES (?,?) ON CONFLICT ("id") DO UPDATE SET "name"=excluded."name"`; ups != want {
		t.Errorf("got %q, want %q", ups, want)
	}
}

type sliceSink struct {
	pool    *columnar.BoundedPool
	batches []*columnar.Batch
}

func (s *sliceSink) Send(_ context.Context, batch *columnar.Batch) error {
	s.batches = append(s.batches, batch)
	return nil
}

// TestSQLiteRoundtrip exercises the full sqlitereader -> sqlitewriter pipeline
// against real SQLite files, covering splitPk range planning, NULLs, integers,
// floats, booleans, UTF-8 text, blobs, dates/timestamps, decimals, and upsert.
func TestSQLiteRoundtrip(t *testing.T) {
	tmpDir := t.TempDir()
	srcPath := filepath.Join(tmpDir, "src.db")
	dstPath := filepath.Join(tmpDir, "dst.db")

	srcDB, err := sql.Open("sqlite", srcPath)
	if err != nil {
		t.Fatalf("open src db: %v", err)
	}
	defer srcDB.Close()

	dstDB, err := sql.Open("sqlite", dstPath)
	if err != nil {
		t.Fatalf("open dst db: %v", err)
	}
	defer dstDB.Close()

	ddl := `CREATE TABLE %s (
		id INTEGER PRIMARY KEY,
		c_int INTEGER,
		c_real REAL,
		c_text TEXT,
		c_blob BLOB,
		c_bool BOOLEAN,
		c_date DATE,
		c_ts DATETIME,
		c_dec DECIMAL(12,3)
	)`
	if _, err := srcDB.Exec(strings.Replace(ddl, "%s", "src", 1)); err != nil {
		t.Fatalf("create src table: %v", err)
	}
	if _, err := dstDB.Exec(strings.Replace(ddl, "%s", "dst", 1)); err != nil {
		t.Fatalf("create dst table: %v", err)
	}

	const totalRows = 120
	for i := 1; i <= totalRows; i++ {
		var cInt any = i * 10
		var cText any = "hello-世界"
		var cBlob any = []byte{0x00, 0x01, 0xFF, byte(i)}
		if i%10 == 0 {
			cInt = nil
			cText = nil
			cBlob = nil
		}
		_, err := srcDB.Exec(
			`INSERT INTO src (id, c_int, c_real, c_text, c_blob, c_bool, c_date, c_ts, c_dec) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			i, cInt, float64(i)*0.25, cText, cBlob, i%2 == 1, "2026-01-02", "2026-01-02 03:04:05.123", "12345.678",
		)
		if err != nil {
			t.Fatalf("seed row %d: %v", i, err)
		}
	}

	reader, err := spi.NewReader("sqlitereader")
	if err != nil {
		t.Fatalf("new reader: %v", err)
	}
	defer reader.Close()

	readerParam, _ := json.Marshal(map[string]any{
		"column":  []string{"*"},
		"splitPk": "id",
		"connection": map[string]any{
			"table":   []string{"src"},
			"jdbcUrl": "jdbc:sqlite:" + srcPath,
		},
	})
	if err := reader.Init(readerParam); err != nil {
		t.Fatalf("reader init: %v", err)
	}

	splits, err := reader.Plan(2)
	if err != nil {
		t.Fatalf("reader plan: %v", err)
	}
	if len(splits) <= 1 {
		t.Fatalf("expected multiple splits for splitPk=id with concurrency=2, got %d", len(splits))
	}

	writer, err := spi.NewWriter("sqlitewriter")
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}
	defer writer.Close()

	writerParam, _ := json.Marshal(map[string]any{
		"writeMode": "insert",
		"column":    []string{"*"},
		"batchSize": 32,
		"connection": map[string]any{
			"table":   []string{"dst"},
			"jdbcUrl": "jdbc:sqlite:" + dstPath,
		},
	})
	if err := writer.Init(writerParam, "test-job"); err != nil {
		t.Fatalf("writer init: %v", err)
	}

	ctx := context.Background()
	if err := writer.Prepare(ctx, reader.Schema()); err != nil {
		t.Fatalf("writer prepare: %v", err)
	}

	pool := columnar.NewBoundedPool(reader.Schema(), 25, 16)
	splitIDs := make([]string, 0, len(splits))
	for _, sp := range splits {
		sink := &sliceSink{pool: pool}
		if err := reader.ReadSplit(ctx, sp, pool, sink); err != nil {
			t.Fatalf("read split %s: %v", sp.ID, err)
		}
		sw, err := writer.OpenSplit(ctx, sp.ID)
		if err != nil {
			t.Fatalf("open split %s: %v", sp.ID, err)
		}
		for _, b := range sink.batches {
			if err := sw.WriteBatch(ctx, b); err != nil {
				t.Fatalf("write batch %s: %v", sp.ID, err)
			}
			pool.Release(b)
		}
		if err := sw.Commit(ctx); err != nil {
			t.Fatalf("commit split %s: %v", sp.ID, err)
		}
		splitIDs = append(splitIDs, sp.ID)
	}
	if err := writer.CommitJob(ctx, splitIDs); err != nil {
		t.Fatalf("commit job: %v", err)
	}

	var count int
	if err := dstDB.QueryRow("SELECT COUNT(*) FROM dst").Scan(&count); err != nil {
		t.Fatalf("count dst: %v", err)
	}
	if count != totalRows {
		t.Fatalf("dst row count = %d, want %d", count, totalRows)
	}

	// Verify row 1 (non-null) and row 10 (nulls) values.
	var (
		cInt  sql.NullInt64
		cReal float64
		cText sql.NullString
		cBlob []byte
		cBool bool
		cDate time.Time
		cTs   time.Time
		cDec  string
	)
	if err := dstDB.QueryRow("SELECT c_int, c_real, c_text, c_blob, c_bool, c_date, c_ts, CAST(c_dec AS TEXT) FROM dst WHERE id = 1").
		Scan(&cInt, &cReal, &cText, &cBlob, &cBool, &cDate, &cTs, &cDec); err != nil {
		t.Fatalf("query row 1: %v", err)
	}
	if !cInt.Valid || cInt.Int64 != 10 {
		t.Errorf("row 1 c_int = %+v, want 10", cInt)
	}
	if cReal != 0.25 {
		t.Errorf("row 1 c_real = %v, want 0.25", cReal)
	}
	if !cText.Valid || cText.String != "hello-世界" {
		t.Errorf("row 1 c_text = %+v, want hello-世界", cText)
	}
	if !bytes.Equal(cBlob, []byte{0x00, 0x01, 0xFF, 0x01}) {
		t.Errorf("row 1 c_blob = %x, want 0001ff01", cBlob)
	}
	if !cBool {
		t.Error("row 1 c_bool = false, want true")
	}
	if cDate.UTC().Format("2006-01-02") != "2026-01-02" {
		t.Errorf("row 1 c_date = %v, want 2026-01-02", cDate)
	}
	if cTs.UTC().Format("2006-01-02 15:04:05.000") != "2026-01-02 03:04:05.123" {
		t.Errorf("row 1 c_ts = %v, want 2026-01-02 03:04:05.123", cTs)
	}
	if cDec != "12345.678" {
		t.Errorf("row 1 c_dec = %q, want 12345.678", cDec)
	}

	if err := dstDB.QueryRow("SELECT c_int, c_text, c_blob FROM dst WHERE id = 10").
		Scan(&cInt, &cText, &cBlob); err != nil {
		t.Fatalf("query row 10: %v", err)
	}
	if cInt.Valid || cText.Valid || cBlob != nil {
		t.Errorf("row 10 expected NULLs, got int=%+v text=%+v blob=%v", cInt, cText, cBlob)
	}

	// Verify writeMode=update(id) upserts cleanly on existing rows.
	upsertWriter, err := spi.NewWriter("sqlitewriter")
	if err != nil {
		t.Fatalf("new upsert writer: %v", err)
	}
	defer upsertWriter.Close()
	upsertParam, _ := json.Marshal(map[string]any{
		"writeMode": "update(id)",
		"column":    []string{"id", "c_text"},
		"connection": map[string]any{
			"table":   []string{"dst"},
			"jdbcUrl": "jdbc:sqlite:" + dstPath,
		},
	})
	if err := upsertWriter.Init(upsertParam, "test-upsert"); err != nil {
		t.Fatalf("upsert init: %v", err)
	}
	upsertSchema := &columnar.Schema{Fields: []columnar.Field{
		{Name: "id", Type: columnar.TypeLong},
		{Name: "c_text", Type: columnar.TypeString},
	}}
	if err := upsertWriter.Prepare(ctx, upsertSchema); err != nil {
		t.Fatalf("upsert prepare: %v", err)
	}
	sw, err := upsertWriter.OpenSplit(ctx, "split-0000")
	if err != nil {
		t.Fatalf("upsert open split: %v", err)
	}
	b := columnar.NewBatch(upsertSchema, 2)
	b.Columns[0].AppendInt64(1)
	b.Columns[1].AppendString("updated-row-1")
	b.Columns[0].AppendInt64(totalRows + 1)
	b.Columns[1].AppendString("inserted-row")
	b.NumRows = 2
	if err := sw.WriteBatch(ctx, b); err != nil {
		t.Fatalf("upsert write batch: %v", err)
	}

	var updatedText string
	if err := dstDB.QueryRow("SELECT c_text FROM dst WHERE id = 1").Scan(&updatedText); err != nil {
		t.Fatalf("query updated row 1: %v", err)
	}
	if updatedText != "updated-row-1" {
		t.Errorf("updated row 1 c_text = %q, want updated-row-1", updatedText)
	}
	if err := dstDB.QueryRow("SELECT COUNT(*) FROM dst").Scan(&count); err != nil {
		t.Fatalf("recount dst: %v", err)
	}
	if count != totalRows+1 {
		t.Errorf("dst count after upsert = %d, want %d", count, totalRows+1)
	}
}

func TestSQLiteWriterPreSQLCreateTable(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "presql.db")

	writer, err := spi.NewWriter("sqlitewriter")
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}
	defer writer.Close()

	param, _ := json.Marshal(map[string]any{
		"writeMode": "insert",
		"column":    []string{"*"},
		"preSql": []string{
			"DROP TABLE IF EXISTS @table",
			"CREATE TABLE @table (id INTEGER PRIMARY KEY, name TEXT)",
		},
		"connection": map[string]any{
			"table":   []string{"created_in_presql"},
			"jdbcUrl": "jdbc:sqlite:" + dbPath,
		},
	})
	if err := writer.Init(param, "test-presql"); err != nil {
		t.Fatalf("writer init: %v", err)
	}

	ctx := context.Background()
	schema := &columnar.Schema{Fields: []columnar.Field{
		{Name: "id", Type: columnar.TypeLong},
		{Name: "name", Type: columnar.TypeString},
	}}
	if err := writer.Prepare(ctx, schema); err != nil {
		t.Fatalf("writer prepare with preSql CREATE TABLE failed: %v", err)
	}

	sw, err := writer.OpenSplit(ctx, "split-0000")
	if err != nil {
		t.Fatalf("open split: %v", err)
	}
	b := columnar.NewBatch(schema, 2)
	b.Columns[0].AppendInt64(1)
	b.Columns[1].AppendString("alice")
	b.Columns[0].AppendInt64(2)
	b.Columns[1].AppendString("bob")
	b.NumRows = 2
	if err := sw.WriteBatch(ctx, b); err != nil {
		t.Fatalf("write batch: %v", err)
	}
	if err := sw.Commit(ctx); err != nil {
		t.Fatalf("commit split: %v", err)
	}

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM created_in_presql").Scan(&count); err != nil {
		t.Fatalf("query count: %v", err)
	}
	if count != 2 {
		t.Fatalf("row count = %d, want 2", count)
	}
}
