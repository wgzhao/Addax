package tdengine

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

type rowSink struct {
	rows [][]string
}

func (s *rowSink) Send(_ context.Context, b *columnar.Batch) error {
	for r := range b.NumRows {
		row := make([]string, len(b.Columns))
		for c := range b.Columns {
			if b.Columns[c].IsNull(r) {
				row[c] = "<null>"
			} else {
				row[c] = string(b.Columns[c].BytesAt(r))
			}
		}
		s.rows = append(s.rows, row)
	}
	return nil
}

func TestTDengineHTTPRoundtrip(t *testing.T) {
	var (
		mu          sync.Mutex
		executedSQL []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		sqlStr := string(body)
		mu.Lock()
		executedSQL = append(executedSQL, sqlStr)
		mu.Unlock()

		if strings.HasPrefix(strings.ToUpper(sqlStr), "SELECT") {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 0,
				"column_meta": [][]any{
					{"ts", "TIMESTAMP", 8},
					{"temp", "DOUBLE", 8},
					{"label", "NCHAR", 32},
				},
				"data": [][]any{
					{"2026-01-02 03:04:05.000", 25.5, "sensor-a"},
					{"2026-01-02 03:05:05.000", 26.0, nil},
				},
				"rows": 2,
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "rows": 2})
	}))
	defer srv.Close()

	ctx := context.Background()
	wParam := fmt.Sprintf(`{
		"endpoint": %q,
		"database": "iot",
		"username": "root",
		"password": "taosdata",
		"table": ["meters"],
		"column": ["ts", "temp", "label"],
		"batchSize": 10,
		"preSql": ["CREATE TABLE IF NOT EXISTS meters (ts TIMESTAMP, temp DOUBLE, label NCHAR(32))"]
	}`, srv.URL)

	w := &Writer{}
	if err := w.Init(json.RawMessage(wParam), "job-td"); err != nil {
		t.Fatalf("writer.Init: %v", err)
	}
	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "ts", Type: columnar.TypeTimestamp},
			{Name: "temp", Type: columnar.TypeDouble},
			{Name: "label", Type: columnar.TypeString},
		},
	}
	if err := w.Prepare(ctx, schema); err != nil {
		t.Fatalf("writer.Prepare: %v", err)
	}
	sw, err := w.OpenSplit(ctx, "s0")
	if err != nil {
		t.Fatalf("OpenSplit: %v", err)
	}
	b := columnar.NewBatch(schema, 2)
	b.Columns[0].AppendInt64(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC).UnixMicro())
	b.Columns[1].AppendFloat64(25.5)
	b.Columns[2].AppendString("sensor-a")
	b.NumRows = 1

	if err := sw.WriteBatch(ctx, b); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if err := sw.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if len(executedSQL) < 2 || !strings.Contains(executedSQL[1], "INSERT INTO meters (ts, temp, label) VALUES") {
		t.Fatalf("unexpected executed SQL: %v", executedSQL)
	}

	rParam := fmt.Sprintf(`{
		"endpoint": %q,
		"database": "iot",
		"username": "root",
		"password": "taosdata",
		"table": ["meters"],
		"column": ["ts", "temp", "label"],
		"beginDateTime": "2026-01-02 00:00:00",
		"endDateTime": "2026-01-02 06:00:00",
		"splitInterval": "3h"
	}`, srv.URL)

	r := &Reader{}
	if err := r.Init(json.RawMessage(rParam)); err != nil {
		t.Fatalf("reader.Init: %v", err)
	}
	splits, err := r.Plan(2)
	if err != nil || len(splits) != 2 {
		t.Fatalf("expected 2 time-range splits, got %d err=%v", len(splits), err)
	}
	pool := columnar.NewBoundedPool(r.Schema(), 2, 16)
	sink := &rowSink{}
	if err := r.ReadSplit(ctx, splits[0], pool, sink); err != nil {
		t.Fatalf("ReadSplit: %v", err)
	}
	if len(sink.rows) != 2 || sink.rows[0][2] != "sensor-a" || sink.rows[1][2] != "<null>" {
		t.Fatalf("unexpected rows: %v", sink.rows)
	}

	var _ spi.Reader = (*Reader)(nil)
	var _ spi.Writer = (*Writer)(nil)
}

func TestParseTDengineURL(t *testing.T) {
	base, db, err := parseTDengineURL("jdbc:TAOS-RS://10.0.0.1:6041/testdb", "")
	if err != nil || base != "http://10.0.0.1:6041" || db != "testdb" {
		t.Fatalf("got base=%q db=%q err=%v", base, db, err)
	}
	base2, db2, err := parseTDengineURL("jdbc:TAOS://10.0.0.1:6030/testdb", "")
	if err != nil || base2 != "http://10.0.0.1:6041" || db2 != "testdb" {
		t.Fatalf("expected port 6030->6041 mapping, got base=%q db=%q err=%v", base2, db2, err)
	}
}
