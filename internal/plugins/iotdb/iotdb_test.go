package iotdb

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

type captureSink struct {
	rows [][]string
}

func (s *captureSink) Send(_ context.Context, b *columnar.Batch) error {
	for r := range b.NumRows {
		row := make([]string, len(b.Columns))
		for c := range b.Columns {
			if b.Columns[c].IsNull(r) {
				row[c] = "<null>"
			} else if b.Columns[c].Type == columnar.TypeTimestampTZ {
				row[c] = strconv.FormatInt(b.Columns[c].Int64s[r]/1000, 10)
			} else {
				row[c] = string(b.Columns[c].BytesAt(r))
			}
		}
		s.rows = append(s.rows, row)
	}
	return nil
}

func TestIoTDBTreeModelHTTPRoundtrip(t *testing.T) {
	var (
		mu       sync.Mutex
		inserted map[string]any
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		switch r.URL.Path {
		case "/rest/v2/nonQuery":
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 200, "message": "SUCCESS"})
		case "/rest/v2/insertTablet":
			mu.Lock()
			_ = json.Unmarshal(body, &inserted)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 200, "message": "SUCCESS"})
		case "/rest/v2/query":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code":        200,
				"expressions": []string{"root.demo.d1.temp", "root.demo.d1.status"},
				"timestamps":  []int64{1700000000000, 1700000001000},
				"values": [][]any{
					{22.5, 23.0},
					{"ok", nil},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	wParam := fmt.Sprintf(`{
		"endpoint": %q,
		"username": "root",
		"password": "root",
		"device": "root.demo.d1",
		"measurements": ["temp", "status"],
		"columnType": ["DOUBLE", "TEXT"],
		"timeColumnPosition": 0,
		"batchSize": 10,
		"preSql": ["DELETE FROM ${device}.*"]
	}`, srv.URL)

	w := &Writer{}
	if err := w.Init(json.RawMessage(wParam), "job-iotdb"); err != nil {
		t.Fatalf("writer.Init: %v", err)
	}
	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "time", Type: columnar.TypeTimestampTZ},
			{Name: "temp", Type: columnar.TypeDouble},
			{Name: "status", Type: columnar.TypeString},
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
	b.Columns[0].AppendInt64(time.UnixMilli(1700000000000).UTC().UnixMicro())
	b.Columns[1].AppendFloat64(22.5)
	b.Columns[2].AppendString("ok")
	b.NumRows = 1

	if err := sw.WriteBatch(ctx, b); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if err := sw.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if inserted["device"] != "root.demo.d1" {
		t.Fatalf("unexpected insertTablet payload: %v", inserted)
	}

	rParam := fmt.Sprintf(`{
		"endpoint": %q,
		"username": "root",
		"password": "root",
		"device": "root.demo.d1",
		"measurements": ["temp", "status"],
		"beginDateTime": "2025-01-01 00:00:00",
		"endDateTime": "2025-01-01 02:00:00",
		"splitInterval": "1h"
	}`, srv.URL)

	r := &Reader{}
	if err := r.Init(json.RawMessage(rParam)); err != nil {
		t.Fatalf("reader.Init: %v", err)
	}
	splits, err := r.Plan(2)
	if err != nil || len(splits) != 2 {
		t.Fatalf("expected 2 splits, got %d err=%v", len(splits), err)
	}
	pool := columnar.NewBoundedPool(r.Schema(), 2, 16)
	sink := &captureSink{}
	if err := r.ReadSplit(ctx, splits[0], pool, sink); err != nil {
		t.Fatalf("ReadSplit: %v", err)
	}
	if len(sink.rows) != 2 || sink.rows[0][0] != "1700000000000" || sink.rows[0][1] != "22.5" || sink.rows[1][2] != "<null>" {
		t.Fatalf("unexpected read rows: %v", sink.rows)
	}

	var _ spi.Reader = (*Reader)(nil)
	var _ spi.Writer = (*Writer)(nil)
}

func TestParseIoTDBEndpoint(t *testing.T) {
	ep, dialect, err := parseIoTDBEndpoint("", "jdbc:iotdb://127.0.0.1:6667/?sql_dialect=table")
	if err != nil || ep != "http://127.0.0.1:18080" || dialect != "table" {
		t.Fatalf("got ep=%q dialect=%q err=%v", ep, dialect, err)
	}
}
