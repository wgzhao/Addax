package influxdb2

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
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
			} else {
				row[c] = cvString(&b.Columns[c], r)
			}
		}
		s.rows = append(s.rows, row)
	}
	return nil
}

func TestInfluxDB2WriterAndReaderHTTPRoundtrip(t *testing.T) {
	var writtenLP string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/api/v2/write"):
			b, _ := io.ReadAll(r.Body)
			writtenLP = string(b)
			w.WriteHeader(http.StatusNoContent)

		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/api/v2/query"):
			w.Header().Set("Content-Type", "text/csv; charset=utf-8")
			csv := strings.Join([]string{
				"#group,false,false,true,true,false,false,false",
				"#datatype,string,long,dateTime:RFC3339,string,string,double,string",
				"#default,_result,,,,,,",
				",result,table,_time,_measurement,host,temp,region",
				",,0,2026-01-02T03:04:05Z,sensors,srv-1,23.5,east",
				"",
			}, "\r\n")
			_, _ = w.Write([]byte(csv))

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	wParam := fmt.Sprintf(`{
		"endpoint": %q,
		"token": "tok-123",
		"org": "myorg",
		"bucket": "mybucket",
		"table": "sensors",
		"column": ["host", "temp"],
		"tag": [{"region": "east"}],
		"tagColumns": ["host"],
		"interval": "ms",
		"batchSize": 10
	}`, srv.URL)

	writer := &Writer{}
	if err := writer.Init(json.RawMessage(wParam), "job-1"); err != nil {
		t.Fatalf("writer.Init: %v", err)
	}
	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "ts", Type: columnar.TypeTimestampTZ},
			{Name: "host", Type: columnar.TypeString},
			{Name: "temp", Type: columnar.TypeDouble},
		},
	}
	if err := writer.Prepare(ctx, schema); err != nil {
		t.Fatalf("writer.Prepare: %v", err)
	}
	defer writer.Close()

	sw, err := writer.OpenSplit(ctx, "s0")
	if err != nil {
		t.Fatalf("OpenSplit: %v", err)
	}
	b := columnar.NewBatch(schema, 2)
	b.Columns[0].AppendInt64(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC).UnixMicro())
	b.Columns[1].AppendString("srv-1")
	b.Columns[2].AppendFloat64(23.5)
	b.NumRows = 1

	if err := sw.WriteBatch(ctx, b); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if err := sw.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if !strings.Contains(writtenLP, "sensors,host=srv-1,region=east temp=23.5") {
		t.Fatalf("unexpected line protocol written: %q", writtenLP)
	}

	rParam := fmt.Sprintf(`{
		"endpoint": %q,
		"token": "tok-123",
		"org": "myorg",
		"bucket": "mybucket",
		"table": ["sensors"],
		"column": ["_time", "host", "temp", "region"],
		"range": ["-1h"]
	}`, srv.URL)

	reader := &Reader{}
	if err := reader.Init(json.RawMessage(rParam)); err != nil {
		t.Fatalf("reader.Init: %v", err)
	}
	defer reader.Close()

	splits, err := reader.Plan(1)
	if err != nil || len(splits) != 1 {
		t.Fatalf("Plan: %v", err)
	}
	pool := columnar.NewBoundedPool(reader.Schema(), 2, 16)
	sink := &captureSink{}
	if err := reader.ReadSplit(ctx, splits[0], pool, sink); err != nil {
		t.Fatalf("ReadSplit: %v", err)
	}
	if len(sink.rows) != 1 {
		t.Fatalf("expected 1 row, got %d", len(sink.rows))
	}
	if sink.rows[0][0] != "2026-01-02T03:04:05Z" || sink.rows[0][1] != "srv-1" || sink.rows[0][2] != "23.5" || sink.rows[0][3] != "east" {
		t.Fatalf("unexpected row: %v", sink.rows[0])
	}

	var _ spi.Reader = (*Reader)(nil)
	var _ spi.Writer = (*Writer)(nil)
}
