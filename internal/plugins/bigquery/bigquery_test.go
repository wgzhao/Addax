package bigquery

import (
	"encoding/json"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/civil"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

func TestBigQueryReaderInitAndPlan(t *testing.T) {
	r := &Reader{}
	param := `{
		"endpoint": "127.0.0.1:9050",
		"projectId": "demo-proj",
		"dataset": "ds1",
		"table": "users",
		"column": ["id", "name", "dt"],
		"where": "id > 0",
		"pageSize": 50
	}`
	if err := r.Init(json.RawMessage(param)); err != nil {
		t.Fatalf("Init: %v", err)
	}
	if r.auth.Endpoint != "http://127.0.0.1:9050" {
		t.Fatalf("expected http:// prefix, got %q", r.auth.Endpoint)
	}
	wantSQL := "SELECT id, name, dt FROM `demo-proj.ds1.users` WHERE id > 0"
	if got := r.buildTableSQL(); got != wantSQL {
		t.Fatalf("SQL mismatch:\ngot:  %s\nwant: %s", got, wantSQL)
	}
	splits, err := r.Plan(2)
	if err != nil || len(splits) != 1 {
		t.Fatalf("Plan: %v len=%d", err, len(splits))
	}

	// Custom querySql mode with SELECT column extraction.
	r2 := &Reader{}
	param2 := `{
		"projectId": "demo-proj",
		"querySql": [
			"SELECT id, name, amount FROM ` + "`demo-proj.ds1.users`" + ` WHERE id <= 3",
			"SELECT id, name, amount FROM ` + "`demo-proj.ds1.users`" + ` WHERE id > 3"
		]
	}`
	if err := r2.Init(json.RawMessage(param2)); err != nil {
		t.Fatalf("Init r2: %v", err)
	}
	if len(r2.Schema().Fields) != 3 || r2.Schema().Fields[2].Name != "amount" {
		t.Fatalf("unexpected inferred schema: %+v", r2.Schema().Fields)
	}
	splits2, err := r2.Plan(2)
	if err != nil || len(splits2) != 2 {
		t.Fatalf("expected 2 querySql splits, got %d err=%v", len(splits2), err)
	}

	var _ spi.Reader = (*Reader)(nil)
}

func TestBigQueryWriterValidationAndNDJSON(t *testing.T) {
	w := &Writer{}
	if err := w.Init(json.RawMessage(`{
		"projectId": "p",
		"dataset": "d",
		"table": "t",
		"column": ["*"],
		"credentialsFile": "/a.json",
		"credentialsJson": "{}"
	}`), "j"); err == nil {
		t.Fatal("expected error when both credentialsFile and credentialsJson are set")
	}

	if err := w.Init(json.RawMessage(`{
		"endpoint": "127.0.0.1:9050",
		"projectId": "p",
		"dataset": "d",
		"table": "t",
		"column": ["*"],
		"writeMode": "overwrite"
	}`), "j"); err != nil {
		t.Fatalf("Init: %v", err)
	}
	if w.writeMode != "truncate" {
		t.Fatalf("expected overwrite -> truncate, got %q", w.writeMode)
	}

	fields := []*bigquery.FieldSchema{
		{Name: "id", Type: bigquery.IntegerFieldType},
		{Name: "dt", Type: bigquery.DateFieldType},
		{Name: "ts", Type: bigquery.TimestampFieldType},
		{Name: "raw", Type: bigquery.BytesFieldType},
	}
	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "id", Type: columnar.TypeLong},
			{Name: "dt", Type: columnar.TypeDate},
			{Name: "ts", Type: columnar.TypeTimestampTZ},
			{Name: "raw", Type: columnar.TypeBytes},
		},
	}
	b := columnar.NewBatch(schema, 2)
	b.Columns[0].AppendInt64(42)
	b.Columns[1].AppendInt64(time.Date(2026, 3, 15, 0, 0, 0, 0, time.UTC).UnixMicro())
	b.Columns[2].AppendInt64(time.Date(2026, 3, 15, 10, 20, 30, 0, time.UTC).UnixMicro())
	b.Columns[3].AppendBytes([]byte("hi"))
	b.NumRows = 1

	line, err := serializeNDJSONRow(b, 0, fields)
	if err != nil {
		t.Fatalf("serializeNDJSONRow: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(line, &m); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if m["dt"] != "2026-03-15" || m["ts"] != "2026-03-15T10:20:30Z" || m["raw"] != "aGk=" {
		t.Fatalf("unexpected NDJSON row: %v", m)
	}

	if got := formatBQValue(civil.Date{Year: 2026, Month: 3, Day: 15}); got != "2026-03-15" {
		t.Fatalf("unexpected formatted civil.Date: %q", got)
	}

	var _ spi.Writer = (*Writer)(nil)
}
