package kafka

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

func TestKafkaReaderDecodeRecord(t *testing.T) {
	r := &Reader{}
	if err := r.Init(json.RawMessage(`{
		"brokerList": "127.0.0.1:9092",
		"topic": "events",
		"column": ["id", "name", "active"]
	}`)); err != nil {
		t.Fatalf("Init: %v", err)
	}

	vals, err := r.decodeRecord([]byte(`{"id":42,"name":"alice","active":true}`))
	if err != nil {
		t.Fatalf("decodeRecord: %v", err)
	}
	if *vals[0] != "42" || *vals[1] != "alice" || *vals[2] != "true" {
		t.Fatalf("unexpected decoded values: %v %v %v", *vals[0], *vals[1], *vals[2])
	}

	// Missing key without missingKeyValue should fail fast.
	if _, err := r.decodeRecord([]byte(`{"id":42}`)); err == nil {
		t.Fatal("expected error for missing key without missingKeyValue")
	}

	// With missingKeyValue configured, missing key gets fallback value.
	r2 := &Reader{}
	if err := r2.Init(json.RawMessage(`{
		"brokerList": "127.0.0.1:9092",
		"topic": "events",
		"column": ["id", "opt"],
		"missingKeyValue": "N/A"
	}`)); err != nil {
		t.Fatalf("Init r2: %v", err)
	}
	vals2, err := r2.decodeRecord([]byte(`{"id":1}`))
	if err != nil {
		t.Fatalf("decodeRecord r2: %v", err)
	}
	if *vals2[1] != "N/A" {
		t.Fatalf("expected N/A, got %q", *vals2[1])
	}
	var _ spi.Reader = (*Reader)(nil)
}

func TestKafkaWriterEncodeRowAndValidation(t *testing.T) {
	w := &Writer{}
	if err := w.Init(json.RawMessage(`{"brokerList":"127.0.0.1:9092","topic":"t","column":["*"]}`), "j"); err == nil {
		t.Fatal("expected error when writer column is '*'")
	}

	if err := w.Init(json.RawMessage(`{"brokerList":"127.0.0.1:9092","topic":"t","column":["id","name","ts","ok"]}`), "j"); err != nil {
		t.Fatalf("Init: %v", err)
	}
	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "id", Type: columnar.TypeLong},
			{Name: "name", Type: columnar.TypeString},
			{Name: "ts", Type: columnar.TypeTimestamp},
			{Name: "ok", Type: columnar.TypeBool},
		},
	}
	b := columnar.NewBatch(schema, 2)
	b.Columns[0].AppendInt64(99)
	b.Columns[1].AppendString("bob")
	b.Columns[2].AppendInt64(time.Date(2025, 5, 1, 12, 30, 0, 0, time.UTC).UnixMicro())
	b.Columns[3].AppendBool(true)
	b.NumRows = 1

	raw, err := encodeRowJSON(b, 0, w.columns)
	if err != nil {
		t.Fatalf("encodeRowJSON: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if m["name"] != "bob" || m["ts"] != "2025-05-01 12:30:00" || m["ok"] != true {
		t.Fatalf("unexpected encoded JSON: %v", m)
	}
	var _ spi.Writer = (*Writer)(nil)
}
