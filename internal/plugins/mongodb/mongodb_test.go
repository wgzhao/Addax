package mongodb

import (
	"encoding/json"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

func TestMongoReaderInitAndPlan(t *testing.T) {
	param := `{
		"username": "u",
		"password": "p",
		"query": "{\"id\":{\"$gte\":1}}",
		"column": ["id", "meta.origin", "'const'", "42"],
		"connection": {
			"address": ["127.0.0.1:27017"],
			"database": "testdb",
			"authDb": "admin",
			"collection": "items[0-2]"
		}
	}`
	r := &Reader{}
	if err := r.Init(json.RawMessage(param)); err != nil {
		t.Fatalf("reader.Init: %v", err)
	}
	splits, err := r.Plan(2)
	if err != nil {
		t.Fatalf("reader.Plan: %v", err)
	}
	if len(splits) != 3 {
		t.Fatalf("expected 3 expanded collection splits, got %d", len(splits))
	}
	if len(r.Schema().Fields) != 4 {
		t.Fatalf("expected 4 schema fields, got %d", len(r.Schema().Fields))
	}
	var _ spi.Reader = (*Reader)(nil)
}

func TestMongoWriterBuildDocAndModes(t *testing.T) {
	param := `{
		"writeMode": "update(id)",
		"preSql": {"type": "remove", "item": [{"name": "status", "condition": "$ne", "value": "active"}]},
		"column": [
			{"name": "id", "type": "int"},
			{"name": "name", "type": "string"},
			{"name": "tags", "type": "array", "splitter": "|"},
			{"name": "meta", "type": "json"},
			{"name": "d", "type": "date"}
		],
		"connection": {
			"address": ["127.0.0.1:27017"],
			"database": "testdb",
			"collection": "users"
		}
	}`
	w := &Writer{}
	if err := w.Init(json.RawMessage(param), "job-1"); err != nil {
		t.Fatalf("writer.Init: %v", err)
	}
	if _, err := buildPreSQLRemoveFilter(w.conn.PreSQL); err != nil {
		t.Fatalf("buildPreSQLRemoveFilter: %v", err)
	}

	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "id", Type: columnar.TypeLong},
			{Name: "name", Type: columnar.TypeString},
			{Name: "tags", Type: columnar.TypeString},
			{Name: "meta", Type: columnar.TypeString},
			{Name: "d", Type: columnar.TypeDate},
		},
	}
	b := columnar.NewBatch(schema, 2)
	b.Columns[0].AppendInt64(7)
	b.Columns[1].AppendString("alice")
	b.Columns[2].AppendString("a|b")
	b.Columns[3].AppendString(`{"origin":"bj"}`)
	b.Columns[4].AppendInt64(time.Date(2024, 2, 29, 0, 0, 0, 0, time.UTC).UnixMicro())
	b.NumRows = 1

	doc, err := w.buildRowDoc(b, 0)
	if err != nil {
		t.Fatalf("buildRowDoc: %v", err)
	}
	if doc["id"] != int32(7) {
		t.Fatalf("expected int32(7), got %#v", doc["id"])
	}
	arr, ok := doc["tags"].(bson.A)
	if !ok || len(arr) != 2 || arr[0] != "a" || arr[1] != "b" {
		t.Fatalf("unexpected tags: %#v", doc["tags"])
	}
	if got := formatBSONValue(doc["d"]); got != "2024-02-29" {
		t.Fatalf("expected 2024-02-29, got %q", got)
	}
	if _, err := w.docToWriteModel(doc); err != nil {
		t.Fatalf("docToWriteModel: %v", err)
	}

	var _ spi.Writer = (*Writer)(nil)
}

func TestMongoWriteModeValidation(t *testing.T) {
	if _, err := parseWriteMode("update(   )"); err == nil {
		t.Fatal("expected error for blank update key")
	}
	if _, err := parseWriteMode("merge(id, )"); err == nil {
		t.Fatal("expected error for blank merge op")
	}
	if _, err := parseWriteMode("update(id)junk"); err == nil {
		t.Fatal("expected error for trailing junk")
	}
	m, err := parseWriteMode("merge(user.id, op)")
	if err != nil || m.kind != modeMerge || m.keyField != "user.id" || m.opField != "op" {
		t.Fatalf("unexpected parsed merge mode: %+v err=%v", m, err)
	}
}

func TestMongoFormatBSONValueAndNullArray(t *testing.T) {
	if got := formatBSONValue(0.0); got != "0.0" {
		t.Fatalf("formatBSONValue(0.0) = %q, want \"0.0\"", got)
	}
	if got := formatBSONValue(1.25); got != "1.25" {
		t.Fatalf("formatBSONValue(1.25) = %q, want \"1.25\"", got)
	}
	if got := formatBSONValue(bson.A{"a", "b"}); got != `["a", "b"]` {
		t.Fatalf("formatBSONValue(bson.A) = %q, want [\"a\", \"b\"]", got)
	}
	if got := formatBSONValue(bson.A{}); got != "[]" {
		t.Fatalf("formatBSONValue(empty bson.A) = %q, want []", got)
	}

	w := &Writer{
		columns: []writerColumn{
			{Name: "tags", Type: "array", Splitter: "|"},
			{Name: "meta", Type: "json"},
		},
	}
	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "tags", Type: columnar.TypeString},
			{Name: "meta", Type: columnar.TypeString},
		},
	}
	batch := columnar.NewBatch(schema, 2)
	batch.Columns[0].AppendNull()
	batch.Columns[1].AppendNull()
	batch.NumRows = 1

	doc, err := w.buildRowDoc(batch, 0)
	if err != nil {
		t.Fatalf("buildRowDoc: %v", err)
	}
	arr, ok := doc["tags"].(bson.A)
	if !ok || len(arr) != 0 {
		t.Fatalf("expected empty bson.A for null array column, got %#v", doc["tags"])
	}
	if doc["meta"] != nil {
		t.Fatalf("expected nil for null json column, got %#v", doc["meta"])
	}
}
