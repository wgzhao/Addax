package mongodb

import (
	"encoding/json"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/wgzhao/addax/internal/spi"
)

func TestMongoInferCollectionMetadata(t *testing.T) {
	if _, ok := spi.GetIntrospector("mongodbreader"); !ok {
		t.Fatalf("expected mongodbreader introspector to be registered")
	}

	docs := []bson.D{
		{
			{Key: "_id", Value: bson.NewObjectID()},
			{Key: "count", Value: int64(42)},
			{Key: "active", Value: true},
			{Key: "mixed", Value: int32(1)},
		},
		{
			{Key: "_id", Value: bson.NewObjectID()},
			{Key: "count", Value: int64(100)},
			{Key: "mixed", Value: "text"},
			{Key: "score", Value: 9.5},
		},
	}

	meta := inferCollectionMetadata("analytics", "events", docs)
	if meta.Schema != "analytics" || meta.Name != "events" || meta.Type != "COLLECTION" {
		t.Fatalf("unexpected table header: %+v", meta)
	}
	if len(meta.PrimaryKeys) != 1 || meta.PrimaryKeys[0] != "_id" {
		t.Fatalf("expected _id primary key, got %v", meta.PrimaryKeys)
	}

	byName := map[string]spi.ColumnMetadata{}
	for _, c := range meta.Columns {
		byName[c.Name] = c
	}
	if byName["count"].CanonicalType != "long" || byName["count"].Nullable {
		t.Fatalf("unexpected count col: %+v", byName["count"])
	}
	if byName["active"].CanonicalType != "bool" || !byName["active"].Nullable {
		t.Fatalf("unexpected active col: %+v", byName["active"])
	}
	if byName["mixed"].CanonicalType != "string" || byName["mixed"].RawType != "mixed" {
		t.Fatalf("expected mixed col promoted to string, got %+v", byName["mixed"])
	}
	if byName["score"].CanonicalType != "double" || !byName["score"].Nullable {
		t.Fatalf("unexpected score col: %+v", byName["score"])
	}
}

func TestMongoResolveInspectConnAllowsEmptyDBAndCollection(t *testing.T) {
	cfg, err := resolveInspectConn(json.RawMessage(`{"address":["127.0.0.1:27017"],"username":"root","password":"pwd"}`))
	if err != nil {
		t.Fatalf("resolveInspectConn: %v", err)
	}
	if cfg.AuthDB != "admin" || len(cfg.Addresses) != 1 {
		t.Fatalf("unexpected resolved conn: %+v", cfg)
	}
}
