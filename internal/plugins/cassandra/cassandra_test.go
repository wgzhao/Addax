package cassandra

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/gocql/gocql"

	"github.com/wgzhao/addax/internal/spi"
)

func TestCassandraReaderInitAndQuery(t *testing.T) {
	r := &Reader{}
	param := `{
		"host": ["127.0.0.1", "127.0.0.2"],
		"port": 9042,
		"keyspace": "ks1",
		"table": "events",
		"column": ["id", "name", "writetime(name)"],
		"where": "id > 10",
		"allowFiltering": true,
		"consistencyLevel": "QUORUM"
	}`
	if err := r.Init(json.RawMessage(param)); err != nil {
		t.Fatalf("Init: %v", err)
	}
	if r.cluster.Consistency != gocql.Quorum {
		t.Fatalf("expected QUORUM, got %v", r.cluster.Consistency)
	}
	cql := r.buildSelectCQL()
	want := "SELECT id, name, writetime(name) FROM ks1.events WHERE id > 10 ALLOW FILTERING"
	if cql != want {
		t.Fatalf("CQL mismatch:\ngot:  %s\nwant: %s", cql, want)
	}
	var _ spi.Reader = (*Reader)(nil)
}

func TestCassandraWriterInitAndCQL(t *testing.T) {
	w := &Writer{}
	param := `{
		"host": "127.0.0.1,127.0.0.2",
		"keyspace": "ks1",
		"table": "events",
		"column": ["id", "name", "writetime()"],
		"consistancyLevel": "LOCAL_ONE",
		"batchSize": 100
	}`
	if err := w.Init(json.RawMessage(param), "job-1"); err != nil {
		t.Fatalf("Init: %v", err)
	}
	if w.cluster.Consistency != gocql.LocalOne {
		t.Fatalf("expected LOCAL_ONE, got %v", w.cluster.Consistency)
	}
	want := "INSERT INTO ks1.events (id, name) VALUES (?, ?) USING TIMESTAMP ?"
	if w.insertCQL != want {
		t.Fatalf("insert CQL mismatch:\ngot:  %s\nwant: %s", w.insertCQL, want)
	}
	if len(w.cluster.Hosts) != 2 {
		t.Fatalf("expected 2 hosts, got %v", w.cluster.Hosts)
	}
	var _ spi.Writer = (*Writer)(nil)
}

func TestCassandraValidation(t *testing.T) {
	w := &Writer{}
	if err := w.Init(json.RawMessage(`{"host":"127.0.0.1","keyspace":"k","table":"t","column":["a"],"batchSize":70000}`), "j"); err == nil || !strings.Contains(err.Error(), "65535") {
		t.Fatalf("expected batchSize limit error, got %v", err)
	}
	if _, err := parseConsistency("INVALID"); err == nil {
		t.Fatal("expected error for invalid consistency level")
	}
}
