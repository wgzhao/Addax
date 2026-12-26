package databend

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
)

type captureSink struct {
	batches []*columnar.Batch
	pool    *columnar.BoundedPool
}

func (c *captureSink) Send(_ context.Context, b *columnar.Batch) error {
	// Snapshot batch data before releasing to pool.
	cp := columnar.NewBatch(b.Schema, b.NumRows)
	cp.NumRows = b.NumRows
	for i := range b.Columns {
		cp.Columns[i] = b.Columns[i]
		cp.Columns[i].Int64s = append([]int64(nil), b.Columns[i].Int64s...)
		cp.Columns[i].Float64s = append([]float64(nil), b.Columns[i].Float64s...)
		cp.Columns[i].Bools = append([]bool(nil), b.Columns[i].Bools...)
		cp.Columns[i].Data = append([]byte(nil), b.Columns[i].Data...)
		cp.Columns[i].Offsets = append([]int32(nil), b.Columns[i].Offsets...)
		cp.Columns[i].Valid = append([]bool(nil), b.Columns[i].Valid...)
	}
	c.batches = append(c.batches, cp)
	c.pool.Release(b)
	return nil
}

func TestParseDatabendEndpoint(t *testing.T) {
	ep, err := parseDatabendEndpoint("jdbc:databend://10.0.0.1:8000/analytics?ssl=true")
	if err != nil {
		t.Fatalf("parseDatabendEndpoint: %v", err)
	}
	if ep.BaseURL != "https://10.0.0.1:8000" || ep.Database != "analytics" {
		t.Fatalf("unexpected endpoint: %+v", ep)
	}
}

func TestDatabendReaderPagination(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/query/p2" {
			_, _ = w.Write([]byte(`{
				"id":"q1","state":"Succeeded",
				"schema":[{"name":"id","type":"Int64"},{"name":"name","type":"Nullable(String)"},{"name":"ts","type":"Timestamp"}],
				"data":[["2",null,"2025-02-03 04:05:06"]]
			}`))
			return
		}
		var req queryRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if strings.Contains(req.SQL, "WHERE 1=0") {
			_, _ = w.Write([]byte(`{
				"id":"probe","state":"Succeeded",
				"schema":[{"name":"id","type":"Int64"},{"name":"name","type":"Nullable(String)"},{"name":"ts","type":"Timestamp"}],
				"data":[]
			}`))
			return
		}
		_, _ = w.Write([]byte(`{
			"id":"q1","state":"Running",
			"schema":[{"name":"id","type":"Int64"},{"name":"name","type":"Nullable(String)"},{"name":"ts","type":"Timestamp"}],
			"data":[["1","alice","2025-01-02 03:04:05"]],
			"next_uri":"/v1/query/p2"
		}`))
	}))
	defer srv.Close()

	param := map[string]any{
		"username": "databend",
		"password": "secret",
		"column":   []string{"*"},
		"connection": map[string]any{
			"jdbcUrl": srv.URL + "/default",
			"table":   []string{"users"},
		},
	}
	raw, _ := json.Marshal(param)

	rd := NewReader()
	if err := rd.Init(raw); err != nil {
		t.Fatalf("Init: %v", err)
	}
	schema := rd.Schema()
	if len(schema.Fields) != 3 || schema.Fields[0].Type != columnar.TypeLong || schema.Fields[2].Type != columnar.TypeTimestamp {
		t.Fatalf("unexpected schema: %+v", schema.Fields)
	}

	splits, err := rd.Plan(1)
	if err != nil || len(splits) != 1 {
		t.Fatalf("Plan: splits=%d err=%v", len(splits), err)
	}
	pool := columnar.NewBoundedPool(schema, 2, 16)
	sink := &captureSink{pool: pool}
	if err := rd.ReadSplit(context.Background(), splits[0], pool, sink); err != nil {
		t.Fatalf("ReadSplit: %v", err)
	}
	if len(sink.batches) != 1 || sink.batches[0].NumRows != 2 {
		t.Fatalf("expected 1 batch with 2 rows, got %d batches", len(sink.batches))
	}
	b := sink.batches[0]
	if b.Columns[0].Int64s[0] != 1 || string(b.Columns[1].BytesAt(0)) != "alice" {
		t.Fatalf("unexpected row 0: id=%d name=%q", b.Columns[0].Int64s[0], string(b.Columns[1].BytesAt(0)))
	}
	if b.Columns[0].Int64s[1] != 2 || !b.Columns[1].IsNull(1) {
		t.Fatalf("unexpected row 1: id=%d isNull=%v", b.Columns[0].Int64s[1], b.Columns[1].IsNull(1))
	}
	wantTS := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC).UnixMicro()
	if b.Columns[2].Int64s[0] != wantTS {
		t.Fatalf("timestamp mismatch: got %d want %d", b.Columns[2].Int64s[0], wantTS)
	}
}

func TestDatabendWriterReplaceAndPrePostSQL(t *testing.T) {
	var executedSQL []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req queryRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		executedSQL = append(executedSQL, req.SQL)
		_, _ = w.Write([]byte(`{"id":"ok","state":"Succeeded","schema":[],"data":[]}`))
	}))
	defer srv.Close()

	param := map[string]any{
		"username":         "u",
		"password":         "p",
		"writeMode":        "replace",
		"onConflictColumn": []string{"id"},
		"column":           []string{"id", "name"},
		"preSql":           []string{"TRUNCATE TABLE @table"},
		"postSql":          []string{"OPTIMIZE TABLE @table"},
		"connection": map[string]any{
			"jdbcUrl": srv.URL + "/addax",
			"table":   []string{"t1"},
		},
	}
	raw, _ := json.Marshal(param)

	wr := NewWriter()
	if err := wr.Init(raw, "j1"); err != nil {
		t.Fatalf("Init: %v", err)
	}
	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "id", Type: columnar.TypeLong},
			{Name: "name", Type: columnar.TypeString},
		},
	}
	if err := wr.Prepare(context.Background(), schema); err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	sw, _ := wr.OpenSplit(context.Background(), "s0")
	b := columnar.NewBatch(schema, 2)
	b.Columns[0].AppendInt64(1)
	b.Columns[1].AppendString("o'reilly")
	b.Columns[0].AppendInt64(2)
	b.Columns[1].AppendNull()
	b.NumRows = 2
	if err := sw.WriteBatch(context.Background(), b); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if err := wr.CommitJob(context.Background(), []string{"s0"}); err != nil {
		t.Fatalf("CommitJob: %v", err)
	}

	if len(executedSQL) != 3 {
		t.Fatalf("expected 3 SQL statements, got %d: %v", len(executedSQL), executedSQL)
	}
	if executedSQL[0] != "TRUNCATE TABLE `t1`" {
		t.Fatalf("unexpected preSql: %q", executedSQL[0])
	}
	wantReplace := "REPLACE INTO `t1` (`id`, `name`) ON (`id`) VALUES (1,'o''reilly'),(2,NULL)"
	if executedSQL[1] != wantReplace {
		t.Fatalf("unexpected replace SQL:\ngot:  %q\nwant: %q", executedSQL[1], wantReplace)
	}
	if executedSQL[2] != "OPTIMIZE TABLE `t1`" {
		t.Fatalf("unexpected postSql: %q", executedSQL[2])
	}
}
