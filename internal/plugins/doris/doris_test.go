package doris

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
)

func TestDialectBuildDSN(t *testing.T) {
	d := &Dialect{}
	dsn, err := d.BuildDSN("jdbc:doris://10.0.0.5/analytics", "root", "secret")
	if err != nil {
		t.Fatalf("BuildDSN failed: %v", err)
	}
	if !strings.Contains(dsn, "10.0.0.5:9030") {
		t.Fatalf("expected default port 9030 in DSN, got %q", dsn)
	}
	if !strings.Contains(dsn, "/analytics") {
		t.Fatalf("expected database analytics in DSN, got %q", dsn)
	}
}

func TestStreamLoadCSVAndRedirect(t *testing.T) {
	var gotAuth, gotLabel, gotCols, gotBody string
	be := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			t.Errorf("expected PUT, got %s", r.Method)
		}
		gotAuth = r.Header.Get("Authorization")
		gotLabel = r.Header.Get("label")
		gotCols = r.Header.Get("columns")
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"TxnId":42,"Label":"` + gotLabel + `","Status":"Success","Message":"OK","NumberTotalRows":2,"NumberLoadedRows":2,"NumberFilteredRows":0}`))
	}))
	defer be.Close()

	fe := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/api/example_db/table1/_stream_load") {
			t.Errorf("unexpected FE path: %s", r.URL.Path)
		}
		http.Redirect(w, r, be.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	defer fe.Close()

	param := map[string]any{
		"loadUrl":   []string{fe.URL},
		"username":  "test",
		"password":  "123456",
		"batchSize": 10,
		"column":    []string{"id", "name", "dt"},
		"connection": map[string]any{
			"database": "example_db",
			"table":    []string{"table1"},
		},
	}
	raw, _ := json.Marshal(param)

	w := NewWriter()
	if err := w.Init(raw, "job-1"); err != nil {
		t.Fatalf("Init: %v", err)
	}
	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "id", Type: columnar.TypeLong},
			{Name: "name", Type: columnar.TypeString},
			{Name: "dt", Type: columnar.TypeTimestamp},
		},
	}
	if err := w.Prepare(context.Background(), schema); err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	sw, err := w.OpenSplit(context.Background(), "split-0")
	if err != nil {
		t.Fatalf("OpenSplit: %v", err)
	}

	b := columnar.NewBatch(schema, 2)
	b.Columns[0].AppendInt64(1)
	b.Columns[1].AppendString("alice")
	b.Columns[2].AppendInt64(time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC).UnixMicro())
	b.Columns[0].AppendInt64(2)
	b.Columns[1].AppendNull()
	b.Columns[2].AppendNull()
	b.NumRows = 2

	if err := sw.WriteBatch(context.Background(), b); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if err := sw.Commit(context.Background()); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	if gotAuth == "" {
		t.Fatalf("Authorization header was not preserved across 307 redirect")
	}
	if gotCols != "id,name,dt" {
		t.Fatalf("unexpected columns header: %q", gotCols)
	}
	expectedBody := "1\talice\t2025-01-02 03:04:05\n2\t\\N\t\\N\n"
	if gotBody != expectedBody {
		t.Fatalf("unexpected CSV payload:\ngot:  %q\nwant: %q", gotBody, expectedBody)
	}
}

func TestStreamLoadJSONAndFailFast(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if r.Header.Get("format") != "json" || r.Header.Get("strip_outer_array") != "true" {
			t.Errorf("missing json headers: format=%q strip=%q", r.Header.Get("format"), r.Header.Get("strip_outer_array"))
		}
		b, _ := io.ReadAll(r.Body)
		var rows []map[string]any
		if err := json.Unmarshal(b, &rows); err != nil {
			t.Errorf("expected valid JSON array, got %q: %v", string(b), err)
		}
		if n == 1 {
			_, _ = w.Write([]byte(`{"Status":"Success","NumberTotalRows":1,"NumberLoadedRows":1,"NumberFilteredRows":0}`))
			return
		}
		_, _ = w.Write([]byte(`{"Status":"Fail","Message":"too many filtered rows","ErrorURL":"http://be/err"}`))
	}))
	defer srv.Close()

	param := map[string]any{
		"loadUrl":   srv.URL,
		"username":  "u",
		"password":  "p",
		"database":  "db1",
		"table":     "t1",
		"batchSize": 1,
		"column":    []string{"id", "flag"},
		"loadProps": map[string]any{
			"format":            "json",
			"strip_outer_array": true,
		},
	}
	raw, _ := json.Marshal(param)

	w := NewWriter()
	if err := w.Init(raw, "job-2"); err != nil {
		t.Fatalf("Init: %v", err)
	}
	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "id", Type: columnar.TypeLong},
			{Name: "flag", Type: columnar.TypeBool},
		},
	}
	if err := w.Prepare(context.Background(), schema); err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	sw, _ := w.OpenSplit(context.Background(), "s0")

	b := columnar.NewBatch(schema, 2)
	b.Columns[0].AppendInt64(10)
	b.Columns[1].AppendBool(true)
	b.Columns[0].AppendInt64(20)
	b.Columns[1].AppendBool(false)
	b.NumRows = 2

	err := sw.WriteBatch(context.Background(), b)
	if err == nil || !strings.Contains(err.Error(), "too many filtered rows") {
		t.Fatalf("expected fail-fast Stream Load error on second batch, got: %v", err)
	}
}
