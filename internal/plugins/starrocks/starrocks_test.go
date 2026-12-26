package starrocks

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
)

func TestDialectBuildDSN(t *testing.T) {
	d := &Dialect{}
	dsn, err := d.BuildDSN("jdbc:starrocks://10.0.0.9/dw", "sr", "pwd")
	if err != nil {
		t.Fatalf("BuildDSN failed: %v", err)
	}
	if !strings.Contains(dsn, "10.0.0.9:9030") {
		t.Fatalf("expected default port 9030, got %q", dsn)
	}
	if !strings.Contains(dsn, "/dw") {
		t.Fatalf("expected database dw, got %q", dsn)
	}
}

func TestStarRocksStreamLoadCustomDelimitersAndRedirect(t *testing.T) {
	var gotBody, gotColSep, gotRowDelim, gotAuth string
	be := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotColSep = r.Header.Get("column_separator")
		gotRowDelim = r.Header.Get("row_delimiter")
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		_, _ = w.Write([]byte(`{"TxnId":99,"Label":"sr_1","Status":"Success","Message":"OK","NumberTotalRows":2,"NumberLoadedRows":2,"NumberFilteredRows":0}`))
	}))
	defer be.Close()

	fe := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/api/example_db/table1/_stream_load") {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		http.Redirect(w, r, be.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	defer fe.Close()

	param := map[string]any{
		"username": "test",
		"password": "secret",
		"database": "example_db",
		"table":    "table1",
		"column":   []string{"siteid", "username", "d"},
		"loadUrl":  []string{fe.URL},
		"loadProps": map[string]any{
			"column_separator": `\x01`,
			"row_delimiter":    `\x02`,
		},
	}
	raw, _ := json.Marshal(param)

	w := NewWriter()
	if err := w.Init(raw, "sr-job"); err != nil {
		t.Fatalf("Init: %v", err)
	}
	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "siteid", Type: columnar.TypeLong},
			{Name: "username", Type: columnar.TypeString},
			{Name: "d", Type: columnar.TypeDate},
		},
	}
	if err := w.Prepare(context.Background(), schema); err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	sw, _ := w.OpenSplit(context.Background(), "split-0")

	b := columnar.NewBatch(schema, 2)
	b.Columns[0].AppendInt64(7)
	b.Columns[1].AppendString("bob")
	b.Columns[2].AppendInt64(time.Date(2026, 6, 15, 0, 0, 0, 0, time.UTC).UnixMicro())
	b.Columns[0].AppendInt64(8)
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
		t.Fatalf("Authorization not preserved across redirect")
	}
	if gotColSep != `\x01` || gotRowDelim != `\x02` {
		t.Fatalf("unexpected delimiter headers: col=%q row=%q", gotColSep, gotRowDelim)
	}
	want := "7\x01bob\x012026-06-15\x028\x01\\N\x01\\N\x02"
	if gotBody != want {
		t.Fatalf("unexpected payload:\ngot:  %q\nwant: %q", gotBody, want)
	}
}
