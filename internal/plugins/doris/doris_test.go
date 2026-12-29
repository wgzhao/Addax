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

func newTestBatch(n int) *columnar.Batch {
	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "id", Type: columnar.TypeLong},
		},
	}
	b := columnar.NewBatch(schema, n)
	for i := range n {
		b.Columns[0].AppendInt64(int64(i + 1))
	}
	b.NumRows = n
	return b
}

func TestValidateLabels(t *testing.T) {
	base := func(extra map[string]any) json.RawMessage {
		m := map[string]any{
			"loadUrl":  "http://127.0.0.1:8030",
			"database": "db1",
			"table":    "t1",
			"column":   []string{"id"},
		}
		for k, v := range extra {
			m[k] = v
		}
		raw, _ := json.Marshal(m)
		return raw
	}

	cases := []struct {
		name    string
		extra   map[string]any
		wantErr string
	}{
		{
			name:    "invalid prefix char",
			extra:   map[string]any{"labelPrefix": "bad prefix!"},
			wantErr: "labelPrefix may only contain",
		},
		{
			name:    "prefix too long",
			extra:   map[string]any{"labelPrefix": strings.Repeat("a", 91)},
			wantErr: "labelPrefix may only contain",
		},
		{
			name:    "sequential without strict",
			extra:   map[string]any{"sequentialLabels": true, "labelPrefix": "run_1_"},
			wantErr: "sequentialLabels requires strictLoadResult",
		},
		{
			name:    "sequential without explicit prefix",
			extra:   map[string]any{"sequentialLabels": true, "strictLoadResult": true},
			wantErr: "sequentialLabels requires a labelPrefix",
		},
		{
			name: "valid sequential config",
			extra: map[string]any{
				"sequentialLabels": true,
				"strictLoadResult": true,
				"labelPrefix":      "orders:2026-01_run_",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := NewWriter()
			err := w.Init(base(tc.extra), "job-1")
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got %v", tc.wantErr, err)
			}
		})
	}
}

func TestSequentialLabelsFormat(t *testing.T) {
	var labels []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lbl := r.Header.Get("label")
		labels = append(labels, lbl)
		_, _ = w.Write([]byte(`{"Status":"Success","Label":"` + lbl + `","NumberTotalRows":1,"NumberLoadedRows":1,"NumberFilteredRows":0,"NumberUnselectedRows":0}`))
	}))
	defer srv.Close()

	raw, _ := json.Marshal(map[string]any{
		"loadUrl":          srv.URL,
		"database":         "db1",
		"table":            "t1",
		"batchSize":        1,
		"column":           []string{"id"},
		"strictLoadResult": true,
		"labelPrefix":      "orders_20260101_",
		"sequentialLabels": true,
	})

	w := NewWriter()
	if err := w.Init(raw, "job-x"); err != nil {
		t.Fatalf("Init: %v", err)
	}
	b := newTestBatch(2)
	if err := w.Prepare(context.Background(), b.Schema); err != nil {
		t.Fatalf("Prepare: %v", err)
	}

	sw0, _ := w.OpenSplit(context.Background(), "split-0")
	if err := sw0.WriteBatch(context.Background(), b); err != nil {
		t.Fatalf("WriteBatch split-0: %v", err)
	}
	sw1, _ := w.OpenSplit(context.Background(), "split-1")
	if err := sw1.WriteBatch(context.Background(), newTestBatch(1)); err != nil {
		t.Fatalf("WriteBatch split-1: %v", err)
	}

	want := []string{
		"orders_20260101_split-0_1",
		"orders_20260101_split-0_2",
		"orders_20260101_split-1_1",
	}
	if strings.Join(labels, ",") != strings.Join(want, ",") {
		t.Fatalf("labels mismatch:\ngot:  %v\nwant: %v", labels, want)
	}
}

func TestStrictLoadResultChecks(t *testing.T) {
	cases := []struct {
		name     string
		response func(label string) string
		wantErr  string
	}{
		{
			name: "all rows loaded",
			response: func(label string) string {
				return `{"Status":"Success","Label":"` + label + `","NumberTotalRows":2,"NumberLoadedRows":2,"NumberFilteredRows":0,"NumberUnselectedRows":0}`
			},
		},
		{
			name: "filtered row rejected",
			response: func(label string) string {
				return `{"Status":"Success","Label":"` + label + `","NumberTotalRows":2,"NumberLoadedRows":1,"NumberFilteredRows":1,"NumberUnselectedRows":0}`
			},
			wantErr: "NumberLoadedRows is 1 instead of 2",
		},
		{
			name: "unselected row rejected",
			response: func(label string) string {
				return `{"Status":"Success","Label":"` + label + `","NumberTotalRows":2,"NumberLoadedRows":1,"NumberFilteredRows":0,"NumberUnselectedRows":1}`
			},
			wantErr: "NumberUnselectedRows is 1 instead of 0",
		},
		{
			name: "missing unselected count rejected",
			response: func(label string) string {
				return `{"Status":"Success","Label":"` + label + `","NumberTotalRows":2,"NumberLoadedRows":2,"NumberFilteredRows":0}`
			},
			wantErr: "NumberUnselectedRows is <nil> instead of 0",
		},
		{
			name: "label mismatch rejected",
			response: func(_ string) string {
				return `{"Status":"Success","Label":"other_label","NumberTotalRows":2,"NumberLoadedRows":2,"NumberFilteredRows":0,"NumberUnselectedRows":0}`
			},
			wantErr: "Label is other_label",
		},
		{
			name: "label already exists rejected even when finished",
			response: func(label string) string {
				return `{"Status":"Label Already Exists","ExistingJobStatus":"FINISHED","Label":"` + label + `"}`
			},
			wantErr: "Status is Label Already Exists",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(tc.response(r.Header.Get("label"))))
			}))
			defer srv.Close()

			raw, _ := json.Marshal(map[string]any{
				"loadUrl":          srv.URL,
				"database":         "db1",
				"table":            "t1",
				"batchSize":        10,
				"column":           []string{"id"},
				"strictLoadResult": true,
			})
			w := NewWriter()
			if err := w.Init(raw, "job-strict"); err != nil {
				t.Fatalf("Init: %v", err)
			}
			b := newTestBatch(2)
			_ = w.Prepare(context.Background(), b.Schema)
			sw, _ := w.OpenSplit(context.Background(), "s0")
			_ = sw.WriteBatch(context.Background(), b)
			err := sw.Commit(context.Background())

			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got %v", tc.wantErr, err)
			}
		})
	}
}

func TestStrictLoadResultPublishTimeoutPolling(t *testing.T) {
	t.Run("retries transient error and switches host until visible", func(t *testing.T) {
		var fe1Polls, fe2Polls atomic.Int32
		fe1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut {
				lbl := r.Header.Get("label")
				_, _ = w.Write([]byte(`{"Status":"Publish Timeout","Label":"` + lbl + `","NumberTotalRows":2,"NumberLoadedRows":2,"NumberFilteredRows":0,"NumberUnselectedRows":0}`))
				return
			}
			fe1Polls.Add(1)
			http.Error(w, "temporary error", http.StatusBadGateway)
		}))
		defer fe1.Close()

		fe2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := fe2Polls.Add(1)
			if n == 1 {
				_, _ = w.Write([]byte(`{"data":"COMMITTED"}`))
				return
			}
			_, _ = w.Write([]byte(`{"data":"VISIBLE"}`))
		}))
		defer fe2.Close()

		raw, _ := json.Marshal(map[string]any{
			"loadUrl":          []string{fe1.URL, fe2.URL},
			"database":         "db1",
			"table":            "t1",
			"batchSize":        10,
			"column":           []string{"id"},
			"strictLoadResult": true,
		})
		w := NewWriter()
		if err := w.Init(raw, "job-pt"); err != nil {
			t.Fatalf("Init: %v", err)
		}
		w.publishPollBaseDur = time.Millisecond
		w.maxPublishWait = 2 * time.Second

		b := newTestBatch(2)
		_ = w.Prepare(context.Background(), b.Schema)
		sw, _ := w.OpenSplit(context.Background(), "s0")
		_ = sw.WriteBatch(context.Background(), b)
		if err := sw.Commit(context.Background()); err != nil {
			t.Fatalf("expected commit to succeed once visible, got: %v", err)
		}
		if fe1Polls.Load() < 1 || fe2Polls.Load() < 2 {
			t.Fatalf("expected failover poll across hosts, got fe1=%d fe2=%d", fe1Polls.Load(), fe2Polls.Load())
		}
	})

	t.Run("bad row counts fail without polling", func(t *testing.T) {
		var polls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut {
				lbl := r.Header.Get("label")
				_, _ = w.Write([]byte(`{"Status":"Publish Timeout","Label":"` + lbl + `","NumberTotalRows":2,"NumberLoadedRows":1,"NumberFilteredRows":1,"NumberUnselectedRows":0}`))
				return
			}
			polls.Add(1)
			_, _ = w.Write([]byte(`{"data":"VISIBLE"}`))
		}))
		defer srv.Close()

		raw, _ := json.Marshal(map[string]any{
			"loadUrl":          srv.URL,
			"database":         "db1",
			"table":            "t1",
			"batchSize":        10,
			"column":           []string{"id"},
			"strictLoadResult": true,
		})
		w := NewWriter()
		_ = w.Init(raw, "job-pt-bad")
		w.publishPollBaseDur = time.Millisecond
		b := newTestBatch(2)
		_ = w.Prepare(context.Background(), b.Schema)
		sw, _ := w.OpenSplit(context.Background(), "s0")
		_ = sw.WriteBatch(context.Background(), b)
		err := sw.Commit(context.Background())
		if err == nil || !strings.Contains(err.Error(), "NumberFilteredRows is 1 instead of 0") {
			t.Fatalf("expected row count error, got: %v", err)
		}
		if polls.Load() != 0 {
			t.Fatalf("expected 0 polls when row counts fail, got %d", polls.Load())
		}
	})

	t.Run("aborted state fails", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut {
				lbl := r.Header.Get("label")
				_, _ = w.Write([]byte(`{"Status":"Publish Timeout","Label":"` + lbl + `","NumberTotalRows":2,"NumberLoadedRows":2,"NumberFilteredRows":0,"NumberUnselectedRows":0}`))
				return
			}
			_, _ = w.Write([]byte(`{"data":"ABORTED"}`))
		}))
		defer srv.Close()

		raw, _ := json.Marshal(map[string]any{
			"loadUrl":          srv.URL,
			"database":         "db1",
			"table":            "t1",
			"batchSize":        10,
			"column":           []string{"id"},
			"strictLoadResult": true,
		})
		w := NewWriter()
		_ = w.Init(raw, "job-pt-aborted")
		w.publishPollBaseDur = time.Millisecond
		w.maxPublishWait = time.Second
		b := newTestBatch(2)
		_ = w.Prepare(context.Background(), b.Schema)
		sw, _ := w.OpenSplit(context.Background(), "s0")
		_ = sw.WriteBatch(context.Background(), b)
		err := sw.Commit(context.Background())
		if err == nil || !strings.Contains(err.Error(), "ABORTED") {
			t.Fatalf("expected ABORTED error, got: %v", err)
		}
	})

	t.Run("timeout fails with committed hint", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut {
				lbl := r.Header.Get("label")
				_, _ = w.Write([]byte(`{"Status":"Publish Timeout","Label":"` + lbl + `","NumberTotalRows":2,"NumberLoadedRows":2,"NumberFilteredRows":0,"NumberUnselectedRows":0}`))
				return
			}
			_, _ = w.Write([]byte(`{"data":"COMMITTED"}`))
		}))
		defer srv.Close()

		raw, _ := json.Marshal(map[string]any{
			"loadUrl":          srv.URL,
			"database":         "db1",
			"table":            "t1",
			"batchSize":        10,
			"column":           []string{"id"},
			"strictLoadResult": true,
		})
		w := NewWriter()
		_ = w.Init(raw, "job-pt-timeout")
		w.publishPollBaseDur = 5 * time.Millisecond
		w.maxPublishWait = 30 * time.Millisecond
		b := newTestBatch(2)
		_ = w.Prepare(context.Background(), b.Schema)
		sw, _ := w.OpenSplit(context.Background(), "s0")
		_ = sw.WriteBatch(context.Background(), b)
		err := sw.Commit(context.Background())
		if err == nil || !strings.Contains(err.Error(), "committed, but not visible after") {
			t.Fatalf("expected publish timeout error, got: %v", err)
		}
	})
}
