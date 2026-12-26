package jdbcbridge

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

type collectSink struct {
	rows    int
	batches []*columnar.Batch
}

func (c *collectSink) Send(_ context.Context, b *columnar.Batch) error {
	c.rows += b.NumRows
	c.batches = append(c.batches, b)
	return nil
}

func newMockBridgeHandler() (http.Handler, *[]string, *[][]any, *sync.Mutex) {
	var mu sync.Mutex
	var execSQLs []string
	var writtenRows [][]any

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/probe", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(probeResponse{
			Schema: []schemaFieldDTO{
				{Name: "id", Type: "long"},
				{Name: "name", Type: "string"},
				{Name: "score", Type: "double"},
			},
			Splits: []probeSplitDTO{
				{ID: "split-0", Query: "SELECT id, name, score FROM t WHERE id < 2"},
				{ID: "split-1", Query: "SELECT id, name, score FROM t WHERE id >= 2"},
			},
		})
	})
	mux.HandleFunc("/v1/read", func(w http.ResponseWriter, r *http.Request) {
		var req readRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Query == "SELECT id, name, score FROM t WHERE id < 2" {
			_, _ = w.Write([]byte("[1, \"北京_UTF8\", 99.5]\n"))
		} else {
			_, _ = w.Write([]byte("[2, null, -3.25]\n"))
		}
	})
	mux.HandleFunc("/v1/exec", func(w http.ResponseWriter, r *http.Request) {
		var req execRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		execSQLs = append(execSQLs, req.SQLs...)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/v1/write", func(w http.ResponseWriter, r *http.Request) {
		var req writeRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		writtenRows = append(writtenRows, req.Rows...)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})
	return mux, &execSQLs, &writtenRows, &mu
}

func TestJDBCBridgeRoundtripTCPAndUDS(t *testing.T) {
	// 1. Test over HTTP/TCP
	handler, execSQLs, writtenRows, mu := newMockBridgeHandler()
	srv := httptest.NewServer(handler)
	defer srv.Close()

	runBridgeRoundtrip(t, srv.URL, "dmreader", "dmwriter", execSQLs, writtenRows, mu)

	// 2. Test over Unix Domain Socket (unix://) using a short /tmp path to
	// stay well under macOS's 104-byte sun_path limit.
	tmpSock, err := os.CreateTemp("/tmp", "addax-uds-*.sock")
	if err != nil {
		t.Fatalf("create temp sock path: %v", err)
	}
	sockPath := tmpSock.Name()
	_ = tmpSock.Close()
	_ = os.Remove(sockPath)
	defer os.Remove(sockPath)

	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	handler2, execSQLs2, writtenRows2, mu2 := newMockBridgeHandler()
	udsSrv := &http.Server{Handler: handler2}
	go func() { _ = udsSrv.Serve(ln) }()
	defer udsSrv.Close()

	runBridgeRoundtrip(t, "unix://"+sockPath, "kingbasereader", "kingbasewriter", execSQLs2, writtenRows2, mu2)
}

func runBridgeRoundtrip(t *testing.T, endpoint, rName, wName string, execSQLs *[]string, writtenRows *[][]any, mu *sync.Mutex) {
	t.Helper()
	ctx := context.Background()

	reader, err := spi.NewReader(rName)
	if err != nil {
		t.Fatalf("NewReader(%s): %v", rName, err)
	}
	rParam, _ := json.Marshal(map[string]any{
		"bridgeEndpoint": endpoint,
		"username":       "u",
		"password":       "p",
		"splitPk":        "id",
		"connection":     []map[string]any{{"jdbcUrl": []string{"jdbc:dm://127.0.0.1:5236"}, "table": []string{"t"}}},
	})
	if err := reader.Init(rParam); err != nil {
		t.Fatalf("reader Init: %v", err)
	}
	splits, err := reader.Plan(2)
	if err != nil || len(splits) != 2 {
		t.Fatalf("Plan: len=%d err=%v", len(splits), err)
	}

	writer, err := spi.NewWriter(wName)
	if err != nil {
		t.Fatalf("NewWriter(%s): %v", wName, err)
	}
	wParam, _ := json.Marshal(map[string]any{
		"bridgeEndpoint": endpoint,
		"username":       "u",
		"password":       "p",
		"preSql":         []string{"TRUNCATE TABLE @table"},
		"postSql":        []string{"ANALYZE TABLE @table"},
		"connection":     []map[string]any{{"jdbcUrl": []string{"jdbc:dm://127.0.0.1:5236"}, "table": []string{"dst_t"}}},
	})
	if err := writer.Init(wParam, "job-bridge-1"); err != nil {
		t.Fatalf("writer Init: %v", err)
	}
	if err := writer.Prepare(ctx, reader.Schema()); err != nil {
		t.Fatalf("writer Prepare: %v", err)
	}

	pool := columnar.NewBoundedPool(reader.Schema(), 4, 8)
	sink := &collectSink{}
	for _, sp := range splits {
		if err := reader.ReadSplit(ctx, sp, pool, sink); err != nil {
			t.Fatalf("ReadSplit %s: %v", sp.ID, err)
		}
	}
	if sink.rows != 2 {
		t.Fatalf("read rows = %d, want 2", sink.rows)
	}

	sw, err := writer.OpenSplit(ctx, "split-0")
	if err != nil {
		t.Fatalf("OpenSplit: %v", err)
	}
	for _, b := range sink.batches {
		if err := sw.WriteBatch(ctx, b); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
	}
	if err := sw.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := writer.CommitJob(ctx, []string{"split-0"}); err != nil {
		t.Fatalf("CommitJob: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(*execSQLs) != 2 || (*execSQLs)[0] != "TRUNCATE TABLE dst_t" || (*execSQLs)[1] != "ANALYZE TABLE dst_t" {
		t.Fatalf("unexpected execSQLs: %v", *execSQLs)
	}
	if len(*writtenRows) != 2 {
		t.Fatalf("writtenRows = %d, want 2", len(*writtenRows))
	}
}
