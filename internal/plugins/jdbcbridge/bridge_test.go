package jdbcbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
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

func TestJDBCBridgeAutoStartSingleFlight(t *testing.T) {
	// Reserve a free ephemeral port, then release it so the launcher can bind it on demand.
	probeLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := probeLn.Addr().(*net.TCPAddr).Port
	_ = probeLn.Close()

	var launchCount atomic.Int32
	var srvMu sync.Mutex
	var launchedSrv *http.Server
	defer func() {
		srvMu.Lock()
		if launchedSrv != nil {
			_ = launchedSrv.Close()
		}
		srvMu.Unlock()
	}()

	lockDir := t.TempDir()
	endpoint := fmt.Sprintf("http://127.0.0.1:%d", port)
	client := newBridgeClient(endpoint, 5*time.Second, bridgeAutoStartConfig{
		Enabled:      true,
		StartTimeout: 5 * time.Second,
		LockDir:      lockDir,
		Launcher: func(host string, p int) error {
			launchCount.Add(1)
			ln, err := net.Listen("tcp", fmt.Sprintf("%s:%d", host, p))
			if err != nil {
				return err
			}
			mux := http.NewServeMux()
			mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"status":"ok"}`))
			})
			s := &http.Server{Handler: mux}
			srvMu.Lock()
			launchedSrv = s
			srvMu.Unlock()
			go func() { _ = s.Serve(ln) }()
			return nil
		},
	})

	const callers = 8
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- client.ensureRunning(context.Background())
		}()
	}
	wg.Wait()
	close(errs)

	for e := range errs {
		if e != nil {
			t.Fatalf("ensureRunning failed: %v", e)
		}
	}
	if got := launchCount.Load(); got != 1 {
		t.Fatalf("launcher invoked %d times, want exactly 1", got)
	}
}

func TestJDBCBridgeRetryOn429(t *testing.T) {
	var jsonAttempts atomic.Int32
	var streamAttempts atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/exec":
			if jsonAttempts.Add(1) <= 2 {
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte("pool exhausted"))
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "/v1/read":
			if streamAttempts.Add(1) <= 2 {
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte("pool exhausted"))
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("[1, \"ok\"]\n"))
		}
	}))
	defer srv.Close()

	cl := newBridgeClient(srv.URL, 5*time.Second, bridgeAutoStartConfig{Enabled: false})
	if err := cl.postJSON(context.Background(), "/v1/exec", map[string]any{"sqls": []string{"SELECT 1"}}, nil); err != nil {
		t.Fatalf("postJSON 429 retry failed: %v", err)
	}
	if jsonAttempts.Load() != 3 {
		t.Fatalf("postJSON attempts = %d, want 3", jsonAttempts.Load())
	}

	rc, err := cl.postStream(context.Background(), "/v1/read", map[string]any{"query": "SELECT 1"})
	if err != nil {
		t.Fatalf("postStream 429 retry failed: %v", err)
	}
	body, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(body) != "[1, \"ok\"]\n" || streamAttempts.Load() != 3 {
		t.Fatalf("postStream got %q in %d attempts", string(body), streamAttempts.Load())
	}
}
