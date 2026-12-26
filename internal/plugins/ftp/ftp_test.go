package ftpplugin

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path"
	"sync"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

type collectSink struct {
	batches []*columnar.Batch
	rows    int
}

func (c *collectSink) Send(_ context.Context, batch *columnar.Batch) error {
	c.batches = append(c.batches, batch)
	c.rows += batch.NumRows
	return nil
}

// memRemoteFS implements remoteFS in memory so ftpreader/ftpwriter protocol logic
// can be tested deterministically without external FTP/SFTP servers.
type memRemoteFS struct {
	mu    sync.Mutex
	files map[string][]byte
	dirs  map[string]bool
}

func newMemRemoteFS() *memRemoteFS {
	return &memRemoteFS{
		files: map[string][]byte{},
		dirs:  map[string]bool{"/": true},
	}
}

func (m *memRemoteFS) List(dir string) ([]remoteEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cleanDir := path.Clean(dir)
	var out []remoteEntry
	for k := range m.files {
		if path.Dir(k) == cleanDir {
			out = append(out, remoteEntry{Name: path.Base(k), IsDir: false})
		}
	}
	return out, nil
}

func (m *memRemoteFS) Stat(p string) (bool, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	clean := path.Clean(p)
	if m.dirs[clean] {
		return true, true, nil
	}
	if _, ok := m.files[clean]; ok {
		return false, true, nil
	}
	return false, false, nil
}

func (m *memRemoteFS) MkdirAll(dir string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dirs[path.Clean(dir)] = true
	return nil
}

func (m *memRemoteFS) Remove(p string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.files, path.Clean(p))
	return nil
}

func (m *memRemoteFS) Rename(oldPath, newPath string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	o, n := path.Clean(oldPath), path.Clean(newPath)
	data, ok := m.files[o]
	if !ok {
		return os.ErrNotExist
	}
	m.files[n] = data
	delete(m.files, o)
	return nil
}

func (m *memRemoteFS) Open(p string) (io.ReadCloser, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	data, ok := m.files[path.Clean(p)]
	if !ok {
		return nil, os.ErrNotExist
	}
	cp := append([]byte(nil), data...)
	return io.NopCloser(bytes.NewReader(cp)), nil
}

func (m *memRemoteFS) Upload(p string, r io.Reader) error {
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.files[path.Clean(p)] = data
	return nil
}

func (m *memRemoteFS) Close() error { return nil }

func TestFTPConfigValidationAndPortParsing(t *testing.T) {
	cfg, err := parseConnConfig("sftp", "127.0.0.1", json.RawMessage(`"2222"`), "u", "p", "", 10)
	if err != nil || cfg.Port != 2222 || cfg.Protocol != "sftp" {
		t.Fatalf("unexpected sftp config: %+v err=%v", cfg, err)
	}
	cfg2, err := parseConnConfig("", "ftp.example.com", nil, "u", "p", "", 0)
	if err != nil || cfg2.Port != 21 || cfg2.Protocol != "ftp" {
		t.Fatalf("unexpected default ftp config: %+v err=%v", cfg2, err)
	}
	if _, err := parseConnConfig("scp", "127.0.0.1", nil, "", "", "", 0); err == nil {
		t.Fatalf("expected error for unsupported protocol")
	}
}

func TestFTPRoundtripGzipAndHeader(t *testing.T) {
	mem := newMemRemoteFS()
	dialer := func(connConfig) (remoteFS, error) { return mem, nil }

	ctx := context.Background()
	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "id", Type: columnar.TypeLong},
			{Name: "name", Type: columnar.TypeString},
			{Name: "d", Type: columnar.TypeDate},
		},
	}
	b := columnar.NewBatch(schema, 4)
	b.Columns[0].AppendInt64(10)
	b.Columns[1].AppendString("alpha")
	b.Columns[2].AppendInt64(time.Date(2025, 4, 1, 0, 0, 0, 0, time.UTC).UnixMicro())
	b.Columns[0].AppendInt64(20)
	b.Columns[1].AppendNull()
	b.Columns[2].AppendInt64(time.Date(2025, 4, 2, 0, 0, 0, 0, time.UTC).UnixMicro())
	b.NumRows = 2

	wParam, _ := json.Marshal(map[string]any{
		"protocol":       "sftp",
		"host":           "127.0.0.1",
		"port":           "2222",
		"username":       "tester",
		"password":       "secret",
		"path":           "/upload/e2e",
		"fileName":       "plain",
		"fileFormat":     "csv",
		"compress":       "gzip",
		"writeMode":      "truncate",
		"fieldDelimiter": ",",
		"nullFormat":     "<null>",
		"dateFormat":     "yyyy-MM-dd",
		"header":         []string{"id", "name", "d"},
	})
	w := &Writer{dial: dialer}
	if err := w.Init(wParam, "job-ftp"); err != nil {
		t.Fatalf("writer Init: %v", err)
	}
	if err := w.Prepare(ctx, schema); err != nil {
		t.Fatalf("writer Prepare: %v", err)
	}
	sw, err := w.OpenSplit(ctx, "split-0000")
	if err != nil {
		t.Fatalf("OpenSplit: %v", err)
	}
	if err := sw.WriteBatch(ctx, b); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if err := sw.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	rParam, _ := json.Marshal(map[string]any{
		"protocol":       "sftp",
		"host":           "127.0.0.1",
		"port":           2222,
		"username":       "tester",
		"password":       "secret",
		"path":           []string{"/upload/e2e/plain*"},
		"compress":       "gzip",
		"fieldDelimiter": ",",
		"skipHeader":     true,
		"nullFormat":     "<null>",
		"column": []map[string]any{
			{"index": 0, "type": "long"},
			{"index": 1, "type": "string"},
			{"index": 2, "type": "date", "format": "yyyy-MM-dd"},
		},
	})
	r := &Reader{dial: dialer}
	if err := r.Init(rParam); err != nil {
		t.Fatalf("reader Init: %v", err)
	}
	splits, err := r.Plan(1)
	if err != nil || len(splits) != 1 {
		t.Fatalf("Plan: %v (len=%d)", err, len(splits))
	}
	pool := columnar.NewBoundedPool(r.Schema(), 2, 16)
	sink := &collectSink{}
	if err := r.ReadSplit(ctx, splits[0], pool, sink); err != nil {
		t.Fatalf("ReadSplit: %v", err)
	}
	if sink.rows != 2 {
		t.Fatalf("expected 2 rows, got %d", sink.rows)
	}
	got := sink.batches[0]
	if got.Columns[0].Int64s[0] != 10 || string(got.Columns[1].BytesAt(0)) != "alpha" || !got.Columns[1].IsNull(1) {
		t.Fatalf("unexpected roundtrip values")
	}
}

var (
	_ spi.Reader = (*Reader)(nil)
	_ spi.Writer = (*Writer)(nil)
)
