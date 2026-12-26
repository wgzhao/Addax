package s3plugin

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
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

// minimalS3Server implements path-style ListObjectsV2, PutObject, GetObject, and DeleteObjects
// so s3writer and s3reader can be roundtrip-tested via httptest.Server without external services.
type minimalS3Server struct {
	mu      sync.Mutex
	objects map[string][]byte // "bucket/key" -> payload
}

func (m *minimalS3Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	parts := strings.SplitN(trimmed, "/", 2)
	bucket := parts[0]
	key := ""
	if len(parts) == 2 {
		key = parts[1]
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2" {
		prefix := r.URL.Query().Get("prefix")
		type content struct {
			Key  string `xml:"Key"`
			Size int    `xml:"Size"`
		}
		type listResult struct {
			XMLName     xml.Name  `xml:"ListBucketResult"`
			Name        string    `xml:"Name"`
			Prefix      string    `xml:"Prefix"`
			IsTruncated bool      `xml:"IsTruncated"`
			Contents    []content `xml:"Contents"`
		}
		var keys []string
		for fullKey := range m.objects {
			if strings.HasPrefix(fullKey, bucket+"/") {
				k := strings.TrimPrefix(fullKey, bucket+"/")
				if strings.HasPrefix(k, prefix) {
					keys = append(keys, k)
				}
			}
		}
		sort.Strings(keys)
		res := listResult{Name: bucket, Prefix: prefix}
		for _, k := range keys {
			res.Contents = append(res.Contents, content{Key: k, Size: len(m.objects[bucket+"/"+k])})
		}
		w.Header().Set("Content-Type", "application/xml")
		_ = xml.NewEncoder(w).Encode(res)
		return
	}

	if r.Method == http.MethodPost && r.URL.Query().Has("delete") {
		w.Header().Set("Content-Type", "application/xml")
		_, _ = io.WriteString(w, `<DeleteResult></DeleteResult>`)
		return
	}

	full := bucket + "/" + key
	switch r.Method {
	case http.MethodPut:
		data, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		m.objects[full] = data
		w.WriteHeader(http.StatusOK)
	case http.MethodGet:
		data, ok := m.objects[full]
		if !ok {
			http.Error(w, "Not Found", http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func TestS3RoundtripWithMockEndpoint(t *testing.T) {
	store := &minimalS3Server{objects: map[string][]byte{}}
	srv := httptest.NewServer(store)
	defer srv.Close()

	ctx := context.Background()
	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "id", Type: columnar.TypeLong},
			{Name: "name", Type: columnar.TypeString},
			{Name: "score", Type: columnar.TypeDouble},
			{Name: "active", Type: columnar.TypeBool},
			{Name: "d", Type: columnar.TypeDate},
		},
	}

	b := columnar.NewBatch(schema, 4)
	b.Columns[0].AppendInt64(1)
	b.Columns[1].AppendString("alice")
	b.Columns[2].AppendFloat64(42.5)
	b.Columns[3].AppendBool(true)
	b.Columns[4].AppendInt64(time.Date(2025, 2, 1, 0, 0, 0, 0, time.UTC).UnixMicro())
	b.Columns[0].AppendInt64(2)
	b.Columns[1].AppendNull()
	b.Columns[2].AppendFloat64(10.0)
	b.Columns[3].AppendBool(false)
	b.Columns[4].AppendInt64(time.Date(2025, 2, 2, 0, 0, 0, 0, time.UTC).UnixMicro())
	b.NumRows = 2

	wParam, _ := json.Marshal(map[string]any{
		"endpoint":               srv.URL,
		"region":                 "us-east-1",
		"accessId":               "test",
		"accessKey":              "secret",
		"pathStyleAccessEnabled": true,
		"bucket":                 "addax-bucket",
		"object":                 "data/part.csv",
		"fileFormat":             "csv",
		"writeMode":              "truncate",
		"fieldDelimiter":         ",",
		"nullFormat":             "<null>",
		"dateFormat":             "yyyy-MM-dd",
	})

	w := &Writer{}
	if err := w.Init(wParam, "job-s3"); err != nil {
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
		"endpoint":               srv.URL,
		"region":                 "us-east-1",
		"accessId":               "test",
		"accessKey":              "secret",
		"pathStyleAccessEnabled": true,
		"bucket":                 "addax-bucket",
		"object":                 []string{"data/part_*.csv"},
		"fileFormat":             "csv",
		"fieldDelimiter":         ",",
		"nullFormat":             "<null>",
		"column": []map[string]any{
			{"index": 0, "type": "long"},
			{"index": 1, "type": "string"},
			{"index": 2, "type": "double"},
			{"index": 3, "type": "boolean"},
			{"index": 4, "type": "date", "format": "yyyy-MM-dd"},
		},
	})
	r := &Reader{}
	if err := r.Init(rParam); err != nil {
		t.Fatalf("reader Init: %v", err)
	}
	splits, err := r.Plan(2)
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
	if got.Columns[0].Int64s[0] != 1 || string(got.Columns[1].BytesAt(0)) != "alice" || !got.Columns[1].IsNull(1) {
		t.Fatalf("unexpected s3 roundtrip values")
	}
}

var (
	_ spi.Reader = (*Reader)(nil)
	_ spi.Writer = (*Writer)(nil)
)
