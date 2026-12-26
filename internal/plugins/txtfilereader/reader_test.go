package txtfilereader

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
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
	// Snapshot values because pool ownership returns to caller if released;
	// here tests keep batches directly without releasing until end.
	c.batches = append(c.batches, batch)
	c.rows += batch.NumRows
	return nil
}

func TestTxtFileReaderCSVGzipAndProjection(t *testing.T) {
	dir := t.TempDir()

	plainPath := filepath.Join(dir, "part1.csv")
	content := "id,full name,amount,active,created\n1,\"Alice, A\",12.5,true,2024-05-01\n2,Bob,<null>,false,2024-05-02\n"
	if err := os.WriteFile(plainPath, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}

	gzPath := filepath.Join(dir, "part2.csv.gz")
	f, err := os.Create(gzPath)
	if err != nil {
		t.Fatal(err)
	}
	gz := gzip.NewWriter(f)
	if _, err := gz.Write([]byte("id,full name,amount,active,created\n3,Charlie,99.75,true,2024-05-03\n")); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	param, _ := json.Marshal(map[string]any{
		"path":           []string{plainPath, gzPath},
		"fieldDelimiter": ",",
		"skipHeader":     true,
		"nullFormat":     "<null>",
		"column": []map[string]any{
			{"name": "full name", "type": "string"},
			{"name": "id", "type": "long"},
			{"name": "amount", "type": "double"},
			{"name": "active", "type": "boolean"},
			{"name": "created", "type": "date", "format": "yyyy-MM-dd"},
			{"value": "tag", "type": "string"},
		},
	})

	r := &Reader{}
	if err := r.Init(param); err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	defer r.Close()

	splits, err := r.Plan(2)
	if err != nil {
		t.Fatalf("Plan failed: %v", err)
	}
	if len(splits) != 2 {
		t.Fatalf("expected 2 splits, got %d", len(splits))
	}

	pool := columnar.NewBoundedPool(r.Schema(), 4, 16)
	sink := &collectSink{}
	for _, sp := range splits {
		if err := r.ReadSplit(context.Background(), sp, pool, sink); err != nil {
			t.Fatalf("ReadSplit(%s) failed: %v", sp.ID, err)
		}
	}

	if sink.rows != 3 {
		t.Fatalf("expected 3 rows, got %d", sink.rows)
	}

	b0 := sink.batches[0]
	if got := string(b0.Columns[0].BytesAt(0)); got != "Alice, A" {
		t.Fatalf("expected 'Alice, A', got %q", got)
	}
	if got := b0.Columns[1].Int64s[0]; got != 1 {
		t.Fatalf("expected id=1, got %d", got)
	}
	if !b0.Columns[2].IsNull(1) {
		t.Fatalf("expected row 1 amount to be null")
	}
	wantDate := time.Date(2024, 5, 1, 0, 0, 0, 0, time.UTC).UnixMicro()
	if got := b0.Columns[4].Int64s[0]; got != wantDate {
		t.Fatalf("expected date %d, got %d", wantDate, got)
	}
	if got := string(b0.Columns[5].BytesAt(0)); got != "tag" {
		t.Fatalf("expected constant 'tag', got %q", got)
	}
}

func TestTxtFileReaderSpecialFilenameAndWildcard(t *testing.T) {
	dir := t.TempDir()
	// Filename ending with ']' tests literal-path handling before globbing.
	special := filepath.Join(dir, "ends_with_]")
	if err := os.WriteFile(special, []byte("a.1\nb.2\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	param, _ := json.Marshal(map[string]any{
		"path":           special,
		"fieldDelimiter": ".",
		"column":         []string{"*"},
	})
	r := &Reader{}
	if err := r.Init(param); err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	splits, err := r.Plan(1)
	if err != nil || len(splits) != 1 {
		t.Fatalf("Plan failed: %v (len=%d)", err, len(splits))
	}
	pool := columnar.NewBoundedPool(r.Schema(), 2, 16)
	sink := &collectSink{}
	if err := r.ReadSplit(context.Background(), splits[0], pool, sink); err != nil {
		t.Fatalf("ReadSplit failed: %v", err)
	}
	if sink.rows != 2 {
		t.Fatalf("expected 2 rows, got %d", sink.rows)
	}
	if got := string(sink.batches[0].Columns[0].BytesAt(1)); got != "b" {
		t.Fatalf("expected 'b', got %q", got)
	}
}

var _ spi.Reader = (*Reader)(nil)
