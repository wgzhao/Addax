package hdfsplugin

import (
	"context"
	"encoding/json"
	"os"
	osuser "os/user"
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
	c.batches = append(c.batches, batch)
	c.rows += batch.NumRows
	return nil
}

func TestHDFSConfigParsing(t *testing.T) {
	cfg, err := parseHDFSConfig("hdfs://namenode.local:9000", "etl", "", nil)
	if err != nil || cfg.IsLocal || len(cfg.Addresses) != 1 || cfg.Addresses[0] != "namenode.local:9000" || cfg.User != "etl" {
		t.Fatalf("unexpected hdfs config: %+v err=%v", cfg, err)
	}
	cfgDefaultPort, err := parseHDFSConfig("hdfs://nn1", "", "", nil)
	if err != nil || cfgDefaultPort.Addresses[0] != "nn1:8020" {
		t.Fatalf("expected default port 8020, got %+v err=%v", cfgDefaultPort, err)
	}
	if _, err := parseHDFSConfig("s3a://bucket", "", "", nil); err == nil {
		t.Fatalf("expected error for unsupported scheme")
	}
	for _, ft := range []string{"TEXT", "CSV", "PARQUET", "ORC"} {
		if _, err := validateFileType(ft); err != nil {
			t.Fatalf("expected supported fileType %s, got err: %v", ft, err)
		}
	}
	if _, err := validateFileType("AVRO"); err == nil {
		t.Fatalf("expected error for unsupported fileType AVRO")
	}

	siteFile := filepath.Join(t.TempDir(), "hdfs-site.xml")
	xmlData := `<configuration>
		<property><name>dfs.nameservices</name><value>yytz</value></property>
		<property><name>dfs.ha.namenodes.yytz</name><value>nn1,nn2</value></property>
		<property><name>dfs.namenode.rpc-address.yytz.nn1</name><value>nn01.example.com:8020</value></property>
		<property><name>dfs.namenode.rpc-address.yytz.nn2</name><value>nn02.example.com:8020</value></property>
	</configuration>`
	if err := os.WriteFile(siteFile, []byte(xmlData), 0o644); err != nil {
		t.Fatalf("write hdfs-site.xml: %v", err)
	}
	haCfg, err := parseHDFSConfig("hdfs://yytz", "hdfs", siteFile, nil)
	if err != nil || len(haCfg.Addresses) != 2 || haCfg.Addresses[0] != "nn01.example.com:8020" || haCfg.Addresses[1] != "nn02.example.com:8020" {
		t.Fatalf("expected HA namenodes resolved from hdfsSitePath, got %+v err=%v", haCfg, err)
	}
	haMapCfg, err := parseHDFSConfig("hdfs://ns1", "", "", map[string]string{
		"dfs.ha.namenodes.ns1":             "a,b",
		"dfs.namenode.rpc-address.ns1.a":   "10.0.0.1:8020",
		"dfs.namenode.rpc-address.ns1.b":   "10.0.0.2:8020",
		"dfs.client.use.datanode.hostname": "true",
	})
	if err != nil || len(haMapCfg.Addresses) != 2 || !haMapCfg.UseDatanodeHostname {
		t.Fatalf("expected HA namenodes resolved from hadoopConfig, got %+v err=%v", haMapCfg, err)
	}
}

func TestHDFSUserResolution(t *testing.T) {
	t.Setenv("HADOOP_USER_NAME", "envuser")

	// Explicit parameter takes precedence over HADOOP_USER_NAME.
	cfg, err := parseHDFSConfig("hdfs://nn1:8020", "paramuser", "", nil)
	if err != nil || cfg.User != "paramuser" {
		t.Fatalf("expected paramuser, got %q err=%v", cfg.User, err)
	}

	// HADOOP_USER_NAME is used when no explicit user is provided.
	cfg, err = parseHDFSConfig("hdfs://nn1:8020", "", "", nil)
	if err != nil || cfg.User != "envuser" {
		t.Fatalf("expected envuser from HADOOP_USER_NAME, got %q err=%v", cfg.User, err)
	}

	// When neither parameter nor HADOOP_USER_NAME is set, fall back to the current OS user.
	t.Setenv("HADOOP_USER_NAME", "")
	cur, err := osuser.Current()
	if err != nil {
		t.Fatalf("os/user.Current: %v", err)
	}
	cfg, err = parseHDFSConfig("hdfs://nn1:8020", "", "", nil)
	if err != nil || cfg.User != cur.Username {
		t.Fatalf("expected current OS user %q, got %q err=%v", cur.Username, cfg.User, err)
	}
}

func TestHDFSLocalFileSchemeRoundtrip(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "id", Type: columnar.TypeLong},
			{Name: "name", Type: columnar.TypeString},
			{Name: "price", Type: columnar.TypeDouble},
			{Name: "active", Type: columnar.TypeBool},
			{Name: "d", Type: columnar.TypeDate},
		},
	}

	b := columnar.NewBatch(schema, 4)
	b.Columns[0].AppendInt64(1)
	b.Columns[1].AppendString("widget")
	b.Columns[2].AppendFloat64(12.34)
	b.Columns[3].AppendBool(true)
	b.Columns[4].AppendInt64(time.Date(2025, 5, 1, 0, 0, 0, 0, time.UTC).UnixMicro())
	b.Columns[0].AppendInt64(2)
	b.Columns[1].AppendNull()
	b.Columns[2].AppendFloat64(56.78)
	b.Columns[3].AppendBool(false)
	b.Columns[4].AppendInt64(time.Date(2025, 5, 2, 0, 0, 0, 0, time.UTC).UnixMicro())
	b.NumRows = 2

	wParam, _ := json.Marshal(map[string]any{
		"defaultFS":      "file:///",
		"path":           dir,
		"fileName":       "e2e_src",
		"fileType":       "TEXT",
		"fieldDelimiter": ",",
		"writeMode":      "overwrite",
		"nullFormat":     "<null>",
		"dateFormat":     "yyyy-MM-dd",
	})

	w := &Writer{}
	if err := w.Init(wParam, "job-hdfs"); err != nil {
		t.Fatalf("writer Init: %v", err)
	}
	defer w.Close()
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
	if err := w.CommitJob(ctx, []string{"split-0000"}); err != nil {
		t.Fatalf("CommitJob: %v", err)
	}

	rParam, _ := json.Marshal(map[string]any{
		"defaultFS":      "file:///",
		"path":           dir,
		"fileType":       "TEXT",
		"fieldDelimiter": ",",
		"nullFormat":     "<null>",
		"column": []map[string]any{
			{"index": 0, "type": "bigint"},
			{"index": 1, "type": "varchar(20)"},
			{"index": 2, "type": "decimal(12,2)"},
			{"index": 3, "type": "boolean"},
			{"index": 4, "type": "date", "format": "yyyy-MM-dd"},
		},
	})
	r := &Reader{}
	if err := r.Init(rParam); err != nil {
		t.Fatalf("reader Init: %v", err)
	}
	defer r.Close()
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
	if got.Columns[0].Int64s[0] != 1 || string(got.Columns[1].BytesAt(0)) != "widget" || !got.Columns[1].IsNull(1) {
		t.Fatalf("unexpected hdfs roundtrip values")
	}
}

func TestHDFSWriterSkipsEmptySplits(t *testing.T) {
	ctx := context.Background()
	schema := &columnar.Schema{
		Fields: []columnar.Field{
			{Name: "id", Type: columnar.TypeLong},
			{Name: "name", Type: columnar.TypeString},
		},
	}

	for _, ft := range []string{"TEXT", "ORC", "PARQUET"} {
		t.Run(ft, func(t *testing.T) {
			dir := t.TempDir()
			wParam, _ := json.Marshal(map[string]any{
				"defaultFS": "file:///",
				"path":      dir,
				"fileName":  "part",
				"fileType":  ft,
				"writeMode": "truncate",
			})
			w := &Writer{}
			if err := w.Init(wParam, "job-empty-"+ft); err != nil {
				t.Fatalf("Init: %v", err)
			}
			defer w.Close()
			if err := w.Prepare(ctx, schema); err != nil {
				t.Fatalf("Prepare: %v", err)
			}

			// Split 0 writes 1 row.
			sw0, err := w.OpenSplit(ctx, "split-0000")
			if err != nil {
				t.Fatalf("OpenSplit 0: %v", err)
			}
			b := columnar.NewBatch(schema, 2)
			b.Columns[0].AppendInt64(1)
			b.Columns[1].AppendString("ok")
			b.NumRows = 1
			if err := sw0.WriteBatch(ctx, b); err != nil {
				t.Fatalf("WriteBatch 0: %v", err)
			}
			if err := sw0.Commit(ctx); err != nil {
				t.Fatalf("Commit 0: %v", err)
			}

			// Split 1 writes 0 rows (e.g. empty IS NULL or sparse key range).
			sw1, err := w.OpenSplit(ctx, "split-0001")
			if err != nil {
				t.Fatalf("OpenSplit 1: %v", err)
			}
			if err := sw1.Commit(ctx); err != nil {
				t.Fatalf("Commit 1: %v", err)
			}

			if err := w.CommitJob(ctx, []string{"split-0000", "split-0001"}); err != nil {
				t.Fatalf("CommitJob: %v", err)
			}

			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatalf("ReadDir: %v", err)
			}
			if len(entries) != 1 {
				t.Fatalf("%s: expected 1 published file (skipping 0-row split), got %d", ft, len(entries))
			}
		})
	}
}

var (
	_ spi.Reader = (*Reader)(nil)
	_ spi.Writer = (*Writer)(nil)
)
