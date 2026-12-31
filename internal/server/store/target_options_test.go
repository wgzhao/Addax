package store

import (
	"encoding/json"
	"testing"
)

func TestParseHDFSTableOptions(t *testing.T) {
	opts, err := ParseHDFSTableOptions(json.RawMessage(`{"hdfs":{"storageFormat":"PARQUET","compressFormat":"ZSTD","partitionCreationMode":"external"}}`))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if opts.StorageFormat != "parquet" || opts.CompressFormat != "zstd" || opts.PartitionCreationMode != PartitionCreationExternal {
		t.Fatalf("unexpected opts: %+v", opts)
	}

	def, err := ParseHDFSTableOptions(nil)
	if err != nil || def.PartitionCreationMode != PartitionCreationPlatform {
		t.Fatalf("expected PLATFORM default, got %+v (err=%v)", def, err)
	}

	if _, err := ParseHDFSTableOptions(json.RawMessage(`{"hdfs":{"partitionCreationMode":"AUTO"}}`)); err == nil {
		t.Fatalf("expected error for invalid partitionCreationMode")
	}
}

func TestParseRDBMSTableOptions(t *testing.T) {
	def := ParseRDBMSTableOptions(nil)
	if !def.CreatePrimaryKey || def.BusinessDateColumn != "" {
		t.Fatalf("unexpected defaults: %+v", def)
	}

	opts := ParseRDBMSTableOptions(json.RawMessage(`{"rdbms":{"businessDateColumn":"logdate","createPrimaryKey":false}}`))
	if opts.BusinessDateColumn != "logdate" || opts.CreatePrimaryKey {
		t.Fatalf("unexpected opts: %+v", opts)
	}
}

func TestParseDorisTableOptions(t *testing.T) {
	// Defaults.
	def, err := ParseDorisTableOptions(nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if def.KeyModel != DorisKeyModelAuto || def.DistributionType != DorisDistHash || def.Buckets != "AUTO" || def.PartitionMode != DorisPartitionNone {
		t.Fatalf("unexpected defaults: %+v", def)
	}

	// Dynamic partition with comma-separated keyColumns and replicationNum.
	raw := json.RawMessage(`{"doris":{
		"keyModel":"unique",
		"keyColumns":"id, dt, ID",
		"distributionType":"hash",
		"buckets":16,
		"replicationNum":3,
		"partitionMode":"dynamic",
		"partitionColumn":"dt",
		"partitionStart":-7,
		"partitionEnd":2,
		"partitionPrefix":"p_"
	}}`)
	opts, err := ParseDorisTableOptions(raw)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if opts.KeyModel != DorisKeyModelUnique || len(opts.KeyColumns) != 2 || opts.Buckets != "16" || opts.ReplicationNum == nil || *opts.ReplicationNum != 3 {
		t.Fatalf("unexpected doris opts: %+v", opts)
	}

	// Invalid cases.
	for name, bad := range map[string]string{
		"bad_model":       `{"doris":{"keyModel":"MERGE"}}`,
		"bad_dist":        `{"doris":{"distributionType":"RANGE"}}`,
		"bad_buckets":     `{"doris":{"buckets":0}}`,
		"bad_replication": `{"doris":{"replicationNum":11}}`,
		"dyn_auto_bucket": `{"doris":{"partitionMode":"DYNAMIC","partitionColumn":"dt","buckets":"AUTO"}}`,
		"dyn_pos_start":   `{"doris":{"partitionMode":"DYNAMIC","partitionColumn":"dt","buckets":8,"partitionStart":0}}`,
		"dyn_neg_end":     `{"doris":{"partitionMode":"DYNAMIC","partitionColumn":"dt","buckets":8,"partitionEnd":-1}}`,
		"dyn_bad_prefix":  `{"doris":{"partitionMode":"DYNAMIC","partitionColumn":"dt","buckets":8,"partitionPrefix":"1bad"}}`,
		"dyn_no_col":      `{"doris":{"partitionMode":"DYNAMIC","buckets":8}}`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := ParseDorisTableOptions(json.RawMessage(bad)); err == nil {
				t.Fatalf("expected error for %s: %s", name, bad)
			}
		})
	}
}
