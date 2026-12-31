package scheduler

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
)

func parseWriterParam(t *testing.T, jobRaw json.RawMessage) map[string]any {
	t.Helper()
	var doc struct {
		Job struct {
			Content []struct {
				Writer struct {
					Name      string         `json:"name"`
					Parameter map[string]any `json:"parameter"`
				} `json:"writer"`
			} `json:"content"`
		} `json:"job"`
	}
	if err := json.Unmarshal(jobRaw, &doc); err != nil {
		t.Fatalf("unmarshal job JSON: %v", err)
	}
	if len(doc.Job.Content) == 0 {
		t.Fatalf("rendered job has no content")
	}
	return doc.Job.Content[0].Writer.Parameter
}

func TestRenderHDFSTargetSettingsAndPath_Partitioned(t *testing.T) {
	col := &store.Collection{
		ID:           "col-86",
		Name:         "db_scrm.dwd_review",
		SourceID:     "src-1",
		SourceTable:  "dwd_review",
		TargetID:     "dst-1",
		TargetSchema: "odsmd",
		TargetTable:  "dwd_review",
	}
	src := &store.DataSource{ID: "src-1", Plugin: "mysqlreader", Config: json.RawMessage(`{"connection":[{"jdbcUrl":["jdbc:mysql://localhost/db"]}]}`)}
	dst := &store.DataSource{
		ID:           "dst-1",
		Plugin:       "hdfswriter",
		TargetFamily: store.TargetFamilyHDFS,
		Config: json.RawMessage(`{
			"url": "jdbc:hive2://hive:10000/default",
			"username": "hive",
			"password": "secret",
			"driverClassName": "org.apache.hive.jdbc.HiveDriver",
			"driverPath": "/opt/drivers/hive.jar",
			"defaultFS": "hdfs://yytz",
			"hdfsPrefix": "/ods/",
			"hdfsSitePath": "/opt/app/addax/hdfs-site.xml",
			"enableKerberos": true,
			"hadoopConfig": {"dfs.nameservices": "yytz"},
			"storageFormat": "TEXTFILE",
			"compressFormat": "LZ4"
		}`),
	}
	parts := []store.PartitionBinding{
		{OrdinalNo: 1, PartitionName: "logdate", ValueType: store.PartitionValueBizDate, DateFormat: "yyyyMMdd"},
	}
	rdc := RunDateContext{Effective: "2026-12-30", Natural: "2026-12-30", Work: "2026-12-30", Trade: "2026-12-30"}
	genAt := time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC)

	jobRaw, _, err := RenderCollectionJobWithContext(col, src, dst, nil, parts, store.TriggerManual, rdc, genAt, nil)
	if err != nil {
		t.Fatalf("RenderCollectionJobWithContext: %v", err)
	}
	wp := parseWriterParam(t, jobRaw)

	if got := wp["path"]; got != "/ods/odsmd/dwd_review/logdate=20261230" {
		t.Fatalf("path = %v, want /ods/odsmd/dwd_review/logdate=20261230", got)
	}
	if got := wp["fileName"]; got != "dwd_review" {
		t.Fatalf("fileName = %v, want dwd_review", got)
	}
	if got := wp["defaultFS"]; got != "hdfs://yytz" {
		t.Fatalf("defaultFS = %v, want hdfs://yytz", got)
	}
	if got := wp["hdfsSitePath"]; got != "/opt/app/addax/hdfs-site.xml" {
		t.Fatalf("hdfsSitePath = %v, want /opt/app/addax/hdfs-site.xml", got)
	}
	if got := wp["haveKerberos"]; got != true {
		t.Fatalf("haveKerberos = %v, want true", got)
	}
	if got := wp["fileType"]; got != "text" {
		t.Fatalf("fileType = %v, want text (textfile normalized)", got)
	}
	if got := wp["compress"]; got != "lz4" {
		t.Fatalf("compress = %v, want lz4", got)
	}
	if hc, ok := wp["hadoopConfig"].(map[string]any); !ok || hc["dfs.nameservices"] != "yytz" {
		t.Fatalf("hadoopConfig = %#v, want dfs.nameservices=yytz", wp["hadoopConfig"])
	}

	for _, leaked := range []string{
		"url", "jdbcUrl", "username", "password",
		"driverClassName", "driverPath",
		"hdfsPrefix", "storageFormat", "compressFormat", "enableKerberos",
	} {
		if _, exists := wp[leaked]; exists {
			t.Fatalf("management/credential key %q must not leak into hdfswriter.parameter", leaked)
		}
	}
}

func TestRenderHDFSTargetSettingsAndPath_NonPartitionedDefaults(t *testing.T) {
	col := &store.Collection{
		ID:           "col-nonpart",
		Name:         "ods.dim_user",
		SourceID:     "src-1",
		SourceTable:  "dim_user",
		TargetID:     "dst-1",
		TargetSchema: "ods",
		TargetTable:  "dim_user",
	}
	src := &store.DataSource{ID: "src-1", Plugin: "mysqlreader", Config: json.RawMessage(`{"connection":[{"jdbcUrl":["jdbc:mysql://localhost/db"]}]}`)}
	dst := &store.DataSource{
		ID:           "dst-1",
		Plugin:       "hdfswriter",
		TargetFamily: store.TargetFamilyHDFS,
		Config:       json.RawMessage(`{"defaultFS":"hdfs://nn"}`),
	}
	rdc := RunDateContext{Effective: "2026-12-30", Natural: "2026-12-30", Work: "2026-12-30", Trade: "2026-12-30"}
	genAt := time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC)

	jobRaw, _, err := RenderCollectionJobWithContext(col, src, dst, nil, nil, store.TriggerManual, rdc, genAt, nil)
	if err != nil {
		t.Fatalf("RenderCollectionJobWithContext: %v", err)
	}
	wp := parseWriterParam(t, jobRaw)

	if got := wp["path"]; got != "/ods/ods/dim_user" {
		t.Fatalf("path = %v, want /ods/ods/dim_user", got)
	}
	if got := wp["fileName"]; got != "dim_user" {
		t.Fatalf("fileName = %v, want dim_user", got)
	}
	if got := wp["fileType"]; got != "orc" {
		t.Fatalf("fileType = %v, want orc", got)
	}
	if got := wp["compress"]; got != "snappy" {
		t.Fatalf("compress = %v, want snappy", got)
	}
}

func TestNormalizeHDFSPrefixAndFileType(t *testing.T) {
	cases := []struct {
		in, want string
	}{
		{"", "/ods"},
		{"   ", "/ods"},
		{"/ods", "/ods"},
		{"/ods/", "/ods"},
		{"warehouse/", "/warehouse"},
		{"/warehouse///", "/warehouse"},
	}
	for _, tc := range cases {
		if got := normalizeHDFSPrefix(tc.in); got != tc.want {
			t.Fatalf("normalizeHDFSPrefix(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
	if got := hdfsWriterFileType("TEXTFILE"); got != "text" {
		t.Fatalf("hdfsWriterFileType(TEXTFILE) = %q, want text", got)
	}
	if got := hdfsWriterFileType(""); got != "orc" {
		t.Fatalf("hdfsWriterFileType(\"\") = %q, want orc", got)
	}
	if got := hdfsWriterFileType("Parquet"); got != "parquet" {
		t.Fatalf("hdfsWriterFileType(Parquet) = %q, want parquet", got)
	}
}

func TestRenderHDFSTargetSettings_WriterOverrides(t *testing.T) {
	col := &store.Collection{
		ID:              "col-ovr",
		Name:            "ods.events",
		SourceID:        "src-1",
		SourceTable:     "events",
		TargetID:        "dst-1",
		TargetSchema:    "ods",
		TargetTable:     "events",
		WriterOverrides: json.RawMessage(`{"storageFormat":"parquet","compressFormat":"zstd","hdfsPrefix":"custom_ods/"}`),
	}
	src := &store.DataSource{ID: "src-1", Plugin: "mysqlreader", Config: json.RawMessage(`{"connection":[{"jdbcUrl":["jdbc:mysql://localhost/db"]}]}`)}
	dst := &store.DataSource{
		ID:           "dst-1",
		Plugin:       "hdfswriter",
		TargetFamily: store.TargetFamilyHDFS,
		Config:       json.RawMessage(`{"defaultFS":"hdfs://nn","hdfsPrefix":"/ods","storageFormat":"orc","compressFormat":"snappy"}`),
	}
	rdc := RunDateContext{Effective: "2026-12-30", Natural: "2026-12-30", Work: "2026-12-30", Trade: "2026-12-30"}
	genAt := time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC)

	jobRaw, _, err := RenderCollectionJobWithContext(col, src, dst, nil, nil, store.TriggerManual, rdc, genAt, nil)
	if err != nil {
		t.Fatalf("RenderCollectionJobWithContext: %v", err)
	}
	wp := parseWriterParam(t, jobRaw)

	if got := wp["path"]; got != "/custom_ods/ods/events" {
		t.Fatalf("path = %v, want /custom_ods/ods/events", got)
	}
	if got := wp["fileType"]; got != "parquet" {
		t.Fatalf("fileType = %v, want parquet", got)
	}
	if got := wp["compress"]; got != "zstd" {
		t.Fatalf("compress = %v, want zstd", got)
	}
}
