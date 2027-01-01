package scheduler

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/workerproto"
)

func TestIsIncrementalFilterAndColumn(t *testing.T) {
	cases := []struct {
		in      string
		wantInc bool
		wantCol string
	}{
		{"__max__id", true, "id"},
		{"  __max__update_time  ", true, "update_time"},
		{"__max__", true, ""},
		{"id > 10", false, ""},
		{"1=1 AND __max__id", false, ""},
		{"", false, ""},
	}
	for _, tc := range cases {
		if got := IsIncrementalFilter(tc.in); got != tc.wantInc {
			t.Errorf("IsIncrementalFilter(%q) = %v, want %v", tc.in, got, tc.wantInc)
		}
		if got := IncrementalColumn(tc.in); got != tc.wantCol {
			t.Errorf("IncrementalColumn(%q) = %q, want %q", tc.in, got, tc.wantCol)
		}
	}
}

func TestDefaultFilterForPlugin(t *testing.T) {
	if got := DefaultFilterForPlugin("mysqlreader"); got != "1=1" {
		t.Fatalf("mysqlreader default filter = %q, want 1=1", got)
	}
	if got := DefaultFilterForPlugin("mongodbreader"); got != "{}" {
		t.Fatalf("mongodbreader default filter = %q, want {}", got)
	}
	if got := DefaultFilterForPlugin("elasticsearchreader"); got != `{"match_all":{}}` {
		t.Fatalf("elasticsearchreader default filter = %q, want match_all", got)
	}
	if got := DefaultFilterForPlugin("esreader"); got != `{"match_all":{}}` {
		t.Fatalf("esreader default filter = %q, want match_all", got)
	}
}

func TestFormatIncrementalPredicate(t *testing.T) {
	// MySQL numeric & string
	got, err := FormatIncrementalPredicate("mysqlreader", []store.ColumnMapping{
		{SourceColumn: "id", SourceType: "bigint", SourceActive: true},
	}, "id", int64(123456))
	if err != nil {
		t.Fatalf("mysql numeric err: %v", err)
	}
	if got != "`id` > 123456" {
		t.Fatalf("mysql numeric got %q, want `id` > 123456", got)
	}

	got, err = FormatIncrementalPredicate("postgresqlreader", nil, "updated_at", "2026-12-30 12:00:00")
	if err != nil {
		t.Fatalf("pg string err: %v", err)
	}
	if got != "updated_at > '2026-12-30 12:00:00'" {
		t.Fatalf("pg string got %q", got)
	}

	got, err = FormatIncrementalPredicate("sqlserverreader", nil, "seq", "42")
	if err != nil {
		t.Fatalf("sqlserver numeric err: %v", err)
	}
	if got != "[seq] > 42" {
		t.Fatalf("sqlserver numeric got %q, want [seq] > 42", got)
	}

	// MongoDB Extended JSON preserving BSON types
	got, err = FormatIncrementalPredicate("mongodbreader", []store.ColumnMapping{
		{SourceColumn: "id", SourceType: "bigint", SourceActive: true},
	}, "id", int64(9001))
	if err != nil {
		t.Fatalf("mongo bigint err: %v", err)
	}
	if got != `{"id":{"$gt":{"$numberLong":"9001"}}}` {
		t.Fatalf("mongo bigint got %q", got)
	}

	_, err = FormatIncrementalPredicate("mongodbreader", []store.ColumnMapping{
		{SourceColumn: "payload", SourceType: "binary", SourceActive: true},
	}, "payload", "abc")
	if err == nil {
		t.Fatalf("expected error for unsupported MongoDB binary type")
	}

	// Elasticsearch Query DSL
	got, err = FormatIncrementalPredicate("elasticsearchreader", []store.ColumnMapping{
		{SourceColumn: "id", SourceType: "int", SourceActive: true},
	}, "id", "77")
	if err != nil {
		t.Fatalf("es int err: %v", err)
	}
	if got != `{"range":{"id":{"gt":77}}}` {
		t.Fatalf("es int got %q", got)
	}

	_, err = FormatIncrementalPredicate("esreader", []store.ColumnMapping{
		{SourceColumn: "blob", SourceType: "binary", SourceActive: true},
	}, "blob", "xyz")
	if err == nil {
		t.Fatalf("expected error for unsupported ES binary type")
	}
}

func TestRenderCollectionJobWithOptions_IncrementalMySQL(t *testing.T) {
	col := &store.Collection{
		ID:           "col-1",
		Name:         "crm_customer",
		SourceID:     "src-1",
		SourceSchema: "db_scrm",
		SourceTable:  "crm_customer",
		TargetID:     "dst-1",
		TargetSchema: "ods",
		TargetTable:  "crm_customer",
		Filter:       "__max__id",
	}
	src := &store.DataSource{
		ID:     "src-1",
		Name:   "mysql",
		Plugin: "mysqlreader",
		Config: json.RawMessage(`{"connection":[{"jdbcUrl":["jdbc:mysql://localhost:3306/db_scrm"],"table":["crm_customer"]}]}`),
	}
	mappings := []store.ColumnMapping{
		{OrdinalNo: 1, SourceColumn: "id", TargetColumn: "id", SourceType: "bigint", TargetType: "bigint", SourceActive: true},
	}
	rdc := RunDateContext{Effective: "2026-12-30", Natural: "2026-12-30", Work: "2026-12-30", Trade: "2026-12-30"}
	now := time.Date(2026, 12, 31, 9, 0, 0, 0, time.Local)

	// Resolved max value
	jobBytes, snapBytes, err := RenderCollectionJobWithOptions(col, src, nil, mappings, nil, "manual", rdc, now, nil, RenderOptions{
		MaxValue:    int64(500),
		HasMaxValue: true,
	})
	if err != nil {
		t.Fatalf("render resolved err: %v", err)
	}
	var job struct {
		Job struct {
			Content []struct {
				Reader struct {
					Parameter map[string]any `json:"parameter"`
				} `json:"reader"`
			} `json:"content"`
		} `json:"job"`
	}
	if err := json.Unmarshal(jobBytes, &job); err != nil {
		t.Fatalf("unmarshal job: %v", err)
	}
	if where, _ := job.Job.Content[0].Reader.Parameter["where"].(string); where != "`id` > 500" {
		t.Fatalf("resolved where = %q, want `id` > 500", where)
	}
	var snap CollectionRuntimeSnapshot
	if err := json.Unmarshal(snapBytes, &snap); err != nil {
		t.Fatalf("unmarshal snap: %v", err)
	}
	if snap.IncrementalFilter != "__max__id" || snap.IncrementalColumn != "id" || snap.IncrementalResolved != "`id` > 500" || snap.IncrementalFallback {
		t.Fatalf("unexpected snap incremental fields: %+v", snap)
	}

	// Fallback when target max value cannot be read
	jobBytes, snapBytes, err = RenderCollectionJobWithOptions(col, src, nil, mappings, nil, "manual", rdc, now, nil, RenderOptions{
		MaxValueFallback:   true,
		IncrementalWarning: "target unavailable",
	})
	if err != nil {
		t.Fatalf("render fallback err: %v", err)
	}
	if err := json.Unmarshal(jobBytes, &job); err != nil {
		t.Fatalf("unmarshal fallback job: %v", err)
	}
	if where, _ := job.Job.Content[0].Reader.Parameter["where"].(string); where != "1=1" {
		t.Fatalf("fallback where = %q, want 1=1", where)
	}
	if err := json.Unmarshal(snapBytes, &snap); err != nil {
		t.Fatalf("unmarshal fallback snap: %v", err)
	}
	if !snap.IncrementalFallback || !strings.Contains(snap.IncrementalWarning, "target unavailable") {
		t.Fatalf("unexpected fallback snap: %+v", snap)
	}
}

func TestRenderCollectionJobWithOptions_IncrementalMongoAndES(t *testing.T) {
	rdc := RunDateContext{Effective: "2026-12-30", Natural: "2026-12-30", Work: "2026-12-30", Trade: "2026-12-30"}
	now := time.Date(2026, 12, 31, 9, 0, 0, 0, time.Local)
	mappings := []store.ColumnMapping{
		{OrdinalNo: 1, SourceColumn: "id", TargetColumn: "id", SourceType: "bigint", TargetType: "bigint", SourceActive: true},
	}

	// MongoDB writes to reader.parameter.query
	mongoCol := &store.Collection{
		ID: "col-m", Name: "orders", SourceID: "src-m", SourceSchema: "shop", SourceTable: "orders", Filter: "__max__id",
	}
	mongoSrc := &store.DataSource{
		ID: "src-m", Plugin: "mongodbreader",
		Config: json.RawMessage(`{"address":["localhost:27017"],"database":"shop","collection":"orders"}`),
	}
	jobBytes, _, err := RenderCollectionJobWithOptions(mongoCol, mongoSrc, nil, mappings, nil, "manual", rdc, now, nil, RenderOptions{
		MaxValue:    int64(100),
		HasMaxValue: true,
	})
	if err != nil {
		t.Fatalf("mongo render err: %v", err)
	}
	var job struct {
		Job struct {
			Content []struct {
				Reader struct {
					Parameter map[string]any `json:"parameter"`
				} `json:"reader"`
			} `json:"content"`
		} `json:"job"`
	}
	if err := json.Unmarshal(jobBytes, &job); err != nil {
		t.Fatalf("unmarshal mongo job: %v", err)
	}
	param := job.Job.Content[0].Reader.Parameter
	if q, _ := param["query"].(string); q != `{"id":{"$gt":{"$numberLong":"100"}}}` {
		t.Fatalf("mongo query = %q", q)
	}
	if _, hasWhere := param["where"]; hasWhere {
		t.Fatalf("mongo reader should not set where")
	}

	// Elasticsearch writes to reader.parameter.search[0].query
	esCol := &store.Collection{
		ID: "col-e", Name: "events", SourceID: "src-e", SourceTable: "events", Filter: "__max__id",
	}
	esSrc := &store.DataSource{
		ID: "src-e", Plugin: "elasticsearchreader",
		Config: json.RawMessage(`{"endpoint":"http://localhost:9200","index":"events","search":[{}]}`),
	}
	jobBytes, _, err = RenderCollectionJobWithOptions(esCol, esSrc, nil, mappings, nil, "manual", rdc, now, nil, RenderOptions{
		MaxValue:    int64(250),
		HasMaxValue: true,
	})
	if err != nil {
		t.Fatalf("es render err: %v", err)
	}
	if err := json.Unmarshal(jobBytes, &job); err != nil {
		t.Fatalf("unmarshal es job: %v", err)
	}
	esParam := job.Job.Content[0].Reader.Parameter
	searchArr, ok := esParam["search"].([]any)
	if !ok || len(searchArr) == 0 {
		t.Fatalf("es search array missing: %#v", esParam)
	}
	s0, _ := searchArr[0].(map[string]any)
	q, ok := s0["query"].(map[string]any)
	if !ok {
		t.Fatalf("es search[0].query must be a JSON object, got %T (%v)", s0["query"], s0["query"])
	}
	qBytes, _ := json.Marshal(q)
	if string(qBytes) != `{"range":{"id":{"gt":250}}}` {
		t.Fatalf("es search[0].query = %s", qBytes)
	}
}

func TestResolveMaxValueInspectTarget(t *testing.T) {
	// HDFS/Hive target with url routes to hivereader with normalized jdbcUrl.
	hiveDst := &store.DataSource{
		Plugin:       "hdfswriter",
		TargetFamily: store.TargetFamilyHDFS,
		Config:       json.RawMessage(`{"defaultFS":"hdfs://nn","hdfsPrefix":"/ods","url":"jdbc:hive2://hive:10000/default","username":"hive","password":"secret"}`),
	}
	plugin, param, viaHive := resolveMaxValueInspectTarget(hiveDst)
	if plugin != "hivereader" || !viaHive {
		t.Fatalf("expected hivereader routing (viaHive=true), got plugin=%q viaHive=%v", plugin, viaHive)
	}
	var m map[string]any
	if err := json.Unmarshal(param, &m); err != nil {
		t.Fatalf("unmarshal hive param: %v", err)
	}
	if m["jdbcUrl"] != "jdbc:hive2://hive:10000/default" || m["username"] != "hive" || m["password"] != "secret" {
		t.Fatalf("unexpected hive inspect param: %#v", m)
	}

	// Pure HDFS target without HiveServer2 URL stays on hdfswriter.
	pureHDFS := &store.DataSource{
		Plugin:       "hdfswriter",
		TargetFamily: store.TargetFamilyHDFS,
		Config:       json.RawMessage(`{"defaultFS":"hdfs://nn","hdfsPrefix":"/ods"}`),
	}
	plugin, _, viaHive = resolveMaxValueInspectTarget(pureHDFS)
	if plugin != "hdfswriter" || viaHive {
		t.Fatalf("expected hdfswriter routing (viaHive=false), got plugin=%q viaHive=%v", plugin, viaHive)
	}

	// RDBMS target stays on its own plugin.
	mysqlDst := &store.DataSource{
		Plugin: "mysqlwriter",
		Config: json.RawMessage(`{"username":"root"}`),
	}
	plugin, _, viaHive = resolveMaxValueInspectTarget(mysqlDst)
	if plugin != "mysqlwriter" || viaHive {
		t.Fatalf("expected mysqlwriter routing, got plugin=%q viaHive=%v", plugin, viaHive)
	}
}

func TestIsZeroNumeric(t *testing.T) {
	if !isZeroNumeric(0) || !isZeroNumeric(int64(0)) || !isZeroNumeric(float64(0)) || !isZeroNumeric(json.Number("0")) {
		t.Fatalf("expected zero numeric values to return true")
	}
	if isZeroNumeric(int64(42)) || isZeroNumeric("0") || isZeroNumeric(nil) {
		t.Fatalf("expected non-zero/non-numeric values to return false")
	}
}

func TestHigherWatermark(t *testing.T) {
	// Numeric comparison keeps higher value regardless of string length.
	if got := higherWatermark(int64(9), "100"); got != "100" {
		t.Fatalf("numeric regression: got %v, want 100", got)
	}
	if got := higherWatermark(int64(100), "9"); got != int64(100) {
		t.Fatalf("numeric advance: got %v, want 100", got)
	}
	// Lexicographic fallback for timestamps/strings.
	if got := higherWatermark("2026-12-28 00:00:00", "2026-12-30 00:00:00"); got != "2026-12-30 00:00:00" {
		t.Fatalf("string regression: got %v", got)
	}
	if got := higherWatermark(nil, "55"); got != "55" {
		t.Fatalf("nil fresh should retain cached: got %v", got)
	}
	if got := higherWatermark(int64(7), ""); got != int64(7) {
		t.Fatalf("empty cached should take fresh: got %v", got)
	}
}

func TestTriggerCollectionPersistsIncrementalFallbackWarnAndAdvancesLogSeq(t *testing.T) {
	ctx := context.Background()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "inc-warn.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	sched := New(st, "", log.New(io.Discard, "", 0))
	defer sched.Close()
	dispatched, cleanup := connectMockWorker(t, sched, "w-inc", 4)
	defer cleanup()

	now := time.Now().UnixMilli()
	src := &store.DataSource{
		ID:        "src-inc",
		Name:      "mysql-src",
		Kind:      "reader",
		Enabled:   true,
		Plugin:    "mysqlreader",
		Config:    json.RawMessage(`{"username":"u","password":"p","connection":[{"jdbcUrl":["jdbc:mysql://127.0.0.1:3306/db"]}]}`),
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := st.CreateDataSource(ctx, src); err != nil {
		t.Fatalf("CreateDataSource src: %v", err)
	}
	col := &store.Collection{
		ID:               "col-inc",
		Name:             "orders_inc",
		SourceID:         src.ID,
		SourceSchema:     "db",
		SourceTable:      "orders",
		Filter:           "__max__id",
		CollectionStatus: store.CollectionStatusCollected,
		CreatedAt:        now,
		UpdatedAt:        now,
	}
	if err := st.CreateCollection(ctx, col); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	// Seed a prior succeeded execution so LookupIncrementalRenderOptions enters
	// watermark resolution instead of treating this as the first run, then fails
	// because no target datasource is configured.
	prevExec := &store.Execution{
		ID:           "exec-prev",
		JobID:        col.ID,
		JobName:      col.Name,
		CollectionID: col.ID,
		TriggerType:  store.TriggerManual,
		BizDate:      "2026-12-30",
		Status:       workerproto.StatusSucceeded,
		CreatedAt:    now - 1000,
		FinishedAt:   now - 500,
	}
	if err := st.CreateExecution(ctx, prevExec); err != nil {
		t.Fatalf("CreateExecution prev: %v", err)
	}

	ex, err := sched.TriggerCollection(ctx, col.ID, store.TriggerManual, "2026-12-31", "", nil)
	if err != nil {
		t.Fatalf("TriggerCollection: %v", err)
	}
	if ex.LastLogSeq != 1 {
		t.Fatalf("expected ex.LastLogSeq=1, got %d", ex.LastLogSeq)
	}

	var gotDispatch workerproto.DispatchExecPayload
	select {
	case gotDispatch = <-dispatched:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for dispatched execution")
	}
	if gotDispatch.InitialLogSeq != 1 {
		t.Fatalf("expected DispatchExecPayload.InitialLogSeq=1, got %d", gotDispatch.InitialLogSeq)
	}

	// Simulate worker emitting its first chunk right after InitialLogSeq.
	if err := st.AppendLog(ctx, store.LogEntry{
		ExecutionID: ex.ID,
		Seq:         gotDispatch.InitialLogSeq + 1,
		Stream:      "stdout",
		Data:        "worker-first-line\n",
		Timestamp:   now + 100,
	}); err != nil {
		t.Fatalf("AppendLog worker chunk: %v", err)
	}

	logs, err := st.ListLogs(ctx, ex.ID, 0, 100)
	if err != nil {
		t.Fatalf("ListLogs: %v", err)
	}
	if len(logs) != 2 {
		t.Fatalf("expected 2 log entries (WARN + worker line), got %d: %#v", len(logs), logs)
	}
	if logs[0].Seq != 1 || logs[0].Stream != "stderr" {
		t.Fatalf("expected first log seq=1 stderr, got %#v", logs[0])
	}
	if !strings.Contains(logs[0].Data, "WARN:") || !strings.Contains(logs[0].Data, "fell back to 1=1:") || !strings.Contains(logs[0].Data, "no target datasource configured") {
		t.Fatalf("unexpected WARN log data: %q", logs[0].Data)
	}
	if logs[1].Seq != 2 || logs[1].Data != "worker-first-line\n" {
		t.Fatalf("expected second log seq=2 worker line, got %#v", logs[1])
	}

	// Also verify render-stage fallbacks (FormatIncrementalPredicate error) emit WARN.
	esSrc := &store.DataSource{
		ID:        "src-es",
		Name:      "es-src",
		Kind:      "reader",
		Enabled:   true,
		Plugin:    "elasticsearchreader",
		Config:    json.RawMessage(`{"endpoint":"http://127.0.0.1:9200"}`),
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := st.CreateDataSource(ctx, esSrc); err != nil {
		t.Fatalf("CreateDataSource es: %v", err)
	}
	esCol := &store.Collection{
		ID:               "col-es-inc",
		Name:             "es_inc",
		SourceID:         esSrc.ID,
		SourceTable:      "idx",
		Filter:           "__max__blob",
		CollectionStatus: store.CollectionStatusCollected,
		CreatedAt:        now,
		UpdatedAt:        now,
	}
	if err := st.CreateCollection(ctx, esCol); err != nil {
		t.Fatalf("CreateCollection es: %v", err)
	}
	if err := st.ReplaceColumnMappings(ctx, esCol.ID, []store.ColumnMapping{
		{CollectionID: esCol.ID, SourceColumn: "blob", SourceType: "binary", SourceActive: true, TargetColumn: "blob", TargetType: "binary"},
	}); err != nil {
		t.Fatalf("ReplaceColumnMappings es: %v", err)
	}
	esExec, err := sched.TriggerCollection(ctx, esCol.ID, store.TriggerManual, "2026-12-31", "", map[string]string{"__max_value__": "abc"})
	if err != nil {
		t.Fatalf("TriggerCollection es: %v", err)
	}
	select {
	case gotDispatch = <-dispatched:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for es dispatch")
	}
	if gotDispatch.InitialLogSeq != 1 {
		t.Fatalf("expected es InitialLogSeq=1, got %d", gotDispatch.InitialLogSeq)
	}
	esLogs, err := st.ListLogs(ctx, esExec.ID, 0, 100)
	if err != nil {
		t.Fatalf("ListLogs es: %v", err)
	}
	if len(esLogs) != 1 || esLogs[0].Seq != 1 || esLogs[0].Stream != "stderr" {
		t.Fatalf("expected 1 stderr WARN log for es, got %#v", esLogs)
	}
	if !strings.Contains(esLogs[0].Data, "WARN:") || !strings.Contains(esLogs[0].Data, `{"match_all":{}}`) {
		t.Fatalf("unexpected es WARN log data: %q", esLogs[0].Data)
	}
}
