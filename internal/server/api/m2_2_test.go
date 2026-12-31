package api

import (
	"database/sql"
	"encoding/json"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "github.com/wgzhao/addax/internal/plugins/builtin"
	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/spi"
	_ "modernc.org/sqlite"
)

func TestM22DialectMappingAndDDLGeneration(t *testing.T) {
	colInt := spi.ColumnMetadata{Name: "id", RawType: "BIGINT", CanonicalType: "LONG"}
	colDec := spi.ColumnMetadata{Name: "amt", RawType: "DECIMAL(12,2)", CanonicalType: "DECIMAL", Precision: 12, Scale: 2}
	colStr := spi.ColumnMetadata{Name: "name", RawType: "VARCHAR(64)", CanonicalType: "STRING", Length: 64}

	cases := []struct {
		dialect string
		col     spi.ColumnMetadata
		want    string
	}{
		{"hive", colInt, "BIGINT"},
		{"hive", colDec, "DECIMAL(12,2)"},
		{"hive", colStr, "STRING"},
		{"postgresql", colInt, "BIGINT"},
		{"postgresql", colDec, "NUMERIC(12,2)"},
		{"postgresql", colStr, "VARCHAR(64)"},
		{"sqlite", colInt, "INTEGER"},
		{"sqlite", colDec, "REAL"},
		{"sqlite", colStr, "TEXT"},
		{"clickhouse", colInt, "Int64"},
		{"oracle", colStr, "VARCHAR2(64)"},
		{"sqlserver", colStr, "NVARCHAR(64)"},
		{"mysql", colStr, "VARCHAR(64)"},
	}
	for _, tc := range cases {
		if got := MapTargetType(tc.col, tc.dialect); got != tc.want {
			t.Errorf("MapTargetType(%s, %s) = %q, want %q", tc.col.Name, tc.dialect, got, tc.want)
		}
	}

	col := &store.Collection{
		ID: "col-hive", TargetSchema: "ods", TargetTable: "ods_orders",
		SchemaMode:    store.SchemaModeManaged,
		TargetOptions: json.RawMessage(`{"storageFormat":"PARQUET"}`),
	}
	mappings := []store.ColumnMapping{
		{OrdinalNo: 1, SourceColumn: "id", TargetColumn: "id", SourceType: "BIGINT", CanonicalType: "LONG", TargetType: "BIGINT", PrimaryKey: true, SourceActive: true},
		{OrdinalNo: 2, SourceColumn: "title", TargetColumn: "title", SourceType: "VARCHAR(100)", CanonicalType: "STRING", TargetType: "STRING", Comment: "order title", SourceActive: true},
	}
	parts := []store.PartitionBinding{
		{OrdinalNo: 1, PartitionName: "pt", PartitionType: "string", ValueType: store.PartitionValueBizDate, DateFormat: "yyyyMMdd"},
	}

	// 1. Hive CREATE EXTERNAL TABLE with PARTITIONED BY + STORED AS + TBLPROPERTIES (no LOCATION).
	plan := BuildEvolutionDDL(col, mappings, parts, nil, "hive", store.TargetFamilyHDFS, json.RawMessage(`{"compressFormat":"lz4"}`))
	if plan.Action != "CREATE_TABLE" || len(plan.Statements) != 1 {
		t.Fatalf("unexpected hive CREATE plan: %+v", plan)
	}
	ddl := plan.Statements[0]
	for _, substr := range []string{
		"CREATE EXTERNAL TABLE IF NOT EXISTS `ods`.`ods_orders`",
		"PARTITIONED BY (`pt` STRING)",
		"STORED AS PARQUET",
		"TBLPROPERTIES ('external.table.purge'='true', 'discover.partitions'='true', 'orc.compress'='lz4', 'snappy.compress'='lz4')",
	} {
		if !strings.Contains(ddl, substr) {
			t.Errorf("expected hive DDL to contain %q, got:\n%s", substr, ddl)
		}
	}
	if strings.Contains(ddl, "LOCATION") {
		t.Errorf("hive DDL should omit LOCATION so Hive derives path from database location, got:\n%s", ddl)
	}

	// Non-partitioned Hive table uses default ORC + lz4 compression without discover.partitions.
	nonPartCol := &store.Collection{
		ID: "col-hive-nopart", TargetSchema: "ods", TargetTable: "dim_users",
		SchemaMode: store.SchemaModeManaged,
	}
	nonPartPlan := BuildEvolutionDDL(nonPartCol, mappings, nil, nil, "hive", store.TargetFamilyHDFS)
	if nonPartPlan.Action != "CREATE_TABLE" || len(nonPartPlan.Statements) != 1 {
		t.Fatalf("unexpected non-partitioned hive CREATE plan: %+v", nonPartPlan)
	}
	nonPartDDL := nonPartPlan.Statements[0]
	for _, substr := range []string{
		"CREATE EXTERNAL TABLE IF NOT EXISTS `ods`.`dim_users`",
		"STORED AS ORC",
		"TBLPROPERTIES ('external.table.purge'='true', 'orc.compress'='lz4', 'snappy.compress'='lz4')",
	} {
		if !strings.Contains(nonPartDDL, substr) {
			t.Errorf("expected non-partitioned hive DDL to contain %q, got:\n%s", substr, nonPartDDL)
		}
	}
	if strings.Contains(nonPartDDL, "discover.partitions") || strings.Contains(nonPartDDL, "LOCATION") {
		t.Errorf("non-partitioned hive DDL should not include discover.partitions or LOCATION, got:\n%s", nonPartDDL)
	}

	// 2. Hive ALTER TABLE ADD COLUMNS when 1 column is missing.
	existing := &spi.TableMetadata{
		Name:    "ods_orders",
		Columns: []spi.ColumnMetadata{{Name: "id", RawType: "BIGINT", CanonicalType: "LONG"}},
	}
	alterPlan := BuildEvolutionDDL(col, mappings, parts, existing, "hive", store.TargetFamilyHDFS)
	if alterPlan.Action != "ALTER_TABLE" || len(alterPlan.Statements) != 1 || !strings.Contains(alterPlan.Statements[0], "ADD COLUMNS (`title` STRING") {
		t.Fatalf("unexpected hive ALTER plan: %+v", alterPlan)
	}

	// 3. EXTERNAL collection must never generate DDL.
	extCol := *col
	extCol.SchemaMode = store.SchemaModeExternal
	extPlan := BuildEvolutionDDL(&extCol, mappings, parts, nil, "mysql", store.TargetFamilyRDBMS)
	if extPlan.Action != "VALIDATE_EXTERNAL" || len(extPlan.Statements) != 0 {
		t.Fatalf("expected VALIDATE_EXTERNAL with 0 statements, got: %+v", extPlan)
	}
}

func TestM22RenderWithMappingsAndPartitions(t *testing.T) {
	// 2026-12-27 is a Sunday -> WORK_DATE should fall back to Friday 2026-12-25.
	now := time.Date(2026, 12, 28, 8, 0, 0, 0, time.UTC)
	bindings := []store.PartitionBinding{
		{OrdinalNo: 1, PartitionName: "pt", PartitionType: "string", ValueType: store.PartitionValueBizDate, DateFormat: "yyyyMMdd"},
		{OrdinalNo: 2, PartitionName: "work_dt", PartitionType: "string", ValueType: store.PartitionValueWorkDate, DateFormat: "yyyy-MM-dd"},
		{OrdinalNo: 3, PartitionName: "region", PartitionType: "string", ValueType: store.PartitionValueConstant, ConstantValue: "sg"},
	}
	ordered, resolved, err := scheduler.ResolvePartitionValues(bindings, "2026-12-27", now)
	if err != nil {
		t.Fatalf("ResolvePartitionValues: %v", err)
	}
	if len(ordered) != 3 || resolved["pt"] != "20261227" || resolved["work_dt"] != "2026-12-25" || resolved["region"] != "sg" {
		t.Fatalf("unexpected resolved partitions: %+v", resolved)
	}

	col := &store.Collection{
		ID: "col-render", SourceID: "ds-src", SourceSchema: "app", SourceTable: "orders",
		TargetID: "ds-hdfs", TargetSchema: "ods", TargetTable: "ods_orders",
		Filter: "pt = '${part_pt}'",
	}
	src := &store.DataSource{
		ID: "ds-src", Name: "mysql", Plugin: "mysqlreader", Kind: "reader", Enabled: true,
		Config: json.RawMessage(`{"connection":[{"jdbcUrl":["jdbc:mysql://localhost/app"]}]}`),
	}
	dst := &store.DataSource{
		ID: "ds-hdfs", Name: "hdfs", Plugin: "hdfswriter", Kind: "writer",
		TargetFamily: store.TargetFamilyHDFS, Enabled: true,
		Config: json.RawMessage(`{"defaultFS":"hdfs://nn:8020","path":"/warehouse/ods/ods_orders"}`),
	}
	mappings := []store.ColumnMapping{
		{OrdinalNo: 1, SourceColumn: "id", TargetColumn: "order_id", TargetType: "BIGINT", SourceActive: true},
		{OrdinalNo: 2, SourceColumn: "dropped_col", TargetColumn: "dropped_col", TargetType: "STRING", SourceActive: false},
		{OrdinalNo: 3, SourceColumn: "name", TargetColumn: "order_name", TargetType: "STRING", SourceActive: true},
	}

	jobRaw, snapRaw, err := scheduler.RenderCollectionJob(col, src, dst, mappings, bindings, "manual", "2026-12-27", nil)
	if err != nil {
		t.Fatalf("RenderCollectionJob: %v", err)
	}

	var job struct {
		Job struct {
			Content []struct {
				Reader struct {
					Parameter struct {
						Column []string `json:"column"`
						Where  string   `json:"where"`
					} `json:"parameter"`
				} `json:"reader"`
				Writer struct {
					Parameter struct {
						Path   string              `json:"path"`
						Column []map[string]string `json:"column"`
					} `json:"parameter"`
				} `json:"writer"`
			} `json:"content"`
		} `json:"job"`
	}
	if err := json.Unmarshal(jobRaw, &job); err != nil {
		t.Fatalf("unmarshal rendered job: %v", err)
	}
	rc := job.Job.Content[0].Reader.Parameter
	wc := job.Job.Content[0].Writer.Parameter

	if len(rc.Column) != 2 || rc.Column[0] != "id" || rc.Column[1] != "name" {
		t.Fatalf("expected active reader columns [id name], got %+v", rc.Column)
	}
	if rc.Where != "pt = '20261227'" {
		t.Fatalf("expected ${part_pt} expansion in where, got %q", rc.Where)
	}
	if len(wc.Column) != 2 || wc.Column[0]["name"] != "order_id" || wc.Column[0]["type"] != "bigint" {
		t.Fatalf("expected hdfs writer column objects, got %+v", wc.Column)
	}
	wantPath := "/warehouse/ods/ods_orders/pt=20261227/work_dt=2026-12-25/region=sg"
	if wc.Path != wantPath {
		t.Fatalf("expected hdfs path %q, got %q", wantPath, wc.Path)
	}

	var snap scheduler.CollectionRuntimeSnapshot
	if err := json.Unmarshal(snapRaw, &snap); err != nil {
		t.Fatalf("unmarshal snapshot: %v", err)
	}
	if snap.SnapshotVersion != 2 || len(snap.ColumnMappings) != 2 || snap.ResolvedPartitions["pt"] != "20261227" {
		t.Fatalf("unexpected frozen snapshot: %+v", snap)
	}
}

func TestM22EndToEndSchemaContractAndManagedDDL(t *testing.T) {
	tmp := t.TempDir()
	st, err := store.OpenSQLite(filepath.Join(tmp, "server.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test-m2-2"})

	// Create source & empty target SQLite databases.
	srcDBPath := filepath.Join(tmp, "source.sqlite")
	dstDBPath := filepath.Join(tmp, "target.sqlite")

	srcDB, err := sql.Open("sqlite", srcDBPath)
	if err != nil {
		t.Fatalf("open source sqlite: %v", err)
	}
	defer srcDB.Close()
	if _, err := srcDB.Exec(`CREATE TABLE src_orders (id INTEGER PRIMARY KEY, amount REAL NOT NULL, customer TEXT);`); err != nil {
		t.Fatalf("seed source sqlite: %v", err)
	}

	dstDB, err := sql.Open("sqlite", dstDBPath)
	if err != nil {
		t.Fatalf("open target sqlite: %v", err)
	}
	defer dstDB.Close()
	if _, err := dstDB.Exec(`CREATE TABLE _keepalive (k INT);`); err != nil {
		t.Fatalf("init target sqlite: %v", err)
	}

	// Register reader & writer datasources.
	rec := doJSON(t, srv, "POST", "/api/v1/datasources", map[string]any{
		"name":   "src-sqlite",
		"plugin": "sqlitereader",
		"kind":   "reader",
		"config": map[string]any{"connection": []map[string]any{{"jdbcUrl": []string{"jdbc:sqlite:" + srcDBPath}}}},
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create src ds: %d %s", rec.Code, rec.Body.String())
	}
	var srcDS store.DataSource
	_ = json.Unmarshal(rec.Body.Bytes(), &srcDS)

	rec = doJSON(t, srv, "POST", "/api/v1/datasources", map[string]any{
		"name":   "dst-sqlite",
		"plugin": "sqlitewriter",
		"kind":   "writer",
		"config": map[string]any{"connection": []map[string]any{{"jdbcUrl": "jdbc:sqlite:" + dstDBPath}}},
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create dst ds: %d %s", rec.Code, rec.Body.String())
	}
	var dstDS store.DataSource
	_ = json.Unmarshal(rec.Body.Bytes(), &dstDS)

	// Create MANAGED collection.
	rec = doJSON(t, srv, "POST", "/api/v1/collections", map[string]any{
		"sourceId":    srcDS.ID,
		"sourceTable": "src_orders",
		"targetId":    dstDS.ID,
		"targetTable": "ods_orders",
		"schemaMode":  "MANAGED",
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create collection: %d %s", rec.Code, rec.Body.String())
	}
	var col store.Collection
	_ = json.Unmarshal(rec.Body.Bytes(), &col)

	// 1. Initial schema refresh -> populates 3 mappings, 0 drift changes.
	rec = doJSON(t, srv, "POST", "/api/v1/collections/"+col.ID+"/schema/refresh", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("schema refresh: %d %s", rec.Code, rec.Body.String())
	}
	var refreshResp struct {
		Mappings []store.ColumnMapping `json:"mappings"`
		Changes  []store.SchemaChange  `json:"changes"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &refreshResp)
	if len(refreshResp.Mappings) != 3 || len(refreshResp.Changes) != 0 {
		t.Fatalf("expected 3 mappings & 0 initial changes, got %d mappings, %d changes", len(refreshResp.Mappings), len(refreshResp.Changes))
	}

	// 2. Reject duplicate targetColumn on PUT column-mappings.
	rec = doJSON(t, srv, "PUT", "/api/v1/collections/"+col.ID+"/column-mappings", map[string]any{
		"mappings": []map[string]any{
			{"sourceColumn": "id", "targetColumn": "same_col"},
			{"sourceColumn": "amount", "targetColumn": "same_col"},
		},
	})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on duplicate targetColumn, got %d", rec.Code)
	}

	// 3. Reject CONSTANT partition without constantValue, then save valid binding.
	rec = doJSON(t, srv, "PUT", "/api/v1/collections/"+col.ID+"/partition-bindings", map[string]any{
		"bindings": []map[string]any{{"partitionName": "env", "valueType": "CONSTANT"}},
	})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on empty constantValue, got %d", rec.Code)
	}
	rec = doJSON(t, srv, "PUT", "/api/v1/collections/"+col.ID+"/partition-bindings", map[string]any{
		"bindings": []map[string]any{{"partitionName": "pt", "valueType": "BIZ_DATE", "dateFormat": "yyyyMMdd"}},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("save partition bindings: %d %s", rec.Code, rec.Body.String())
	}

	// 4. Contract check before target table exists -> WARNING / TARGET_TABLE_MISSING.
	rec = doJSON(t, srv, "POST", "/api/v1/collections/"+col.ID+"/contract/check", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("contract check: %d %s", rec.Code, rec.Body.String())
	}
	var report TargetContractReport
	_ = json.Unmarshal(rec.Body.Bytes(), &report)
	if report.Status != "WARNING" || report.TargetExists || len(report.Findings) != 1 || report.Findings[0].Code != "TARGET_TABLE_MISSING" {
		t.Fatalf("unexpected pre-create contract report: %+v", report)
	}

	// 5. Preview schema plan -> CREATE_TABLE.
	rec = doJSON(t, srv, "POST", "/api/v1/collections/"+col.ID+"/schema-plan/preview", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("schema-plan preview: %d %s", rec.Code, rec.Body.String())
	}
	var previewResp struct {
		DDLPlan DDLPlan `json:"ddlPlan"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &previewResp)
	if previewResp.DDLPlan.Action != "CREATE_TABLE" || len(previewResp.DDLPlan.Statements) != 1 {
		t.Fatalf("unexpected preview plan: %+v", previewResp.DDLPlan)
	}

	// 6. Apply schema plan -> executes real CREATE TABLE on target SQLite DB!
	rec = doJSON(t, srv, "POST", "/api/v1/collections/"+col.ID+"/schema-plan/apply", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("schema-plan apply (CREATE): %d %s", rec.Code, rec.Body.String())
	}
	var applyResp struct {
		DDLPlan  DDLPlan              `json:"ddlPlan"`
		Contract TargetContractReport `json:"contract"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &applyResp)
	if applyResp.DDLPlan.Action != "CREATE_TABLE" || applyResp.Contract.Status != "READY" || !applyResp.Contract.TargetExists || applyResp.Contract.Fingerprint == "" {
		t.Fatalf("unexpected apply CREATE response: %+v", applyResp)
	}

	// 7. Mutate source table (ADD COLUMN note TEXT), refresh schema -> records ADDED drift.
	if _, err := srcDB.Exec(`ALTER TABLE src_orders ADD COLUMN note TEXT;`); err != nil {
		t.Fatalf("alter source table: %v", err)
	}
	rec = doJSON(t, srv, "POST", "/api/v1/collections/"+col.ID+"/schema/refresh", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("second schema refresh: %d %s", rec.Code, rec.Body.String())
	}
	rec = doJSON(t, srv, "GET", "/api/v1/schema-changes?collectionId="+col.ID+"&changeType=ADDED", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("list schema changes: %d %s", rec.Code, rec.Body.String())
	}
	var changesResp struct {
		Changes []store.SchemaChange `json:"changes"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &changesResp)
	if len(changesResp.Changes) != 1 || changesResp.Changes[0].ColumnName != "note" {
		t.Fatalf("expected 1 ADDED schema change for 'note', got %+v", changesResp.Changes)
	}

	// 8. Apply schema plan again -> executes real ALTER TABLE ADD COLUMN on target SQLite DB!
	rec = doJSON(t, srv, "POST", "/api/v1/collections/"+col.ID+"/schema-plan/apply", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("schema-plan apply (ALTER): %d %s", rec.Code, rec.Body.String())
	}
	var alterResp struct {
		DDLPlan  DDLPlan              `json:"ddlPlan"`
		Contract TargetContractReport `json:"contract"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &alterResp)
	if alterResp.DDLPlan.Action != "ALTER_TABLE" || alterResp.Contract.Status != "READY" {
		t.Fatalf("unexpected apply ALTER response: %+v", alterResp)
	}
	// Verify column actually exists in target SQLite DB.
	if _, err := dstDB.Exec(`INSERT INTO ods_orders (id, amount, customer, note) VALUES (1, 9.9, 'alice', 'ok')`); err != nil {
		t.Fatalf("insert into evolved target table failed: %v", err)
	}

	// 9. Switch to EXTERNAL -> schema-plan/apply must return 409 Conflict.
	rec = doJSON(t, srv, "PUT", "/api/v1/collections/"+col.ID, map[string]any{
		"sourceId":    srcDS.ID,
		"sourceTable": "src_orders",
		"targetId":    dstDS.ID,
		"targetTable": "ods_orders",
		"schemaMode":  "EXTERNAL",
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("update collection to EXTERNAL: %d %s", rec.Code, rec.Body.String())
	}
	rec = doJSON(t, srv, "POST", "/api/v1/collections/"+col.ID+"/schema-plan/apply", nil)
	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict on EXTERNAL apply, got %d %s", rec.Code, rec.Body.String())
	}
}

func TestResolveTargetInspect_HiveRouting(t *testing.T) {
	srv := &Server{}

	// 1. HDFS writer with HiveServer2 URL routes exec-ddl / describe / schemas to hivereader (hive-go).
	hdfsWithHive := &store.DataSource{
		Name:         "hive-ods",
		Plugin:       "hdfswriter",
		TargetFamily: store.TargetFamilyHDFS,
		Config:       json.RawMessage(`{"defaultFS":"hdfs://nn:8020","url":"jdbc:hive2://hive:10000/default","username":"hive","password":"secret"}`),
	}
	for _, action := range []string{"exec-ddl", "describe", "schemas", "tables"} {
		plugin, param, err := srv.resolveTargetInspect(hdfsWithHive, action)
		if err != nil {
			t.Fatalf("resolveTargetInspect(%s) unexpected err: %v", action, err)
		}
		if plugin != "hivereader" {
			t.Fatalf("resolveTargetInspect(%s) plugin = %q, want hivereader", action, plugin)
		}
		var m map[string]any
		if err := json.Unmarshal(param, &m); err != nil {
			t.Fatalf("unmarshal hive param: %v", err)
		}
		if m["jdbcUrl"] != "jdbc:hive2://hive:10000/default" || m["username"] != "hive" || m["password"] != "secret" {
			t.Fatalf("unexpected hive param for %s: %+v", action, m)
		}
	}

	// 2. HDFS writer WITHOUT HiveServer2 URL returns a clear config error on exec-ddl.
	hdfsNoHive := &store.DataSource{
		Name:         "hdfs-raw",
		Plugin:       "hdfswriter",
		TargetFamily: store.TargetFamilyHDFS,
		Config:       json.RawMessage(`{"defaultFS":"hdfs://nn:8020","path":"/warehouse"}`),
	}
	if _, _, err := srv.resolveTargetInspect(hdfsNoHive, "exec-ddl"); err == nil || !strings.Contains(err.Error(), "HiveServer2 JDBC URL") {
		t.Fatalf("expected actionable HiveServer2 URL error on exec-ddl, got: %v", err)
	}
	// Pure HDFS describe without Hive URL still falls back to hdfswriter.
	if plugin, _, err := srv.resolveTargetInspect(hdfsNoHive, "describe"); err != nil || plugin != "hdfswriter" {
		t.Fatalf("expected fallback to hdfswriter for describe without hive url, got plugin=%q err=%v", plugin, err)
	}
}
