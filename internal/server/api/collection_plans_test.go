package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/spi"
)

func doJSONMap(t *testing.T, srv *Server, method, path string, body any) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	rec := doJSON(t, srv, method, path, body)
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec, out
}

func TestPhase1ContractAndDDLAlignment(t *testing.T) {
	// 1. EXTERNAL mode: unmapped NOT NULL without default/PK/autoInc -> ERROR,
	//    unmapped nullable / autoInc / default -> WARNING (TARGET_EXTRA_COLUMN).
	col := &store.Collection{
		ID:           "col-ext-1",
		TargetSchema: "ods",
		TargetTable:  "orders",
		SchemaMode:   store.SchemaModeExternal,
		TargetOptions: json.RawMessage(`{
			"rdbms": {"businessDateColumn": "logdate"}
		}`),
	}
	mappings := []store.ColumnMapping{
		{OrdinalNo: 1, SourceColumn: "id", TargetColumn: "id", CanonicalType: "LONG", TargetType: "BIGINT", PrimaryKey: true, SourceActive: true},
	}
	targetMeta := &spi.TableMetadata{
		Name: "orders",
		Columns: []spi.ColumnMetadata{
			{Name: "id", RawType: "BIGINT", CanonicalType: "LONG", Nullable: false, PrimaryKey: true},
			{Name: "logdate", RawType: "VARCHAR(8)", CanonicalType: "STRING", Nullable: true},
			{Name: "req_col", RawType: "VARCHAR(32)", CanonicalType: "STRING", Nullable: false},
			{Name: "auto_id", RawType: "BIGINT", CanonicalType: "LONG", Nullable: false, AutoIncrement: true},
			{Name: "def_col", RawType: "INT", CanonicalType: "INT", Nullable: false, DefaultValue: "0"},
			{Name: "opt_col", RawType: "TEXT", CanonicalType: "STRING", Nullable: true},
		},
	}
	report := ValidateTargetContract(col, mappings, nil, targetMeta, "mysql", store.TargetFamilyRDBMS)
	if report.Status != "ERROR" {
		t.Fatalf("expected ERROR status, got %s: %+v", report.Status, report.Findings)
	}
	codeByCol := map[string]ContractFinding{}
	for _, f := range report.Findings {
		codeByCol[f.Column] = f
	}
	if f, ok := codeByCol["req_col"]; !ok || f.Severity != "ERROR" || f.Code != "TARGET_REQUIRED_COLUMN_UNMAPPED" {
		t.Fatalf("expected TARGET_REQUIRED_COLUMN_UNMAPPED error on req_col, got %+v", f)
	}
	for _, extraCol := range []string{"auto_id", "def_col", "opt_col"} {
		if f, ok := codeByCol[extraCol]; !ok || f.Severity != "WARNING" || f.Code != "TARGET_EXTRA_COLUMN" {
			t.Fatalf("expected TARGET_EXTRA_COLUMN warning on %s, got %+v", extraCol, f)
		}
	}
	if _, exists := codeByCol["logdate"]; exists {
		t.Fatalf("expected valid string businessDateColumn logdate to have no findings, got %+v", codeByCol["logdate"])
	}

	// 2. EXTERNAL mode: missing businessDateColumn -> ERROR.
	targetMetaNoBiz := &spi.TableMetadata{
		Name: "orders",
		Columns: []spi.ColumnMetadata{
			{Name: "id", RawType: "BIGINT", CanonicalType: "LONG", Nullable: false, PrimaryKey: true},
		},
	}
	repMissing := ValidateTargetContract(col, mappings, nil, targetMetaNoBiz, "mysql", store.TargetFamilyRDBMS)
	if !hasFinding(repMissing.Findings, "ERROR", "TARGET_BUSINESS_DATE_COLUMN_MISSING") {
		t.Fatalf("expected TARGET_BUSINESS_DATE_COLUMN_MISSING, got %+v", repMissing.Findings)
	}

	// 3. EXTERNAL mode: incompatible businessDateColumn type (INT) -> ERROR.
	targetMetaBadBiz := &spi.TableMetadata{
		Name: "orders",
		Columns: []spi.ColumnMetadata{
			{Name: "id", RawType: "BIGINT", CanonicalType: "LONG", Nullable: false, PrimaryKey: true},
			{Name: "logdate", RawType: "INT", CanonicalType: "INT", Nullable: true},
		},
	}
	repBadType := ValidateTargetContract(col, mappings, nil, targetMetaBadBiz, "mysql", store.TargetFamilyRDBMS)
	if !hasFinding(repBadType.Findings, "ERROR", "TARGET_BUSINESS_DATE_TYPE_INCOMPATIBLE") {
		t.Fatalf("expected TARGET_BUSINESS_DATE_TYPE_INCOMPATIBLE, got %+v", repBadType.Findings)
	}

	// 4. EXTERNAL mode: HDFS/Hive partition keys mismatch -> ERROR; match -> READY.
	hiveCol := &store.Collection{
		ID:           "col-hive-ext",
		TargetSchema: "ods",
		TargetTable:  "orders",
		SchemaMode:   store.SchemaModeExternal,
	}
	hiveMeta := &spi.TableMetadata{
		Name: "orders",
		Columns: []spi.ColumnMetadata{
			{Name: "id", RawType: "BIGINT", CanonicalType: "LONG", Nullable: true},
		},
		Partitions: []spi.ColumnMetadata{
			{Name: "logdate", RawType: "STRING", CanonicalType: "STRING"},
		},
	}
	repPartMismatch := ValidateTargetContract(hiveCol, mappings, []store.PartitionBinding{
		{OrdinalNo: 1, PartitionName: "dt", ValueType: store.PartitionValueBizDate},
	}, hiveMeta, "hive", store.TargetFamilyHDFS)
	if !hasFinding(repPartMismatch.Findings, "ERROR", "PARTITION_KEYS_MISMATCH") {
		t.Fatalf("expected PARTITION_KEYS_MISMATCH, got %+v", repPartMismatch.Findings)
	}
	repPartMatch := ValidateTargetContract(hiveCol, mappings, []store.PartitionBinding{
		{OrdinalNo: 1, PartitionName: "LOGDATE", ValueType: store.PartitionValueBizDate},
	}, hiveMeta, "hive", store.TargetFamilyHDFS)
	if repPartMatch.Status != "READY" {
		t.Fatalf("expected READY when partition keys match case-insensitively, got %s: %+v", repPartMatch.Status, repPartMatch.Findings)
	}

	// 5. MANAGED mode: MySQL CREATE TABLE appends ENGINE=InnoDB without DEFAULT CHARSET/COLLATE.
	mysqlCol := &store.Collection{
		ID:           "col-mysql-1",
		TargetSchema: "ods",
		TargetTable:  "orders",
		SchemaMode:   store.SchemaModeManaged,
	}
	ddl := BuildEvolutionDDL(mysqlCol, mappings, nil, nil, "mysql", store.TargetFamilyRDBMS)
	if ddl.Action != "CREATE_TABLE" || len(ddl.Statements) != 1 {
		t.Fatalf("expected CREATE_TABLE DDL, got %+v", ddl)
	}
	stmt := ddl.Statements[0]
	if !strings.Contains(stmt, "ENGINE=InnoDB") {
		t.Fatalf("expected MySQL DDL to include ENGINE=InnoDB, got:\n%s", stmt)
	}
	if strings.Contains(strings.ToUpper(stmt), "DEFAULT CHARSET") || strings.Contains(strings.ToUpper(stmt), "COLLATE") {
		t.Fatalf("MySQL DDL must not include DEFAULT CHARSET or COLLATE (ADR-0016), got:\n%s", stmt)
	}
}

func TestTargetSlotUniquenessCRUDAndRestore(t *testing.T) {
	dir := t.TempDir()
	st, err := store.OpenSQLite(filepath.Join(dir, "server.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()
	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test"})

	res, src := doJSONMap(t, srv, http.MethodPost, "/api/v1/datasources", map[string]any{
		"name": "src-rdbms", "plugin": "sqlitereader", "kind": "reader", "config": map[string]any{},
	})
	if res.Code != http.StatusCreated {
		t.Fatalf("create src: %d %s", res.Code, res.Body.String())
	}
	srcID := src["id"].(string)

	res, rdbmsDst := doJSONMap(t, srv, http.MethodPost, "/api/v1/datasources", map[string]any{
		"name": "dst-rdbms", "plugin": "mysqlwriter", "kind": "writer", "targetFamily": "RDBMS", "config": map[string]any{},
	})
	if res.Code != http.StatusCreated {
		t.Fatalf("create rdbms dst: %d %s", res.Code, res.Body.String())
	}
	rdbmsDstID := rdbmsDst["id"].(string)

	res, hdfsDst := doJSONMap(t, srv, http.MethodPost, "/api/v1/datasources", map[string]any{
		"name": "dst-hdfs", "plugin": "hdfswriter", "kind": "writer", "targetFamily": "HDFS", "config": map[string]any{},
	})
	if res.Code != http.StatusCreated {
		t.Fatalf("create hdfs dst: %d %s", res.Code, res.Body.String())
	}
	hdfsDstID := hdfsDst["id"].(string)

	// Create collection A -> dst-rdbms / ods.shared_tbl.
	res, colA := doJSONMap(t, srv, http.MethodPost, "/api/v1/collections", map[string]any{
		"sourceId": srcID, "sourceSchema": "main", "sourceTable": "t1",
		"targetId": rdbmsDstID, "targetSchema": "ods", "targetTable": "shared_tbl",
	})
	if res.Code != http.StatusCreated {
		t.Fatalf("create colA: %d %s", res.Code, res.Body.String())
	}
	colAID := colA["id"].(string)

	// Different sourceTable targeting same active RDBMS slot -> 409 Conflict.
	res, _ = doJSONMap(t, srv, http.MethodPost, "/api/v1/collections", map[string]any{
		"sourceId": srcID, "sourceSchema": "main", "sourceTable": "t2",
		"targetId": rdbmsDstID, "targetSchema": "ods", "targetTable": "shared_tbl",
	})
	if res.Code != http.StatusConflict {
		t.Fatalf("expected 409 on target slot conflict, got %d %s", res.Code, res.Body.String())
	}

	// Create collection B on another target table, then try updating its targetTable to shared_tbl -> 409.
	res, colB := doJSONMap(t, srv, http.MethodPost, "/api/v1/collections", map[string]any{
		"sourceId": srcID, "sourceSchema": "main", "sourceTable": "t2",
		"targetId": rdbmsDstID, "targetSchema": "ods", "targetTable": "other_tbl",
	})
	if res.Code != http.StatusCreated {
		t.Fatalf("create colB: %d %s", res.Code, res.Body.String())
	}
	colBID := colB["id"].(string)

	res, _ = doJSONMap(t, srv, http.MethodPut, "/api/v1/collections/"+colBID, map[string]any{
		"targetTable": "shared_tbl",
	})
	if res.Code != http.StatusConflict {
		t.Fatalf("expected 409 on update target slot conflict, got %d %s", res.Code, res.Body.String())
	}

	// Retire colA -> slot freed -> update colB to shared_tbl succeeds -> restore colA must fail with 409!
	res, _ = doJSONMap(t, srv, http.MethodPost, "/api/v1/collections/"+colAID+"/retire", map[string]any{"retiredBy": "tester"})
	if res.Code != http.StatusOK {
		t.Fatalf("retire colA: %d %s", res.Code, res.Body.String())
	}
	res, _ = doJSONMap(t, srv, http.MethodPut, "/api/v1/collections/"+colBID, map[string]any{
		"targetTable": "shared_tbl",
	})
	if res.Code != http.StatusOK {
		t.Fatalf("expected update colB to freed slot to succeed, got %d %s", res.Code, res.Body.String())
	}
	res, _ = doJSONMap(t, srv, http.MethodPost, "/api/v1/collections/"+colAID+"/restore", nil)
	if res.Code != http.StatusConflict {
		t.Fatalf("expected 409 restoring colA while colB holds slot, got %d %s", res.Code, res.Body.String())
	}

	// HDFS target slot uniqueness is case-insensitive.
	res, _ = doJSONMap(t, srv, http.MethodPost, "/api/v1/collections", map[string]any{
		"sourceId": srcID, "sourceSchema": "main", "sourceTable": "h1",
		"targetId": hdfsDstID, "targetSchema": "ODS", "targetTable": "T_ORDERS",
	})
	if res.Code != http.StatusCreated {
		t.Fatalf("create hdfs col1: %d %s", res.Code, res.Body.String())
	}
	res, _ = doJSONMap(t, srv, http.MethodPost, "/api/v1/collections", map[string]any{
		"sourceId": srcID, "sourceSchema": "main", "sourceTable": "h2",
		"targetId": hdfsDstID, "targetSchema": "ods", "targetTable": "t_orders",
	})
	if res.Code != http.StatusConflict {
		t.Fatalf("expected 409 on HDFS case-insensitive target slot conflict, got %d %s", res.Code, res.Body.String())
	}
}

func TestCollectionPlansPreviewCommitAndRecentSchemas(t *testing.T) {
	dir := t.TempDir()
	st, err := store.OpenSQLite(filepath.Join(dir, "server.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// Create real SQLite source & target databases.
	srcDBPath := filepath.Join(dir, "src.db")
	srcDB, err := sql.Open("sqlite", srcDBPath)
	if err != nil {
		t.Fatalf("open src db: %v", err)
	}
	defer srcDB.Close()
	_, err = srcDB.Exec(`
		CREATE TABLE src_orders (id INTEGER PRIMARY KEY, amount REAL NOT NULL, customer TEXT);
		CREATE TABLE src_users (uid INTEGER PRIMARY KEY, uname TEXT NOT NULL);
		CREATE TABLE src_existing (id INTEGER PRIMARY KEY, title TEXT);
		CREATE TABLE src_ext (id INTEGER PRIMARY KEY, name TEXT);
		CREATE TABLE src_retired (id INTEGER PRIMARY KEY, note TEXT);
	`)
	if err != nil {
		t.Fatalf("seed src db: %v", err)
	}

	dstDBPath := filepath.Join(dir, "dst.db")
	dstDB, err := sql.Open("sqlite", dstDBPath)
	if err != nil {
		t.Fatalf("open dst db: %v", err)
	}
	defer dstDB.Close()
	_, err = dstDB.Exec(`
		CREATE TABLE dst_existing (id INTEGER PRIMARY KEY, title TEXT);
		CREATE TABLE dst_ext (id INTEGER PRIMARY KEY, name TEXT);
	`)
	if err != nil {
		t.Fatalf("seed dst db: %v", err)
	}

	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test"})

	res, srcDS := doJSONMap(t, srv, http.MethodPost, "/api/v1/datasources", map[string]any{
		"name": "sqlite-src", "plugin": "sqlitereader", "kind": "reader",
		"config": map[string]any{"connection": []any{map[string]any{"jdbcUrl": []string{"jdbc:sqlite:" + srcDBPath}}}},
	})
	if res.Code != http.StatusCreated {
		t.Fatalf("create src ds: %d %s", res.Code, res.Body.String())
	}
	srcID := srcDS["id"].(string)

	res, dstDS := doJSONMap(t, srv, http.MethodPost, "/api/v1/datasources", map[string]any{
		"name": "sqlite-dst", "plugin": "sqlitewriter", "kind": "writer", "targetFamily": "RDBMS",
		"config": map[string]any{"connection": []any{map[string]any{"jdbcUrl": "jdbc:sqlite:" + dstDBPath}}},
	})
	if res.Code != http.StatusCreated {
		t.Fatalf("create dst ds: %d %s", res.Code, res.Body.String())
	}
	dstID := dstDS["id"].(string)

	// Pre-create one retired route for src_retired.
	res, retiredCol := doJSONMap(t, srv, http.MethodPost, "/api/v1/collections", map[string]any{
		"sourceId": srcID, "sourceSchema": "main", "sourceTable": "src_retired",
		"targetId": dstID, "targetSchema": "ods_a", "targetTable": "dst_retired",
	})
	if res.Code != http.StatusCreated {
		t.Fatalf("create retired col: %d %s", res.Code, res.Body.String())
	}
	res, _ = doJSONMap(t, srv, http.MethodPost, "/api/v1/collections/"+retiredCol["id"].(string)+"/retire", map[string]any{"retiredBy": "admin"})
	if res.Code != http.StatusOK {
		t.Fatalf("retire col: %d %s", res.Code, res.Body.String())
	}

	// 1. Preview batch: src_orders (new MANAGED -> READY), src_existing (existing MANAGED -> WARNING),
	//    src_retired (ROUTE_RETIRED -> ERROR), duplicate target slot in batch -> ERROR.
	res, prev := doJSONMap(t, srv, http.MethodPost, "/api/v1/collections/plans/preview", map[string]any{
		"sourceId":     srcID,
		"sourceSchema": "main",
		"targetId":     dstID,
		"targetSchema": "ods_a",
		"schemaMode":   "MANAGED",
		"items": []map[string]any{
			{"sourceTable": "src_orders", "targetTable": "dst_orders"},
			{"sourceTable": "src_existing", "targetTable": "dst_existing"},
			{"sourceTable": "src_users", "targetTable": "dst_orders"},
			{"sourceTable": "src_retired", "targetTable": "dst_retired"},
		},
	})
	if res.Code != http.StatusOK {
		t.Fatalf("preview failed: %d %s", res.Code, res.Body.String())
	}
	if int(prev["readyCount"].(float64)) != 1 || int(prev["warningCount"].(float64)) != 1 || int(prev["errorCount"].(float64)) != 2 {
		t.Fatalf("unexpected preview counts: %+v", prev)
	}
	prevItems := prev["items"].([]any)
	item1 := prevItems[1].(map[string]any)
	if !hasFindingJSON(item1["findings"], "WARNING", "MANAGED_TARGET_EXISTS") {
		t.Fatalf("expected MANAGED_TARGET_EXISTS warning on src_existing, got %+v", item1["findings"])
	}
	item2 := prevItems[2].(map[string]any)
	if !hasFindingJSON(item2["findings"], "ERROR", "DUPLICATE_TARGET_IN_BATCH") {
		t.Fatalf("expected DUPLICATE_TARGET_IN_BATCH error on src_users, got %+v", item2["findings"])
	}
	item3 := prevItems[3].(map[string]any)
	if !hasFindingJSON(item3["findings"], "ERROR", "ROUTE_RETIRED") {
		t.Fatalf("expected ROUTE_RETIRED error on src_retired, got %+v", item3["findings"])
	}

	// 2. Commit mixed batch: src_orders succeeds & executes real CREATE TABLE, src_retired fails in isolation.
	res, commitOut := doJSONMap(t, srv, http.MethodPost, "/api/v1/collections/plans/commit", map[string]any{
		"sourceId":     srcID,
		"sourceSchema": "main",
		"targetId":     dstID,
		"targetSchema": "ods_a",
		"schemaMode":   "MANAGED",
		"items": []map[string]any{
			{"sourceTable": "src_orders", "targetTable": "dst_orders"},
			{"sourceTable": "src_retired", "targetTable": "dst_retired"},
		},
	})
	if res.Code != http.StatusOK {
		t.Fatalf("commit failed: %d %s", res.Code, res.Body.String())
	}
	if int(commitOut["createdCount"].(float64)) != 1 || int(commitOut["failedCount"].(float64)) != 1 {
		t.Fatalf("expected 1 created, 1 failed, got %+v", commitOut)
	}
	cItems := commitOut["items"].([]any)
	c0 := cItems[0].(map[string]any)
	if c0["status"] != "CREATED" || c0["collectionStatus"] != "N" || c0["ddlExecuted"] != true {
		t.Fatalf("expected CREATED + status N + ddlExecuted=true, got %+v", c0)
	}
	if c0["targetSchemaFingerprint"] == "" {
		t.Fatalf("expected non-empty targetSchemaFingerprint after managed DDL")
	}
	// Verify table was actually created in dst.db!
	var tblCount int
	if err := dstDB.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='dst_orders'`).Scan(&tblCount); err != nil || tblCount != 1 {
		t.Fatalf("expected dst_orders to be created in target sqlite db, count=%d err=%v", tblCount, err)
	}
	// Verify mappings were saved!
	savedMappings, err := st.ListColumnMappings(context.Background(), c0["collectionId"].(string))
	if err != nil || len(savedMappings) != 3 {
		t.Fatalf("expected 3 saved column mappings, got %d err=%v", len(savedMappings), err)
	}

	// 3. EXTERNAL mode preview + drift rejection + valid commit.
	res, extPrev := doJSONMap(t, srv, http.MethodPost, "/api/v1/collections/plans/preview", map[string]any{
		"sourceId":     srcID,
		"sourceSchema": "main",
		"targetId":     dstID,
		"targetSchema": "ods_b",
		"schemaMode":   "EXTERNAL",
		"items": []map[string]any{
			{"sourceTable": "src_ext", "targetTable": "dst_ext"},
		},
	})
	if res.Code != http.StatusOK || int(extPrev["readyCount"].(float64)) != 1 {
		t.Fatalf("expected EXTERNAL preview READY, got %d %+v", res.Code, extPrev)
	}
	extFP := extPrev["items"].([]any)[0].(map[string]any)["targetSchemaFingerprint"].(string)
	if extFP == "" {
		t.Fatalf("expected fingerprint on EXTERNAL preview")
	}

	// Commit with stale fingerprint -> FAILED (TARGET_SCHEMA_DRIFT).
	res, driftOut := doJSONMap(t, srv, http.MethodPost, "/api/v1/collections/plans/commit", map[string]any{
		"sourceId":     srcID,
		"sourceSchema": "main",
		"targetId":     dstID,
		"targetSchema": "ods_b",
		"schemaMode":   "EXTERNAL",
		"items": []map[string]any{
			{"sourceTable": "src_ext", "targetTable": "dst_ext", "targetSchemaFingerprint": "stale-fp-1234"},
		},
	})
	if res.Code != http.StatusOK || int(driftOut["failedCount"].(float64)) != 1 {
		t.Fatalf("expected fingerprint drift failure, got %d %+v", res.Code, driftOut)
	}
	if !hasFindingJSON(driftOut["items"].([]any)[0].(map[string]any)["findings"], "ERROR", "TARGET_SCHEMA_DRIFT") {
		t.Fatalf("expected TARGET_SCHEMA_DRIFT finding, got %+v", driftOut["items"])
	}

	// Commit with incomplete 1-to-1 mappings -> FAILED (UNMAPPED_SOURCE_COLUMN).
	res, badMapOut := doJSONMap(t, srv, http.MethodPost, "/api/v1/collections/plans/commit", map[string]any{
		"sourceId":     srcID,
		"sourceSchema": "main",
		"targetId":     dstID,
		"targetSchema": "ods_b",
		"schemaMode":   "EXTERNAL",
		"items": []map[string]any{
			{
				"sourceTable":             "src_ext",
				"targetTable":             "dst_ext",
				"targetSchemaFingerprint": extFP,
				"columnMappings": []map[string]any{
					{"sourceColumn": "id", "targetColumn": "id"},
				},
			},
		},
	})
	if res.Code != http.StatusOK || int(badMapOut["failedCount"].(float64)) != 1 {
		t.Fatalf("expected incomplete mapping failure, got %d %+v", res.Code, badMapOut)
	}
	if !hasFindingJSON(badMapOut["items"].([]any)[0].(map[string]any)["findings"], "ERROR", "UNMAPPED_SOURCE_COLUMN") {
		t.Fatalf("expected UNMAPPED_SOURCE_COLUMN finding, got %+v", badMapOut["items"])
	}

	// Commit with matching fingerprint -> CREATED without DDL.
	time.Sleep(2 * time.Millisecond)
	res, extCommit := doJSONMap(t, srv, http.MethodPost, "/api/v1/collections/plans/commit", map[string]any{
		"sourceId":     srcID,
		"sourceSchema": "main",
		"targetId":     dstID,
		"targetSchema": "ods_b",
		"schemaMode":   "EXTERNAL",
		"items": []map[string]any{
			{"sourceTable": "src_ext", "targetTable": "dst_ext", "targetSchemaFingerprint": extFP},
		},
	})
	if res.Code != http.StatusOK || int(extCommit["createdCount"].(float64)) != 1 {
		t.Fatalf("expected EXTERNAL commit to succeed, got %d %+v", res.Code, extCommit)
	}

	// 4. Recent target schemas endpoint returns ods_b before ods_a.
	res, recent := doJSONMap(t, srv, http.MethodGet, "/api/v1/datasources/"+srcID+"/recent-target-schemas?targetId="+dstID, nil)
	if res.Code != http.StatusOK {
		t.Fatalf("recent-target-schemas failed: %d %s", res.Code, res.Body.String())
	}
	schemas := recent["schemas"].([]any)
	if len(schemas) < 2 || schemas[0].(string) != "ods_b" || schemas[1].(string) != "ods_a" {
		t.Fatalf("expected recent schemas [ods_b, ods_a], got %+v", schemas)
	}

	// 5. ES source + rdbms.businessDateColumn -> BUSINESS_DATE_UNSUPPORTED_FOR_SOURCE error.
	res, esDS := doJSONMap(t, srv, http.MethodPost, "/api/v1/datasources", map[string]any{
		"name": "es-src", "plugin": "esreader", "kind": "reader", "config": map[string]any{},
	})
	if res.Code != http.StatusCreated {
		t.Fatalf("create es ds: %d %s", res.Code, res.Body.String())
	}
	res, esPrev := doJSONMap(t, srv, http.MethodPost, "/api/v1/collections/plans/preview", map[string]any{
		"sourceId":      esDS["id"].(string),
		"targetId":      dstID,
		"targetSchema":  "ods_es",
		"targetOptions": map[string]any{"rdbms": map[string]any{"businessDateColumn": "logdate"}},
		"items":         []map[string]any{{"sourceTable": "idx_logs", "targetTable": "ods_logs"}},
	})
	if res.Code != http.StatusOK {
		t.Fatalf("es preview failed: %d %s", res.Code, res.Body.String())
	}
	if !hasFindingJSON(esPrev["items"].([]any)[0].(map[string]any)["findings"], "ERROR", "BUSINESS_DATE_UNSUPPORTED_FOR_SOURCE") {
		t.Fatalf("expected BUSINESS_DATE_UNSUPPORTED_FOR_SOURCE, got %+v", esPrev["items"])
	}

	// 6. Verify collectable-tables case-insensitive HDFS targetSchema matching.
	res, hdfsDS := doJSONMap(t, srv, http.MethodPost, "/api/v1/datasources", map[string]any{
		"name": "hdfs-dst", "plugin": "hdfswriter", "kind": "writer", "targetFamily": "HDFS", "config": map[string]any{},
	})
	if res.Code != http.StatusCreated {
		t.Fatalf("create hdfs ds: %d %s", res.Code, res.Body.String())
	}
	res, _ = doJSONMap(t, srv, http.MethodPost, "/api/v1/collections", map[string]any{
		"sourceId": srcID, "sourceSchema": "main", "sourceTable": "src_users",
		"targetId": hdfsDS["id"].(string), "targetSchema": "ODS_HIVE", "targetTable": "ods_users",
	})
	if res.Code != http.StatusCreated {
		t.Fatalf("create hdfs col: %d %s", res.Code, res.Body.String())
	}
	res, ct := doJSONMap(t, srv, http.MethodPost, "/api/v1/datasources/"+srcID+"/collectable-tables", map[string]any{
		"schema": "main", "targetId": hdfsDS["id"].(string), "targetSchema": "ods_hive",
	})
	if res.Code != http.StatusOK {
		t.Fatalf("collectable-tables failed: %d %s", res.Code, res.Body.String())
	}
	foundCollected := false
	for _, raw := range ct["tables"].([]any) {
		m := raw.(map[string]any)
		if m["name"] == "src_users" && m["state"] == "COLLECTED" {
			foundCollected = true
		}
	}
	if !foundCollected {
		t.Fatalf("expected src_users to be COLLECTED via case-insensitive HDFS targetSchema match, got %+v", ct["tables"])
	}
}

type commentPlanStub struct {
	tables   map[string]*spi.TableMetadata
	executed []string
}

func (s *commentPlanStub) TestConnection(context.Context, json.RawMessage) error { return nil }
func (s *commentPlanStub) ListSchemas(context.Context, json.RawMessage) ([]string, error) {
	return []string{"app"}, nil
}
func (s *commentPlanStub) ListTables(context.Context, json.RawMessage, string) ([]spi.TableBrief, error) {
	return nil, nil
}
func (s *commentPlanStub) DescribeTable(_ context.Context, _ json.RawMessage, _, table string) (*spi.TableMetadata, error) {
	meta, ok := s.tables[table]
	if !ok {
		return nil, sql.ErrNoRows
	}
	return meta, nil
}
func (s *commentPlanStub) ExecuteDDL(_ context.Context, _ json.RawMessage, stmts []string) error {
	s.executed = append(s.executed, stmts...)
	return nil
}

func TestCollectionPlanPropagatesSourceTableCommentToDDL(t *testing.T) {
	dir := t.TempDir()
	st, err := store.OpenSQLite(filepath.Join(dir, "server.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()
	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test"})

	srcIntro := &commentPlanStub{
		tables: map[string]*spi.TableMetadata{
			"orders": {
				Schema:  "app",
				Name:    "orders",
				Comment: "Customer orders table",
				Columns: []spi.ColumnMetadata{
					{Name: "id", RawType: "BIGINT", CanonicalType: "LONG", Nullable: false, PrimaryKey: true},
				},
			},
			"invoices": {
				Schema:  "app",
				Name:    "invoices",
				Comment: "Source invoice comment",
				Columns: []spi.ColumnMetadata{
					{Name: "id", RawType: "BIGINT", CanonicalType: "LONG", Nullable: false, PrimaryKey: true},
				},
			},
		},
	}
	dstIntro := &commentPlanStub{tables: map[string]*spi.TableMetadata{}}
	spi.RegisterIntrospector(srcIntro, "plancomment_src_reader")
	spi.RegisterIntrospector(dstIntro, "plancomment_mysql_writer")

	res, srcDS := doJSONMap(t, srv, http.MethodPost, "/api/v1/datasources", map[string]any{
		"name": "comment-src", "kind": "reader", "plugin": "plancomment_src_reader", "config": map[string]any{},
	})
	if res.Code != http.StatusCreated {
		t.Fatalf("create src ds: %d %s", res.Code, res.Body.String())
	}
	res, dstDS := doJSONMap(t, srv, http.MethodPost, "/api/v1/datasources", map[string]any{
		"name": "comment-dst", "kind": "writer", "plugin": "plancomment_mysql_writer", "targetFamily": "RDBMS", "config": map[string]any{},
	})
	if res.Code != http.StatusCreated {
		t.Fatalf("create dst ds: %d %s", res.Code, res.Body.String())
	}

	itemsReq := []map[string]any{
		{"sourceTable": "orders", "targetTable": "ods_orders"},
		{"sourceTable": "invoices", "targetTable": "ods_invoices", "description": "Explicit override comment"},
	}

	res, prev := doJSONMap(t, srv, http.MethodPost, "/api/v1/collections/plans/preview", map[string]any{
		"sourceId":     srcDS["id"],
		"sourceSchema": "app",
		"targetId":     dstDS["id"],
		"targetSchema": "ods",
		"schemaMode":   "MANAGED",
		"items":        itemsReq,
	})
	if res.Code != http.StatusOK {
		t.Fatalf("preview failed: %d %s", res.Code, res.Body.String())
	}
	prevItems := prev["items"].([]any)
	stmts0 := prevItems[0].(map[string]any)["ddlPlan"].(map[string]any)["statements"].([]any)
	if len(stmts0) != 1 || !strings.Contains(stmts0[0].(string), "COMMENT='Customer orders table'") {
		t.Fatalf("expected source table comment in preview DDL, got %+v", stmts0)
	}
	stmts1 := prevItems[1].(map[string]any)["ddlPlan"].(map[string]any)["statements"].([]any)
	if len(stmts1) != 1 || !strings.Contains(stmts1[0].(string), "COMMENT='Explicit override comment'") {
		t.Fatalf("expected explicit description to override source comment, got %+v", stmts1)
	}

	res, committed := doJSONMap(t, srv, http.MethodPost, "/api/v1/collections/plans/commit", map[string]any{
		"sourceId":     srcDS["id"],
		"sourceSchema": "app",
		"targetId":     dstDS["id"],
		"targetSchema": "ods",
		"schemaMode":   "MANAGED",
		"items":        itemsReq,
	})
	if res.Code != http.StatusOK {
		t.Fatalf("commit failed: %d %s", res.Code, res.Body.String())
	}
	cItems := committed["items"].([]any)
	cItem0 := cItems[0].(map[string]any)
	if cItem0["status"] != "CREATED" {
		t.Fatalf("expected CREATED, got %+v", cItem0)
	}
	if len(dstIntro.executed) != 2 || !strings.Contains(dstIntro.executed[0], "COMMENT='Customer orders table'") {
		t.Fatalf("expected executed DDL to include table comment, got %+v", dstIntro.executed)
	}
	if !strings.Contains(dstIntro.executed[1], "COMMENT='Explicit override comment'") {
		t.Fatalf("expected executed DDL to include explicit override comment, got %+v", dstIntro.executed)
	}
	col, err := srv.store.GetCollection(context.Background(), cItem0["collectionId"].(string))
	if err != nil {
		t.Fatalf("get collection: %v", err)
	}
	if col.Description != "Customer orders table" {
		t.Fatalf("expected persisted description to match table comment, got %q", col.Description)
	}
}

func hasFinding(findings []ContractFinding, severity, code string) bool {
	for _, f := range findings {
		if f.Severity == severity && f.Code == code {
			return true
		}
	}
	return false
}

func hasFindingJSON(raw any, severity, code string) bool {
	list, ok := raw.([]any)
	if !ok {
		return false
	}
	for _, item := range list {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		if m["severity"] == severity && m["code"] == code {
			return true
		}
	}
	return false
}

type parallelPlanStub struct {
	inflight atomic.Int32
	peak     atomic.Int32
	delay    time.Duration
}

func (s *parallelPlanStub) TestConnection(context.Context, json.RawMessage) error { return nil }
func (s *parallelPlanStub) ListSchemas(context.Context, json.RawMessage) ([]string, error) {
	return []string{"app"}, nil
}
func (s *parallelPlanStub) ListTables(context.Context, json.RawMessage, string) ([]spi.TableBrief, error) {
	return nil, nil
}
func (s *parallelPlanStub) DescribeTable(_ context.Context, _ json.RawMessage, _, table string) (*spi.TableMetadata, error) {
	cur := s.inflight.Add(1)
	for {
		prev := s.peak.Load()
		if cur <= prev || s.peak.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer s.inflight.Add(-1)
	time.Sleep(s.delay)
	return &spi.TableMetadata{
		Name: table,
		Columns: []spi.ColumnMetadata{
			{Name: "id", RawType: "BIGINT", CanonicalType: "LONG", Nullable: false, PrimaryKey: true},
		},
	}, nil
}
func (s *parallelPlanStub) ExecuteDDL(context.Context, json.RawMessage, []string) error { return nil }

func TestCollectionPlanPreviewParallelOrderAndDuplicates(t *testing.T) {
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "plan-parallel.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()
	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test"})

	srcIntro := &parallelPlanStub{delay: 40 * time.Millisecond}
	dstIntro := &commentPlanStub{tables: map[string]*spi.TableMetadata{}}
	spi.RegisterIntrospector(srcIntro, "planpar_src_reader")
	spi.RegisterIntrospector(dstIntro, "planpar_mysql_writer")

	res, srcDS := doJSONMap(t, srv, http.MethodPost, "/api/v1/datasources", map[string]any{
		"name": "par-src", "kind": "reader", "plugin": "planpar_src_reader", "config": map[string]any{},
	})
	if res.Code != http.StatusCreated {
		t.Fatalf("create src: %d %s", res.Code, res.Body.String())
	}
	res, dstDS := doJSONMap(t, srv, http.MethodPost, "/api/v1/datasources", map[string]any{
		"name": "par-dst", "kind": "writer", "plugin": "planpar_mysql_writer", "targetFamily": "RDBMS", "config": map[string]any{},
	})
	if res.Code != http.StatusCreated {
		t.Fatalf("create dst: %d %s", res.Code, res.Body.String())
	}

	itemsReq := []map[string]any{
		{"sourceTable": "t0", "targetTable": "ods_t0"},
		{"sourceTable": "t1", "targetTable": "ods_t1"},
		{"sourceTable": "t2", "targetTable": "ods_t2"},
		{"sourceTable": "t3", "targetTable": "ods_t3"},
		{"sourceTable": "t4", "targetTable": "ods_t4"},
		{"sourceTable": "t5", "targetTable": "ods_t5"},
		{"sourceTable": "t6", "targetTable": "ods_t6"},
		{"sourceTable": "t7", "targetTable": "ods_t7"},
		{"sourceTable": "t0", "targetTable": "ods_t0_dup"}, // duplicate source route
		{"sourceTable": "t8", "targetTable": "ods_t1"},     // duplicate target slot
	}

	res, body := doJSONMap(t, srv, http.MethodPost, "/api/v1/collections/plans/preview", map[string]any{
		"sourceId":     srcDS["id"],
		"sourceSchema": "app",
		"targetId":     dstDS["id"],
		"targetSchema": "ods",
		"schemaMode":   "MANAGED",
		"items":        itemsReq,
	})
	if res.Code != http.StatusOK {
		t.Fatalf("preview failed: %d %s", res.Code, res.Body.String())
	}

	peak := srcIntro.peak.Load()
	if peak < 2 {
		t.Fatalf("expected parallel DescribeTable peak >= 2, got %d", peak)
	}
	if peak > maxCollectionPlanConcurrency {
		t.Fatalf("expected bounded concurrency <= %d, got %d", maxCollectionPlanConcurrency, peak)
	}

	items := body["items"].([]any)
	if len(items) != len(itemsReq) {
		t.Fatalf("expected %d preview items, got %d", len(itemsReq), len(items))
	}
	for i, want := range itemsReq {
		got := items[i].(map[string]any)
		if got["sourceTable"] != want["sourceTable"] || got["targetTable"] != want["targetTable"] {
			t.Fatalf("item %d order mismatch: got %v->%v want %v->%v",
				i, got["sourceTable"], got["targetTable"], want["sourceTable"], want["targetTable"])
		}
	}
	// First occurrences remain committable; only duplicates receive duplicate findings.
	if items[0].(map[string]any)["canCommit"] != true {
		t.Fatalf("expected first t0 to be committable, got %+v", items[0])
	}
	if items[1].(map[string]any)["canCommit"] != true {
		t.Fatalf("expected first t1/ods_t1 to be committable, got %+v", items[1])
	}
	if !hasFindingJSON(items[8].(map[string]any)["findings"], "ERROR", "DUPLICATE_ROUTE_IN_BATCH") {
		t.Fatalf("expected DUPLICATE_ROUTE_IN_BATCH on item 8, got %+v", items[8])
	}
	if !hasFindingJSON(items[9].(map[string]any)["findings"], "ERROR", "DUPLICATE_TARGET_IN_BATCH") {
		t.Fatalf("expected DUPLICATE_TARGET_IN_BATCH on item 9, got %+v", items[9])
	}
}
