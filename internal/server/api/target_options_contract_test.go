package api

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/spi"
)

func TestBuildEvolutionDDL_DorisModelsAndDynamicPartition(t *testing.T) {
	mappings := []store.ColumnMapping{
		{SourceColumn: "amount", TargetColumn: "amount", TargetType: "DECIMAL(18,2)", Nullable: true, SourceActive: true},
		{SourceColumn: "id", TargetColumn: "id", TargetType: "BIGINT", Nullable: false, PrimaryKey: true, SourceActive: true},
		{SourceColumn: "dt", TargetColumn: "dt", TargetType: "DATE", Nullable: false, SourceActive: true},
	}

	// AUTO with PK -> UNIQUE KEY with key columns moved first, DYNAMIC partition, replication_num.
	col := &store.Collection{
		ID:           "c-doris-1",
		TargetSchema: "ods",
		TargetTable:  "orders",
		SchemaMode:   store.SchemaModeManaged,
		TargetOptions: json.RawMessage(`{
			"rdbms": {"businessDateColumn": "logdate"},
			"doris": {
				"keyModel": "AUTO",
				"buckets": 8,
				"replicationNum": 3,
				"partitionMode": "DYNAMIC",
				"partitionColumn": "dt",
				"partitionStart": -30,
				"partitionEnd": 3,
				"partitionPrefix": "p"
			}
		}`),
	}
	plan := BuildEvolutionDDL(col, mappings, nil, nil, "doris", store.TargetFamilyRDBMS)
	if plan.Action != "CREATE_TABLE" || len(plan.Statements) != 1 {
		t.Fatalf("expected CREATE_TABLE, got %+v", plan)
	}
	ddl := plan.Statements[0]
	for _, want := range []string{
		"ENGINE=OLAP",
		"UNIQUE KEY (`id`, `dt`)",
		"PARTITION BY RANGE (`dt`) ()",
		"DISTRIBUTED BY HASH (`id`, `dt`) BUCKETS 8",
		`"replication_num" = "3"`,
		`"dynamic_partition.enable" = "true"`,
		`"dynamic_partition.create_history_partition" = "true"`,
		"`logdate` VARCHAR(8)",
	} {
		if !strings.Contains(ddl, want) {
			t.Fatalf("expected %q in Doris DDL:\n%s", want, ddl)
		}
	}
	// Key column `id` must appear before value column `amount`.
	if strings.Index(ddl, "`id`") > strings.Index(ddl, "`amount`") {
		t.Fatalf("expected key column `id` before value column `amount`:\n%s", ddl)
	}

	// AGGREGATE model is rejected.
	colAgg := *col
	colAgg.TargetOptions = json.RawMessage(`{"doris":{"keyModel":"AGGREGATE"}}`)
	if p := BuildEvolutionDDL(&colAgg, mappings, nil, nil, "doris", store.TargetFamilyRDBMS); p.Action != "ERROR" {
		t.Fatalf("expected ERROR for AGGREGATE model, got %+v", p)
	}

	// businessDateColumn cannot be used as Doris dynamic partition column.
	colBadPart := *col
	colBadPart.TargetOptions = json.RawMessage(`{"rdbms":{"businessDateColumn":"logdate"},"doris":{"partitionMode":"DYNAMIC","partitionColumn":"logdate","buckets":8}}`)
	if p := BuildEvolutionDDL(&colBadPart, mappings, nil, nil, "doris", store.TargetFamilyRDBMS); p.Action != "ERROR" {
		t.Fatalf("expected ERROR when partitionColumn == businessDateColumn, got %+v", p)
	}

	// RANDOM distribution only allowed for DUPLICATE model.
	colRand := *col
	colRand.TargetOptions = json.RawMessage(`{"doris":{"keyModel":"UNIQUE","distributionType":"RANDOM"}}`)
	if p := BuildEvolutionDDL(&colRand, mappings, nil, nil, "doris", store.TargetFamilyRDBMS); p.Action != "ERROR" {
		t.Fatalf("expected ERROR for UNIQUE + RANDOM, got %+v", p)
	}

	// DUPLICATE + RANDOM without explicit buckets defaults to 10.
	colDupRand := &store.Collection{
		ID:            "c-doris-dup",
		TargetSchema:  "ods",
		TargetTable:   "logs",
		SchemaMode:    store.SchemaModeManaged,
		TargetOptions: json.RawMessage(`{"doris":{"keyModel":"DUPLICATE","keyColumns":["id"],"distributionType":"RANDOM"}}`),
	}
	dupPlan := BuildEvolutionDDL(colDupRand, mappings, nil, nil, "doris", store.TargetFamilyRDBMS)
	if dupPlan.Action != "CREATE_TABLE" || !strings.Contains(dupPlan.Statements[0], "DISTRIBUTED BY RANDOM BUCKETS 10") {
		t.Fatalf("expected DUPLICATE + RANDOM BUCKETS 10, got %+v", dupPlan)
	}
}

func TestBuildEvolutionDDL_RDBMSBusinessDateAndCreatePK(t *testing.T) {
	mappings := []store.ColumnMapping{
		{SourceColumn: "id", TargetColumn: "id", TargetType: "BIGINT", Nullable: false, PrimaryKey: true, SourceActive: true},
		{SourceColumn: "name", TargetColumn: "name", TargetType: "VARCHAR(64)", Nullable: true, SourceActive: true},
	}

	col := &store.Collection{
		ID:            "c-mysql-1",
		TargetSchema:  "ods",
		TargetTable:   "users",
		SchemaMode:    store.SchemaModeManaged,
		TargetOptions: json.RawMessage(`{"rdbms":{"businessDateColumn":"logdate","createPrimaryKey":false}}`),
	}
	plan := BuildEvolutionDDL(col, mappings, nil, nil, "mysql", store.TargetFamilyRDBMS)
	if plan.Action != "CREATE_TABLE" {
		t.Fatalf("expected CREATE_TABLE, got %+v", plan)
	}
	ddl := plan.Statements[0]
	if !strings.Contains(ddl, "`logdate` VARCHAR(8)") {
		t.Fatalf("expected businessDateColumn in DDL:\n%s", ddl)
	}
	if strings.Contains(ddl, "PRIMARY KEY") {
		t.Fatalf("expected PRIMARY KEY omitted when createPrimaryKey=false:\n%s", ddl)
	}

	// Existing table missing logdate -> ALTER TABLE ADD COLUMN.
	meta := &spi.TableMetadata{
		Columns: []spi.ColumnMetadata{
			{Name: "id", RawType: "BIGINT", CanonicalType: "LONG", Nullable: false, PrimaryKey: true},
			{Name: "name", RawType: "VARCHAR(64)", CanonicalType: "STRING", Nullable: true},
		},
	}
	alterPlan := BuildEvolutionDDL(col, mappings, nil, meta, "mysql", store.TargetFamilyRDBMS)
	if alterPlan.Action != "ALTER_TABLE" || len(alterPlan.Statements) != 1 || !strings.Contains(alterPlan.Statements[0], "ADD COLUMN `logdate` VARCHAR(8)") {
		t.Fatalf("expected ALTER TABLE adding logdate, got %+v", alterPlan)
	}

	// Contract validation ignores unmapped NOT NULL businessDateColumn.
	metaWithBiz := &spi.TableMetadata{
		Columns: append(meta.Columns, spi.ColumnMetadata{Name: "logdate", RawType: "VARCHAR(8)", CanonicalType: "STRING", Nullable: false}),
	}
	report := ValidateTargetContract(col, mappings, nil, metaWithBiz, "mysql", store.TargetFamilyRDBMS)
	for _, f := range report.Findings {
		if f.Code == "UNMAPPED_NOT_NULL_COLUMN" && f.Column == "logdate" {
			t.Fatalf("businessDateColumn must not trigger UNMAPPED_NOT_NULL_COLUMN: %+v", report.Findings)
		}
	}
}

func TestBuildEvolutionDDL_TableComments(t *testing.T) {
	mappings := []store.ColumnMapping{
		{SourceColumn: "id", TargetColumn: "id", TargetType: "BIGINT", Nullable: false, PrimaryKey: true, SourceActive: true},
	}

	// MySQL: ENGINE=InnoDB COMMENT='...' with backslash/quote escaping and newline collapse.
	mysqlCol := &store.Collection{
		TargetSchema: "ods",
		TargetTable:  "orders",
		Description:  "user's orders\npath\\v1",
		SchemaMode:   store.SchemaModeManaged,
	}
	mysqlPlan := BuildEvolutionDDL(mysqlCol, mappings, nil, nil, "mysql", store.TargetFamilyRDBMS)
	if len(mysqlPlan.Statements) != 1 || !strings.Contains(mysqlPlan.Statements[0], `ENGINE=InnoDB COMMENT='user\'s orders path\\v1'`) {
		t.Fatalf("unexpected MySQL DDL comment: %+v", mysqlPlan.Statements)
	}

	// Hive: COMMENT before PARTITIONED BY / STORED AS.
	hiveCol := &store.Collection{
		TargetSchema: "ods",
		TargetTable:  "orders",
		Description:  "Orders' fact table",
		SchemaMode:   store.SchemaModeManaged,
	}
	hiveParts := []store.PartitionBinding{{PartitionName: "dt", PartitionType: "string"}}
	hivePlan := BuildEvolutionDDL(hiveCol, mappings, hiveParts, nil, "hive", store.TargetFamilyHDFS)
	hiveDDL := hivePlan.Statements[0]
	if !strings.Contains(hiveDDL, `COMMENT 'Orders\' fact table'`) {
		t.Fatalf("expected Hive table comment in DDL:\n%s", hiveDDL)
	}
	if strings.Index(hiveDDL, "COMMENT '") > strings.Index(hiveDDL, "PARTITIONED BY") {
		t.Fatalf("expected Hive COMMENT before PARTITIONED BY:\n%s", hiveDDL)
	}

	// Doris: COMMENT after KEY (...) and before DISTRIBUTED BY.
	dorisCol := &store.Collection{
		TargetSchema:  "ods",
		TargetTable:   "orders",
		Description:   "Doris orders table",
		SchemaMode:    store.SchemaModeManaged,
		TargetOptions: json.RawMessage(`{"doris":{"keyModel":"UNIQUE","keyColumns":["id"]}}`),
	}
	dorisPlan := BuildEvolutionDDL(dorisCol, mappings, nil, nil, "doris", store.TargetFamilyRDBMS)
	dorisDDL := dorisPlan.Statements[0]
	if !strings.Contains(dorisDDL, "COMMENT 'Doris orders table'") {
		t.Fatalf("expected Doris table comment in DDL:\n%s", dorisDDL)
	}
	if !(strings.Index(dorisDDL, "UNIQUE KEY") < strings.Index(dorisDDL, "COMMENT '") && strings.Index(dorisDDL, "COMMENT '") < strings.Index(dorisDDL, "DISTRIBUTED BY")) {
		t.Fatalf("expected Doris COMMENT between UNIQUE KEY and DISTRIBUTED BY:\n%s", dorisDDL)
	}

	// PostgreSQL & Oracle: separate COMMENT ON TABLE statement.
	pgCol := &store.Collection{
		TargetSchema: "public",
		TargetTable:  "orders",
		Description:  "PG's orders",
		SchemaMode:   store.SchemaModeManaged,
	}
	pgPlan := BuildEvolutionDDL(pgCol, mappings, nil, nil, "postgresql", store.TargetFamilyRDBMS)
	if len(pgPlan.Statements) != 2 || pgPlan.Statements[1] != `COMMENT ON TABLE "public"."orders" IS 'PG''s orders'` {
		t.Fatalf("unexpected PostgreSQL DDL statements: %+v", pgPlan.Statements)
	}
	oraPlan := BuildEvolutionDDL(pgCol, mappings, nil, nil, "oracle", store.TargetFamilyRDBMS)
	if len(oraPlan.Statements) != 2 || oraPlan.Statements[1] != `COMMENT ON TABLE "public"."orders" IS 'PG''s orders'` {
		t.Fatalf("unexpected Oracle DDL statements: %+v", oraPlan.Statements)
	}

	// ClickHouse: trailing COMMENT '...'.
	chPlan := BuildEvolutionDDL(dorisCol, mappings, nil, nil, "clickhouse", store.TargetFamilyRDBMS)
	if len(chPlan.Statements) != 1 || !strings.Contains(chPlan.Statements[0], "COMMENT 'Doris orders table'") {
		t.Fatalf("unexpected ClickHouse DDL statements: %+v", chPlan.Statements)
	}

	// SQLite: omit COMMENT clause.
	sqlitePlan := BuildEvolutionDDL(mysqlCol, mappings, nil, nil, "sqlite", store.TargetFamilyRDBMS)
	if len(sqlitePlan.Statements) != 1 || strings.Contains(sqlitePlan.Statements[0], "COMMENT") {
		t.Fatalf("expected SQLite DDL to omit table COMMENT, got: %+v", sqlitePlan.Statements)
	}
}
