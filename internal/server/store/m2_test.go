package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"

	_ "modernc.org/sqlite"
)

func TestSQLStore_RebindPostgres(t *testing.T) {
	pg := &sqlStore{dialect: dialectPostgres}
	got := pg.rebind("SELECT * FROM collections WHERE source_id = ? AND retired_at = ? LIMIT ?")
	want := "SELECT * FROM collections WHERE source_id = $1 AND retired_at = $2 LIMIT $3"
	if got != want {
		t.Fatalf("rebind mismatch:\ngot:  %s\nwant: %s", got, want)
	}

	sq := &sqlStore{dialect: dialectSQLite}
	orig := "SELECT * FROM collections WHERE id = ?"
	if sq.rebind(orig) != orig {
		t.Fatalf("sqlite rebind should be identity")
	}
}

func TestSQLiteStore_M1SchemaUpgrade(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "m1.db")
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open raw sqlite: %v", err)
	}
	// Create an M1-era schema without M2 columns.
	_, err = rawDB.Exec(`
		CREATE TABLE datasources (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL UNIQUE,
			plugin TEXT NOT NULL,
			kind TEXT NOT NULL,
			config_json TEXT NOT NULL,
			worker_labels_json TEXT NOT NULL DEFAULT '{}',
			description TEXT NOT NULL DEFAULT '',
			created_at INTEGER NOT NULL,
			updated_at INTEGER NOT NULL
		);
		INSERT INTO datasources (id, name, plugin, kind, config_json, created_at, updated_at)
		VALUES ('ds-m1', 'legacy-mysql', 'mysqlreader', 'reader', '{}', 100, 100);
		CREATE TABLE executions (
			id TEXT PRIMARY KEY,
			job_id TEXT NOT NULL,
			job_name TEXT NOT NULL,
			status TEXT NOT NULL,
			worker_id TEXT NOT NULL DEFAULT '',
			job_snapshot_json TEXT NOT NULL DEFAULT '{}',
			exit_code INTEGER NOT NULL DEFAULT 0,
			error_message TEXT NOT NULL DEFAULT '',
			total_rows INTEGER NOT NULL DEFAULT 0,
			failed_rows INTEGER NOT NULL DEFAULT 0,
			total_bytes INTEGER NOT NULL DEFAULT 0,
			splits_done INTEGER NOT NULL DEFAULT 0,
			splits_total INTEGER NOT NULL DEFAULT 0,
			rows_per_sec REAL NOT NULL DEFAULT 0,
			mb_per_sec REAL NOT NULL DEFAULT 0,
			last_log_seq INTEGER NOT NULL DEFAULT 0,
			created_at INTEGER NOT NULL,
			started_at INTEGER NOT NULL DEFAULT 0,
			finished_at INTEGER NOT NULL DEFAULT 0
		);
	`)
	if err != nil {
		t.Fatalf("seed m1 schema: %v", err)
	}
	_ = rawDB.Close()

	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open M1 db for upgrade: %v", err)
	}
	defer st.Close()

	ds, err := st.GetDataSource(context.Background(), "ds-m1")
	if err != nil {
		t.Fatalf("GetDataSource after upgrade: %v", err)
	}
	if !ds.Enabled {
		t.Fatalf("upgraded M1 datasource should default to enabled=true")
	}
}

func TestCollectionLifecycleAndScopes(t *testing.T) {
	ctx := context.Background()
	st, err := OpenSQLite(filepath.Join(t.TempDir(), "m2.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	src := &DataSource{
		ID: "ds-src", Name: "mysql-prod", Plugin: "mysqlreader", Kind: "reader",
		Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: 1, UpdatedAt: 1,
	}
	dst := &DataSource{
		ID: "ds-dst", Name: "hive-dw", Plugin: "hdfswriter", Kind: "writer",
		TargetFamily: TargetFamilyHDFS, Config: json.RawMessage(`{}`), Enabled: true, CreatedAt: 1, UpdatedAt: 1,
	}
	if err := st.CreateDataSource(ctx, src); err != nil {
		t.Fatalf("CreateDataSource src: %v", err)
	}
	if err := st.CreateDataSource(ctx, dst); err != nil {
		t.Fatalf("CreateDataSource dst: %v", err)
	}

	col := &Collection{
		ID: "col-1", Name: "orders", SourceID: src.ID, SourceSchema: "shop", SourceTable: "orders",
		TargetID: dst.ID, TargetSchema: "ods", TargetTable: "ods_orders",
		WriteMode: "overwrite", SchemaMode: SchemaModeManaged, Parallelism: 1,
		CreatedAt: 10, UpdatedAt: 10,
	}
	if err := st.CreateCollection(ctx, col); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	// Duplicate route must fail with ErrRouteExists.
	dup := *col
	dup.ID = "col-2"
	if err := st.CreateCollection(ctx, &dup); !errors.Is(err, ErrRouteExists) {
		t.Fatalf("expected ErrRouteExists on duplicate route, got %v", err)
	}

	// Pause table -> appears in ScopePaused and ScopeActive, not ScopeRetired.
	if err := st.SetCollectionPaused(ctx, col.ID, true, 20); err != nil {
		t.Fatalf("SetCollectionPaused: %v", err)
	}
	pausedList, err := st.ListCollections(ctx, CollectionFilter{Scope: ScopePaused})
	if err != nil || len(pausedList) != 1 {
		t.Fatalf("expected 1 paused collection, got %d (err=%v)", len(pausedList), err)
	}

	// Retire -> hidden from active and paused, visible in retired.
	if err := st.SetCollectionRetired(ctx, col.ID, 30, "admin", 30); err != nil {
		t.Fatalf("SetCollectionRetired: %v", err)
	}
	activeList, _ := st.ListCollections(ctx, CollectionFilter{Scope: ScopeActive})
	pausedList, _ = st.ListCollections(ctx, CollectionFilter{Scope: ScopePaused})
	retiredList, _ := st.ListCollections(ctx, CollectionFilter{Scope: ScopeRetired})
	if len(activeList) != 0 || len(pausedList) != 0 || len(retiredList) != 1 {
		t.Fatalf("unexpected counts after retire: active=%d paused=%d retired=%d",
			len(activeList), len(pausedList), len(retiredList))
	}

	// Even when retired, creating a duplicate on the same route must fail.
	if err := st.CreateCollection(ctx, &dup); !errors.Is(err, ErrRouteExists) {
		t.Fatalf("expected ErrRouteExists for retired route, got %v", err)
	}

	// Restore clears retired_at without clearing paused=true!
	if err := st.SetCollectionRetired(ctx, col.ID, 0, "", 40); err != nil {
		t.Fatalf("restore: %v", err)
	}
	restored, err := st.GetCollection(ctx, col.ID)
	if err != nil {
		t.Fatalf("GetCollection: %v", err)
	}
	if restored.RetiredAt != 0 || !restored.Paused {
		t.Fatalf("restore must clear retiredAt without altering paused: retiredAt=%d paused=%v",
			restored.RetiredAt, restored.Paused)
	}

	// Unpause table, then disable source -> must appear in ScopePaused!
	if err := st.SetCollectionPaused(ctx, col.ID, false, 50); err != nil {
		t.Fatalf("unpause: %v", err)
	}
	src.Enabled = false
	src.UpdatedAt = 60
	if err := st.UpdateDataSource(ctx, src); err != nil {
		t.Fatalf("disable source: %v", err)
	}
	pausedList, err = st.ListCollections(ctx, CollectionFilter{Scope: ScopePaused})
	if err != nil || len(pausedList) != 1 || pausedList[0].SourceEnabled {
		t.Fatalf("source-disabled collection must appear in paused scope, got %+v (err=%v)", pausedList, err)
	}
}

func TestFillbackAndCollectedDates(t *testing.T) {
	ctx := context.Background()
	st, err := OpenSQLite(filepath.Join(t.TempDir(), "fb.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	// Seed executions for collected-dates deduplication check.
	_ = st.CreateExecution(ctx, &Execution{
		ID: "exec-1", JobID: "col-1", JobName: "orders", CollectionID: "col-1",
		TriggerType: TriggerSchedule, BizDate: "2026-12-01", Status: "succeeded",
		CreatedAt: 1000, FinishedAt: 1500,
	})
	_ = st.CreateExecution(ctx, &Execution{
		ID: "exec-2", JobID: "col-1", JobName: "orders", CollectionID: "col-1",
		TriggerType: TriggerSchedule, BizDate: "2026-12-02", Status: "failed",
		CreatedAt: 2000, FinishedAt: 2500,
	})

	collected, err := st.ListCollectedDates(ctx, "col-1", []string{"2026-12-01", "2026-12-02", "2026-12-03"})
	if err != nil {
		t.Fatalf("ListCollectedDates: %v", err)
	}
	if len(collected) != 1 || collected[0].BizDate != "2026-12-01" {
		t.Fatalf("expected only 2026-12-01 as collected, got %+v", collected)
	}

	batch := &FillbackBatch{
		ID: "fb-1", Submitter: "alice", Dates: []string{"2026-12-01", "2026-12-02"},
		CollectionIDs: []string{"col-1"}, TotalItems: 2, CreatedAt: 3000,
	}
	items := []FillbackItem{
		{ID: "fbi-1", BatchID: "fb-1", CollectionID: "col-1", BizDate: "2026-12-01", Status: FillbackStatusPending, CreatedAt: 3000},
		{ID: "fbi-2", BatchID: "fb-1", CollectionID: "col-1", BizDate: "2026-12-02", Status: FillbackStatusPending, CreatedAt: 3000},
	}
	if err := st.CreateFillbackBatch(ctx, batch, items); err != nil {
		t.Fatalf("CreateFillbackBatch: %v", err)
	}

	pending, err := st.ListPendingFillbackItems(ctx, 10)
	if err != nil || len(pending) != 2 {
		t.Fatalf("expected 2 pending fillback items, got %d (err=%v)", len(pending), err)
	}

	pending[0].Status = FillbackStatusRunning
	pending[0].ExecutionID = "exec-fb-1"
	if err := st.UpdateFillbackItem(ctx, &pending[0]); err != nil {
		t.Fatalf("UpdateFillbackItem: %v", err)
	}
	if err := st.UpdateFillbackItemByExecution(ctx, "exec-fb-1", FillbackStatusSucceeded, "", 3100, 3500); err != nil {
		t.Fatalf("UpdateFillbackItemByExecution: %v", err)
	}

	gotItems, err := st.ListFillbackItems(ctx, "fb-1")
	if err != nil || len(gotItems) != 2 {
		t.Fatalf("ListFillbackItems: %v", err)
	}
	if gotItems[0].Status != FillbackStatusSucceeded || gotItems[0].FinishedAt != 3500 {
		t.Fatalf("expected synced succeeded status, got %+v", gotItems[0])
	}
}

func TestDataSourceDefaultTargetUniqueness(t *testing.T) {
	ctx := context.Background()
	st, err := OpenSQLite(filepath.Join(t.TempDir(), "default_target.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	// Reader cannot be marked default.
	reader := &DataSource{
		ID: "ds-r1", Name: "mysql-src", Plugin: "mysqlreader", Kind: "reader",
		Config: json.RawMessage(`{}`), Enabled: true, IsDefault: true, CreatedAt: 1, UpdatedAt: 1,
	}
	if err := st.CreateDataSource(ctx, reader); err != nil {
		t.Fatalf("CreateDataSource reader: %v", err)
	}
	gotReader, err := st.GetDataSource(ctx, reader.ID)
	if err != nil {
		t.Fatalf("GetDataSource reader: %v", err)
	}
	if gotReader.IsDefault {
		t.Fatalf("reader datasource must never be default")
	}

	// First writer marked default.
	w1 := &DataSource{
		ID: "ds-w1", Name: "hive-dw", Plugin: "hdfswriter", Kind: "writer",
		TargetFamily: TargetFamilyHDFS, Config: json.RawMessage(`{}`), Enabled: true, IsDefault: true,
		CreatedAt: 2, UpdatedAt: 2,
	}
	if err := st.CreateDataSource(ctx, w1); err != nil {
		t.Fatalf("CreateDataSource w1: %v", err)
	}
	gotW1, _ := st.GetDataSource(ctx, w1.ID)
	if !gotW1.IsDefault {
		t.Fatalf("expected w1 to be default")
	}

	// Second writer created as default clears w1.
	w2 := &DataSource{
		ID: "ds-w2", Name: "pg-dw", Plugin: "postgresqlwriter", Kind: "writer",
		TargetFamily: TargetFamilyRDBMS, Config: json.RawMessage(`{}`), Enabled: true, IsDefault: true,
		CreatedAt: 3, UpdatedAt: 3,
	}
	if err := st.CreateDataSource(ctx, w2); err != nil {
		t.Fatalf("CreateDataSource w2: %v", err)
	}
	gotW1, _ = st.GetDataSource(ctx, w1.ID)
	gotW2, _ := st.GetDataSource(ctx, w2.ID)
	if gotW1.IsDefault || !gotW2.IsDefault {
		t.Fatalf("expected only w2 default, got w1=%v w2=%v", gotW1.IsDefault, gotW2.IsDefault)
	}

	// Updating w1 back to default clears w2.
	w1.IsDefault = true
	w1.UpdatedAt = 4
	if err := st.UpdateDataSource(ctx, w1); err != nil {
		t.Fatalf("UpdateDataSource w1: %v", err)
	}
	gotW1, _ = st.GetDataSource(ctx, w1.ID)
	gotW2, _ = st.GetDataSource(ctx, w2.ID)
	if !gotW1.IsDefault || gotW2.IsDefault {
		t.Fatalf("expected only w1 default after update, got w1=%v w2=%v", gotW1.IsDefault, gotW2.IsDefault)
	}
}
