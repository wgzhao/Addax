package store

import (
	"context"
	"path/filepath"
	"testing"
)

func TestM22SchemaMappingsPartitionsAndChanges(t *testing.T) {
	st, err := OpenSQLite(filepath.Join(t.TempDir(), "m2_2.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	now := int64(1735500000000)

	// Seed source, target, and collection.
	if err := st.CreateDataSource(ctx, &DataSource{
		ID: "ds-src", Name: "src", Plugin: "mysqlreader", Kind: "reader",
		Enabled: true, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("CreateDataSource src: %v", err)
	}
	if err := st.CreateDataSource(ctx, &DataSource{
		ID: "ds-dst", Name: "dst", Plugin: "hdfswriter", Kind: "writer",
		TargetFamily: TargetFamilyHDFS, Enabled: true, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("CreateDataSource dst: %v", err)
	}
	if err := st.CreateCollection(ctx, &Collection{
		ID: "col-1", SourceID: "ds-src", SourceSchema: "app", SourceTable: "orders",
		TargetID: "ds-dst", TargetSchema: "ods", TargetTable: "ods_orders",
		SchemaMode: SchemaModeManaged,
		CreatedAt:  now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	// 1. Replace & List ColumnMappings.
	mappings := []ColumnMapping{
		{
			OrdinalNo: 1, SourceColumn: "id", TargetColumn: "order_id",
			SourceType: "BIGINT", CanonicalType: "LONG", TargetType: "BIGINT",
			Nullable: false, PrimaryKey: true, SourceActive: true, UpdatedAt: now,
		},
		{
			OrdinalNo: 2, SourceColumn: "amount", TargetColumn: "order_amount",
			SourceType: "DECIMAL(18,2)", CanonicalType: "DECIMAL", TargetType: "DECIMAL(18,2)",
			Nullable: true, Precision: 18, Scale: 2, Comment: "Order amount",
			SourceActive: true, UpdatedAt: now,
		},
	}
	if err := st.ReplaceColumnMappings(ctx, "col-1", mappings); err != nil {
		t.Fatalf("ReplaceColumnMappings: %v", err)
	}
	gotMappings, err := st.ListColumnMappings(ctx, "col-1")
	if err != nil {
		t.Fatalf("ListColumnMappings: %v", err)
	}
	if len(gotMappings) != 2 || gotMappings[0].TargetColumn != "order_id" || !gotMappings[0].PrimaryKey || gotMappings[1].Precision != 18 {
		t.Fatalf("unexpected mappings: %+v", gotMappings)
	}

	// Replacing again should cleanly overwrite.
	mappings = mappings[:1]
	if err := st.ReplaceColumnMappings(ctx, "col-1", mappings); err != nil {
		t.Fatalf("ReplaceColumnMappings second: %v", err)
	}
	gotMappings, err = st.ListColumnMappings(ctx, "col-1")
	if err != nil || len(gotMappings) != 1 {
		t.Fatalf("expected 1 mapping after replace, got %d (err=%v)", len(gotMappings), err)
	}

	// 2. Replace & List PartitionBindings.
	bindings := []PartitionBinding{
		{OrdinalNo: 1, PartitionName: "pt", PartitionType: "string", ValueType: PartitionValueBizDate, DateFormat: "yyyyMMdd", UpdatedAt: now},
		{OrdinalNo: 2, PartitionName: "region", PartitionType: "string", ValueType: PartitionValueConstant, ConstantValue: "sg", UpdatedAt: now},
	}
	if err := st.ReplacePartitionBindings(ctx, "col-1", bindings); err != nil {
		t.Fatalf("ReplacePartitionBindings: %v", err)
	}
	gotBindings, err := st.ListPartitionBindings(ctx, "col-1")
	if err != nil {
		t.Fatalf("ListPartitionBindings: %v", err)
	}
	if len(gotBindings) != 2 || gotBindings[0].PartitionName != "pt" || gotBindings[1].ConstantValue != "sg" {
		t.Fatalf("unexpected bindings: %+v", gotBindings)
	}

	// 3. Insert & Filter SchemaChanges.
	changes := []SchemaChange{
		{
			ID: "sc-1", CollectionID: "col-1", SourceSchema: "app", SourceTable: "orders",
			ColumnName: "note", ChangeType: SchemaChangeAdded, NewSourceType: "VARCHAR(200)", DetectedAt: now,
		},
		{
			ID: "sc-2", CollectionID: "col-1", SourceSchema: "app", SourceTable: "orders",
			ColumnName: "amount", ChangeType: SchemaChangeTypeChanged, OldSourceType: "DECIMAL(10,2)", NewSourceType: "DECIMAL(18,2)", DetectedAt: now + 1000,
		},
	}
	if err := st.InsertSchemaChanges(ctx, changes); err != nil {
		t.Fatalf("InsertSchemaChanges: %v", err)
	}
	allChanges, err := st.ListSchemaChanges(ctx, "col-1", "", 10)
	if err != nil || len(allChanges) != 2 || allChanges[0].ID != "sc-2" {
		t.Fatalf("unexpected allChanges: %+v (err=%v)", allChanges, err)
	}
	addedOnly, err := st.ListSchemaChanges(ctx, "col-1", SchemaChangeAdded, 10)
	if err != nil || len(addedOnly) != 1 || addedOnly[0].ColumnName != "note" {
		t.Fatalf("unexpected addedOnly: %+v (err=%v)", addedOnly, err)
	}

	// 4. UpdateCollectionSchemaFingerprint.
	if err := st.UpdateCollectionSchemaFingerprint(ctx, "col-1", "deadbeef01234567", now+2000); err != nil {
		t.Fatalf("UpdateCollectionSchemaFingerprint: %v", err)
	}
	col, err := st.GetCollection(ctx, "col-1")
	if err != nil {
		t.Fatalf("GetCollection: %v", err)
	}
	if col.TargetSchemaFingerprint != "deadbeef01234567" {
		t.Fatalf("expected fingerprint deadbeef01234567, got %q", col.TargetSchemaFingerprint)
	}
}
