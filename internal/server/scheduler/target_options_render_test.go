package scheduler

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
)

func TestRenderCollectionJob_RDBMSBusinessDateColumnInjection(t *testing.T) {
	col := &store.Collection{
		ID:            "col-rdbms-snap",
		Name:          "ods.users",
		SourceID:      "src-1",
		SourceTable:   "users",
		TargetID:      "dst-1",
		TargetSchema:  "ods",
		TargetTable:   "users",
		TargetOptions: json.RawMessage(`{"rdbms":{"businessDateColumn":"logdate"}}`),
	}
	src := &store.DataSource{ID: "src-1", Plugin: "mysqlreader", Config: json.RawMessage(`{"connection":[{"jdbcUrl":["jdbc:mysql://localhost/db"]}]}`)}
	dst := &store.DataSource{ID: "dst-1", Plugin: "mysqlwriter", TargetFamily: store.TargetFamilyRDBMS, Config: json.RawMessage(`{"connection":[{"jdbcUrl":"jdbc:mysql://localhost/dw"}]}`)}
	mappings := []store.ColumnMapping{
		{SourceColumn: "id", TargetColumn: "id", SourceActive: true},
		{SourceColumn: "name", TargetColumn: "name", SourceActive: true},
	}
	rdc := RunDateContext{Effective: "2026-12-30", Natural: "2026-12-30", Work: "2026-12-30", Trade: "2026-12-30"}
	genAt := time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC)

	jobRaw, _, err := RenderCollectionJobWithContext(col, src, dst, mappings, nil, store.TriggerManual, rdc, genAt, nil)
	if err != nil {
		t.Fatalf("RenderCollectionJobWithContext: %v", err)
	}

	var doc struct {
		Job struct {
			Content []struct {
				Reader struct {
					Parameter struct {
						Column []string `json:"column"`
					} `json:"parameter"`
				} `json:"reader"`
				Writer struct {
					Parameter struct {
						Column []string `json:"column"`
					} `json:"parameter"`
				} `json:"writer"`
			} `json:"content"`
		} `json:"job"`
	}
	if err := json.Unmarshal(jobRaw, &doc); err != nil {
		t.Fatalf("unmarshal job: %v", err)
	}
	rCols := doc.Job.Content[0].Reader.Parameter.Column
	wCols := doc.Job.Content[0].Writer.Parameter.Column
	if len(rCols) != 3 || rCols[2] != "'20261230' as logdate" {
		t.Fatalf("expected reader columns [id name '20261230' as logdate], got %v", rCols)
	}
	if len(wCols) != 3 || wCols[2] != "logdate" {
		t.Fatalf("expected writer columns [id name logdate], got %v", wCols)
	}

	// Non-simple alias uses dialect quoting for MySQL readers.
	colSpecial := *col
	colSpecial.TargetOptions = json.RawMessage(`{"rdbms":{"businessDateColumn":"log date"}}`)
	jobRawSpecial, _, err := RenderCollectionJobWithContext(&colSpecial, src, dst, mappings, nil, store.TriggerManual, rdc, genAt, nil)
	if err != nil {
		t.Fatalf("RenderCollectionJobWithContext special alias: %v", err)
	}
	if err := json.Unmarshal(jobRawSpecial, &doc); err != nil {
		t.Fatalf("unmarshal special job: %v", err)
	}
	if got := doc.Job.Content[0].Reader.Parameter.Column[2]; got != "'20261230' as `log date`" {
		t.Fatalf("expected dialect-quoted alias for MySQL, got %q", got)
	}

	// Non-RDBMS reader (MongoDB) keeps the bare quoted literal without SQL "as".
	mongoSrc := &store.DataSource{ID: "src-mongo", Plugin: "mongodbreader", Config: json.RawMessage(`{"connection":[{"address":["127.0.0.1:27017"]}]}`)}
	jobRawMongo, _, err := RenderCollectionJobWithContext(col, mongoSrc, dst, mappings, nil, store.TriggerManual, rdc, genAt, nil)
	if err != nil {
		t.Fatalf("RenderCollectionJobWithContext mongo: %v", err)
	}
	if err := json.Unmarshal(jobRawMongo, &doc); err != nil {
		t.Fatalf("unmarshal mongo job: %v", err)
	}
	if got := doc.Job.Content[0].Reader.Parameter.Column[2]; got != "'20261230'" {
		t.Fatalf("expected bare literal for MongoDB reader, got %q", got)
	}

	// Source already has logdate -> do not duplicate inject.
	mappingsWithBiz := append(mappings, store.ColumnMapping{SourceColumn: "logdate", TargetColumn: "logdate", SourceActive: true})
	jobRaw2, _, err := RenderCollectionJobWithContext(col, src, dst, mappingsWithBiz, nil, store.TriggerManual, rdc, genAt, nil)
	if err != nil {
		t.Fatalf("RenderCollectionJobWithContext: %v", err)
	}
	if err := json.Unmarshal(jobRaw2, &doc); err != nil {
		t.Fatalf("unmarshal job2: %v", err)
	}
	if len(doc.Job.Content[0].Reader.Parameter.Column) != 3 || doc.Job.Content[0].Reader.Parameter.Column[2] != "logdate" {
		t.Fatalf("expected existing logdate reused without literal injection, got %v", doc.Job.Content[0].Reader.Parameter.Column)
	}
}

func TestRenderCollectionJob_HDFSPartitionCreationModeSnapshot(t *testing.T) {
	col := &store.Collection{
		ID:            "col-hdfs-ext",
		Name:          "ods.events",
		SourceID:      "src-1",
		SourceTable:   "events",
		TargetID:      "dst-1",
		TargetSchema:  "ods",
		TargetTable:   "events",
		TargetOptions: json.RawMessage(`{"hdfs":{"partitionCreationMode":"EXTERNAL"}}`),
	}
	src := &store.DataSource{ID: "src-1", Plugin: "mysqlreader", Config: json.RawMessage(`{"connection":[{"jdbcUrl":["jdbc:mysql://localhost/db"]}]}`)}
	dst := &store.DataSource{ID: "dst-1", Plugin: "hdfswriter", TargetFamily: store.TargetFamilyHDFS, Config: json.RawMessage(`{"defaultFS":"hdfs://nn","hdfsPrefix":"/ods"}`)}
	rdc := RunDateContext{Effective: "2026-12-30", Natural: "2026-12-30", Work: "2026-12-30", Trade: "2026-12-30"}
	genAt := time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC)

	_, snapRaw, err := RenderCollectionJobWithContext(col, src, dst, nil, nil, store.TriggerManual, rdc, genAt, nil)
	if err != nil {
		t.Fatalf("RenderCollectionJobWithContext: %v", err)
	}
	var snap CollectionRuntimeSnapshot
	if err := json.Unmarshal(snapRaw, &snap); err != nil {
		t.Fatalf("unmarshal snapshot: %v", err)
	}
	if snap.PartitionCreationMode != store.PartitionCreationExternal {
		t.Fatalf("expected snapshot PartitionCreationMode=EXTERNAL, got %q", snap.PartitionCreationMode)
	}
}
