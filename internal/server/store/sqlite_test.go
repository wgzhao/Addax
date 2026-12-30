package store

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
)

func TestSQLiteStoreCRUDAndLogs(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "server.db")
	st, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("OpenSQLite failed: %v", err)
	}
	defer st.Close()

	ctx := context.Background()

	// DataSource CRUD
	ds := &DataSource{
		ID:           "ds-1",
		Name:         "local-sqlite",
		Plugin:       "sqlitereader",
		Kind:         "reader",
		Config:       json.RawMessage(`{"connection":[{"jdbcUrl":["jdbc:sqlite:/tmp/a.db"]}]}`),
		WorkerLabels: map[string]string{"zone": "dev"},
		CreatedAt:    1000,
		UpdatedAt:    1000,
	}
	if err := st.CreateDataSource(ctx, ds); err != nil {
		t.Fatalf("CreateDataSource: %v", err)
	}
	gotDS, err := st.GetDataSource(ctx, "ds-1")
	if err != nil || gotDS.Name != "local-sqlite" || gotDS.WorkerLabels["zone"] != "dev" {
		t.Fatalf("GetDataSource mismatch: %#v err=%v", gotDS, err)
	}

	// Job CRUD
	job := &Job{
		ID:             "job-1",
		Name:           "demo-job",
		ReaderSourceID: "ds-1",
		ReaderPlugin:   "streamreader",
		WriterPlugin:   "streamwriter",
		Config:         json.RawMessage(`{"job":{"content":[{"reader":{"name":"streamreader"},"writer":{"name":"streamwriter"}}]}}`),
		WorkerLabels:   map[string]string{"zone": "dev"},
		CreatedAt:      1000,
		UpdatedAt:      1000,
	}
	if err := st.CreateJob(ctx, job); err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	jobs, err := st.ListJobs(ctx)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("ListJobs: len=%d err=%v", len(jobs), err)
	}

	// Execution & idempotent log append
	exec := &Execution{
		ID:          "exec-1",
		JobID:       "job-1",
		JobName:     "demo-job",
		Status:      "running",
		WorkerID:    "w-1",
		JobSnapshot: job.Config,
		CreatedAt:   2000,
		StartedAt:   2001,
	}
	if err := st.CreateExecution(ctx, exec); err != nil {
		t.Fatalf("CreateExecution: %v", err)
	}

	for seq := int64(1); seq <= 3; seq++ {
		if err := st.AppendLog(ctx, LogEntry{
			ExecutionID: "exec-1",
			Seq:         seq,
			Stream:      "stderr",
			Data:        "line\n",
			Timestamp:   2000 + seq,
		}); err != nil {
			t.Fatalf("AppendLog %d: %v", seq, err)
		}
	}
	// Duplicate seq should be ignored cleanly (reconnection replay idempotency).
	if err := st.AppendLog(ctx, LogEntry{ExecutionID: "exec-1", Seq: 2, Stream: "stderr", Data: "dup\n", Timestamp: 2002}); err != nil {
		t.Fatalf("duplicate AppendLog: %v", err)
	}

	logs, err := st.ListLogs(ctx, "exec-1", 1, 100)
	if err != nil || len(logs) != 2 || logs[0].Seq != 2 || logs[1].Seq != 3 {
		t.Fatalf("ListLogs mismatch: %#v err=%v", logs, err)
	}

	gotExec, err := st.GetExecution(ctx, "exec-1")
	if err != nil || gotExec.LastLogSeq != 3 {
		t.Fatalf("expected LastLogSeq=3, got %#v err=%v", gotExec, err)
	}
}
