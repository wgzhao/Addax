// Package store defines the persistence abstraction and portable SQL models for
// addax-server. All JSON payloads are stored as plain TEXT so the same schema
// and queries work identically on SQLite (M1 default) and PostgreSQL (M2).
package store

import (
	"context"
	"encoding/json"
	"errors"
)

// ErrNotFound is returned when a requested record does not exist.
var ErrNotFound = errors.New("record not found")

// DataSource represents a configured reader or writer connection target.
type DataSource struct {
	ID           string            `json:"id"`
	Name         string            `json:"name"`
	Plugin       string            `json:"plugin"`
	Kind         string            `json:"kind"` // "reader" | "writer"
	Config       json.RawMessage   `json:"config"`
	WorkerLabels map[string]string `json:"workerLabels,omitempty"`
	Description  string            `json:"description,omitempty"`
	CreatedAt    int64             `json:"createdAt"`
	UpdatedAt    int64             `json:"updatedAt"`
}

// Job represents a saved Addax batch job definition.
type Job struct {
	ID             string            `json:"id"`
	Name           string            `json:"name"`
	Description    string            `json:"description,omitempty"`
	ReaderSourceID string            `json:"readerSourceId,omitempty"`
	WriterSourceID string            `json:"writerSourceId,omitempty"`
	ReaderPlugin   string            `json:"readerPlugin,omitempty"`
	WriterPlugin   string            `json:"writerPlugin,omitempty"`
	Config         json.RawMessage   `json:"config"`
	WorkerLabels   map[string]string `json:"workerLabels,omitempty"`
	TimeoutSec     int               `json:"timeoutSec,omitempty"`
	CreatedAt      int64             `json:"createdAt"`
	UpdatedAt      int64             `json:"updatedAt"`
}

// Execution represents a single immutable run of a Job on a Worker.
type Execution struct {
	ID           string          `json:"id"`
	JobID        string          `json:"jobId"`
	JobName      string          `json:"jobName"`
	Status       string          `json:"status"`
	WorkerID     string          `json:"workerId,omitempty"`
	JobSnapshot  json.RawMessage `json:"jobSnapshot,omitempty"`
	ExitCode     int             `json:"exitCode"`
	ErrorMessage string          `json:"errorMessage,omitempty"`
	TotalRows    int64           `json:"totalRows"`
	FailedRows   int64           `json:"failedRows"`
	TotalBytes   int64           `json:"totalBytes"`
	SplitsDone   int64           `json:"splitsDone"`
	SplitsTotal  int64           `json:"splitsTotal"`
	RowsPerSec   float64         `json:"rowsPerSec"`
	MBPerSec     float64         `json:"mbPerSec"`
	LastLogSeq   int64           `json:"lastLogSeq"`
	CreatedAt    int64           `json:"createdAt"`
	StartedAt    int64           `json:"startedAt,omitempty"`
	FinishedAt   int64           `json:"finishedAt,omitempty"`
}

// LogEntry represents one ordered log chunk persisted for an Execution.
type LogEntry struct {
	ExecutionID string `json:"executionId"`
	Seq         int64  `json:"seq"`
	Stream      string `json:"stream"`
	Data        string `json:"data"`
	Timestamp   int64  `json:"timestamp"`
}

// Store is the database-agnostic persistence interface for addax-server.
type Store interface {
	Close() error

	// DataSources
	ListDataSources(ctx context.Context) ([]DataSource, error)
	GetDataSource(ctx context.Context, id string) (*DataSource, error)
	CreateDataSource(ctx context.Context, ds *DataSource) error
	UpdateDataSource(ctx context.Context, ds *DataSource) error
	DeleteDataSource(ctx context.Context, id string) error

	// Jobs
	ListJobs(ctx context.Context) ([]Job, error)
	GetJob(ctx context.Context, id string) (*Job, error)
	CreateJob(ctx context.Context, job *Job) error
	UpdateJob(ctx context.Context, job *Job) error
	DeleteJob(ctx context.Context, id string) error

	// Executions
	ListExecutions(ctx context.Context, jobID string, limit int) ([]Execution, error)
	GetExecution(ctx context.Context, id string) (*Execution, error)
	CreateExecution(ctx context.Context, exec *Execution) error
	UpdateExecution(ctx context.Context, exec *Execution) error

	// Execution Logs
	AppendLog(ctx context.Context, entry LogEntry) error
	ListLogs(ctx context.Context, executionID string, afterSeq int64, limit int) ([]LogEntry, error)
}
