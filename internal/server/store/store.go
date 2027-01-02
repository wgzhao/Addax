// Package store defines the persistence abstraction and portable SQL models for
// addax-server. All JSON payloads are stored as plain TEXT so the same schema
// and queries work identically on SQLite (default) and PostgreSQL (optional).
package store

import (
	"context"
	"encoding/json"
	"errors"
)

var (
	// ErrNotFound is returned when a requested record does not exist.
	ErrNotFound = errors.New("record not found")
	// ErrRouteExists is returned when creating a collection definition whose
	// unique route (source, sourceSchema, sourceTable, target, targetSchema)
	// already exists (either active or retired).
	ErrRouteExists = errors.New("collection route already exists")
)

// Target family constants (display plugin name is separate).
const (
	TargetFamilyHDFS  = "HDFS"
	TargetFamilyRDBMS = "RDBMS"
)

// Schema management mode constants.
const (
	SchemaModeManaged  = "MANAGED"
	SchemaModeExternal = "EXTERNAL"
)

// Collection list scope filters.
const (
	ScopeActive  = "active"  // non-retired
	ScopePaused  = "paused"  // non-retired AND (table paused OR source/target disabled)
	ScopeRetired = "retired" // retired_at > 0
	ScopeAll     = "all"
)

// Collection daily status codes (aligned with addax-admin TableStatus).
// Lifecycle pause/retire are tracked separately in Paused/RetiredAt so manual
// runs or fillbacks can never silently overwrite them.
const (
	CollectionStatusNotCollected = "N"
	CollectionStatusWaiting      = "W"
	CollectionStatusRunning      = "R"
	CollectionStatusCollected    = "Y"
	CollectionStatusFailed       = "E"
	CollectionStatusWaitSchema   = "U"

	DefaultMaxRetries = 3

	// DefaultCollectionTimeoutSec is the fallback max runtime (seconds) for a
	// collection when timeoutSec is unset, aligned with addax-admin.
	DefaultCollectionTimeoutSec = 2000
)

// Execution trigger types.
const (
	TriggerManual   = "manual"
	TriggerSchedule = "schedule"
	TriggerFillback = "fillback"
	TriggerRerun    = "rerun"
)

// Fillback item statuses.
const (
	FillbackStatusPending   = "pending"
	FillbackStatusQueued    = "queued"
	FillbackStatusRunning   = "running"
	FillbackStatusSucceeded = "succeeded"
	FillbackStatusFailed    = "failed"
	FillbackStatusCancelled = "cancelled"
	FillbackStatusSkipped   = "skipped"
)

// DataSource represents a configured reader source or writer target endpoint.
type DataSource struct {
	ID             string            `json:"id"`
	Name           string            `json:"name"`
	Plugin         string            `json:"plugin"`
	Kind           string            `json:"kind"` // "reader" | "writer"
	Config         json.RawMessage   `json:"config"`
	WorkerLabels   map[string]string `json:"workerLabels,omitempty"`
	Description    string            `json:"description,omitempty"`
	Enabled        bool              `json:"enabled"`
	IsDefault      bool              `json:"isDefault"`
	TargetFamily   string            `json:"targetFamily,omitempty"` // "HDFS" | "RDBMS" (for writer)
	ScheduleCron   string            `json:"scheduleCron,omitempty"` // default schedule ("HH:mm" or 5-field cron)
	Calendar       string            `json:"calendar,omitempty"`     // "" (natural), "WORK_DAY", "TRADE_DAY"
	MaxConcurrency int               `json:"maxConcurrency,omitempty"`
	CreatedAt      int64             `json:"createdAt"`
	UpdatedAt      int64             `json:"updatedAt"`
}

// Collection is a mutable collection definition uniquely identified by its
// route (SourceID, SourceSchema, SourceTable, TargetID, TargetSchema).
// Only one definition may exist per route across its entire lifecycle; retired
// definitions are restored rather than recreated.
type Collection struct {
	ID                      string            `json:"id"`
	Name                    string            `json:"name"`
	Description             string            `json:"description,omitempty"`
	SourceID                string            `json:"sourceId"`
	SourceSchema            string            `json:"sourceSchema"`
	SourceTable             string            `json:"sourceTable"`
	TargetID                string            `json:"targetId"`
	TargetSchema            string            `json:"targetSchema"`
	TargetTable             string            `json:"targetTable"`
	Paused                  bool              `json:"paused"`
	RetiredAt               int64             `json:"retiredAt,omitempty"`
	RetiredBy               string            `json:"retiredBy,omitempty"`
	WriteMode               string            `json:"writeMode,omitempty"`  // overwrite | append | nonConflict
	SchemaMode              string            `json:"schemaMode,omitempty"` // MANAGED | EXTERNAL
	TargetSchemaFingerprint string            `json:"targetSchemaFingerprint,omitempty"`
	SplitPK                 string            `json:"splitPk,omitempty"`
	Filter                  string            `json:"filter,omitempty"`
	Parallelism             int               `json:"parallelism,omitempty"`
	ScheduleCron            string            `json:"scheduleCron,omitempty"` // overrides source schedule when non-empty
	Calendar                string            `json:"calendar,omitempty"`     // overrides source calendar when non-empty
	TimeoutSec              int               `json:"timeoutSec,omitempty"`
	TargetOptions           json.RawMessage   `json:"targetOptions,omitempty"`
	ReaderOverrides         json.RawMessage   `json:"readerOverrides,omitempty"`
	WriterOverrides         json.RawMessage   `json:"writerOverrides,omitempty"`
	WorkerLabels            map[string]string `json:"workerLabels,omitempty"`
	LastStatus              string            `json:"lastStatus,omitempty"`
	LastExecID              string            `json:"lastExecId,omitempty"`
	LastBizDate             string            `json:"lastBizDate,omitempty"`
	LastRunAt               int64             `json:"lastRunAt,omitempty"`
	CollectionStatus        string            `json:"collectionStatus"`
	RetryCount              int               `json:"retryCount"`
	MaxRetries              int               `json:"maxRetries"`
	CreatedAt               int64             `json:"createdAt"`
	UpdatedAt               int64             `json:"updatedAt"`

	// Enriched read-only fields populated on list/get queries.
	SourceName      string `json:"sourceName,omitempty"`
	SourcePlugin    string `json:"sourcePlugin,omitempty"`
	SourceEnabled   bool   `json:"sourceEnabled"`
	TargetName      string `json:"targetName,omitempty"`
	TargetPlugin    string `json:"targetPlugin,omitempty"`
	TargetFamily    string `json:"targetFamily,omitempty"`
	TargetEnabled   bool   `json:"targetEnabled"`
	LastDurationSec *int64 `json:"lastDurationSec,omitempty"`
	LastFinishedAt  int64  `json:"lastFinishedAt,omitempty"`
}

// EffectiveTimeoutSec returns the configured max runtime in seconds, falling
// back to DefaultCollectionTimeoutSec when unset.
func (c *Collection) EffectiveTimeoutSec() int {
	if c != nil && c.TimeoutSec > 0 {
		return c.TimeoutSec
	}
	return DefaultCollectionTimeoutSec
}

// CollectionOption is a lightweight projection used by searchable pickers
// without joining executions, partition bindings, or large JSON override blobs.
type CollectionOption struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	SourceID     string `json:"sourceId"`
	SourceName   string `json:"sourceName,omitempty"`
	SourceSchema string `json:"sourceSchema,omitempty"`
	SourceTable  string `json:"sourceTable"`
	RetiredAt    int64  `json:"retiredAt,omitempty"`
}

// CollectionFilter narrows ListCollections queries.
type CollectionFilter struct {
	Scope         string // active (default) | paused | retired | all
	SourceID      string
	SourceIDs     []string
	TargetID      string
	TargetIDs     []string
	SourceEnabled *bool
	TargetEnabled *bool
	TargetDB      string
	Status        string // N | W | R | Y | E | U | X
	Statuses      []string
	WriteModes    []string
	SchemaModes   []string
	DurationFrom  *int64
	DurationTo    *int64
	EndFromMs     *int64
	EndToMs       *int64
	CreatedFromMs *int64
	CreatedToMs   *int64
	UpdatedFromMs *int64
	UpdatedToMs   *int64
	Query         string
	SortField     string
	SortOrder     string // asc | desc
}

// Job represents a standalone saved Addax batch job definition (M1 compatible).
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

// Execution represents a single immutable run of a Job or Collection on a Worker.
type Execution struct {
	ID              string `json:"id"`
	JobID           string `json:"jobId"`
	JobName         string `json:"jobName"`
	CollectionID    string `json:"collectionId,omitempty"`
	SourceID        string `json:"sourceId,omitempty"`
	TriggerType     string `json:"triggerType,omitempty"`
	BizDate         string `json:"bizDate,omitempty"`
	FillbackBatchID string `json:"fillbackBatchId,omitempty"`
	Status          string `json:"status"`
	WorkerID        string `json:"workerId,omitempty"`
	JobDigest       string `json:"jobDigest,omitempty"`
	HasJobSnapshot  bool   `json:"hasJobSnapshot"`
	// Never serialize raw job snapshots on list/detail endpoints; callers must use
	// the OPERATE-gated snapshot endpoint instead (aligned with addax-admin).
	JobSnapshot        json.RawMessage `json:"-"`
	DefinitionSnapshot json.RawMessage `json:"definitionSnapshot,omitempty"`
	ExitCode           int             `json:"exitCode"`
	ErrorMessage       string          `json:"errorMessage,omitempty"`
	TotalRows          int64           `json:"totalRows"`
	FailedRows         int64           `json:"failedRows"`
	TotalBytes         int64           `json:"totalBytes"`
	SplitsDone         int64           `json:"splitsDone"`
	SplitsTotal        int64           `json:"splitsTotal"`
	RowsPerSec         float64         `json:"rowsPerSec"`
	MBPerSec           float64         `json:"mbPerSec"`
	LastLogSeq         int64           `json:"lastLogSeq"`
	NextAttemptAt      int64           `json:"nextAttemptAt,omitempty"`
	RetryAttempt       int             `json:"retryAttempt,omitempty"`
	CreatedAt          int64           `json:"createdAt"`
	StartedAt          int64           `json:"startedAt,omitempty"`
	FinishedAt         int64           `json:"finishedAt,omitempty"`
}

// ExecutionFilter narrows paged Execution queries.
type ExecutionFilter struct {
	CollectionID string
	JobID        string
	Status       string
	BizDate      string
	HasLogs      bool
}

// ExecutionStatRow is the lightweight projection read by dashboard summary and
// analytics endpoints without scanning snapshot or error-message blobs.
type ExecutionStatRow struct {
	ID           string
	CollectionID string
	JobName      string
	BizDate      string
	Status       string
	TotalRows    int64
	FailedRows   int64
	TotalBytes   int64
	CreatedAt    int64
	StartedAt    int64
	FinishedAt   int64
}

// CumulativeExecutionStats holds all-time deduplicated succeeded collection
// metrics derived from executions grouped by (collection_id, biz_date).
type CumulativeExecutionStats struct {
	TotalBytes int64 `json:"totalBytes"`
	TotalRows  int64 `json:"totalRows"`
	TotalDays  int   `json:"totalDays"`
	TotalRuns  int   `json:"totalRuns"`
}

// LogEntry represents one ordered log chunk persisted for an Execution.
type LogEntry struct {
	ExecutionID string `json:"executionId"`
	Seq         int64  `json:"seq"`
	Stream      string `json:"stream"`
	Data        string `json:"data"`
	Timestamp   int64  `json:"timestamp"`
}

// FillbackBatch records a batch backfill submission across one or more
// collections and business dates.
type FillbackBatch struct {
	ID            string   `json:"id"`
	Submitter     string   `json:"submitter,omitempty"`
	Dates         []string `json:"dates"`
	CollectionIDs []string `json:"collectionIds"`
	TotalItems    int      `json:"totalItems"`
	SkippedCount  int      `json:"skippedCount"`
	CreatedAt     int64    `json:"createdAt"`
}

// FillbackItem tracks one (Collection, BizDate) unit inside a FillbackBatch.
type FillbackItem struct {
	ID             string `json:"id"`
	BatchID        string `json:"batchId"`
	CollectionID   string `json:"collectionId"`
	CollectionName string `json:"collectionName,omitempty"`
	BizDate        string `json:"bizDate"`
	Status         string `json:"status"`
	ExecutionID    string `json:"executionId,omitempty"`
	SkipReason     string `json:"skipReason,omitempty"`
	ErrorMessage   string `json:"errorMessage,omitempty"`
	CreatedAt      int64  `json:"createdAt"`
	StartedAt      int64  `json:"startedAt,omitempty"`
	FinishedAt     int64  `json:"finishedAt,omitempty"`
}

// CollectedDate summarizes a business date that already has a successful run.
type CollectedDate struct {
	BizDate       string `json:"bizDate"`
	LastSuccessAt int64  `json:"lastSuccessAt"`
}

// Partition value types for runtime partition binding.
const (
	PartitionValueBizDate     = "BIZ_DATE"
	PartitionValueNaturalDate = "NATURAL_DATE"
	PartitionValueWorkDate    = "WORK_DATE"
	PartitionValueTradeDate   = "TRADE_DATE"
	PartitionValueConstant    = "CONSTANT"
)

// Schema change types recorded when source metadata drifts.
const (
	SchemaChangeAdded          = "ADDED"
	SchemaChangeRemoved        = "REMOVED"
	SchemaChangeTypeChanged    = "TYPE_CHANGED"
	SchemaChangeCommentChanged = "COMMENT_CHANGED"
)

// ColumnMapping defines an explicit 1-to-1 ordered mapping between a source
// column and its target column, governing both Reader output and Writer target.
type ColumnMapping struct {
	CollectionID  string `json:"collectionId,omitempty"`
	OrdinalNo     int    `json:"ordinalNo"`
	SourceColumn  string `json:"sourceColumn"`
	TargetColumn  string `json:"targetColumn"`
	SourceType    string `json:"sourceType,omitempty"`
	CanonicalType string `json:"canonicalType,omitempty"`
	TargetType    string `json:"targetType,omitempty"`
	Nullable      bool   `json:"nullable"`
	PrimaryKey    bool   `json:"primaryKey,omitempty"`
	Length        int64  `json:"length,omitempty"`
	Precision     int64  `json:"precision,omitempty"`
	Scale         int64  `json:"scale,omitempty"`
	Comment       string `json:"comment,omitempty"`
	SourceActive  bool   `json:"sourceActive"`
	UpdatedAt     int64  `json:"updatedAt,omitempty"`
}

// PartitionBinding binds a target partition column to a runtime date or fixed
// constant value.
type PartitionBinding struct {
	CollectionID  string `json:"collectionId,omitempty"`
	OrdinalNo     int    `json:"ordinalNo"`
	PartitionName string `json:"partitionName"`
	PartitionType string `json:"partitionType,omitempty"` // default "string"
	ValueType     string `json:"valueType"`               // BIZ_DATE | NATURAL_DATE | WORK_DATE | TRADE_DATE | CONSTANT
	ConstantValue string `json:"constantValue,omitempty"`
	DateFormat    string `json:"dateFormat,omitempty"` // e.g. "yyyyMMdd" or "yyyy-MM-dd"
	UpdatedAt     int64  `json:"updatedAt,omitempty"`
}

// SchemaChange records one detected column-level drift on a collection's source table.
type SchemaChange struct {
	ID            string `json:"id"`
	CollectionID  string `json:"collectionId"`
	SourceSchema  string `json:"sourceSchema,omitempty"`
	SourceTable   string `json:"sourceTable"`
	ColumnName    string `json:"columnName"`
	ChangeType    string `json:"changeType"` // ADDED | REMOVED | TYPE_CHANGED | COMMENT_CHANGED
	OldSourceType string `json:"oldSourceType,omitempty"`
	NewSourceType string `json:"newSourceType,omitempty"`
	OldComment    string `json:"oldComment,omitempty"`
	NewComment    string `json:"newComment,omitempty"`
	DetectedAt    int64  `json:"detectedAt"`
}

// CollectionWatermark caches the monotonic high-water mark for a collection's
// __max__<col> incremental filter (replacing legacy addax-admin Redis keys).
type CollectionWatermark struct {
	CollectionID string `json:"collectionId"`
	ColumnName   string `json:"columnName"`
	MaxValue     string `json:"maxValue"`
	LastBizDate  string `json:"lastBizDate"`
	UpdatedAt    int64  `json:"updatedAt"`
}

// Store is the database-agnostic persistence interface for addax-server.
type Store interface {
	Close() error
	SetSecretBox(box *SecretBox)
	GetEncryptionStatus(ctx context.Context) (*EncryptionStatus, error)
	ReencryptDataSources(ctx context.Context) (*ReencryptReport, error)

	// DataSources
	ListDataSources(ctx context.Context) ([]DataSource, error)
	GetDataSource(ctx context.Context, id string) (*DataSource, error)
	CreateDataSource(ctx context.Context, ds *DataSource) error
	UpdateDataSource(ctx context.Context, ds *DataSource) error
	DeleteDataSource(ctx context.Context, id string) error

	// Collections (Route Lifecycle)
	ListCollections(ctx context.Context, filter CollectionFilter) ([]Collection, error)
	ListCollectionsPage(ctx context.Context, filter CollectionFilter, page, pageSize int) ([]Collection, int64, error)
	ListCollectionOptions(ctx context.Context, filter CollectionFilter, limit int) ([]CollectionOption, bool, error)
	GetCollection(ctx context.Context, id string) (*Collection, error)
	GetCollectionSourceIDs(ctx context.Context, ids []string) (map[string]string, error)
	GetCollectionByRoute(ctx context.Context, sourceID, sourceSchema, sourceTable, targetID, targetSchema string) (*Collection, error)
	ListCollectionsByRoutePrefix(ctx context.Context, sourceID, sourceSchema, targetID, targetSchema string) ([]Collection, error)
	FindActiveCollectionByTargetSlot(ctx context.Context, targetID, targetSchema, targetTable string, caseInsensitive bool) (*Collection, error)
	ListRecentTargetSchemas(ctx context.Context, sourceID, targetID string, limit int) ([]string, error)
	CreateCollection(ctx context.Context, col *Collection) error
	UpdateCollection(ctx context.Context, col *Collection) error
	SetCollectionRetired(ctx context.Context, id string, retiredAt int64, retiredBy string, updatedAt int64) error
	SetCollectionPaused(ctx context.Context, id string, paused bool, updatedAt int64) error
	UpdateCollectionLastRun(ctx context.Context, id, status, execID, bizDate string, runAt int64) error
	UpdateCollectionSchemaFingerprint(ctx context.Context, id, fingerprint string, updatedAt int64) error
	ResetCollectionsForCalendars(ctx context.Context, calendars []string, updatedAt int64) (int64, error)
	UpdateCollectionRunState(ctx context.Context, id, execStatus, execID, bizDate string, runAt int64, isManual bool) error
	SetCollectionWaitSchema(ctx context.Context, id string, updatedAt int64) error
	ClearCollectionWaitSchema(ctx context.Context, id string, updatedAt int64) error
	BatchUpdateCollectionStatus(ctx context.Context, ids []string, status *string, retryCount *int, updatedAt int64) (int64, error)
	GetCollectionWatermark(ctx context.Context, collectionID, columnName string) (*CollectionWatermark, error)
	UpsertCollectionWatermark(ctx context.Context, wm *CollectionWatermark) error

	// Column Mappings, Partition Bindings & Schema Changes
	ListColumnMappings(ctx context.Context, collectionID string) ([]ColumnMapping, error)
	ReplaceColumnMappings(ctx context.Context, collectionID string, mappings []ColumnMapping) error
	ListPartitionBindings(ctx context.Context, collectionID string) ([]PartitionBinding, error)
	ReplacePartitionBindings(ctx context.Context, collectionID string, bindings []PartitionBinding) error
	InsertSchemaChanges(ctx context.Context, changes []SchemaChange) error
	ListSchemaChanges(ctx context.Context, collectionID, changeType string, limit int) ([]SchemaChange, error)
	ListSchemaChangesPage(ctx context.Context, collectionID, changeType string, page, pageSize int) ([]SchemaChange, int64, error)

	// Jobs
	ListJobs(ctx context.Context) ([]Job, error)
	GetJob(ctx context.Context, id string) (*Job, error)
	CreateJob(ctx context.Context, job *Job) error
	UpdateJob(ctx context.Context, job *Job) error
	DeleteJob(ctx context.Context, id string) error

	// Executions
	ListExecutions(ctx context.Context, jobID string, limit int) ([]Execution, error)
	ListExecutionsByCollection(ctx context.Context, collectionID string, limit int) ([]Execution, error)
	ListExecutionsByCollectionsAndBizDate(ctx context.Context, collectionIDs []string, bizDate string) ([]Execution, error)
	ListExecutionsByCollectionPage(ctx context.Context, collectionID string, page, pageSize int) ([]Execution, int64, error)
	ListExecutionsPage(ctx context.Context, filter ExecutionFilter, page, pageSize int) ([]Execution, int64, error)
	ListExecutionStatsSince(ctx context.Context, sinceMs int64) ([]ExecutionStatRow, error)
	ListSucceededExecutionStatsByBizDate(ctx context.Context, fromBizDate, toBizDate string) ([]ExecutionStatRow, error)
	GetCumulativeExecutionStats(ctx context.Context) (CumulativeExecutionStats, error)
	ListPendingExecutions(ctx context.Context, nowMs int64, limit int) ([]Execution, error)
	HasPendingExecution(ctx context.Context, collectionID, bizDate, triggerType string) (bool, error)
	HasPendingScheduledExecution(ctx context.Context, collectionID, bizDate string) (bool, error)
	GetExecution(ctx context.Context, id string) (*Execution, error)
	CreateExecution(ctx context.Context, exec *Execution) error
	UpdateExecution(ctx context.Context, exec *Execution) error
	PromotePendingExecution(ctx context.Context, exec *Execution) error
	PurgeOldJobSnapshots(ctx context.Context, keepPerEntity int) (int64, error)
	ListCollectedDates(ctx context.Context, collectionID string, dates []string) ([]CollectedDate, error)

	// Execution Logs
	AppendLog(ctx context.Context, entry LogEntry) error
	ListLogs(ctx context.Context, executionID string, afterSeq int64, limit int) ([]LogEntry, error)
	CleanupExecutionLogs(ctx context.Context, beforeMs int64, dryRun bool) (matched, deleted int64, err error)

	// Fillback
	CreateFillbackBatch(ctx context.Context, batch *FillbackBatch, items []FillbackItem) error
	ListFillbackBatches(ctx context.Context, collectionID string, limit int) ([]FillbackBatch, error)
	ListFillbackBatchesPage(ctx context.Context, collectionID string, page, pageSize int) ([]FillbackBatch, int64, error)
	GetFillbackBatch(ctx context.Context, batchID string) (*FillbackBatch, error)
	ListFillbackItems(ctx context.Context, batchID string) ([]FillbackItem, error)
	ListPendingFillbackItems(ctx context.Context, limit int) ([]FillbackItem, error)
	UpdateFillbackItem(ctx context.Context, item *FillbackItem) error
	UpdateFillbackItemByExecution(ctx context.Context, execID, status, errMsg string, startedAt, finishedAt int64) error

	// M3: Observability (failure facts), Alerting, RBAC & Audit
	M3Store

	// System dictionaries, configuration, calendars, and day-cut runs
	DictStore

	// Data-insight acknowledgements
	InsightStore
}
