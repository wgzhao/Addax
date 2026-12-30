package store

import "context"

// Well-known system dictionary codes aligned with addax-admin.
const (
	DictCodeSystemConfig = 1000
	DictCodeTradeDay     = 1021
	DictCodeWorkDay      = 1022
	DictCodeHiveTypeMap  = 2011
	DictCodeJobTemplate  = 5000
	DictCodePluginMod    = 5001
)

// Well-known system configuration keys under DictCodeSystemConfig (1000).
const (
	SettingSwitchTime           = "SWITCH_TIME"
	SettingTimezone             = "TIMEZONE"
	SettingSchemaRefreshTimeout = "SCHEMA_REFRESH_TIMEOUT"
	SettingConcurrentLimit      = "CONCURRENT_LIMIT"
	SettingNodeWeights          = "NODE_WEIGHTS"
	SettingAddaxHome            = "ADDAX"
)

// Default system configuration values.
const (
	DefaultSwitchTime           = "16:30"
	DefaultTimezone             = "Asia/Shanghai"
	DefaultSchemaRefreshTimeout = 600
	DefaultConcurrentLimit      = 20
)

// Day-cut refresh status constants.
const (
	DayCutStatusRunning  = "running"
	DayCutStatusSuccess  = "succeeded"
	DayCutStatusPartial  = "partial"
	DayCutStatusFailed   = "failed"
	DayCutStatusTimedOut = "timed_out"
	DayCutStatusSkipped  = "skipped"
)

// Day-cut refresh trigger types.
const (
	DayCutTriggerSchedule = "schedule"
	DayCutTriggerCatchUp  = "catch_up"
	DayCutTriggerRetry    = "retry"
	DayCutTriggerManual   = "manual"
)

// SysDict is a dictionary header (aligned with addax-admin sys_dict).
type SysDict struct {
	Code           int    `json:"code"`
	Name           string `json:"name"`
	Classification string `json:"classification,omitempty"`
	Remark         string `json:"remark,omitempty"`
	UpdatedAt      int64  `json:"updatedAt"`
}

// SysItem is a single entry inside a dictionary (aligned with addax-admin sys_item).
// Calendar entries (1021/1022) store yyyyMMdd in both ItemKey and ItemValue.
type SysItem struct {
	DictCode  int    `json:"dictCode"`
	ItemKey   string `json:"itemKey"`
	ItemValue string `json:"itemValue"`
	Remark    string `json:"remark,omitempty"`
	UpdatedAt int64  `json:"updatedAt"`
}

// DayCutTableResult captures one collection's outcome inside a day-cut refresh run.
type DayCutTableResult struct {
	CollectionID   string `json:"collectionId"`
	CollectionName string `json:"collectionName"`
	Calendar       string `json:"calendar"`
	BizDate        string `json:"bizDate"`
	Status         string `json:"status"` // unchanged | changed | skipped | failed
	Changes        int    `json:"changes,omitempty"`
	ContractOK     bool   `json:"contractOk"`
	ContractErrors int    `json:"contractErrors,omitempty"`
	Error          string `json:"error,omitempty"`
}

// DayCutRun persists a single business day-cut refresh execution and serves as
// the durable cross-restart completion marker (replacing Redis done keys).
type DayCutRun struct {
	ID              string              `json:"id"`
	BizDate         string              `json:"bizDate"` // YYYY-MM-DD
	TriggerType     string              `json:"triggerType"`
	Status          string              `json:"status"`
	Stage           string              `json:"stage,omitempty"`
	TablesTotal     int                 `json:"tablesTotal"`
	TablesRefreshed int                 `json:"tablesRefreshed"`
	TablesChanged   int                 `json:"tablesChanged"`
	TablesSkipped   int                 `json:"tablesSkipped"`
	TablesFailed    int                 `json:"tablesFailed"`
	ContractErrors  int                 `json:"contractErrors"`
	ErrorMessage    string              `json:"errorMessage,omitempty"`
	Details         []DayCutTableResult `json:"details,omitempty"`
	StartedAt       int64               `json:"startedAt"`
	FinishedAt      int64               `json:"finishedAt,omitempty"`
}

// DictStore groups system dictionary, configuration, calendar, and day-cut run persistence.
type DictStore interface {
	ListSysDicts(ctx context.Context) ([]SysDict, error)
	UpsertSysDict(ctx context.Context, dict *SysDict) error

	ListSysItems(ctx context.Context, dictCode int) ([]SysItem, error)
	GetSysItem(ctx context.Context, dictCode int, itemKey string) (*SysItem, error)
	UpsertSysItem(ctx context.Context, item *SysItem) error
	InsertSysItemIfAbsent(ctx context.Context, item *SysItem) (bool, error)
	DeleteSysItem(ctx context.Context, dictCode int, itemKey string) error

	// Calendar helpers backed by sys_items (dict 1021/1022, yyyyMMdd keys).
	FindLastCalendarDateOnOrBefore(ctx context.Context, dictCode int, dateCompact string) (string, error)
	FindMaxCalendarDate(ctx context.Context, dictCode int) (string, error)
	ListCalendarDatesBetween(ctx context.Context, dictCode int, fromCompact, toCompact string) ([]string, error)

	// Day-cut refresh execution history & durable markers.
	CreateDayCutRun(ctx context.Context, run *DayCutRun) error
	UpdateDayCutRun(ctx context.Context, run *DayCutRun) error
	GetLatestDayCutRunForDate(ctx context.Context, bizDate string) (*DayCutRun, error)
	HasSucceededDayCutRun(ctx context.Context, bizDate string) (bool, error)
	ListDayCutRuns(ctx context.Context, limit int) ([]DayCutRun, error)
}
