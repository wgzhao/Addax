package store

import (
	"context"
	"encoding/json"
)

// Failure stage constants aligned with addax-admin failure taxonomy.
const (
	FailureStagePrepare      = "PREPARE"
	FailureStageSourceSchema = "SOURCE_SCHEMA"
	FailureStageTargetSchema = "TARGET_SCHEMA"
	FailureStagePartition    = "PARTITION"
	FailureStageTemplate     = "TEMPLATE"
	FailureStageExecution    = "EXECUTION"
	FailureStageQueue        = "QUEUE"
	FailureStageRecovery     = "RECOVERY"
)

// Failure category constants.
const (
	FailureCategoryAuth     = "AUTH"
	FailureCategoryNetwork  = "NETWORK"
	FailureCategorySchema   = "SCHEMA"
	FailureCategoryContract = "CONTRACT"
	FailureCategoryData     = "DATA"
	FailureCategoryTimeout  = "TIMEOUT"
	FailureCategoryRuntime  = "RUNTIME"
	FailureCategoryUnknown  = "UNKNOWN"
)

// Alert channel types.
const (
	AlertChannelWeCom    = "WECOM"
	AlertChannelDingTalk = "DINGTALK"
	AlertChannelFeishu   = "FEISHU"
	AlertChannelSMTP     = "SMTP"
	AlertChannelWebhook  = "WEBHOOK"
)

// Alert event types & statuses.
const (
	AlertEventCollectionFailed    = "COLLECTION_FAILED"
	AlertEventCollectionRecovered = "COLLECTION_RECOVERED"
	AlertEventDailySummary        = "DAILY_SUMMARY"
	AlertEventSecurity            = "SECURITY"
	AlertEventSystem              = "SYSTEM"

	AlertSeverityCritical = "CRITICAL"
	AlertSeverityWarning  = "WARNING"
	AlertSeverityInfo     = "INFO"

	AlertStatusOpen     = "OPEN"
	AlertStatusResolved = "RESOLVED"

	AlertScopeGlobal     = "GLOBAL"
	AlertScopeSource     = "SOURCE"
	AlertScopeCollection = "COLLECTION"

	DeliveryStatusPending  = "PENDING"
	DeliveryStatusSent     = "SENT"
	DeliveryStatusFailed   = "FAILED"
	DeliveryStatusSilenced = "SILENCED"
)

// RBAC roles and source grant permissions.
const (
	RoleAdmin = "admin"
	RoleUser  = "user"
	RoleGuest = "guest"

	PermissionOperate = "OPERATE"

	AuditOutcomeSuccess = "SUCCESS"
	AuditOutcomeDenied  = "DENIED"
	AuditOutcomeFailed  = "FAILED"
)

// FailureFact records one structured execution or operational failure,
// decoupled from mutable collection definitions and raw execution logs.
type FailureFact struct {
	ID             string `json:"id"`
	ExecutionID    string `json:"executionId,omitempty"`
	CollectionID   string `json:"collectionId,omitempty"`
	SourceID       string `json:"sourceId,omitempty"`
	SourceName     string `json:"sourceName,omitempty"`
	CollectionName string `json:"collectionName,omitempty"`
	BizDate        string `json:"bizDate,omitempty"`
	Stage          string `json:"stage"`
	Category       string `json:"category"`
	ExitCode       int    `json:"exitCode,omitempty"`
	ExitCodeName   string `json:"exitCodeName,omitempty"`
	Fingerprint    string `json:"fingerprint"`
	Summary        string `json:"summary"`
	Detail         string `json:"detail,omitempty"`
	LogRef         string `json:"logRef,omitempty"`
	CreatedAt      int64  `json:"createdAt"`
}

// FailureFilter narrows Error Center queries.
type FailureFilter struct {
	SourceID     string
	CollectionID string
	Stage        string
	Category     string
	Fingerprint  string
	Query        string
	SinceMs      int64
	UntilMs      int64
	Limit        int
	Offset       int
}

// FailureCleanupFilter narrows manual or scheduled failure-fact cleanup.
type FailureCleanupFilter struct {
	BeforeMs     int64
	CollectionID string
	SourceID     string
	Stage        string
}

// FailureAggregate groups repeated failures by normalized error fingerprint.
type FailureAggregate struct {
	Fingerprint         string `json:"fingerprint"`
	Stage               string `json:"stage"`
	Category            string `json:"category"`
	SampleSummary       string `json:"sampleSummary"`
	Count               int64  `json:"count"`
	AffectedCollections int64  `json:"affectedCollections"`
	FirstSeenAt         int64  `json:"firstSeenAt"`
	LastSeenAt          int64  `json:"lastSeenAt"`
	LatestFactID        string `json:"latestFactId"`
}

// AlertChannel stores an external notification endpoint and its encrypted config.
type AlertChannel struct {
	ID              string `json:"id"`
	Name            string `json:"name"`
	ChannelType     string `json:"channelType"`
	ConfigEncrypted string `json:"-"` // persisted ciphertext or raw JSON
	Enabled         bool   `json:"enabled"`
	TestPassed      bool   `json:"testPassed"`
	LastTestedAt    int64  `json:"lastTestedAt,omitempty"`
	LastTestError   string `json:"lastTestError,omitempty"`
	Description     string `json:"description,omitempty"`
	CreatedAt       int64  `json:"createdAt"`
	UpdatedAt       int64  `json:"updatedAt"`
}

// AlertRule routes matching alert events to specific channels.
type AlertRule struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	EventType   string   `json:"eventType"` // specific event type or "*"
	ScopeType   string   `json:"scopeType"` // GLOBAL | SOURCE | COLLECTION
	ScopeID     string   `json:"scopeId,omitempty"`
	ChannelIDs  []string `json:"channelIds"`
	Enabled     bool     `json:"enabled"`
	Description string   `json:"description,omitempty"`
	CreatedAt   int64    `json:"createdAt"`
	UpdatedAt   int64    `json:"updatedAt"`
}

// AlertSilence suppresses outbound delivery during a maintenance window while
// preserving event and delivery records.
type AlertSilence struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	EventType string `json:"eventType"` // specific event type or "*"
	ScopeType string `json:"scopeType"` // GLOBAL | SOURCE | COLLECTION
	ScopeID   string `json:"scopeId,omitempty"`
	StartsAt  int64  `json:"startsAt"`
	EndsAt    int64  `json:"endsAt"`
	Reason    string `json:"reason,omitempty"`
	CreatedBy string `json:"createdBy,omitempty"`
	CreatedAt int64  `json:"createdAt"`
}

// AlertEvent tracks one abnormal condition (deduplicated while OPEN per EventKey).
type AlertEvent struct {
	ID              string          `json:"id"`
	EventKey        string          `json:"eventKey"`
	EventType       string          `json:"eventType"`
	Severity        string          `json:"severity"`
	Status          string          `json:"status"`
	SourceID        string          `json:"sourceId,omitempty"`
	CollectionID    string          `json:"collectionId,omitempty"`
	ExecutionID     string          `json:"executionId,omitempty"`
	Title           string          `json:"title"`
	Message         string          `json:"message"`
	Payload         json.RawMessage `json:"payload,omitempty"`
	OccurrenceCount int             `json:"occurrenceCount"`
	FirstSeenAt     int64           `json:"firstSeenAt"`
	LastSeenAt      int64           `json:"lastSeenAt"`
	ResolvedAt      int64           `json:"resolvedAt,omitempty"`
}

// AlertDelivery tracks one outbound delivery attempt of an AlertEvent to an AlertChannel.
type AlertDelivery struct {
	ID           string `json:"id"`
	EventID      string `json:"eventId"`
	ChannelID    string `json:"channelId"`
	ChannelName  string `json:"channelName"`
	ChannelType  string `json:"channelType"`
	Status       string `json:"status"`
	Attempts     int    `json:"attempts"`
	MaxAttempts  int    `json:"maxAttempts"`
	NextRetryAt  int64  `json:"nextRetryAt,omitempty"`
	ResponseCode int    `json:"responseCode,omitempty"`
	ResponseBody string `json:"responseBody,omitempty"`
	ErrorMessage string `json:"errorMessage,omitempty"`
	CreatedAt    int64  `json:"createdAt"`
	UpdatedAt    int64  `json:"updatedAt"`
	SentAt       int64  `json:"sentAt,omitempty"`
}

// User represents a platform account with RBAC role and profile metadata.
type User struct {
	ID                 string `json:"id"`
	Username           string `json:"username"`
	PasswordHash       string `json:"-"`
	Role               string `json:"role"` // admin | user | guest
	DisplayName        string `json:"displayName,omitempty"`
	Email              string `json:"email,omitempty"`
	Remark             string `json:"remark,omitempty"`
	Enabled            bool   `json:"enabled"`
	AuthVersion        int    `json:"-"`
	MustChangePassword bool   `json:"mustChangePassword"`
	CreatedAt          int64  `json:"createdAt"`
	UpdatedAt          int64  `json:"updatedAt"`
	LastLoginAt        int64  `json:"lastLoginAt,omitempty"`
	PasswordChangedAt  int64  `json:"passwordChangedAt,omitempty"`
}

// SourceGrant assigns a user OPERATE permission on a specific datasource.
type SourceGrant struct {
	UserID     string `json:"userId"`
	SourceID   string `json:"sourceId"`
	Permission string `json:"permission"` // OPERATE
	GrantedBy  string `json:"grantedBy,omitempty"`
	CreatedAt  int64  `json:"createdAt"`
}

// AuditEvent captures security-relevant and mutating platform operations.
type AuditEvent struct {
	ID           string          `json:"id"`
	Actor        string          `json:"actor"`
	ActorRole    string          `json:"actorRole,omitempty"`
	Action       string          `json:"action"`
	ResourceType string          `json:"resourceType,omitempty"`
	ResourceID   string          `json:"resourceId,omitempty"`
	SourceID     string          `json:"sourceId,omitempty"`
	Outcome      string          `json:"outcome"`
	IP           string          `json:"ip,omitempty"`
	Detail       json.RawMessage `json:"detail,omitempty"`
	CreatedAt    int64           `json:"createdAt"`
}

// AuditFilter narrows AuditEvent queries.
type AuditFilter struct {
	Actor        string
	Action       string
	ResourceType string
	Outcome      string
	SinceMs      int64
	Limit        int
}

// M3Store groups the observability, alerting, RBAC, and audit persistence methods.
type M3Store interface {
	// Failure Facts & Error Center
	CreateFailureFact(ctx context.Context, fact *FailureFact) error
	GetFailureFact(ctx context.Context, id string) (*FailureFact, error)
	ListFailureFacts(ctx context.Context, filter FailureFilter) ([]FailureFact, error)
	CountFailureFacts(ctx context.Context, filter FailureFilter) (int, error)
	AggregateFailureFacts(ctx context.Context, filter FailureFilter) ([]FailureAggregate, error)
	CleanupFailureFacts(ctx context.Context, filter FailureCleanupFilter, dryRun bool) (matched, deleted int64, err error)

	// Alert Channels, Rules, Silences, Events & Deliveries
	ListAlertChannels(ctx context.Context) ([]AlertChannel, error)
	GetAlertChannel(ctx context.Context, id string) (*AlertChannel, error)
	CreateAlertChannel(ctx context.Context, ch *AlertChannel) error
	UpdateAlertChannel(ctx context.Context, ch *AlertChannel) error
	DeleteAlertChannel(ctx context.Context, id string) error

	ListAlertRules(ctx context.Context) ([]AlertRule, error)
	GetAlertRule(ctx context.Context, id string) (*AlertRule, error)
	CreateAlertRule(ctx context.Context, rule *AlertRule) error
	UpdateAlertRule(ctx context.Context, rule *AlertRule) error
	DeleteAlertRule(ctx context.Context, id string) error

	ListAlertSilences(ctx context.Context, activeAtMs int64) ([]AlertSilence, error)
	CreateAlertSilence(ctx context.Context, sil *AlertSilence) error
	DeleteAlertSilence(ctx context.Context, id string) error

	GetOpenAlertEventByKey(ctx context.Context, eventKey string) (*AlertEvent, error)
	GetAlertEvent(ctx context.Context, id string) (*AlertEvent, error)
	CreateAlertEvent(ctx context.Context, ev *AlertEvent) error
	UpdateAlertEvent(ctx context.Context, ev *AlertEvent) error
	ListAlertEvents(ctx context.Context, status, eventType string, limit int) ([]AlertEvent, error)
	ListAlertEventsPage(ctx context.Context, status, eventType string, page, pageSize int) ([]AlertEvent, int64, error)

	CreateAlertDelivery(ctx context.Context, d *AlertDelivery) error
	UpdateAlertDelivery(ctx context.Context, d *AlertDelivery) error
	GetAlertDelivery(ctx context.Context, id string) (*AlertDelivery, error)
	ListAlertDeliveries(ctx context.Context, eventID, status string, limit int) ([]AlertDelivery, error)
	ListAlertDeliveriesPage(ctx context.Context, eventID, status string, page, pageSize int) ([]AlertDelivery, int64, error)
	ListDueAlertDeliveries(ctx context.Context, nowMs int64, limit int) ([]AlertDelivery, error)

	// Users, Source Grants & Audit
	CountUsers(ctx context.Context) (int64, error)
	ListUsers(ctx context.Context) ([]User, error)
	GetUser(ctx context.Context, id string) (*User, error)
	GetUserByUsername(ctx context.Context, username string) (*User, error)
	CreateUser(ctx context.Context, u *User) error
	UpdateUser(ctx context.Context, u *User) error
	MarkUserLastLogin(ctx context.Context, id string, lastLoginAtMs int64) error
	SetUserMustChangePassword(ctx context.Context, id string, required bool, updatedAtMs int64) error
	RotateUserPassword(ctx context.Context, id, passwordHash string, changedAtMs int64, mustChange bool) (int, error)
	BumpUserAuthVersion(ctx context.Context, id string) (int, error)
	DeleteUser(ctx context.Context, id string) error

	RevokeToken(ctx context.Context, jti string, expiresAtSec, revokedAtMs int64) error
	ListActiveRevokedTokens(ctx context.Context, nowSec int64) (map[string]int64, error)
	CleanupExpiredRevokedTokens(ctx context.Context, nowSec int64) (int64, error)

	ListSourceGrants(ctx context.Context, userID string) ([]SourceGrant, error)
	ReplaceSourceGrants(ctx context.Context, userID string, sourceIDs []string, grantedBy string, nowMs int64) error
	HasSourceGrant(ctx context.Context, userID, sourceID, permission string) (bool, error)

	CreateAuditEvent(ctx context.Context, ev *AuditEvent) error
	ListAuditEvents(ctx context.Context, filter AuditFilter) ([]AuditEvent, error)
	ListAuditEventsPage(ctx context.Context, filter AuditFilter, page, pageSize int) ([]AuditEvent, int64, error)
}
