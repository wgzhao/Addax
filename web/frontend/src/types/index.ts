export type Role = 'admin' | 'user' | 'guest';

export interface ServerUser {
  id: string;
  username: string;
  role: Role;
  displayName?: string;
  email?: string;
  remark?: string;
  enabled: boolean;
  mustChangePassword?: boolean;
  createdAt: number;
  updatedAt: number;
  lastLoginAt?: number;
  passwordChangedAt?: number;
}

export interface LoginResponse {
  token: string;
  expiresAt: number;
  user: ServerUser;
  operateSources: string[];
  mustChangePassword?: boolean;
}

export interface AuthMeResponse {
  authEnabled: boolean;
  authenticated: boolean;
  user?: ServerUser;
  operateSources?: string[];
  mustChangePassword?: boolean;
}

export interface ChangePasswordResponse {
  updated: boolean;
  token?: string;
  expiresAt?: number;
  mustChangePassword?: boolean;
  user?: ServerUser;
}

export interface HealthResponse {
  status: string;
  version: string;
  uptimeSec: number;
  workerCount: number;
  timestampUnix: number;
}

export interface ParamSpec {
  name: string;
  type: string;
  required?: boolean;
  default?: unknown;
  secret?: boolean;
  description?: string;
}

export interface PluginDescriptor {
  name: string;
  kind: 'reader' | 'writer' | string;
  family: string;
  capabilities?: string[];
  params?: ParamSpec[];
}

export interface WorkerInfo {
  workerId: string;
  hostname: string;
  version: string;
  os: string;
  arch: string;
  labels: Record<string, string>;
  maxSlots: number;
  effectiveSlots?: number;
  weight?: number;
  activeSlots: number;
  connectedAt: number;
  lastHeartbeat: number;
  memAllocMB: number;
}

export interface DataSource {
  id: string;
  name: string;
  plugin: string;
  kind: 'reader' | 'writer' | string;
  config: Record<string, any>;
  workerLabels?: Record<string, string>;
  description?: string;
  enabled: boolean;
  isDefault?: boolean;
  targetFamily?: 'HDFS' | 'RDBMS' | string;
  scheduleCron?: string;
  calendar?: string;
  maxConcurrency?: number;
  createdAt: number;
  updatedAt: number;
}

export interface DataSourcePayload {
  name: string;
  plugin: string;
  kind?: 'reader' | 'writer';
  config: Record<string, any>;
  workerLabels?: Record<string, string>;
  description?: string;
  enabled?: boolean;
  isDefault?: boolean;
  targetFamily?: string;
  scheduleCron?: string;
  calendar?: string;
  maxConcurrency?: number;
}

export interface TableBrief {
  schema?: string;
  name: string;
  type?: string;
  comment?: string;
  approxRowCount?: number;
}

export interface ColumnMetadata {
  name: string;
  rawType: string;
  canonicalType: string;
  nullable: boolean;
  primaryKey?: boolean;
  autoIncrement?: boolean;
  defaultValue?: string;
  length?: number;
  precision?: number;
  scale?: number;
  comment?: string;
}

export interface TableMetadata {
  schema?: string;
  name: string;
  type?: string;
  comment?: string;
  columns: ColumnMetadata[];
  partitions?: ColumnMetadata[];
  primaryKeys?: string[];
}

export interface CollectableTableView {
  name: string;
  type?: string;
  comment?: string;
  approxRowCount?: number;
  state: 'AVAILABLE' | 'RETIRED' | 'COLLECTED' | string;
  collectionId?: string;
  paused?: boolean;
  retiredAt?: number;
  retiredBy?: string;
}

export interface Collection {
  id: string;
  name: string;
  description?: string;
  sourceId: string;
  sourceSchema: string;
  sourceTable: string;
  targetId: string;
  targetSchema: string;
  targetTable: string;
  paused: boolean;
  retiredAt?: number;
  retiredBy?: string;
  writeMode?: string;
  schemaMode?: 'MANAGED' | 'EXTERNAL' | string;
  targetSchemaFingerprint?: string;
  splitPk?: string;
  filter?: string;
  parallelism?: number;
  scheduleCron?: string;
  calendar?: string;
  timeoutSec?: number;
  targetOptions?: Record<string, any>;
  readerOverrides?: Record<string, any>;
  writerOverrides?: Record<string, any>;
  workerLabels?: Record<string, string>;
  lastStatus?: string;
  lastExecId?: string;
  lastBizDate?: string;
  lastRunAt?: number;
  collectionStatus?: 'N' | 'W' | 'R' | 'Y' | 'E' | 'U' | string;
  retryCount?: number;
  maxRetries?: number;
  createdAt: number;
  updatedAt: number;
  sourceName?: string;
  sourcePlugin?: string;
  sourceEnabled: boolean;
  targetName?: string;
  targetPlugin?: string;
  targetFamily?: string;
  targetEnabled: boolean;
  lastDurationSec?: number | null;
  lastFinishedAt?: number;
}

export interface CollectionListParams {
  scope?: string;
  sourceId?: string;
  sourceIds?: string[];
  targetId?: string;
  targetIds?: string[];
  sourceEnabled?: 'ANY' | 'true' | 'false';
  targetEnabled?: 'ANY' | 'true' | 'false';
  targetDb?: string;
  status?: string;
  statuses?: string[];
  writeModes?: string[];
  schemaModes?: string[];
  durationFrom?: string;
  durationTo?: string;
  endFrom?: string;
  endTo?: string;
  createdFrom?: string;
  createdTo?: string;
  updatedFrom?: string;
  updatedTo?: string;
  q?: string;
  sortField?: string;
  sortOrder?: 'asc' | 'desc';
  page?: number;
  pageSize?: number;
}

export interface CollectionOption {
  id: string;
  name: string;
  sourceId: string;
  sourceName?: string;
  sourceSchema?: string;
  sourceTable: string;
  retiredAt?: number;
}

export interface CollectionOptionsResponse {
  options: CollectionOption[];
  hasMore: boolean;
}

export interface CollectionPageResponse {
  collections: Collection[];
  page: number;
  pageSize: number;
  total: number;
  totalPages: number;
}

export interface BatchItemOutcome {
  collectionId: string;
  name?: string;
  status: 'ok' | 'submitted' | 'skipped' | 'failed' | string;
  executionId?: string;
  error?: string;
}

export interface BatchRunResponse {
  total: number;
  submitted: number;
  skipped: number;
  failed: number;
  items: BatchItemOutcome[];
}

export interface BatchStatusResponse {
  total: number;
  updated: number;
  skipped: number;
}

export interface BatchPauseResponse {
  total: number;
  updated: number;
  skipped: number;
  items: BatchItemOutcome[];
}

export interface BatchRetireResponse {
  total: number;
  updated: number;
  skipped: number;
}

export interface BatchRestoreResponse {
  total: number;
  restored: number;
  skipped: number;
  failed: number;
  items: BatchItemOutcome[];
}

export interface BatchSchemaRefreshItem {
  collectionId: string;
  name?: string;
  status: 'refreshed' | 'changed' | 'skipped' | 'failed' | string;
  changes?: number;
  error?: string;
}

export interface BatchSchemaRefreshResponse {
  mode: 'need' | 'all' | string;
  total: number;
  refreshed: number;
  changed: number;
  failed: number;
  skipped: number;
  items: BatchSchemaRefreshItem[];
}

export interface CollectionPayload {
  name?: string;
  description?: string;
  sourceId?: string;
  sourceSchema?: string;
  sourceTable?: string;
  targetId?: string;
  targetSchema?: string;
  targetTable?: string;
  writeMode?: string;
  schemaMode?: 'MANAGED' | 'EXTERNAL' | string;
  splitPk?: string;
  filter?: string;
  parallelism?: number;
  scheduleCron?: string;
  calendar?: string;
  timeoutSec?: number;
  targetOptions?: Record<string, any>;
  readerOverrides?: Record<string, any>;
  writerOverrides?: Record<string, any>;
  workerLabels?: Record<string, string>;
}

export interface ColumnMapping {
  collectionId?: string;
  ordinalNo: number;
  sourceColumn: string;
  targetColumn: string;
  sourceType?: string;
  canonicalType?: string;
  targetType?: string;
  nullable: boolean;
  primaryKey?: boolean;
  length?: number;
  precision?: number;
  scale?: number;
  comment?: string;
  sourceActive: boolean;
  updatedAt?: number;
}

export interface PartitionBinding {
  collectionId?: string;
  ordinalNo: number;
  partitionName: string;
  partitionType?: string;
  valueType: 'BIZ_DATE' | 'NATURAL_DATE' | 'WORK_DATE' | 'TRADE_DATE' | 'CONSTANT' | string;
  constantValue?: string;
  dateFormat?: string;
  updatedAt?: number;
}

export interface SchemaChange {
  id: string;
  collectionId: string;
  sourceSchema?: string;
  sourceTable: string;
  columnName: string;
  changeType: 'ADDED' | 'REMOVED' | 'TYPE_CHANGED' | 'COMMENT_CHANGED' | string;
  oldSourceType?: string;
  newSourceType?: string;
  oldComment?: string;
  newComment?: string;
  detectedAt: number;
}

export interface ContractFinding {
  severity: 'ERROR' | 'WARNING' | string;
  code: string;
  column?: string;
  expected?: string;
  actual?: string;
  message: string;
}

export interface TargetContractReport {
  status: 'READY' | 'WARNING' | 'ERROR' | string;
  schemaMode: string;
  targetFamily?: string;
  dialect?: string;
  checkedAt: number;
  fingerprint: string;
  targetExists: boolean;
  targetTable?: TableMetadata;
  findings: ContractFinding[];
}

export interface DDLPlan {
  action: 'CREATE_TABLE' | 'ALTER_TABLE' | 'NO_CHANGE' | 'VALIDATE_EXTERNAL' | string;
  summary: string;
  statements: string[];
}

export interface SchemaPlanPreview {
  collectionId: string;
  schemaMode: string;
  sourceTable?: TableMetadata;
  mappings: ColumnMapping[];
  partitions: PartitionBinding[];
  contract: TargetContractReport;
  ddlPlan: DDLPlan;
}

export interface CollectionPlanItemRequest {
  sourceTable: string;
  targetTable?: string;
  name?: string;
  description?: string;
  writeMode?: string;
  schemaMode?: 'MANAGED' | 'EXTERNAL' | string;
  splitPk?: string;
  filter?: string;
  parallelism?: number;
  scheduleCron?: string;
  calendar?: string;
  timeoutSec?: number;
  targetOptions?: Record<string, any>;
  readerOverrides?: Record<string, any>;
  writerOverrides?: Record<string, any>;
  workerLabels?: Record<string, string>;
  columnMappings?: ColumnMapping[];
  partitions?: PartitionBinding[];
  targetSchemaFingerprint?: string;
}

export interface CollectionPlanRequest {
  sourceId: string;
  sourceSchema?: string;
  targetId: string;
  targetSchema?: string;
  writeMode?: string;
  schemaMode?: 'MANAGED' | 'EXTERNAL' | string;
  parallelism?: number;
  scheduleCron?: string;
  calendar?: string;
  timeoutSec?: number;
  targetOptions?: Record<string, any>;
  readerOverrides?: Record<string, any>;
  writerOverrides?: Record<string, any>;
  workerLabels?: Record<string, string>;
  partitions?: PartitionBinding[];
  items: CollectionPlanItemRequest[];
}

export interface CollectionPlanPreviewItem {
  sourceTable: string;
  targetTable: string;
  name: string;
  schemaMode: 'MANAGED' | 'EXTERNAL' | string;
  writeMode: string;
  status: 'READY' | 'WARNING' | 'ERROR';
  canCommit: boolean;
  existingCollectionId?: string;
  conflictCollectionId?: string;
  targetExists: boolean;
  targetSchemaFingerprint?: string;
  sourceTableMeta?: TableMetadata;
  targetTableMeta?: TableMetadata;
  mappings?: ColumnMapping[];
  partitions?: PartitionBinding[];
  ddlPlan?: DDLPlan;
  findings: ContractFinding[];
}

export interface CollectionPlanPreviewResponse {
  sourceId: string;
  sourceSchema?: string;
  targetId: string;
  targetSchema?: string;
  targetFamily?: string;
  targetDialect?: string;
  total: number;
  readyCount: number;
  warningCount: number;
  errorCount: number;
  canCommitCount: number;
  items: CollectionPlanPreviewItem[];
}

export interface CollectionPlanCommitItem {
  sourceTable: string;
  targetTable: string;
  name?: string;
  schemaMode?: string;
  status: 'CREATED' | 'FAILED';
  collectionId?: string;
  collectionStatus?: string;
  ddlExecuted?: boolean;
  targetSchemaFingerprint?: string;
  error?: string;
  findings?: ContractFinding[];
}

export interface CollectionPlanCommitResponse {
  sourceId: string;
  sourceSchema?: string;
  targetId: string;
  targetSchema?: string;
  total: number;
  createdCount: number;
  failedCount: number;
  items: CollectionPlanCommitItem[];
}

export interface JobPreviewResponse {
  collectionId: string;
  bizDate: string;
  jobConfig: Record<string, any>;
  definitionSnapshot: Record<string, any>;
}

export interface AddaxJobViewResponse {
  kind: 'snapshot' | 'template';
  executionId?: string;
  bizDate?: string;
  job: Record<string, any>;
}

export interface Execution {
  id: string;
  jobId: string;
  jobName: string;
  collectionId?: string;
  sourceId?: string;
  triggerType?: string;
  bizDate?: string;
  fillbackBatchId?: string;
  status: string;
  workerId?: string;
  jobDigest?: string;
  hasJobSnapshot?: boolean;
  exitCode: number;
  errorMessage?: string;
  totalRows: number;
  failedRows: number;
  totalBytes: number;
  splitsDone: number;
  splitsTotal: number;
  rowsPerSec: number;
  mbPerSec: number;
  lastLogSeq: number;
  nextAttemptAt?: number;
  retryAttempt?: number;
  createdAt: number;
  startedAt?: number;
  finishedAt?: number;
}

export interface PageEnvelope {
  page: number;
  pageSize: number;
  total: number;
  totalPages: number;
}

export interface ExecutionPageResponse extends PageEnvelope {
  executions: Execution[];
}

export interface FillbackPageResponse extends PageEnvelope {
  batches: FillbackBatch[];
}

export interface SchemaChangePageResponse extends PageEnvelope {
  changes: SchemaChange[];
}

export interface AuditEventPageResponse extends PageEnvelope {
  auditEvents: AuditEvent[];
}

export interface AlertEventPageResponse extends PageEnvelope {
  events: AlertEvent[];
}

export interface AlertDeliveryPageResponse extends PageEnvelope {
  deliveries: AlertDelivery[];
}

export interface ExecutionJobSnapshotResponse {
  executionId: string;
  collectionId?: string;
  jobId: string;
  bizDate?: string;
  jobDigest?: string;
  jobSnapshot: Record<string, any>;
}

export interface LogEntry {
  executionId: string;
  seq: number;
  stream: string;
  data: string;
  timestamp: number;
}

export interface FillbackRequest {
  collectionIds: string[];
  dates?: string[];
  startDate?: string;
  endDate?: string;
}

export interface FillbackBatch {
  id: string;
  submitter?: string;
  dates: string[];
  collectionIds: string[];
  totalItems: number;
  skippedCount: number;
  createdAt: number;
}

export interface FillbackCounts {
  total: number;
  pending: number;
  running: number;
  succeeded: number;
  failed: number;
  cancelled: number;
  skipped: number;
}

export interface FillbackItem {
  id: string;
  batchId: string;
  collectionId: string;
  collectionName?: string;
  bizDate: string;
  status: string;
  executionId?: string;
  skipReason?: string;
  errorMessage?: string;
  createdAt: number;
  startedAt?: number;
  finishedAt?: number;
}

export interface FillbackDetail {
  batch: FillbackBatch;
  state: string;
  counts: FillbackCounts;
  items: FillbackItem[];
}

export interface DayCutCalendarStatus {
  businessDate: string;
  maxCoveredDate?: string;
  coverageWarning?: string;
}

export interface DayCutTableResult {
  collectionId: string;
  collectionName: string;
  calendar: string;
  bizDate: string;
  status: string;
  changes?: number;
  contractOk: boolean;
  contractErrors?: number;
  error?: string;
}

export interface DayCutRun {
  id: string;
  bizDate: string;
  triggerType: string;
  status: string;
  stage?: string;
  tablesTotal: number;
  tablesRefreshed: number;
  tablesChanged: number;
  tablesSkipped: number;
  tablesFailed: number;
  contractErrors: number;
  errorMessage?: string;
  details?: DayCutTableResult[];
  startedAt: number;
  finishedAt?: number;
}

export interface DayCutStatus {
  switchTime: string;
  timezone: string;
  localNow: string;
  periodDate: string;
  globalBizDate: string;
  calendars: {
    NATURAL_DAY?: DayCutCalendarStatus;
    WORK_DAY?: DayCutCalendarStatus;
    TRADE_DAY?: DayCutCalendarStatus;
  };
  latestRun?: DayCutRun | null;
}

export interface SysDict {
  code: number;
  name: string;
  remark?: string;
  updatedAt: number;
}

export interface SysItem {
  dictCode: number;
  itemKey: string;
  itemValue: string;
  remark?: string;
  updatedAt: number;
}

export interface SettingsResponse {
  settings: Record<string, string>;
  items: SysItem[];
}

export interface CalendarDatesResponse {
  calendar: string;
  dictCode: number;
  dates: string[];
  maxCoveredDate?: string;
  coverageWarning?: string;
}

export interface TradeCalendarRefreshResult {
  year: number;
  source: 'SSE' | 'FALLBACK' | string;
  tradingDays: number;
  added: number;
  removed: number;
  removedDates: string[];
  warning?: string;
}

export interface TypeMapping {
  sourceType: string;
  targetType: string;
  remark?: string;
}

// --- M3: Failure Facts, Alerting, RBAC & Audit ---

export interface FailureFact {
  id: string;
  executionId?: string;
  collectionId?: string;
  sourceId?: string;
  sourceName?: string;
  collectionName?: string;
  bizDate?: string;
  stage: string;
  category: string;
  exitCode?: number;
  exitCodeName?: string;
  fingerprint: string;
  summary: string;
  detail?: string;
  logRef?: string;
  createdAt: number;
}

export interface FailureAggregate {
  fingerprint: string;
  stage: string;
  category: string;
  sampleSummary: string;
  count: number;
  affectedCollections: number;
  firstSeenAt: number;
  lastSeenAt: number;
  latestFactId: string;
}

export interface CleanupResult {
  matched: number;
  deleted: number;
  dryRun: boolean;
  before: string;
  cutoffMs: number;
}

export interface LogCleanupRequest {
  before: string;
  dryRun?: boolean;
}

export interface FailureCleanupRequest {
  before: string;
  collectionId?: string;
  sourceId?: string;
  stage?: string;
  dryRun?: boolean;
}

export type AlertChannelType = 'WECOM' | 'DINGTALK' | 'FEISHU' | 'SMTP' | 'WEBHOOK';

export interface AlertChannel {
  id: string;
  name: string;
  channelType: AlertChannelType;
  config: Record<string, any>;
  enabled: boolean;
  testPassed: boolean;
  lastTestedAt?: number;
  lastTestError?: string;
  description?: string;
  createdAt: number;
  updatedAt: number;
}

export interface AlertRule {
  id: string;
  name: string;
  eventType: string;
  scopeType: 'GLOBAL' | 'SOURCE' | 'COLLECTION' | string;
  scopeId?: string;
  channelIds: string[];
  enabled: boolean;
  description?: string;
  createdAt: number;
  updatedAt: number;
}

export interface AlertSilence {
  id: string;
  name: string;
  eventType: string;
  scopeType: 'GLOBAL' | 'SOURCE' | 'COLLECTION' | string;
  scopeId?: string;
  startsAt: number;
  endsAt: number;
  reason?: string;
  createdBy?: string;
  createdAt: number;
}

export interface AlertEvent {
  id: string;
  eventKey: string;
  eventType: string;
  severity: string;
  status: string;
  sourceId?: string;
  collectionId?: string;
  executionId?: string;
  title: string;
  message: string;
  payload?: Record<string, any>;
  occurrenceCount: number;
  firstSeenAt: number;
  lastSeenAt: number;
  resolvedAt?: number;
}

export interface AlertDelivery {
  id: string;
  eventId: string;
  channelId: string;
  channelName: string;
  channelType: string;
  status: string;
  attempts: number;
  maxAttempts: number;
  nextRetryAt?: number;
  responseCode?: number;
  responseBody?: string;
  errorMessage?: string;
  createdAt: number;
  updatedAt: number;
  sentAt?: number;
}

export interface SourceGrant {
  userId: string;
  sourceId: string;
  permission: string;
  grantedBy?: string;
  createdAt: number;
}

export interface AuditEvent {
  id: string;
  actor: string;
  actorRole?: string;
  action: string;
  resourceType?: string;
  resourceId?: string;
  sourceId?: string;
  outcome: string;
  ip?: string;
  detail?: Record<string, any>;
  createdAt: number;
}

export interface DashboardDayPoint {
  date: string;
  total: number;
  succeeded: number;
  failed: number;
  rows: number;
  bytes?: number;
}

export interface DashboardSourceRatio {
  sourceId: string;
  sourceName: string;
  calendar?: string;
  dueToday?: boolean;
  total: number;
  done: number;
  failed: number;
  running: number;
  pending: number;
  offDay?: number;
  offDayFailed?: number;
  offDayRunning?: number;
  completionRate: number;
}

export interface DashboardSummary {
  generatedAt: number;
  version: string;
  uptimeSec: number;
  authEnabled: boolean;
  windowDays?: number;
  datasources: {
    readers: number;
    writers: number;
    disabled: number;
  };
  collections: {
    total?: number;
    active: number;
    eligible?: number;
    paused: number;
    sourceDisabled?: number;
    offDay?: number;
    offDayFailed?: number;
    offDayRunning?: number;
    calendarExpired?: number;
    retired: number;
    completionRate?: number;
    byStatus: Record<string, number>;
  };
  workers: {
    online: number;
    totalSlots: number;
    activeSlots: number;
  };
  alerts: {
    open: number;
  };
  dayCut: {
    switchTime: string;
    timezone: string;
    periodDate: string;
    globalBizDate: string;
    calendarWarnings?: string[];
  };
  executions7d: {
    total: number;
    succeeded: number;
    failed: number;
    running: number;
    cancelled: number;
    successRate: number;
    totalRows: number;
    totalBytes: number;
    trend: DashboardDayPoint[];
  };
  cumulative?: {
    totalBytes: number;
    totalRows: number;
    totalDays: number;
    totalRuns: number;
  };
  sourceRatios?: DashboardSourceRatio[];
  topFailures: FailureAggregate[];
  recentExecutions: Execution[];
}

export interface DashboardSourceContribution {
  sourceId: string;
  sourceName: string;
  bytes: number;
  rows: number;
  executions: number;
  sharePct: number;
}

export interface DashboardFailTable {
  collectionId: string;
  collectionName: string;
  sourceName: string;
  failCount: number;
  lastFailedAt: number;
}

export interface DashboardErrorRatePoint {
  date: string;
  totalRows: number;
  failedRows: number;
  errorRatePct: number;
}

export interface DashboardHourlyPulse {
  hour: string;
  succeeded: number;
  failed: number;
  running: number;
  total: number;
}

export interface DashboardDurationStats {
  sampleCount: number;
  avgSec: number;
  p50Sec: number;
  p95Sec: number;
  maxSec: number;
}

export interface DashboardHistogramBucket {
  label: string;
  count: number;
}

export interface DashboardSlowTable {
  collectionId: string;
  collectionName: string;
  sourceName: string;
  avgSec: number;
  maxSec: number;
  avgRows: number;
  runs: number;
}

export interface DashboardAnalytics {
  generatedAt: number;
  days: number;
  sourceContribution: DashboardSourceContribution[];
  topFailTables: DashboardFailTable[];
  errorRateTrend: DashboardErrorRatePoint[];
  hourlyPulse24h: DashboardHourlyPulse[];
  durationStats: DashboardDurationStats;
  durationHistogram: DashboardHistogramBucket[];
  slowTopTables: DashboardSlowTable[];
}

export type InsightAnomalyType =
  | 'missingCollect'
  | 'emptyCollect'
  | 'noChange'
  | 'lowChange'
  | 'highChange'
  | 'timeChange';

export interface InsightThresholds {
  lowChangeRatePct: number;
  highChangeRatePct: number;
  timeChangeRatePct: number;
  minDays: number;
  lookbackDays: number;
}

export interface InsightSummary {
  monitoredTables: number;
  observedTables: number;
  anomalyTables: number;
  ackedCount: number;
  byType: Record<string, number>;
}

export interface InsightItem {
  collectionId: string;
  collectionName: string;
  sourceId: string;
  sourceName: string;
  sourceSchema?: string;
  sourceTable: string;
  targetId: string;
  targetName: string;
  targetSchema?: string;
  targetTable: string;
  calendar: string;
  writeMode?: string;
  collectionStatus?: string;
  types: InsightAnomalyType[];
  severity: number;
  staticDays?: number;
  lastSuccessBizDate?: string;
  startDate?: string;
  endDate?: string;
  dayCount?: number;
  zeroDays?: number;
  minRows?: number;
  maxRows?: number;
  changeRatePct?: number;
  minSecs?: number;
  maxSecs?: number;
  timeChangeRatePct?: number;
  expectedDays?: number;
  actualDays?: number;
  missingDays?: number;
  firstMissingDate?: string;
  lastMissingDate?: string;
  missingDates?: string[];
}

export interface InsightQueryParams {
  days?: number;
  from?: string;
  to?: string;
  sourceId?: string;
  targetId?: string;
  calendar?: string;
  types?: string;
  keyword?: string;
  minStaticDays?: number;
  sortBy?: string;
  sortDir?: 'asc' | 'desc';
  page?: number;
  pageSize?: number;
}

export interface InsightResponse {
  bizDate: string;
  from: string;
  to: string;
  days: number;
  thresholds: InsightThresholds;
  calendarWarnings?: string[];
  summary: InsightSummary;
  items: InsightItem[];
  page: number;
  pageSize: number;
  total: number;
}

export interface InsightAckItem {
  collectionId: string;
  collectionName?: string;
  sourceId?: string;
  sourceName?: string;
  sourceTable?: string;
  targetTable?: string;
  anomalyType: InsightAnomalyType;
  reason?: string;
  expiresOn: string;
  createdBy?: string;
  createdAt: number;
  expired: boolean;
}
