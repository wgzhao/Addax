import { api, API_BASE } from '@/lib/api';
import type {
  AddaxJobViewResponse,
  AlertChannel,
  AlertDelivery,
  AlertDeliveryPageResponse,
  AlertEvent,
  AlertEventPageResponse,
  AlertRule,
  AlertSilence,
  AuditEvent,
  AuditEventPageResponse,
  AuthMeResponse,
  BatchPauseResponse,
  BatchRestoreResponse,
  BatchRetireResponse,
  BatchRunResponse,
  BatchSchemaRefreshResponse,
  BatchStatusResponse,
  CalendarDatesResponse,
  ChangePasswordResponse,
  CleanupResult,
  CollectableTableView,
  Collection,
  CollectionListParams,
  CollectionOptionsResponse,
  CollectionPageResponse,
  CollectionPayload,
  CollectionPlanCommitResponse,
  CollectionPlanPreviewResponse,
  CollectionPlanRequest,
  ColumnMapping,
  DashboardAnalytics,
  DashboardSummary,
  DataSource,
  DataSourcePayload,
  DayCutRun,
  DayCutStatus,
  DDLPlan,
  Execution,
  ExecutionJobSnapshotResponse,
  ExecutionPageResponse,
  FailureAggregate,
  FailureCleanupRequest,
  FailureFact,
  FillbackBatch,
  FillbackDetail,
  FillbackPageResponse,
  FillbackRequest,
  HealthResponse,
  InsightAckItem,
  InsightAnomalyType,
  InsightQueryParams,
  InsightResponse,
  JobPreviewResponse,
  LogCleanupRequest,
  LogEntry,
  LoginResponse,
  PartitionBinding,
  PluginDescriptor,
  SchemaChange,
  SchemaChangePageResponse,
  SchemaPlanPreview,
  ServerUser,
  SettingsResponse,
  SourceGrant,
  SysDict,
  SysItem,
  TableMetadata,
  TargetContractReport,
  TradeCalendarRefreshResult,
  TypeMapping,
  WorkerInfo,
} from '@/types';

export const authService = {
  login: (username: string, password: string) =>
    api.post<LoginResponse>('/auth/login', { username, password }),
  logout: () => api.post<{ loggedOut: boolean }>('/auth/logout'),
  me: () => api.get<AuthMeResponse>('/auth/me'),
  updateProfile: (payload: { displayName?: string; email?: string; remark?: string }) =>
    api.put<ServerUser>('/auth/profile', payload),
  changePassword: (oldPassword: string, newPassword: string) =>
    api.post<ChangePasswordResponse>('/auth/change-password', { oldPassword, newPassword }),
};

export const systemService = {
  health: () => api.get<HealthResponse>('/health'),
  dashboardSummary: (days = 7) => api.get<DashboardSummary>('/dashboard/summary', { days }),
  dashboardAnalytics: (days = 30) => api.get<DashboardAnalytics>('/dashboard/analytics', { days }),
  workers: async () => (await api.get<{ workers?: WorkerInfo[] }>('/workers')).workers || [],
  plugins: async () => (await api.get<{ plugins?: PluginDescriptor[] }>('/plugins')).plugins || [],
};

export const dataSourceService = {
  listAll: async () => (await api.get<{ datasources?: DataSource[] }>('/datasources')).datasources || [],
  get: (id: string) => api.get<DataSource>(`/datasources/${encodeURIComponent(id)}`),
  create: (payload: DataSourcePayload) => api.post<DataSource>('/datasources', payload),
  update: (id: string, payload: Partial<DataSourcePayload>) =>
    api.put<DataSource>(`/datasources/${encodeURIComponent(id)}`, payload),
  remove: (id: string) => api.delete<{ deleted: boolean }>(`/datasources/${encodeURIComponent(id)}`),
  enable: (id: string) => api.post<DataSource>(`/datasources/${encodeURIComponent(id)}/enable`),
  disable: (id: string) => api.post<DataSource>(`/datasources/${encodeURIComponent(id)}/disable`),
  collectableTables: async (
    id: string,
    payload: { schema?: string; targetId?: string; targetSchema?: string } = {}
  ) =>
    (
      await api.post<{ tables?: CollectableTableView[] }>(
        `/datasources/${encodeURIComponent(id)}/collectable-tables`,
        payload,
        { timeoutMs: 60000 }
      )
    ).tables || [],
  recentTargetSchemas: async (sourceId: string, targetId?: string, limit = 10) =>
    (
      await api.get<{ schemas?: string[] }>(
        `/datasources/${encodeURIComponent(sourceId)}/recent-target-schemas`,
        { targetId: targetId || undefined, limit }
      )
    ).schemas || [],
  testConnection: (payload: {
    datasourceId?: string;
    plugin?: string;
    param?: Record<string, any>;
    workerLabels?: Record<string, string>;
  }) => api.post<{ plugin: string; ok: boolean }>('/inspect/test-conn', payload, { timeoutMs: 45000 }),
  listSchemas: async (payload: { datasourceId: string }) =>
    (await api.post<{ schemas?: string[] }>('/inspect/schemas', payload, { timeoutMs: 45000 })).schemas || [],
};

function buildCollectionQuery(params: CollectionListParams = {}): Record<string, string | undefined> {
  return {
    scope: params.scope,
    sourceId: params.sourceId,
    sourceIds: params.sourceIds?.length ? params.sourceIds.join(',') : undefined,
    targetId: params.targetId,
    targetIds: params.targetIds?.length ? params.targetIds.join(',') : undefined,
    sourceEnabled: params.sourceEnabled && params.sourceEnabled !== 'ANY' ? params.sourceEnabled : undefined,
    targetEnabled: params.targetEnabled && params.targetEnabled !== 'ANY' ? params.targetEnabled : undefined,
    targetDb: params.targetDb || undefined,
    status: params.status || undefined,
    statuses: params.statuses?.length ? params.statuses.join(',') : undefined,
    writeModes: params.writeModes?.length ? params.writeModes.join(',') : undefined,
    schemaModes: params.schemaModes?.length ? params.schemaModes.join(',') : undefined,
    durationFrom: params.durationFrom || undefined,
    durationTo: params.durationTo || undefined,
    endFrom: params.endFrom || undefined,
    endTo: params.endTo || undefined,
    createdFrom: params.createdFrom || undefined,
    createdTo: params.createdTo || undefined,
    updatedFrom: params.updatedFrom || undefined,
    updatedTo: params.updatedTo || undefined,
    q: params.q || undefined,
    sortField: params.sortField || undefined,
    sortOrder: params.sortOrder || undefined,
    page: params.page !== undefined ? String(params.page) : undefined,
    pageSize: params.pageSize !== undefined ? String(params.pageSize) : undefined,
  };
}

export const collectionService = {
  list: async (params: CollectionListParams = {}) =>
    (await api.get<{ collections?: Collection[] }>('/collections', buildCollectionQuery(params))).collections || [],
  listPage: async (params: CollectionListParams = {}): Promise<CollectionPageResponse> => {
    const res = await api.get<Partial<CollectionPageResponse>>('/collections', buildCollectionQuery(params));
    const collections = res.collections || [];
    const total = res.total ?? collections.length;
    const pageSize = res.pageSize ?? (params.pageSize || 20);
    return {
      collections,
      page: res.page ?? (params.page || 0),
      pageSize,
      total,
      totalPages: res.totalPages ?? (pageSize > 0 ? Math.ceil(total / pageSize) : 0),
    };
  },
  listOptions: async (
    params: {
      scope?: 'active' | 'all' | 'retired';
      sourceId?: string;
      q?: string;
      limit?: number;
    } = {},
    opts?: { signal?: AbortSignal }
  ): Promise<CollectionOptionsResponse> => {
    const res = await api.get<Partial<CollectionOptionsResponse>>(
      '/collections/options',
      {
        scope: params.scope,
        sourceId: params.sourceId || undefined,
        q: params.q || undefined,
        limit: params.limit,
      },
      opts
    );
    return {
      options: res.options || [],
      hasMore: Boolean(res.hasMore),
    };
  },
  get: (id: string) => api.get<Collection>(`/collections/${encodeURIComponent(id)}`),
  create: (payload: CollectionPayload) => api.post<Collection>('/collections', payload),
  update: (id: string, payload: CollectionPayload) =>
    api.put<Collection>(`/collections/${encodeURIComponent(id)}`, payload),
  pause: (id: string) => api.post<Collection>(`/collections/${encodeURIComponent(id)}/pause`),
  resume: (id: string) => api.post<Collection>(`/collections/${encodeURIComponent(id)}/resume`),
  retire: (id: string) => api.post<Collection>(`/collections/${encodeURIComponent(id)}/retire`, {}),
  restore: (id: string) => api.post<Collection>(`/collections/${encodeURIComponent(id)}/restore`),
  batchRun: (collectionIds: string[], bizDate?: string) =>
    api.post<BatchRunResponse>('/collections/batch-run', { collectionIds, bizDate: bizDate || '' }),
  batchUpdateStatus: (payload: { collectionIds: string[]; status?: string; retryCount?: number }) =>
    api.post<BatchStatusResponse>('/collections/batch-status', payload),
  batchSetPaused: (collectionIds: string[], paused: boolean) =>
    api.post<BatchPauseResponse>('/collections/batch-pause', { collectionIds, paused }),
  batchRetire: (collectionIds: string[]) =>
    api.post<BatchRetireResponse>('/collections/batch-retire', { collectionIds }),
  batchRestore: (collectionIds: string[]) =>
    api.post<BatchRestoreResponse>('/collections/batch-restore', { collectionIds }),
  batchRefreshSchema: (payload: { mode: 'need' | 'all'; collectionIds?: string[] }) =>
    api.post<BatchSchemaRefreshResponse>('/collections/schema/refresh-batch', payload, { timeoutMs: 180000 }),
  previewJob: (id: string, bizDate?: string) =>
    api.get<JobPreviewResponse>(`/collections/${encodeURIComponent(id)}/job-preview`, { bizDate }),
  addaxJob: (id: string) =>
    api.get<AddaxJobViewResponse>(`/collections/${encodeURIComponent(id)}/addax-job`),
  addColumn: async (
    id: string,
    payload: { sourceName: string; sourceType: string; targetName?: string; comment?: string }
  ) =>
    (
      await api.post<{ mappings?: ColumnMapping[] }>(
        `/collections/${encodeURIComponent(id)}/columns`,
        payload
      )
    ).mappings || [],
  run: (id: string, bizDate?: string) =>
    api.post<Execution>(
      `/collections/${encodeURIComponent(id)}/run`,
      { bizDate: bizDate || '' },
      { timeoutMs: 60000 }
    ),
  executions: async (id: string, limit = 50) =>
    (await api.get<{ executions?: Execution[] }>(`/collections/${encodeURIComponent(id)}/executions`, { limit }))
      .executions || [],
  executionsPage: async (
    id: string,
    params: { page?: number; pageSize?: number; status?: string; hasLogs?: boolean } = {}
  ): Promise<ExecutionPageResponse> => {
    const page = params.page ?? 0;
    const pageSize = params.pageSize ?? 20;
    const res = await api.get<Partial<ExecutionPageResponse>>(
      `/collections/${encodeURIComponent(id)}/executions`,
      {
        page,
        pageSize,
        status: params.status || undefined,
        hasLogs: params.hasLogs ? 'true' : undefined,
      }
    );
    const executions = res.executions || [];
    const total = res.total ?? executions.length;
    const resolvedPageSize = res.pageSize ?? pageSize;
    return {
      executions,
      page: res.page ?? page,
      pageSize: resolvedPageSize,
      total,
      totalPages: res.totalPages ?? (resolvedPageSize > 0 ? Math.ceil(total / resolvedPageSize) : 0),
    };
  },
  executionJob: (collectionId: string, executionId: string) =>
    api.get<ExecutionJobSnapshotResponse>(
      `/collections/${encodeURIComponent(collectionId)}/executions/${encodeURIComponent(executionId)}/job`
    ),
  listMappings: async (id: string) =>
    (await api.get<{ mappings?: ColumnMapping[] }>(`/collections/${encodeURIComponent(id)}/column-mappings`))
      .mappings || [],
  saveMappings: async (id: string, mappings: ColumnMapping[]) =>
    (
      await api.put<{ mappings?: ColumnMapping[] }>(
        `/collections/${encodeURIComponent(id)}/column-mappings`,
        { mappings }
      )
    ).mappings || [],
  listPartitions: async (id: string) =>
    (await api.get<{ bindings?: PartitionBinding[] }>(`/collections/${encodeURIComponent(id)}/partition-bindings`))
      .bindings || [],
  savePartitions: async (id: string, bindings: PartitionBinding[]) =>
    (
      await api.put<{ bindings?: PartitionBinding[] }>(
        `/collections/${encodeURIComponent(id)}/partition-bindings`,
        { bindings }
      )
    ).bindings || [],
  refreshSchema: (id: string) =>
    api.post<{
      collectionId: string;
      sourceTable: TableMetadata;
      mappings: ColumnMapping[];
      changes: SchemaChange[];
    }>(`/collections/${encodeURIComponent(id)}/schema/refresh`, {}, { timeoutMs: 60000 }),
  checkContract: (id: string) =>
    api.post<TargetContractReport>(
      `/collections/${encodeURIComponent(id)}/contract/check`,
      {},
      { timeoutMs: 60000 }
    ),
  previewSchemaPlan: (id: string) =>
    api.post<SchemaPlanPreview>(
      `/collections/${encodeURIComponent(id)}/schema-plan/preview`,
      {},
      { timeoutMs: 60000 }
    ),
  applySchemaPlan: (id: string) =>
    api.post<{ collectionId: string; ddlPlan: DDLPlan; contract: TargetContractReport }>(
      `/collections/${encodeURIComponent(id)}/schema-plan/apply`,
      {},
      { timeoutMs: 60000 }
    ),
  previewPlans: (payload: CollectionPlanRequest) =>
    api.post<CollectionPlanPreviewResponse>('/collections/plans/preview', payload, { timeoutMs: 120000 }),
  commitPlans: (payload: CollectionPlanRequest) =>
    api.post<CollectionPlanCommitResponse>('/collections/plans/commit', payload, { timeoutMs: 180000 }),
};

export const schemaChangeService = {
  list: async (params: { collectionId?: string; changeType?: string; limit?: number } = {}) =>
    (await api.get<{ changes?: SchemaChange[] }>('/schema-changes', params)).changes || [],
  listPage: async (
    params: { collectionId?: string; changeType?: string; page?: number; pageSize?: number } = {}
  ): Promise<SchemaChangePageResponse> => {
    const page = params.page ?? 0;
    const pageSize = params.pageSize ?? 20;
    const res = await api.get<Partial<SchemaChangePageResponse>>('/schema-changes', {
      collectionId: params.collectionId || undefined,
      changeType: params.changeType || undefined,
      page,
      pageSize,
    });
    const changes = res.changes || [];
    const total = res.total ?? changes.length;
    const resolvedPageSize = res.pageSize ?? pageSize;
    return {
      changes,
      page: res.page ?? page,
      pageSize: resolvedPageSize,
      total,
      totalPages: res.totalPages ?? (resolvedPageSize > 0 ? Math.ceil(total / resolvedPageSize) : 0),
    };
  },
};

export const taskService = {
  listExecutions: async (params: { collectionId?: string; jobId?: string; limit?: number } = {}) =>
    (await api.get<{ executions?: Execution[] }>('/executions', params)).executions || [],
  listExecutionsPage: async (
    params: {
      collectionId?: string;
      jobId?: string;
      status?: string;
      bizDate?: string;
      hasLogs?: boolean;
      page?: number;
      pageSize?: number;
    } = {}
  ): Promise<ExecutionPageResponse> => {
    const page = params.page ?? 0;
    const pageSize = params.pageSize ?? 20;
    const res = await api.get<Partial<ExecutionPageResponse>>('/executions', {
      collectionId: params.collectionId || undefined,
      jobId: params.jobId || undefined,
      status: params.status || undefined,
      bizDate: params.bizDate || undefined,
      hasLogs: params.hasLogs ? 'true' : undefined,
      page,
      pageSize,
    });
    const executions = res.executions || [];
    const total = res.total ?? executions.length;
    const resolvedPageSize = res.pageSize ?? pageSize;
    return {
      executions,
      page: res.page ?? page,
      pageSize: resolvedPageSize,
      total,
      totalPages: res.totalPages ?? (resolvedPageSize > 0 ? Math.ceil(total / resolvedPageSize) : 0),
    };
  },
  getExecution: (id: string) => api.get<Execution>(`/executions/${encodeURIComponent(id)}`),
  executionJob: (id: string) =>
    api.get<ExecutionJobSnapshotResponse>(`/executions/${encodeURIComponent(id)}/job`),
  cleanupLogs: (payload: LogCleanupRequest) =>
    api.post<CleanupResult>('/logs/cleanup', payload),
  cancelExecution: (id: string) => api.post<Execution>(`/executions/${encodeURIComponent(id)}/cancel`),
  rerunExecution: (id: string) => api.post<Execution>(`/executions/${encodeURIComponent(id)}/rerun`),
  buildStreamURL: (executionId: string, afterSeq = 0, token?: string | null) => {
    const params = new URLSearchParams();
    if (afterSeq > 0) params.set('afterSeq', String(afterSeq));
    if (token) params.set('token', token);
    const qs = params.toString();
    return `${API_BASE}/executions/${encodeURIComponent(executionId)}/stream${qs ? `?${qs}` : ''}`;
  },
  executionLogs: async (id: string, afterSeq = 0, limit = 1000) =>
    (
      await api.get<{ logs?: LogEntry[] }>(`/executions/${encodeURIComponent(id)}/logs`, {
        afterSeq: afterSeq || undefined,
        limit,
      })
    ).logs || [],
  submitFillback: (payload: FillbackRequest) => api.post<FillbackDetail>('/fillbacks', payload),
  listFillbacks: async (collectionId?: string, limit = 50) =>
    (await api.get<{ batches?: FillbackBatch[] }>('/fillbacks', { collectionId, limit })).batches || [],
  listFillbacksPage: async (
    params: { collectionId?: string; page?: number; pageSize?: number } = {}
  ): Promise<FillbackPageResponse> => {
    const page = params.page ?? 0;
    const pageSize = params.pageSize ?? 20;
    const res = await api.get<Partial<FillbackPageResponse>>('/fillbacks', {
      collectionId: params.collectionId || undefined,
      page,
      pageSize,
    });
    const batches = res.batches || [];
    const total = res.total ?? batches.length;
    const resolvedPageSize = res.pageSize ?? pageSize;
    return {
      batches,
      page: res.page ?? page,
      pageSize: resolvedPageSize,
      total,
      totalPages: res.totalPages ?? (resolvedPageSize > 0 ? Math.ceil(total / resolvedPageSize) : 0),
    };
  },
  getFillback: (id: string) => api.get<FillbackDetail>(`/fillbacks/${encodeURIComponent(id)}`),
  cancelFillback: (id: string) => api.post<FillbackDetail>(`/fillbacks/${encodeURIComponent(id)}/cancel`),
};

export const dayCutService = {
  status: () => api.get<DayCutStatus>('/day-cut/status'),
  runs: async (limit = 30) =>
    (await api.get<{ runs?: DayCutRun[] }>('/day-cut/runs', { limit })).runs || [],
  trigger: () => api.post<DayCutRun>('/day-cut/run', {}, { timeoutMs: 120_000 }),
};

export const settingsService = {
  get: () => api.get<SettingsResponse>('/settings'),
  update: (settings: Record<string, string>) => api.put<SettingsResponse>('/settings', { settings }),
  listDicts: async () => (await api.get<{ dicts?: SysDict[] }>('/dicts')).dicts || [],
  listDictItems: async (dictCode: number) =>
    (await api.get<{ items?: SysItem[] }>(`/dicts/${dictCode}/items`)).items || [],
  upsertDictItem: (dictCode: number, key: string, payload: { itemValue: string; remark?: string }) =>
    api.put<SysItem>(`/dicts/${dictCode}/items/${encodeURIComponent(key)}`, payload),
  deleteDictItem: (dictCode: number, key: string) =>
    api.delete<{ deleted: boolean }>(`/dicts/${dictCode}/items/${encodeURIComponent(key)}`),
};

export const calendarService = {
  listDates: (calendar: 'TRADE_DAY' | 'WORK_DAY', year?: number) =>
    api.get<CalendarDatesResponse>(`/calendars/${calendar}/dates`, year ? { year } : undefined),
  generate: (calendar: 'TRADE_DAY' | 'WORK_DAY', year: number, includeWeekend = false) =>
    api.post<{ calendar: string; year: number; added: number }>(`/calendars/${calendar}/generate`, {
      year,
      includeWeekend,
    }),
  addDate: (calendar: 'TRADE_DAY' | 'WORK_DAY', date: string, remark?: string) =>
    api.post<{ calendar: string; date: string; added: boolean }>(`/calendars/${calendar}/dates`, {
      date,
      remark: remark || '',
    }),
  deleteDate: (calendar: 'TRADE_DAY' | 'WORK_DAY', date: string) =>
    api.delete<{ calendar: string; date: string; deleted: boolean }>(
      `/calendars/${calendar}/dates/${encodeURIComponent(date)}`
    ),
  refreshTrade: (year: number) =>
    api.post<TradeCalendarRefreshResult>(`/calendars/TRADE_DAY/refresh-trade/${year}`, undefined, {
      timeoutMs: 30000,
    }),
};

export const typeMappingService = {
  list: async () => (await api.get<{ mappings?: TypeMapping[] }>('/type-mappings')).mappings || [],
  create: (payload: TypeMapping) => api.post<TypeMapping>('/type-mappings', payload),
  update: (sourceType: string, payload: { targetType: string; remark?: string }) =>
    api.put<TypeMapping>(`/type-mappings/${encodeURIComponent(sourceType)}`, payload),
  remove: (sourceType: string) =>
    api.delete<{ deleted: boolean }>(`/type-mappings/${encodeURIComponent(sourceType)}`),
};

export interface FailureQuery {
  sourceId?: string;
  collectionId?: string;
  stage?: string;
  category?: string;
  fingerprint?: string;
  q?: string;
  sinceMs?: number;
  untilMs?: number;
  limit?: number;
}

export const failureService = {
  list: async (params: FailureQuery = {}) =>
    (await api.get<{ failures?: FailureFact[] }>('/failures', params as Record<string, string | number | undefined>))
      .failures || [],
  aggregate: async (params: FailureQuery = {}) =>
    (
      await api.get<{ aggregates?: FailureAggregate[] }>(
        '/failures/aggregate',
        params as Record<string, string | number | undefined>
      )
    ).aggregates || [],
  listPage: async (params: FailureQuery & { page?: number; pageSize?: number }) => {
    const res = await api.get<{
      failures?: FailureFact[];
      total?: number;
      page?: number;
      pageSize?: number;
    }>('/failures', params as Record<string, string | number | undefined>);
    return {
      failures: res.failures || [],
      total: res.total ?? 0,
      page: res.page ?? 0,
      pageSize: res.pageSize ?? params.pageSize ?? 20,
    };
  },
  get: (id: string) => api.get<FailureFact>(`/failures/${encodeURIComponent(id)}`),
  cleanup: (payload: FailureCleanupRequest) =>
    api.post<CleanupResult>('/failures/cleanup', payload),
};

export const alertService = {
  listChannels: async () => (await api.get<{ channels?: AlertChannel[] }>('/alerts/channels')).channels || [],
  createChannel: (payload: { name: string; channelType: string; config: Record<string, any>; description?: string }) =>
    api.post<AlertChannel>('/alerts/channels', payload),
  updateChannel: (
    id: string,
    payload: { name?: string; channelType?: string; config?: Record<string, any>; description?: string }
  ) => api.put<AlertChannel>(`/alerts/channels/${encodeURIComponent(id)}`, payload),
  deleteChannel: (id: string) => api.delete<{ deleted: boolean }>(`/alerts/channels/${encodeURIComponent(id)}`),
  testChannel: (id: string) =>
    api.post<{ ok: boolean; error?: string; channel: AlertChannel }>(`/alerts/channels/${encodeURIComponent(id)}/test`),
  enableChannel: (id: string) => api.post<AlertChannel>(`/alerts/channels/${encodeURIComponent(id)}/enable`),
  disableChannel: (id: string) => api.post<AlertChannel>(`/alerts/channels/${encodeURIComponent(id)}/disable`),

  listRules: async () => (await api.get<{ rules?: AlertRule[] }>('/alerts/rules')).rules || [],
  createRule: (payload: Partial<AlertRule>) => api.post<AlertRule>('/alerts/rules', payload),
  updateRule: (id: string, payload: Partial<AlertRule>) =>
    api.put<AlertRule>(`/alerts/rules/${encodeURIComponent(id)}`, payload),
  deleteRule: (id: string) => api.delete<{ deleted: boolean }>(`/alerts/rules/${encodeURIComponent(id)}`),

  listSilences: async (activeOnly = false) =>
    (await api.get<{ silences?: AlertSilence[] }>('/alerts/silences', activeOnly ? { activeOnly: 'true' } : undefined))
      .silences || [],
  createSilence: (payload: {
    name: string;
    eventType: string;
    scopeType: string;
    scopeId?: string;
    startsAt: number;
    endsAt: number;
    reason?: string;
  }) => api.post<AlertSilence>('/alerts/silences', payload),
  deleteSilence: (id: string) => api.delete<{ deleted: boolean }>(`/alerts/silences/${encodeURIComponent(id)}`),

  listEvents: async (params: { status?: string; eventType?: string; limit?: number } = {}) =>
    (await api.get<{ events?: AlertEvent[] }>('/alerts/events', params)).events || [],
  listEventsPage: async (
    params: { status?: string; eventType?: string; page?: number; pageSize?: number } = {}
  ): Promise<AlertEventPageResponse> => {
    const page = params.page ?? 0;
    const pageSize = params.pageSize ?? 20;
    const res = await api.get<Partial<AlertEventPageResponse>>('/alerts/events', {
      status: params.status || undefined,
      eventType: params.eventType || undefined,
      page,
      pageSize,
    });
    const events = res.events || [];
    const total = res.total ?? events.length;
    const resolvedPageSize = res.pageSize ?? pageSize;
    return {
      events,
      page: res.page ?? page,
      pageSize: resolvedPageSize,
      total,
      totalPages: res.totalPages ?? (resolvedPageSize > 0 ? Math.ceil(total / resolvedPageSize) : 0),
    };
  },
  resolveEvent: (id: string) => api.post<AlertEvent>(`/alerts/events/${encodeURIComponent(id)}/resolve`),

  listDeliveries: async (params: { eventId?: string; status?: string; limit?: number } = {}) =>
    (await api.get<{ deliveries?: AlertDelivery[] }>('/alerts/deliveries', params)).deliveries || [],
  listDeliveriesPage: async (
    params: { eventId?: string; status?: string; page?: number; pageSize?: number } = {}
  ): Promise<AlertDeliveryPageResponse> => {
    const page = params.page ?? 0;
    const pageSize = params.pageSize ?? 20;
    const res = await api.get<Partial<AlertDeliveryPageResponse>>('/alerts/deliveries', {
      eventId: params.eventId || undefined,
      status: params.status || undefined,
      page,
      pageSize,
    });
    const deliveries = res.deliveries || [];
    const total = res.total ?? deliveries.length;
    const resolvedPageSize = res.pageSize ?? pageSize;
    return {
      deliveries,
      page: res.page ?? page,
      pageSize: resolvedPageSize,
      total,
      totalPages: res.totalPages ?? (resolvedPageSize > 0 ? Math.ceil(total / resolvedPageSize) : 0),
    };
  },
  retryDelivery: (id: string) => api.post<AlertDelivery>(`/alerts/deliveries/${encodeURIComponent(id)}/retry`),
};

export const userService = {
  list: async () => (await api.get<{ users?: ServerUser[] }>('/users')).users || [],
  get: (id: string) => api.get<{ user: ServerUser; grants: SourceGrant[] }>(`/users/${encodeURIComponent(id)}`),
  create: (payload: {
    username: string;
    password: string;
    role: string;
    displayName?: string;
    email?: string;
    remark?: string;
    enabled?: boolean;
  }) => api.post<ServerUser>('/users', payload),
  update: (
    id: string,
    payload: { role?: string; displayName?: string; email?: string; remark?: string; enabled?: boolean }
  ) => api.put<ServerUser>(`/users/${encodeURIComponent(id)}`, payload),
  remove: (id: string) => api.delete<{ deleted: boolean }>(`/users/${encodeURIComponent(id)}`),
  resetPassword: (id: string, newPassword: string, mustChangePassword?: boolean) =>
    api.post<{ reset: boolean; mustChangePassword?: boolean }>(
      `/users/${encodeURIComponent(id)}/reset-password`,
      mustChangePassword === undefined ? { newPassword } : { newPassword, mustChangePassword }
    ),
  listGrants: async (id: string) =>
    (await api.get<{ grants?: SourceGrant[] }>(`/users/${encodeURIComponent(id)}/grants`)).grants || [],
  replaceGrants: async (id: string, sourceIds: string[]) =>
    (await api.put<{ grants?: SourceGrant[] }>(`/users/${encodeURIComponent(id)}/grants`, { sourceIds })).grants || [],
};

export const auditService = {
  list: async (params: {
    actor?: string;
    action?: string;
    resourceType?: string;
    outcome?: string;
    sinceMs?: number;
    limit?: number;
  } = {}) => (await api.get<{ auditEvents?: AuditEvent[] }>('/audit-events', params)).auditEvents || [],
  listPage: async (
    params: {
      actor?: string;
      action?: string;
      resourceType?: string;
      outcome?: string;
      sinceMs?: number;
      page?: number;
      pageSize?: number;
    } = {}
  ): Promise<AuditEventPageResponse> => {
    const page = params.page ?? 0;
    const pageSize = params.pageSize ?? 20;
    const res = await api.get<Partial<AuditEventPageResponse>>('/audit-events', {
      actor: params.actor || undefined,
      action: params.action || undefined,
      resourceType: params.resourceType || undefined,
      outcome: params.outcome || undefined,
      sinceMs: params.sinceMs || undefined,
      page,
      pageSize,
    });
    const auditEvents = res.auditEvents || [];
    const total = res.total ?? auditEvents.length;
    const resolvedPageSize = res.pageSize ?? pageSize;
    return {
      auditEvents,
      page: res.page ?? page,
      pageSize: resolvedPageSize,
      total,
      totalPages: res.totalPages ?? (resolvedPageSize > 0 ? Math.ceil(total / resolvedPageSize) : 0),
    };
  },
};

export const insightService = {
  query: (params: InsightQueryParams = {}) =>
    api.get<InsightResponse>('/insights', params as Record<string, string | number | boolean | undefined | null>),
  listAcks: async (includeExpired = false) =>
    api.get<{ bizDate: string; acks: InsightAckItem[] }>(
      '/insights/acks',
      includeExpired ? { includeExpired: 'true' } : undefined
    ),
  createAck: (payload: {
    collectionId: string;
    anomalyType: InsightAnomalyType;
    expiresOn: string;
    reason?: string;
  }) => api.post<InsightAckItem>('/insights/acks', payload),
  deleteAck: (collectionId: string, anomalyType: InsightAnomalyType) =>
    api.delete<{ ok: boolean }>(
      `/insights/acks/${encodeURIComponent(collectionId)}/${encodeURIComponent(anomalyType)}`
    ),
};
