import { api, API_BASE } from '@/lib/api';
import type {
  AuthMeResponse,
  CollectableTableView,
  Collection,
  CollectionPayload,
  ColumnMapping,
  DataSource,
  DataSourcePayload,
  DayCutStatus,
  DDLPlan,
  Execution,
  FillbackBatch,
  FillbackDetail,
  FillbackRequest,
  HealthResponse,
  JobPreviewResponse,
  LoginResponse,
  PartitionBinding,
  PluginDescriptor,
  SchemaChange,
  SchemaPlanPreview,
  ServerUser,
  TableMetadata,
  TargetContractReport,
  WorkerInfo,
} from '@/types';

export const authService = {
  login: (username: string, password: string) =>
    api.post<LoginResponse>('/auth/login', { username, password }),
  me: () => api.get<AuthMeResponse>('/auth/me'),
  updateProfile: (payload: { displayName?: string; email?: string; remark?: string }) =>
    api.put<ServerUser>('/auth/profile', payload),
  changePassword: (oldPassword: string, newPassword: string) =>
    api.post<{ updated: boolean }>('/auth/change-password', { oldPassword, newPassword }),
};

export const systemService = {
  health: () => api.get<HealthResponse>('/health'),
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
  testConnection: (payload: {
    datasourceId?: string;
    plugin?: string;
    param?: Record<string, any>;
    workerLabels?: Record<string, string>;
  }) => api.post<{ plugin: string; ok: boolean }>('/inspect/test-conn', payload, { timeoutMs: 45000 }),
  listSchemas: async (payload: { datasourceId: string }) =>
    (await api.post<{ schemas?: string[] }>('/inspect/schemas', payload, { timeoutMs: 45000 })).schemas || [],
};

export const collectionService = {
  list: async (params: { scope?: string; sourceId?: string; targetId?: string; status?: string; q?: string } = {}) =>
    (await api.get<{ collections?: Collection[] }>('/collections', params)).collections || [],
  get: (id: string) => api.get<Collection>(`/collections/${encodeURIComponent(id)}`),
  create: (payload: CollectionPayload) => api.post<Collection>('/collections', payload),
  update: (id: string, payload: CollectionPayload) =>
    api.put<Collection>(`/collections/${encodeURIComponent(id)}`, payload),
  pause: (id: string) => api.post<Collection>(`/collections/${encodeURIComponent(id)}/pause`),
  resume: (id: string) => api.post<Collection>(`/collections/${encodeURIComponent(id)}/resume`),
  retire: (id: string) => api.post<Collection>(`/collections/${encodeURIComponent(id)}/retire`, {}),
  restore: (id: string) => api.post<Collection>(`/collections/${encodeURIComponent(id)}/restore`),
  previewJob: (id: string, bizDate?: string) =>
    api.get<JobPreviewResponse>(`/collections/${encodeURIComponent(id)}/job-preview`, { bizDate }),
  run: (id: string, bizDate?: string) =>
    api.post<Execution>(`/collections/${encodeURIComponent(id)}/run`, { bizDate: bizDate || '' }),
  executions: async (id: string, limit = 50) =>
    (await api.get<{ executions?: Execution[] }>(`/collections/${encodeURIComponent(id)}/executions`, { limit }))
      .executions || [],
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
};

export const schemaChangeService = {
  list: async (params: { collectionId?: string; changeType?: string; limit?: number } = {}) =>
    (await api.get<{ changes?: SchemaChange[] }>('/schema-changes', params)).changes || [],
};

export const taskService = {
  listExecutions: async (params: { collectionId?: string; jobId?: string; limit?: number } = {}) =>
    (await api.get<{ executions?: Execution[] }>('/executions', params)).executions || [],
  getExecution: (id: string) => api.get<Execution>(`/executions/${encodeURIComponent(id)}`),
  cancelExecution: (id: string) => api.post<Execution>(`/executions/${encodeURIComponent(id)}/cancel`),
  rerunExecution: (id: string) => api.post<Execution>(`/executions/${encodeURIComponent(id)}/rerun`),
  buildStreamURL: (executionId: string, afterSeq = 0, token?: string | null) => {
    const params = new URLSearchParams();
    if (afterSeq > 0) params.set('afterSeq', String(afterSeq));
    if (token) params.set('token', token);
    const qs = params.toString();
    return `${API_BASE}/executions/${encodeURIComponent(executionId)}/stream${qs ? `?${qs}` : ''}`;
  },
  submitFillback: (payload: FillbackRequest) => api.post<FillbackDetail>('/fillbacks', payload),
  listFillbacks: async (collectionId?: string, limit = 50) =>
    (await api.get<{ batches?: FillbackBatch[] }>('/fillbacks', { collectionId, limit })).batches || [],
  getFillback: (id: string) => api.get<FillbackDetail>(`/fillbacks/${encodeURIComponent(id)}`),
  cancelFillback: (id: string) => api.post<FillbackDetail>(`/fillbacks/${encodeURIComponent(id)}/cancel`),
};

export const dayCutService = {
  status: () => api.get<DayCutStatus>('/day-cut/status'),
};
