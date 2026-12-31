export type ScopeValue = 'active' | 'paused' | 'retired' | 'all';
export type Tristate = 'ANY' | 'true' | 'false';

export interface TableListFilters {
  q: string;
  statuses: string[];
  scope: ScopeValue;
  sourceIds: string[];
  sourceEnabled: Tristate;
  targetIds: string[];
  targetDb: string;
  targetEnabled: Tristate;
  writeModes: string[];
  schemaModes: string[];
  durationFrom: string;
  durationTo: string;
  endFrom: string;
  endTo: string;
  createdFrom: string;
  createdTo: string;
  updatedFrom: string;
  updatedTo: string;
}

export function defaultTableFilters(): TableListFilters {
  return {
    q: '',
    statuses: [],
    scope: 'active',
    sourceIds: [],
    sourceEnabled: 'ANY',
    targetIds: [],
    targetDb: '',
    targetEnabled: 'ANY',
    writeModes: [],
    schemaModes: [],
    durationFrom: '',
    durationTo: '',
    endFrom: '',
    endTo: '',
    createdFrom: '',
    createdTo: '',
    updatedFrom: '',
    updatedTo: '',
  };
}

export const SCOPE_OPTIONS: { value: ScopeValue; label: string }[] = [
  { value: 'active', label: '有效' },
  { value: 'paused', label: '已停采' },
  { value: 'retired', label: '已退役' },
  { value: 'all', label: '全部' },
];

export const COLLECTION_STATUS_OPTIONS = [
  { value: 'N', label: '待采集 (N)' },
  { value: 'W', label: '等待采集 (W)' },
  { value: 'R', label: '采集中 (R)' },
  { value: 'Y', label: '已采集 (Y)' },
  { value: 'E', label: '采集失败 (E)' },
  { value: 'U', label: '待更新结构 (U)' },
  { value: 'X', label: '已停采 (X)' },
];

export const STATUS_SHORT_LABELS: Record<string, string> = {
  N: '待采集',
  W: '等待采集',
  R: '采集中',
  Y: '已采集',
  E: '采集失败',
  U: '待更新结构',
  X: '已停采',
};

export const WRITE_MODE_OPTIONS = [
  { value: 'overwrite', label: '覆盖 overwrite' },
  { value: 'append', label: '追加 append' },
  { value: 'nonConflict', label: '不冲突 nonConflict' },
  { value: 'insert', label: '插入 insert' },
];

export const SCHEMA_MODE_OPTIONS = [
  { value: 'MANAGED', label: '平台托管 MANAGED' },
  { value: 'EXTERNAL', label: '外部管理 EXTERNAL' },
];

export const TRISTATE_OPTIONS: { value: Tristate; label: string }[] = [
  { value: 'ANY', label: '全部' },
  { value: 'true', label: '是' },
  { value: 'false', label: '否' },
];

export type ChipKey =
  | 'q'
  | 'statuses'
  | 'sourceIds'
  | 'sourceEnabled'
  | 'targetIds'
  | 'targetDb'
  | 'targetEnabled'
  | 'writeModes'
  | 'schemaModes'
  | 'duration'
  | 'end'
  | 'created'
  | 'updated';

export interface FilterChip {
  key: ChipKey;
  label: string;
  text: string;
}

export interface ChipLookups {
  sourceNames: Map<string, string>;
  targetNames: Map<string, string>;
}

export function buildFilterChips(filters: TableListFilters, lookups: ChipLookups): FilterChip[] {
  const chips: FilterChip[] = [];
  if (filters.q.trim()) {
    chips.push({ key: 'q', label: '关键字', text: filters.q.trim() });
  }
  if (filters.statuses.length) {
    chips.push({
      key: 'statuses',
      label: '状态',
      text: filters.statuses.map(s => STATUS_SHORT_LABELS[s] || s).join('、'),
    });
  }
  if (filters.sourceIds.length) {
    chips.push({
      key: 'sourceIds',
      label: '采集源',
      text: filters.sourceIds.map(id => lookups.sourceNames.get(id) ?? id).join('、'),
    });
  }
  if (filters.sourceEnabled !== 'ANY') {
    chips.push({
      key: 'sourceEnabled',
      label: '源状态',
      text: filters.sourceEnabled === 'true' ? '启用' : '已停用',
    });
  }
  if (filters.targetIds.length) {
    chips.push({
      key: 'targetIds',
      label: '目标端',
      text: filters.targetIds.map(id => lookups.targetNames.get(id) ?? id).join('、'),
    });
  }
  if (filters.targetDb.trim()) {
    chips.push({ key: 'targetDb', label: '目标库', text: filters.targetDb.trim() });
  }
  if (filters.targetEnabled !== 'ANY') {
    chips.push({
      key: 'targetEnabled',
      label: '目标端状态',
      text: filters.targetEnabled === 'true' ? '启用' : '已停用',
    });
  }
  if (filters.writeModes.length) {
    chips.push({ key: 'writeModes', label: '写入模式', text: filters.writeModes.join('、') });
  }
  if (filters.schemaModes.length) {
    chips.push({ key: 'schemaModes', label: '结构管理', text: filters.schemaModes.join('、') });
  }
  if (filters.durationFrom || filters.durationTo) {
    chips.push({
      key: 'duration',
      label: '耗时(s)',
      text: `${filters.durationFrom || '不限'} ~ ${filters.durationTo || '不限'} 秒`,
    });
  }
  if (filters.endFrom || filters.endTo) {
    chips.push({
      key: 'end',
      label: '完成时间',
      text: `${filters.endFrom || '不限'} ~ ${filters.endTo || '不限'}`,
    });
  }
  if (filters.createdFrom || filters.createdTo) {
    chips.push({
      key: 'created',
      label: '创建时间',
      text: `${filters.createdFrom || '不限'} ~ ${filters.createdTo || '不限'}`,
    });
  }
  if (filters.updatedFrom || filters.updatedTo) {
    chips.push({
      key: 'updated',
      label: '更新时间',
      text: `${filters.updatedFrom || '不限'} ~ ${filters.updatedTo || '不限'}`,
    });
  }
  return chips;
}

export function clearFilterChip(filters: TableListFilters, key: ChipKey): TableListFilters {
  switch (key) {
    case 'q':
      return { ...filters, q: '' };
    case 'statuses':
      return { ...filters, statuses: [] };
    case 'sourceIds':
      return { ...filters, sourceIds: [] };
    case 'sourceEnabled':
      return { ...filters, sourceEnabled: 'ANY' };
    case 'targetIds':
      return { ...filters, targetIds: [] };
    case 'targetDb':
      return { ...filters, targetDb: '' };
    case 'targetEnabled':
      return { ...filters, targetEnabled: 'ANY' };
    case 'writeModes':
      return { ...filters, writeModes: [] };
    case 'schemaModes':
      return { ...filters, schemaModes: [] };
    case 'duration':
      return { ...filters, durationFrom: '', durationTo: '' };
    case 'end':
      return { ...filters, endFrom: '', endTo: '' };
    case 'created':
      return { ...filters, createdFrom: '', createdTo: '' };
    case 'updated':
      return { ...filters, updatedFrom: '', updatedTo: '' };
  }
}

const parseList = (raw: string | null): string[] =>
  raw
    ? raw
        .split(',')
        .map(s => s.trim())
        .filter(Boolean)
    : [];

const parseTristate = (raw: string | null): Tristate => {
  if (raw === 'true' || raw === 'false') return raw;
  return 'ANY';
};

const parseScope = (raw: string | null): ScopeValue => {
  const v = (raw || '').toLowerCase();
  if (v === 'paused' || v === 'retired' || v === 'all' || v === 'active') return v;
  if (v === 'dormant') return 'paused';
  if (v === 'current') return 'active';
  return 'active';
};

export function searchParamsToFilters(params: URLSearchParams): TableListFilters {
  const singleSource = params.get('sourceId')?.trim();
  const multiSources = parseList(params.get('sourceIds'));
  const sourceIds = multiSources.length ? multiSources : singleSource ? [singleSource] : [];

  const singleTarget = params.get('targetId')?.trim();
  const multiTargets = parseList(params.get('targetIds'));
  const targetIds = multiTargets.length ? multiTargets : singleTarget ? [singleTarget] : [];

  const singleStatus = params.get('status')?.trim();
  const multiStatuses = parseList(params.get('statuses'));
  const statuses = multiStatuses.length ? multiStatuses : singleStatus ? [singleStatus] : [];

  return {
    q: params.get('q') || '',
    statuses: statuses.map(s => s.toUpperCase()),
    scope: parseScope(params.get('scope')),
    sourceIds,
    sourceEnabled: parseTristate(params.get('sourceEnabled')),
    targetIds,
    targetDb: params.get('targetDb') || '',
    targetEnabled: parseTristate(params.get('targetEnabled')),
    writeModes: parseList(params.get('writeModes')),
    schemaModes: parseList(params.get('schemaModes')),
    durationFrom: params.get('durationFrom') || '',
    durationTo: params.get('durationTo') || '',
    endFrom: params.get('endFrom') || '',
    endTo: params.get('endTo') || '',
    createdFrom: params.get('createdFrom') || '',
    createdTo: params.get('createdTo') || '',
    updatedFrom: params.get('updatedFrom') || '',
    updatedTo: params.get('updatedTo') || '',
  };
}

export function filtersToSearchParams(
  filters: TableListFilters,
  extra?: { sortField?: string; sortOrder?: 'asc' | 'desc'; page?: number; size?: number }
): URLSearchParams {
  const params = new URLSearchParams();
  if (filters.scope !== 'active') params.set('scope', filters.scope);
  if (filters.q.trim()) params.set('q', filters.q.trim());
  if (filters.statuses.length) params.set('statuses', [...filters.statuses].sort().join(','));
  if (filters.sourceIds.length) params.set('sourceIds', [...filters.sourceIds].sort().join(','));
  if (filters.sourceEnabled !== 'ANY') params.set('sourceEnabled', filters.sourceEnabled);
  if (filters.targetIds.length) params.set('targetIds', [...filters.targetIds].sort().join(','));
  if (filters.targetDb.trim()) params.set('targetDb', filters.targetDb.trim());
  if (filters.targetEnabled !== 'ANY') params.set('targetEnabled', filters.targetEnabled);
  if (filters.writeModes.length) params.set('writeModes', [...filters.writeModes].sort().join(','));
  if (filters.schemaModes.length) params.set('schemaModes', [...filters.schemaModes].sort().join(','));
  if (filters.durationFrom) params.set('durationFrom', filters.durationFrom);
  if (filters.durationTo) params.set('durationTo', filters.durationTo);
  if (filters.endFrom) params.set('endFrom', filters.endFrom);
  if (filters.endTo) params.set('endTo', filters.endTo);
  if (filters.createdFrom) params.set('createdFrom', filters.createdFrom);
  if (filters.createdTo) params.set('createdTo', filters.createdTo);
  if (filters.updatedFrom) params.set('updatedFrom', filters.updatedFrom);
  if (filters.updatedTo) params.set('updatedTo', filters.updatedTo);
  if (extra?.sortField) {
    params.set('sortField', extra.sortField);
    params.set('sortOrder', extra.sortOrder || 'desc');
  }
  if (extra?.page && extra.page > 1) params.set('page', String(extra.page));
  if (extra?.size && extra.size !== 20) params.set('size', String(extra.size));
  return params;
}
