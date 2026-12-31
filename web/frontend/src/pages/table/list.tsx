import { useEffect, useMemo, useRef, useState } from 'react';
import { Link, useNavigate, useSearchParams } from 'react-router-dom';
import { keepPreviousData, useQuery, useQueryClient } from '@tanstack/react-query';
import type { ColumnDef, PaginationState, RowSelectionState, SortingState } from '@tanstack/react-table';
import {
  AlertCircle,
  ArchiveRestore,
  ArchiveX,
  CalendarSync,
  ChevronDown,
  DatabaseBackup,
  Download,
  ExternalLink,
  Filter,
  Loader2,
  PauseCircle,
  Pencil,
  Play,
  PlayCircle,
  Plus,
  RefreshCw,
  RotateCcw,
  Search,
  SlidersHorizontal,
  Square,
  X,
} from 'lucide-react';
import { toast } from 'sonner';
import { ConfirmDialog } from '@/components/common/confirm-dialog';
import { DataTable } from '@/components/common/data-table';
import { PageHeader } from '@/components/common/page-header';
import { CollectionStatusBadge } from '@/components/common/status-badge';
import { BatchUpdateDialog } from '@/components/table/list/batch-update-dialog';
import { FailureDrawer } from '@/components/table/list/failure-drawer';
import { FillbackDialog } from '@/components/table/list/fillback-dialog';
import {
  buildFilterChips,
  clearFilterChip,
  COLLECTION_STATUS_OPTIONS,
  defaultTableFilters,
  filtersToSearchParams,
  SCOPE_OPTIONS,
  searchParamsToFilters,
  STATUS_SHORT_LABELS,
  type ChipKey,
  type ScopeValue,
  type TableListFilters,
} from '@/components/table/list/filter-fields';
import { SchemaUpdateAllDialog } from '@/components/table/list/schema-update-all-dialog';
import { TableFilterChips } from '@/components/table/list/table-filter-chips';
import { TableFilterPanel } from '@/components/table/list/table-filter-panel';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent } from '@/components/ui/card';
import { Checkbox } from '@/components/ui/checkbox';
import {
  Dialog,
  DialogBody,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { NativeSelect } from '@/components/ui/native-select';
import { useAuth } from '@/hooks/use-auth';
import { buildCsv, downloadCsv } from '@/lib/csv';
import { formatTimestamp, resolveBizDate } from '@/lib/format';
import { collectionService, dataSourceService, dayCutService, taskService } from '@/services';
import type { Collection, DataSource } from '@/types';

const EMPTY_COLLECTIONS: Collection[] = [];
const EMPTY_SOURCES: DataSource[] = [];

const HIDDEN_COLS_KEY = 'addax.table.hiddenColumns';
const GROUP_BY_SOURCE_KEY = 'addax.table.groupBySource';

const OPTIONAL_COLUMNS = [
  { key: 'modes', title: '写模式 / DDL' },
  { key: 'filter', title: '过滤规则' },
  { key: 'duration', title: '耗时(s)' },
  { key: 'endTime', title: '完成时间' },
];

const readStored = <T,>(key: string, fallback: T): T => {
  try {
    const raw = localStorage.getItem(key);
    return raw ? (JSON.parse(raw) as T) : fallback;
  } catch {
    return fallback;
  }
};

const fmtRoute = (schema?: string, table?: string) =>
  schema ? `${schema}.${table || ''}` : table || '-';

const isCollectionRunning = (c: Collection): boolean => {
  if (c.retiredAt) return false;
  if (c.collectionStatus === 'R') return true;
  const st = (c.lastStatus || '').toLowerCase();
  return st === 'running' || st === 'dispatched' || st === 'pending';
};

export function TableListPage() {
  const { isAdmin, hasOperateSources, canOperateSource } = useAuth();
  const navigate = useNavigate();
  const qc = useQueryClient();
  const [searchParams, setSearchParams] = useSearchParams();

  const [filters, setFilters] = useState<TableListFilters>(() => searchParamsToFilters(searchParams));
  const [keywordInput, setKeywordInput] = useState(() => searchParams.get('q') || '');
  const [sorting, setSorting] = useState<SortingState>(() => {
    const sf = searchParams.get('sortField');
    if (!sf) return [];
    return [{ id: sf, desc: searchParams.get('sortOrder') !== 'asc' }];
  });
  const [pagination, setPagination] = useState<PaginationState>(() => {
    const p = Number(searchParams.get('page'));
    const s = Number(searchParams.get('size'));
    return {
      pageIndex: p > 0 ? p - 1 : 0,
      pageSize: s > 0 ? s : 20,
    };
  });

  const [hiddenCols, setHiddenCols] = useState<string[]>(() => readStored<string[]>(HIDDEN_COLS_KEY, []));
  const [groupBySource, setGroupBySource] = useState<boolean>(() => readStored<boolean>(GROUP_BY_SOURCE_KEY, false));
  const [rowSelection, setRowSelection] = useState<RowSelectionState>({});

  // Popover / dialog states
  const [filterPanelOpen, setFilterPanelOpen] = useState(false);
  const [batchUpdateOpen, setBatchUpdateOpen] = useState(false);
  const [fillbackOpen, setFillbackOpen] = useState(false);
  const [schemaAllOpen, setSchemaAllOpen] = useState(false);
  const [schemaNeedBusy, setSchemaNeedBusy] = useState(false);
  const [failureDrawer, setFailureDrawer] = useState<{ open: boolean; col: Collection | null }>({
    open: false,
    col: null,
  });

  // Single / batch run dialog
  const [runTargets, setRunTargets] = useState<Collection[] | null>(null);
  const [runBizDate, setRunBizDate] = useState('');
  const [running, setRunning] = useState(false);

  // Single / batch retire confirm
  const [retireTargets, setRetireTargets] = useState<Collection[] | null>(null);
  const [retireBusy, setRetireBusy] = useState(false);

  // Kill running task confirm
  const [killTarget, setKillTarget] = useState<Collection | null>(null);
  const [killBusy, setKillBusy] = useState(false);

  // Single-row refresh spinner tracking
  const [refreshingIds, setRefreshingIds] = useState<Set<string>>(() => new Set());
  const [bulkBusy, setBulkBusy] = useState(false);

  // Sync URL back into state on browser back/forward navigation.
  const lastWrittenQsRef = useRef<string>(searchParams.toString());
  useEffect(() => {
    const incomingQs = searchParams.toString();
    if (incomingQs === lastWrittenQsRef.current) return;
    lastWrittenQsRef.current = incomingQs;
    const nextFilters = searchParamsToFilters(searchParams);
    setFilters(nextFilters);
    setKeywordInput(nextFilters.q);
    const sf = searchParams.get('sortField');
    setSorting(sf ? [{ id: sf, desc: searchParams.get('sortOrder') !== 'asc' }] : []);
    const p = Number(searchParams.get('page'));
    const s = Number(searchParams.get('size'));
    setPagination({ pageIndex: p > 0 ? p - 1 : 0, pageSize: s > 0 ? s : 20 });
    setRowSelection({});
  }, [searchParams]);

  const effectiveSortField = groupBySource ? 'sourceName' : sorting[0]?.id;
  const effectiveSortOrder: 'asc' | 'desc' | undefined = groupBySource
    ? 'asc'
    : sorting[0]
      ? sorting[0].desc
        ? 'desc'
        : 'asc'
      : undefined;

  // Keep URL query synchronized with filters, sorting, and pagination.
  useEffect(() => {
    const next = filtersToSearchParams(filters, {
      sortField: sorting[0]?.id,
      sortOrder: sorting[0] ? (sorting[0].desc ? 'desc' : 'asc') : undefined,
      page: pagination.pageIndex + 1,
      size: pagination.pageSize,
    });
    const nextQs = next.toString();
    if (nextQs === lastWrittenQsRef.current) return;
    lastWrittenQsRef.current = nextQs;
    setSearchParams(next, { replace: true });
  }, [filters, sorting, pagination, setSearchParams]);

  const { data: sources = EMPTY_SOURCES } = useQuery({ queryKey: ['datasources'], queryFn: dataSourceService.listAll });
  const { data: dayCutStatus } = useQuery({
    queryKey: ['day-cut-status'],
    queryFn: dayCutService.status,
    staleTime: 30_000,
  });

  const readerOptions = useMemo(
    () =>
      sources
        .filter(d => d.kind !== 'writer')
        .slice()
        .sort((a, b) => a.name.localeCompare(b.name, 'zh-CN', { numeric: true, sensitivity: 'base' }))
        .map(d => ({ value: d.id, label: `${d.name}${d.enabled ? '' : '（已停用）'}` })),
    [sources]
  );
  const targetOptions = useMemo(
    () =>
      sources
        .filter(d => d.kind === 'writer')
        .slice()
        .sort((a, b) => a.name.localeCompare(b.name, 'zh-CN', { numeric: true, sensitivity: 'base' }))
        .map(d => ({ value: d.id, label: `${d.name}${d.enabled ? '' : '（已停用）'}` })),
    [sources]
  );
  const sourceNameMap = useMemo(() => new Map(readerOptions.map(o => [o.value, o.label])), [readerOptions]);
  const targetNameMap = useMemo(() => new Map(targetOptions.map(o => [o.value, o.label])), [targetOptions]);
  const defaultTargetIds = useMemo(
    () => new Set(sources.filter(d => d.kind === 'writer' && d.isDefault).map(d => d.id)),
    [sources]
  );

  const listParams = useMemo(
    () => ({
      scope: filters.scope,
      sourceIds: filters.sourceIds,
      targetIds: filters.targetIds,
      sourceEnabled: filters.sourceEnabled,
      targetEnabled: filters.targetEnabled,
      targetDb: filters.targetDb.trim() || undefined,
      statuses: filters.statuses,
      writeModes: filters.writeModes,
      schemaModes: filters.schemaModes,
      durationFrom: filters.durationFrom || undefined,
      durationTo: filters.durationTo || undefined,
      endFrom: filters.endFrom || undefined,
      endTo: filters.endTo || undefined,
      createdFrom: filters.createdFrom || undefined,
      createdTo: filters.createdTo || undefined,
      updatedFrom: filters.updatedFrom || undefined,
      updatedTo: filters.updatedTo || undefined,
      q: filters.q.trim() || undefined,
      sortField: effectiveSortField,
      sortOrder: effectiveSortOrder,
      page: pagination.pageIndex,
      pageSize: pagination.pageSize,
    }),
    [filters, effectiveSortField, effectiveSortOrder, pagination.pageIndex, pagination.pageSize]
  );

  const { data: pageData, isFetching, refetch } = useQuery({
    queryKey: ['collections', listParams],
    queryFn: () => collectionService.listPage(listParams),
    placeholderData: keepPreviousData,
  });

  const collections = pageData?.collections ?? EMPTY_COLLECTIONS;
  const totalCount = pageData?.total ?? 0;
  const totalPages = pageData?.totalPages ?? 0;

  // Clamp out-of-range page after deletes/retires/filters shrink the result set.
  useEffect(() => {
    if (!isFetching && pageData && totalPages > 0 && pagination.pageIndex >= totalPages) {
      setPagination(p => ({ ...p, pageIndex: totalPages - 1 }));
    }
  }, [isFetching, pageData, totalPages, pagination.pageIndex]);

  const invalidate = () => void qc.invalidateQueries({ queryKey: ['collections'] });

  const applyFilters = (next: TableListFilters) => {
    setFilters(next);
    setPagination(p => (p.pageIndex === 0 ? p : { ...p, pageIndex: 0 }));
    setRowSelection({});
  };

  const resetFilters = () => {
    setKeywordInput('');
    applyFilters(defaultTableFilters());
  };

  const handleRemoveChip = (key: ChipKey) => {
    if (key === 'q') setKeywordInput('');
    applyFilters(clearFilterChip(filters, key));
  };

  const chips = useMemo(
    () => buildFilterChips(filters, { sourceNames: sourceNameMap, targetNames: targetNameMap }),
    [filters, sourceNameMap, targetNameMap]
  );
  const panelActiveCount = useMemo(
    () => chips.filter(c => c.key !== 'q' && c.key !== 'statuses' && c.key !== 'sourceIds').length,
    [chips]
  );

  const selectedRows = useMemo(
    () => collections.filter(c => rowSelection[c.id]),
    [collections, rowSelection]
  );
  const selectedIds = useMemo(() => selectedRows.map(c => c.id), [selectedRows]);
  const hasSelectedPaused = selectedRows.some(c => c.paused);
  const hasSelectedActive = selectedRows.some(c => !c.paused);

  const groupStartIds = useMemo(() => {
    const ids = new Set<string>();
    if (!groupBySource) return ids;
    let prev: string | null = null;
    for (const item of collections) {
      const key = item.sourceName || item.sourceId;
      if (key !== prev) {
        ids.add(item.id);
        prev = key;
      }
    }
    return ids;
  }, [collections, groupBySource]);

  const toggleColumn = (key: string) => {
    setHiddenCols(prev => {
      const next = prev.includes(key) ? prev.filter(k => k !== key) : [...prev, key];
      localStorage.setItem(HIDDEN_COLS_KEY, JSON.stringify(next));
      return next;
    });
  };

  const toggleGroupBySource = () => {
    setGroupBySource(prev => {
      const next = !prev;
      localStorage.setItem(GROUP_BY_SOURCE_KEY, JSON.stringify(next));
      return next;
    });
    setPagination(p => (p.pageIndex === 0 ? p : { ...p, pageIndex: 0 }));
    setRowSelection({});
  };

  const handleSortingChange: typeof setSorting = updater => {
    setSorting(prev => {
      const next = typeof updater === 'function' ? updater(prev) : updater;
      if (groupBySource && next.length > 0 && next[0].id !== 'sourceName') {
        setGroupBySource(false);
        localStorage.setItem(GROUP_BY_SOURCE_KEY, 'false');
      }
      return next;
    });
    setPagination(p => (p.pageIndex === 0 ? p : { ...p, pageIndex: 0 }));
    setRowSelection({});
  };

  const toggleStatusFilter = (code: string) => {
    const nextStatuses = filters.statuses.includes(code)
      ? filters.statuses.filter(s => s !== code)
      : [...filters.statuses, code];
    applyFilters({ ...filters, statuses: nextStatuses });
  };

  const statusTriggerLabel = useMemo(() => {
    if (!filters.statuses.length) return '全部状态';
    const labels = filters.statuses.map(s => STATUS_SHORT_LABELS[s] || s);
    if (labels.length <= 2) return labels.join('、');
    return `${labels.slice(0, 2).join('、')} +${labels.length - 2}`;
  }, [filters.statuses]);

  const openRunDialog = (targets: Collection[]) => {
    const first = targets[0];
    const src = first ? sources.find(d => d.id === first.sourceId) : undefined;
    setRunBizDate(resolveBizDate(dayCutStatus, first?.calendar || src?.calendar));
    setRunTargets(targets);
  };

  const handleRunConfirm = async () => {
    if (!runTargets?.length) return;
    setRunning(true);
    try {
      if (runTargets.length === 1) {
        const ex = await collectionService.run(runTargets[0].id, runBizDate || undefined);
        setRunTargets(null);
        toast.success(`已提交执行 ${ex.id}`);
        invalidate();
        navigate(`/logs?executionId=${encodeURIComponent(ex.id)}`);
      } else {
        const res = await collectionService.batchRun(
          runTargets.map(c => c.id),
          runBizDate || undefined
        );
        setRunTargets(null);
        setRowSelection({});
        if (res.failed > 0 || res.skipped > 0) {
          toast.warning(`批量采集已提交：成功 ${res.submitted}，跳过 ${res.skipped}，失败 ${res.failed}`);
        } else {
          toast.success(`已提交 ${res.submitted} 个采集任务，可在任务中心查看进度`);
        }
        invalidate();
      }
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '提交执行失败');
    } finally {
      setRunning(false);
    }
  };

  const handleTogglePause = async (c: Collection) => {
    try {
      if (c.paused) {
        await collectionService.resume(c.id);
        toast.success(`已恢复「${c.name}」`);
      } else {
        await collectionService.pause(c.id);
        toast.info(`已暂停「${c.name}」`);
      }
      invalidate();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '操作失败');
    }
  };

  const handleBatchPause = async (paused: boolean) => {
    if (!selectedIds.length) return;
    setBulkBusy(true);
    try {
      const res = await collectionService.batchSetPaused(selectedIds, paused);
      toast.success(
        `${paused ? '已批量暂停' : '已批量恢复'} ${res.updated} 条${res.skipped > 0 ? `（跳过 ${res.skipped} 条）` : ''}`
      );
      setRowSelection({});
      invalidate();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '批量操作失败');
    } finally {
      setBulkBusy(false);
    }
  };

  const handleRetireConfirm = async () => {
    if (!retireTargets?.length) return;
    setRetireBusy(true);
    try {
      if (retireTargets.length === 1) {
        await collectionService.retire(retireTargets[0].id);
        toast.info(`已退役「${retireTargets[0].name}」`);
      } else {
        const res = await collectionService.batchRetire(retireTargets.map(c => c.id));
        toast.info(`已批量退役 ${res.updated} 条${res.skipped > 0 ? `（跳过 ${res.skipped} 条）` : ''}`);
        setRowSelection({});
      }
      setRetireTargets(null);
      invalidate();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '退役失败');
    } finally {
      setRetireBusy(false);
    }
  };

  const handleRestore = async (c: Collection) => {
    try {
      await collectionService.restore(c.id);
      toast.success(`已恢复路由「${c.name}」`);
      invalidate();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '恢复失败');
    }
  };

  const handleBatchRestore = async () => {
    if (!selectedIds.length) return;
    setBulkBusy(true);
    try {
      const res = await collectionService.batchRestore(selectedIds);
      if (res.failed > 0) {
        toast.warning(`批量恢复：成功 ${res.restored}，跳过 ${res.skipped}，冲突/失败 ${res.failed}`);
      } else {
        toast.success(`已批量恢复 ${res.restored} 条路由`);
      }
      setRowSelection({});
      invalidate();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '批量恢复失败');
    } finally {
      setBulkBusy(false);
    }
  };

  const handleRefreshSingleSchema = async (c: Collection) => {
    if (refreshingIds.has(c.id)) return;
    setRefreshingIds(prev => new Set(prev).add(c.id));
    try {
      const res = await collectionService.refreshSchema(c.id);
      const count = res.changes?.length || 0;
      if (count > 0) {
        toast.warning(`「${c.name}」结构已更新，检测到 ${count} 处变更`);
      } else {
        toast.success(`「${c.name}」结构已刷新，无变更`);
      }
      invalidate();
    } catch (err) {
      toast.error(`刷新「${c.name}」结构失败：${err instanceof Error ? err.message : err}`);
    } finally {
      setRefreshingIds(prev => {
        const next = new Set(prev);
        next.delete(c.id);
        return next;
      });
    }
  };

  const handleRefreshNeededSchema = async () => {
    setSchemaNeedBusy(true);
    try {
      const res = await collectionService.batchRefreshSchema({ mode: 'need' });
      if (res.total === 0) {
        toast.info('当前没有处于「待更新结构 (U)」状态的采集表');
      } else if (res.failed > 0) {
        toast.warning(`按需更新完成：成功 ${res.refreshed}，变更 ${res.changed}，失败 ${res.failed}`);
      } else {
        toast.success(`按需更新完成：共刷新 ${res.refreshed} 张表，变更 ${res.changed} 张`);
      }
      invalidate();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '按需更新表信息失败');
    } finally {
      setSchemaNeedBusy(false);
    }
  };

  const handleKillConfirm = async () => {
    if (!killTarget?.lastExecId) return;
    setKillBusy(true);
    try {
      await taskService.cancelExecution(killTarget.lastExecId);
      toast.info(`已发送中止请求：${killTarget.lastExecId}`);
      setKillTarget(null);
      invalidate();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '中止任务失败');
    } finally {
      setKillBusy(false);
    }
  };

  const handleExportCurrentPage = () => {
    const pageRows = collections;
    if (!pageRows.length) return;
    const csvRows = pageRows.map(r => ({
      id: r.id,
      sourceName: r.sourceName || r.sourceId,
      sourceTable: fmtRoute(r.sourceSchema, r.sourceTable),
      targetName: r.targetName || r.targetId || '未绑定',
      targetFamily: r.targetFamily || '',
      targetTable: fmtRoute(r.targetSchema, r.targetTable),
      writeMode: r.writeMode || 'overwrite',
      schemaMode: r.schemaMode || 'MANAGED',
      filter: r.filter || '',
      status: r.retiredAt ? '已退役' : r.paused ? '已停采' : STATUS_SHORT_LABELS[r.collectionStatus || 'N'] || r.collectionStatus || 'N',
      lifecycle: r.retiredAt ? '已退役' : '使用中',
      sourceEnabled: r.sourceEnabled ? '已启用' : '已停用',
      durationSec: r.lastDurationSec ?? '',
      lastFinishedAt: formatTimestamp(r.lastFinishedAt || r.lastRunAt),
    }));
    const csvHeaders = [
      { title: 'ID', key: 'id' as const },
      { title: '采集源', key: 'sourceName' as const },
      { title: '源库表', key: 'sourceTable' as const },
      { title: '目标端', key: 'targetName' as const },
      { title: '目标族', key: 'targetFamily' as const },
      { title: '目标库表', key: 'targetTable' as const },
      { title: '写入模式', key: 'writeMode' as const },
      { title: '结构管理', key: 'schemaMode' as const },
      { title: '过滤规则', key: 'filter' as const },
      { title: '状态', key: 'status' as const },
      { title: '生命周期', key: 'lifecycle' as const },
      { title: '采集源状态', key: 'sourceEnabled' as const },
      { title: '耗时(s)', key: 'durationSec' as const },
      { title: '完成时间', key: 'lastFinishedAt' as const },
    ];
    downloadCsv(`collections-page-${pagination.pageIndex + 1}`, buildCsv(csvHeaders, csvRows));
  };

  const columns = useMemo<ColumnDef<Collection>[]>(() => {
    const cols: ColumnDef<Collection>[] = [];

    if (hasOperateSources) {
      cols.push({
        id: 'select',
        enableSorting: false,
        header: ({ table }) => {
          const allSelected = table.getIsAllPageRowsSelected();
          const someSelected = table.getIsSomePageRowsSelected();
          return (
            <Checkbox
              aria-label="全选本页"
              checked={allSelected ? true : someSelected ? 'indeterminate' : false}
              onCheckedChange={val => table.toggleAllPageRowsSelected(val === true)}
            />
          );
        },
        cell: ({ row }) => (
          <Checkbox
            aria-label={`选择 ${row.original.name}`}
            checked={row.getIsSelected()}
            disabled={!row.getCanSelect()}
            onCheckedChange={val => row.toggleSelected(val === true)}
          />
        ),
        meta: { headerClassName: 'w-10', className: 'w-10' },
      });
    }

    cols.push(
      {
        id: 'sourceTable',
        header: '源表 / ID',
        enableSorting: true,
        cell: ({ row }) => {
          const c = row.original;
          const isGroupStart = groupStartIds.has(c.id);
          return (
            <div className="min-w-0">
              <div className="flex flex-wrap items-center gap-1.5">
                <Link
                  to={`/table/detail/${encodeURIComponent(c.id)}`}
                  className="truncate font-mono font-medium text-primary hover:underline"
                  title={fmtRoute(c.sourceSchema, c.sourceTable)}
                >
                  {fmtRoute(c.sourceSchema, c.sourceTable)}
                </Link>
                {c.retiredAt ? (
                  <Badge variant="secondary" className="text-[10px]">
                    已退役{c.retiredBy ? ` · ${c.retiredBy}` : ''}
                  </Badge>
                ) : !c.sourceEnabled ? (
                  <Badge variant="warning" className="text-[10px]" title="采集源停用仅影响自动调度，仍可查看和手动执行">
                    源已停用
                  </Badge>
                ) : null}
              </div>
              <div className={`font-mono text-xs ${isGroupStart ? 'font-semibold text-foreground' : 'text-muted-foreground'}`}>
                {c.id}
              </div>
            </div>
          );
        },
      },
      {
        id: 'sourceName',
        header: '采集源',
        enableSorting: true,
        cell: ({ row }) => {
          const c = row.original;
          const isGroupStart = groupStartIds.has(c.id);
          return (
            <span className={`block max-w-[180px] truncate text-sm ${isGroupStart ? 'font-semibold text-foreground' : ''}`} title={c.sourceName || c.sourceId}>
              {c.sourceName || c.sourceId}
            </span>
          );
        },
      },
      {
        id: 'targetTable',
        header: '目标表',
        enableSorting: true,
        cell: ({ row }) => {
          const c = row.original;
          const fullTarget = fmtRoute(c.targetSchema, c.targetTable);
          const isDefaultTarget = Boolean(c.targetId && defaultTargetIds.has(c.targetId));
          const targetLabel = c.targetName || c.targetId || '未绑定';
          const targetTitle = c.targetFamily ? `${targetLabel} (${c.targetFamily})` : targetLabel;
          return (
            <div className="min-w-0 space-y-0.5">
              {!isDefaultTarget && (
                <div className="truncate text-xs text-muted-foreground" title={targetTitle}>
                  {targetLabel}
                </div>
              )}
              <div
                className="truncate font-mono text-xs"
                title={isDefaultTarget ? `${targetTitle} · ${fullTarget}` : fullTarget}
              >
                {c.targetSchema ? (
                  <>
                    <span className="text-muted-foreground">{c.targetSchema}.</span>
                    <span className="text-foreground">{c.targetTable}</span>
                  </>
                ) : (
                  <span className="text-foreground">{c.targetTable || '-'}</span>
                )}
              </div>
            </div>
          );
        },
      }
    );

    if (!hiddenCols.includes('modes')) {
      cols.push({
        id: 'modes',
        header: '写模式 / DDL',
        enableSorting: false,
        cell: ({ row }) => (
          <div className="flex flex-wrap gap-1">
            <Badge variant="secondary" className="font-mono text-[11px]">{row.original.writeMode || 'overwrite'}</Badge>
            <Badge variant={row.original.schemaMode === 'EXTERNAL' ? 'warning' : 'default'} className="font-mono text-[11px]">
              {row.original.schemaMode || 'MANAGED'}
            </Badge>
          </div>
        ),
      });
    }

    if (!hiddenCols.includes('filter')) {
      cols.push({
        id: 'filter',
        header: '过滤规则',
        enableSorting: true,
        cell: ({ row }) => (
          <span
            className="block max-w-[180px] truncate font-mono text-xs text-muted-foreground xl:max-w-[280px] 2xl:max-w-[420px]"
            title={row.original.filter || undefined}
          >
            {row.original.filter || '-'}
          </span>
        ),
      });
    }

    cols.push({
      id: 'status',
      header: '状态',
      enableSorting: true,
      cell: ({ row }) => {
        const c = row.original;
        const canOp = canOperateSource(c.sourceId);
        const runningRow = isCollectionRunning(c);
        const hasIssue = c.collectionStatus === 'E' || c.collectionStatus === 'U' || c.lastStatus === 'failed';
        return (
          <div className="flex items-center gap-1 whitespace-nowrap">
            <CollectionStatusBadge collection={c} />
            {canOp && runningRow && c.lastExecId && (
              <button
                type="button"
                title="中止当前运行任务"
                aria-label={`中止 ${c.name}`}
                onClick={e => {
                  e.stopPropagation();
                  setKillTarget(c);
                }}
                className="cursor-pointer rounded-sm p-0.5 text-destructive hover:bg-destructive/10"
              >
                <Square className="size-3.5 fill-current" />
              </button>
            )}
            {hasIssue && (
              <button
                type="button"
                title="查看失败原因与日志"
                aria-label={`查看 ${c.name} 失败原因与日志`}
                onClick={e => {
                  e.stopPropagation();
                  setFailureDrawer({ open: true, col: c });
                }}
                className={`cursor-pointer rounded-sm p-0.5 ${
                  c.collectionStatus === 'U'
                    ? 'text-warning hover:bg-warning/10'
                    : 'text-destructive hover:bg-destructive/10'
                }`}
              >
                <AlertCircle className="size-3.5" />
              </button>
            )}
          </div>
        );
      },
    });

    if (!hiddenCols.includes('duration')) {
      cols.push({
        id: 'duration',
        header: '耗时(s)',
        enableSorting: true,
        cell: ({ row }) => (
          <span className="block text-right font-mono text-xs tabular-nums text-muted-foreground">
            {row.original.lastDurationSec != null ? row.original.lastDurationSec : '-'}
          </span>
        ),
        meta: { headerClassName: 'text-right', className: 'text-right' },
      });
    }

    if (!hiddenCols.includes('endTime')) {
      cols.push({
        id: 'endTime',
        header: '完成时间',
        enableSorting: true,
        cell: ({ row }) => {
          const ts = row.original.lastFinishedAt || row.original.lastRunAt;
          return (
            <span className="whitespace-nowrap font-mono text-xs tabular-nums text-muted-foreground">
              {formatTimestamp(ts)}
            </span>
          );
        },
      });
    }

    cols.push({
      id: 'actions',
      header: () => <span className="block text-right">操作</span>,
      enableSorting: false,
      cell: ({ row }) => {
        const c = row.original;
        const canOp = canOperateSource(c.sourceId);
        const isRefreshing = refreshingIds.has(c.id);
        return (
          <div className="flex items-center justify-end gap-0.5">
            {canOp && !c.retiredAt && (
              <>
                <Button
                  variant="ghost"
                  size="icon"
                  title="手动运行"
                  aria-label={`手动运行 ${c.name}`}
                  onClick={() => openRunDialog([c])}
                >
                  <Play className="text-primary" />
                </Button>
                <Button
                  variant="ghost"
                  size="icon"
                  title={isRefreshing ? '正在更新表结构…' : '更新表结构'}
                  aria-label={`更新表结构 ${c.name}`}
                  disabled={isRefreshing}
                  onClick={() => void handleRefreshSingleSchema(c)}
                >
                  {isRefreshing ? (
                    <Loader2 className="animate-spin text-warning" />
                  ) : (
                    <DatabaseBackup className="text-warning" />
                  )}
                </Button>
                <Button
                  variant="ghost"
                  size="icon"
                  title={c.paused ? '恢复采集' : '暂停采集'}
                  aria-label={`${c.paused ? '恢复采集' : '暂停采集'} ${c.name}`}
                  onClick={() => void handleTogglePause(c)}
                >
                  {c.paused ? <PlayCircle className="text-success" /> : <PauseCircle className="text-warning" />}
                </Button>
                <Button
                  variant="ghost"
                  size="icon"
                  title="退役此采集表"
                  aria-label={`退役 ${c.name}`}
                  onClick={() => setRetireTargets([c])}
                >
                  <ArchiveX className="text-destructive" />
                </Button>
              </>
            )}
            {canOp && Boolean(c.retiredAt) && (
              <Button
                variant="ghost"
                size="icon"
                title="恢复路由"
                aria-label={`恢复路由 ${c.name}`}
                onClick={() => void handleRestore(c)}
              >
                <ArchiveRestore className="text-success" />
              </Button>
            )}
            <Button variant="ghost" size="icon" title="详情治理" aria-label={`详情治理 ${c.name}`} asChild>
              <Link to={`/table/detail/${encodeURIComponent(c.id)}`}>
                <ExternalLink />
              </Link>
            </Button>
          </div>
        );
      },
    });

    return cols;
  }, [hasOperateSources, canOperateSource, hiddenCols, groupStartIds, refreshingIds, dayCutStatus, sources, defaultTargetIds]);

  const emptyContent = (
    <div className="flex flex-col items-center gap-2 py-4">
      <div className="text-sm font-medium text-foreground">
        {chips.length > 0
          ? '没有匹配的采集表'
          : filters.scope === 'retired'
            ? '暂无已退役采集表'
            : filters.scope === 'paused'
              ? '暂无暂停中的采集表'
              : '暂无采集表'}
      </div>
      <div className="max-w-md text-xs text-muted-foreground">
        {chips.length > 0
          ? '当前筛选条件下没有匹配结果，可以放宽条件或清除筛选。'
          : filters.scope === 'retired'
            ? '退役采集表会保留在当前历史入口中，统计、流水和日志不会随退役消失。'
            : filters.scope === 'paused'
              ? '没有因表停采或采集源/目标端停用而暂停的采集定义。'
              : '当前还没有配置任何采集表。点击下方按钮新增采集表后，即可进行批量采集、调度与结构维护。'}
      </div>
      <div className="pt-1">
        {chips.length > 0 ? (
          <Button variant="outline" size="sm" onClick={resetFilters}>
            <RotateCcw className="size-3.5" />
            清除筛选
          </Button>
        ) : hasOperateSources && filters.scope === 'active' ? (
          <Button size="sm" asChild>
            <Link to="/table/batch-add">
              <Plus />
              新增采集表
            </Link>
          </Button>
        ) : null}
      </div>
    </div>
  );

  const singleSourceValue = filters.sourceIds.length === 1 ? filters.sourceIds[0] : '';

  return (
    <div className="space-y-4">
      <PageHeader
        title="采集表管理"
        subtitle="统一维护采集表路由生命周期、高级筛选、批量操作与结构更新。"
        actions={
          <>
            <DropdownMenu>
              <DropdownMenuTrigger asChild>
                <Button variant="outline" size="sm">
                  <SlidersHorizontal />
                  显示设置
                </Button>
              </DropdownMenuTrigger>
              <DropdownMenuContent align="end" className="w-56">
                <div className="px-2.5 py-1 text-[11px] font-medium text-muted-foreground">列显示</div>
                {OPTIONAL_COLUMNS.map(col => {
                  const visible = !hiddenCols.includes(col.key);
                  return (
                    <DropdownMenuItem
                      key={col.key}
                      onSelect={e => {
                        e.preventDefault();
                        toggleColumn(col.key);
                      }}
                    >
                      <Checkbox checked={visible} className="pointer-events-none" />
                      <span>{col.title}</span>
                    </DropdownMenuItem>
                  );
                })}
                <DropdownMenuSeparator />
                <div className="px-2.5 py-1 text-[11px] font-medium text-muted-foreground">分组</div>
                <DropdownMenuItem
                  onSelect={e => {
                    e.preventDefault();
                    toggleGroupBySource();
                  }}
                >
                  <Checkbox checked={groupBySource} className="pointer-events-none" />
                  <div className="min-w-0">
                    <div>按采集源分组</div>
                    <div className="text-[11px] text-muted-foreground">按源排序并用分隔线区隔</div>
                  </div>
                </DropdownMenuItem>
              </DropdownMenuContent>
            </DropdownMenu>

            <Button
              variant="outline"
              size="sm"
              disabled={!collections.length}
              onClick={handleExportCurrentPage}
            >
              <Download />
              导出本页
            </Button>

            {isAdmin && (
              <DropdownMenu>
                <DropdownMenuTrigger asChild>
                  <Button variant="outline" size="sm" disabled={schemaNeedBusy}>
                    {schemaNeedBusy ? <Loader2 className="animate-spin" /> : <DatabaseBackup />}
                    结构更新
                    <ChevronDown className="size-3.5 opacity-70" />
                  </Button>
                </DropdownMenuTrigger>
                <DropdownMenuContent align="end">
                  <DropdownMenuItem onSelect={() => void handleRefreshNeededSchema()}>
                    <RefreshCw />
                    按需更新表信息
                  </DropdownMenuItem>
                  <DropdownMenuItem
                    className="text-destructive focus:text-destructive"
                    onSelect={() => setSchemaAllOpen(true)}
                  >
                    <AlertCircle />
                    强制更新全部表信息
                  </DropdownMenuItem>
                </DropdownMenuContent>
              </DropdownMenu>
            )}

            <Button variant="outline" size="sm" onClick={() => void refetch()} disabled={isFetching}>
              <RefreshCw className={isFetching ? 'animate-spin' : ''} />
              刷新
            </Button>

            {hasOperateSources && (
              <Button size="sm" asChild>
                <Link to="/table/batch-add">
                  <Plus />
                  批量添加采集表
                </Link>
              </Button>
            )}
          </>
        }
      />

      <Card>
        <CardContent className="py-3">
          <div className="flex flex-wrap items-center gap-2.5">
            <form
              className="relative flex w-full items-center sm:w-64 lg:w-72 xl:w-80 2xl:w-96"
              onSubmit={e => {
                e.preventDefault();
                applyFilters({ ...filters, q: keywordInput.trim() });
              }}
            >
              <Search className="pointer-events-none absolute left-2.5 top-1/2 size-4 -translate-y-1/2 text-muted-foreground" />
              <Input
                className="pl-8 pr-7"
                placeholder="源表 / 目标表 / 目标端 / ID"
                value={keywordInput}
                onChange={e => {
                  setKeywordInput(e.target.value);
                  if (!e.target.value && filters.q) {
                    applyFilters({ ...filters, q: '' });
                  }
                }}
              />
              {keywordInput && (
                <button
                  type="button"
                  aria-label="清空关键字"
                  onClick={() => {
                    setKeywordInput('');
                    if (filters.q) applyFilters({ ...filters, q: '' });
                  }}
                  className="absolute right-2 top-1/2 -translate-y-1/2 cursor-pointer text-muted-foreground hover:text-foreground"
                >
                  <X className="size-3.5" />
                </button>
              )}
            </form>

            <DropdownMenu>
              <DropdownMenuTrigger asChild>
                <Button
                  variant="outline"
                  size="sm"
                  className={`h-9 w-36 justify-between font-normal ${filters.statuses.length ? 'border-primary/50 text-primary' : ''}`}
                >
                  <span className="truncate">{statusTriggerLabel}</span>
                  <ChevronDown className="size-3.5 shrink-0 opacity-60" />
                </Button>
              </DropdownMenuTrigger>
              <DropdownMenuContent align="start" className="w-48">
                {COLLECTION_STATUS_OPTIONS.map(opt => {
                  const checked = filters.statuses.includes(opt.value);
                  return (
                    <DropdownMenuItem
                      key={opt.value}
                      onSelect={e => {
                        e.preventDefault();
                        toggleStatusFilter(opt.value);
                      }}
                    >
                      <Checkbox checked={checked} className="pointer-events-none" />
                      <span>{opt.label}</span>
                    </DropdownMenuItem>
                  );
                })}
                {filters.statuses.length > 0 && (
                  <>
                    <DropdownMenuSeparator />
                    <DropdownMenuItem onSelect={() => applyFilters({ ...filters, statuses: [] })}>
                      <RotateCcw />
                      清除状态筛选
                    </DropdownMenuItem>
                  </>
                )}
              </DropdownMenuContent>
            </DropdownMenu>

            <div className="w-40">
              <NativeSelect
                value={singleSourceValue}
                onChange={e => applyFilters({ ...filters, sourceIds: e.target.value ? [e.target.value] : [] })}
              >
                <option value="">{filters.sourceIds.length > 1 ? `多选源 (${filters.sourceIds.length})` : '全部采集源'}</option>
                {readerOptions.map(d => (
                  <option key={d.value} value={d.value}>{d.label}</option>
                ))}
              </NativeSelect>
            </div>

            <div className="inline-flex rounded-md border border-border bg-muted p-0.5">
              {SCOPE_OPTIONS.map(s => (
                <button
                  key={s.value}
                  type="button"
                  onClick={() => applyFilters({ ...filters, scope: s.value as ScopeValue })}
                  className={`cursor-pointer rounded-sm px-2.5 py-1 text-xs font-medium transition-colors ${
                    filters.scope === s.value
                      ? 'bg-card text-foreground shadow-2xs'
                      : 'text-muted-foreground hover:text-foreground'
                  }`}
                >
                  {s.label}
                </button>
              ))}
            </div>

            <Button
              variant="outline"
              size="sm"
              className={panelActiveCount > 0 ? 'border-primary/50 text-primary' : ''}
              onClick={() => setFilterPanelOpen(true)}
            >
              <Filter />
              筛选
              {panelActiveCount > 0 && (
                <Badge variant="default" className="ml-0.5 px-1.5 py-0 text-[10px]">
                  {panelActiveCount}
                </Badge>
              )}
            </Button>

            <div className="ml-auto flex items-center gap-2">
              <Button
                size="sm"
                onClick={() => applyFilters({ ...filters, q: keywordInput.trim() })}
              >
                查询
              </Button>
              <Button variant="ghost" size="sm" onClick={resetFilters}>
                重置
              </Button>
              <span className="text-xs text-muted-foreground whitespace-nowrap">
                共 {totalCount} 条
              </span>
            </div>
          </div>

          <TableFilterChips
            chips={chips}
            total={totalCount}
            onRemove={handleRemoveChip}
            onClearAll={resetFilters}
          />

          {hasOperateSources && selectedRows.length > 0 && (
            <div className="mt-3 flex flex-wrap items-center gap-2 rounded-md border border-primary/25 bg-primary/5 px-3 py-2">
              <span className="text-xs font-semibold text-primary">
                已选择 {selectedRows.length} 行
              </span>
              <Button
                variant="ghost"
                size="sm"
                className="h-7 px-2 text-xs text-muted-foreground"
                onClick={() => setRowSelection({})}
              >
                取消选择
              </Button>
              <div className="ml-auto flex flex-wrap items-center gap-2">
                {filters.scope === 'retired' ? (
                  <Button
                    size="sm"
                    disabled={bulkBusy}
                    onClick={() => void handleBatchRestore()}
                  >
                    <ArchiveRestore />
                    批量恢复路由
                  </Button>
                ) : (
                  <>
                    <Button
                      size="sm"
                      disabled={bulkBusy}
                      onClick={() => openRunDialog(selectedRows)}
                    >
                      <Play />
                      批量采集
                    </Button>
                    <Button
                      size="sm"
                      variant="secondary"
                      disabled={bulkBusy}
                      onClick={() => setFillbackOpen(true)}
                    >
                      <CalendarSync />
                      补采数据
                    </Button>
                    <Button
                      size="sm"
                      variant="outline"
                      disabled={bulkBusy}
                      onClick={() => setBatchUpdateOpen(true)}
                    >
                      <Pencil />
                      批量修改
                    </Button>
                    {hasSelectedActive && (
                      <Button
                        size="sm"
                        variant="outline"
                        disabled={bulkBusy}
                        onClick={() => void handleBatchPause(true)}
                      >
                        <PauseCircle />
                        批量暂停
                      </Button>
                    )}
                    {hasSelectedPaused && (
                      <Button
                        size="sm"
                        variant="outline"
                        disabled={bulkBusy}
                        onClick={() => void handleBatchPause(false)}
                      >
                        <PlayCircle />
                        批量恢复
                      </Button>
                    )}
                    <Button
                      size="sm"
                      variant="destructive"
                      disabled={bulkBusy}
                      onClick={() => setRetireTargets(selectedRows)}
                    >
                      <ArchiveX />
                      批量退役
                    </Button>
                  </>
                )}
              </div>
            </div>
          )}
        </CardContent>
      </Card>

      <Card>
        <DataTable
          columns={columns}
          data={collections}
          loading={isFetching}
          emptyContent={emptyContent}
          getRowId={c => c.id}
          pageSize={20}
          pageSizeOptions={[15, 20, 30, 50, 100]}
          pagination={pagination}
          onPaginationChange={updater => {
            setRowSelection({});
            setPagination(updater);
          }}
          manualPagination
          pageCount={totalPages}
          totalRows={totalCount}
          manualSorting
          sorting={sorting}
          onSortingChange={handleSortingChange}
          enableRowSelection={row => canOperateSource(row.original.sourceId)}
          rowSelection={rowSelection}
          onRowSelectionChange={setRowSelection}
          getRowClassName={row => (groupStartIds.has(row.id) ? 'border-t-2 border-t-border' : undefined)}
        />
      </Card>

      <TableFilterPanel
        open={filterPanelOpen}
        onOpenChange={setFilterPanelOpen}
        filters={filters}
        onChange={applyFilters}
        onReset={resetFilters}
        sources={readerOptions}
        targets={targetOptions}
      />

      <BatchUpdateDialog
        open={batchUpdateOpen}
        onOpenChange={setBatchUpdateOpen}
        collectionIds={selectedIds}
        onUpdated={() => {
          setRowSelection({});
          invalidate();
        }}
      />

      <FillbackDialog
        open={fillbackOpen}
        onOpenChange={setFillbackOpen}
        collectionIds={selectedIds}
        defaultDate={resolveBizDate(dayCutStatus)}
        onSubmitted={() => {
          void qc.invalidateQueries({ queryKey: ['fillbacks'] });
          void qc.invalidateQueries({ queryKey: ['executions'] });
        }}
      />

      <SchemaUpdateAllDialog
        open={schemaAllOpen}
        onOpenChange={setSchemaAllOpen}
        onCompleted={invalidate}
      />

      <FailureDrawer
        open={failureDrawer.open}
        onOpenChange={open => setFailureDrawer(prev => ({ ...prev, open }))}
        collectionId={failureDrawer.col?.id || null}
        fallbackExecutionId={failureDrawer.col?.lastExecId}
        collectionLabel={
          failureDrawer.col
            ? `${fmtRoute(failureDrawer.col.sourceSchema, failureDrawer.col.sourceTable)} (${failureDrawer.col.id})`
            : undefined
        }
      />

      <Dialog open={Boolean(runTargets?.length)} onOpenChange={val => !val && setRunTargets(null)}>
        <DialogContent className="max-w-md">
          <DialogHeader>
            <DialogTitle>
              {runTargets && runTargets.length > 1 ? `批量采集 (${runTargets.length} 张表)` : '手动运行采集表'}
            </DialogTitle>
          </DialogHeader>
          <DialogBody className="space-y-3">
            {runTargets && runTargets.length === 1 ? (
              <div className="text-sm">
                目标表：<span className="font-mono font-medium">{runTargets[0].name}</span>
              </div>
            ) : (
              <div className="text-sm text-muted-foreground">
                将为选中的 <span className="font-semibold text-foreground">{runTargets?.length || 0}</span> 张采集表提交手动采集任务。
              </div>
            )}
            <div className="space-y-1.5">
              <Label>业务日期（YYYY-MM-DD）</Label>
              <Input type="date" value={runBizDate} onChange={e => setRunBizDate(e.target.value)} />
            </div>
          </DialogBody>
          <DialogFooter>
            <Button variant="outline" onClick={() => setRunTargets(null)} disabled={running}>取消</Button>
            <Button disabled={running} onClick={() => void handleRunConfirm()}>
              {running ? '提交中…' : '立即执行'}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <ConfirmDialog
        open={Boolean(retireTargets?.length)}
        onOpenChange={val => !val && setRetireTargets(null)}
        title={retireTargets && retireTargets.length > 1 ? '批量退役采集路由' : '退役采集路由'}
        description={
          retireTargets && retireTargets.length > 1
            ? `确定要退役选中的 ${retireTargets.length} 张采集表吗？退役后路由、历史统计和日志仍保留，可在「已退役」视图中恢复。`
            : `确定要退役「${retireTargets?.[0]?.name}」(${retireTargets?.[0]?.id}) 吗？退役后路由仍保留，可在「已退役」视图中恢复。`
        }
        confirmText="确认退役"
        destructive
        loading={retireBusy}
        onConfirm={handleRetireConfirm}
      />

      <ConfirmDialog
        open={Boolean(killTarget)}
        onOpenChange={val => !val && setKillTarget(null)}
        title="中止采集任务"
        description={`将中止「${killTarget ? fmtRoute(killTarget.sourceSchema, killTarget.sourceTable) : ''}」正在运行的任务 (${killTarget?.lastExecId || ''})，已写入的数据会保留。`}
        confirmText="中止任务"
        destructive
        loading={killBusy}
        onConfirm={handleKillConfirm}
      />
    </div>
  );
}
