import { useEffect, useMemo, useRef, useState } from 'react';
import { useSearchParams } from 'react-router-dom';
import {
  Calendar,
  ChevronDown,
  ChevronUp,
  Copy,
  Loader2,
  RefreshCw,
  RotateCcw,
  Search,
  Square,
  Trash2,
  X,
} from 'lucide-react';
import { toast } from 'sonner';
import { CollectionPicker } from '@/components/common/collection-picker';
import { HistoryCleanupDialog } from '@/components/common/history-cleanup-dialog';
import { PageHeader } from '@/components/common/page-header';
import { StatusBadge } from '@/components/common/status-badge';
import { Alert } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent } from '@/components/ui/card';
import { Input } from '@/components/ui/input';
import { NativeSelect } from '@/components/ui/native-select';
import { Switch } from '@/components/ui/switch';
import { useAuth } from '@/hooks/use-auth';
import {
  formatBytes,
  formatDuration,
  formatNumber,
  formatTimestamp,
  isTerminalStatus,
  triggerTypeLabel,
} from '@/lib/format';
import { cn } from '@/lib/utils';
import { taskService } from '@/services';
import type { Execution, LogEntry } from '@/types';

const EXEC_PAGE_SIZE = 30;

const STATUS_FILTERS: Array<{ value: string; label: string }> = [
  { value: '', label: '全部状态' },
  { value: 'running', label: '运行中' },
  { value: 'dispatched', label: '已派发' },
  { value: 'pending', label: '等待中' },
  { value: 'failed', label: '失败' },
  { value: 'succeeded', label: '成功' },
  { value: 'cancelled', label: '已取消' },
];

function isActiveStatus(status?: string | null): boolean {
  const s = (status || '').toLowerCase();
  return s === 'running' || s === 'dispatched' || s === 'pending' || s === 'queued';
}

function pickPreferredExecution(items: Execution[]): Execution | null {
  if (items.length === 0) return null;
  return items.find(ex => isActiveStatus(ex.status)) || items[0];
}

export function LogsPage() {
  const { authEnabled, token, isAdmin, canOperateSource } = useAuth();
  const [searchParams, setSearchParams] = useSearchParams();
  const execId = searchParams.get('executionId') || '';

  const [filterColId, setFilterColId] = useState('');
  const [filterStatus, setFilterStatus] = useState('');
  const [filterBizDate, setFilterBizDate] = useState('');
  const [onlyWithLogs, setOnlyWithLogs] = useState(false);

  const [execIdInput, setExecIdInput] = useState(execId);
  const [executions, setExecutions] = useState<Execution[]>([]);
  const [execTotal, setExecTotal] = useState(0);
  const [execPage, setExecPage] = useState(0);
  const [loadingList, setLoadingList] = useState(false);
  const [listError, setListError] = useState('');

  const [currentExec, setCurrentExec] = useState<Execution | null>(null);
  const [logs, setLogs] = useState<LogEntry[]>([]);
  const [autoScroll, setAutoScroll] = useState(true);
  const [streamState, setStreamState] = useState<'idle' | 'connecting' | 'streaming' | 'closed' | 'error'>('idle');
  const [streamError, setStreamError] = useState('');
  const [acting, setActing] = useState(false);
  const [cleanupOpen, setCleanupOpen] = useState(false);

  const esRef = useRef<EventSource | null>(null);
  const lastSeqRef = useRef(0);
  const boxRef = useRef<HTMLDivElement | null>(null);
  const listReqRef = useRef(0);
  const streamReqRef = useRef(0);
  const pendingAutoSelectRef = useRef(false);
  const autoScrollRef = useRef(autoScroll);
  autoScrollRef.current = autoScroll;

  useEffect(() => {
    setExecIdInput(execId);
  }, [execId]);

  const selectExecution = (id: string) => {
    if (id) {
      setSearchParams({ executionId: id }, { replace: true });
    } else {
      setSearchParams({}, { replace: true });
    }
  };

  const loadExecutions = async (
    opts: {
      page?: number;
      append?: boolean;
      colId?: string;
      status?: string;
      bizDate?: string;
      hasLogs?: boolean;
      autoSelect?: boolean;
    } = {}
  ) => {
    const page = opts.page ?? 0;
    const append = opts.append ?? false;
    const colId = opts.colId ?? filterColId;
    const status = opts.status ?? filterStatus;
    const bizDate = opts.bizDate ?? filterBizDate;
    const hasLogs = opts.hasLogs ?? onlyWithLogs;
    const autoSelect = opts.autoSelect ?? false;

    const reqId = ++listReqRef.current;
    setLoadingList(true);
    setListError('');
    try {
      const res = await taskService.listExecutionsPage({
        collectionId: colId || undefined,
        status: status || undefined,
        bizDate: bizDate || undefined,
        hasLogs,
        page,
        pageSize: EXEC_PAGE_SIZE,
      });
      if (reqId !== listReqRef.current) return;
      setExecTotal(res.total);
      setExecPage(page);
      setExecutions(prev => {
        if (!append) return res.executions;
        const seen = new Set(prev.map(x => x.id));
        return [...prev, ...res.executions.filter(x => !seen.has(x.id))];
      });
      if (autoSelect && !append) {
        const preferred = pickPreferredExecution(res.executions);
        if (preferred) {
          selectExecution(preferred.id);
        }
      }
    } catch (err) {
      if (reqId !== listReqRef.current) return;
      setListError(err instanceof Error ? err.message : '加载执行记录失败');
    } finally {
      if (reqId === listReqRef.current) {
        setLoadingList(false);
      }
    }
  };

  useEffect(() => {
    const shouldAutoSelect = pendingAutoSelectRef.current;
    pendingAutoSelectRef.current = false;
    void loadExecutions({
      page: 0,
      append: false,
      colId: filterColId,
      status: filterStatus,
      bizDate: filterBizDate,
      hasLogs: onlyWithLogs,
      autoSelect: shouldAutoSelect,
    });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [filterColId, filterStatus, filterBizDate, onlyWithLogs]);

  const currentInList = useMemo(
    () => Boolean(currentExec && executions.some(ex => ex.id === currentExec.id)),
    [currentExec, executions]
  );

  const currentIndex = useMemo(
    () => (execId ? executions.findIndex(ex => ex.id === execId) : -1),
    [execId, executions]
  );

  const closeStream = () => {
    if (esRef.current) {
      esRef.current.close();
      esRef.current = null;
    }
  };

  const openStream = async (id: string, reset = true) => {
    const reqId = ++streamReqRef.current;
    closeStream();
    setStreamError('');
    if (reset) {
      setLogs([]);
      lastSeqRef.current = 0;
      setCurrentExec(null);
    }
    if (!id) {
      setStreamState('idle');
      return;
    }

    let initial: Execution;
    try {
      initial = await taskService.getExecution(id);
      if (reqId !== streamReqRef.current) return;
      setCurrentExec(initial);
    } catch (err) {
      if (reqId !== streamReqRef.current) return;
      setStreamState('error');
      setStreamError(err instanceof Error ? err.message : '无法获取执行信息');
      return;
    }

    setStreamState('connecting');
    const url = taskService.buildStreamURL(id, lastSeqRef.current, authEnabled ? token : null);
    const es = new EventSource(url);
    esRef.current = es;

    es.onopen = () => {
      if (reqId === streamReqRef.current && esRef.current === es) {
        setStreamState('streaming');
      }
    };

    es.addEventListener('log', (evt: MessageEvent) => {
      if (reqId !== streamReqRef.current) return;
      try {
        const entry = JSON.parse(evt.data) as LogEntry;
        if (entry.seq > lastSeqRef.current) {
          lastSeqRef.current = entry.seq;
          setLogs(prev => [...prev, entry]);
          if (autoScrollRef.current) {
            requestAnimationFrame(() => {
              if (boxRef.current) boxRef.current.scrollTop = boxRef.current.scrollHeight;
            });
          }
        }
      } catch {
        // Ignore malformed frame
      }
    });

    es.addEventListener('status', (evt: MessageEvent) => {
      if (reqId !== streamReqRef.current) return;
      try {
        const ex = JSON.parse(evt.data) as Execution;
        setCurrentExec(prev => (prev && !ex.sourceId ? { ...ex, sourceId: prev.sourceId } : ex));
        setExecutions(prev =>
          prev.map(item => (item.id === ex.id ? { ...item, ...ex, sourceId: ex.sourceId || item.sourceId } : item))
        );
        if (isTerminalStatus(ex.status)) {
          setStreamState('closed');
          closeStream();
        }
      } catch {
        // Ignore malformed frame
      }
    });

    es.onerror = () => {
      if (reqId !== streamReqRef.current || esRef.current !== es) return;
      if (isTerminalStatus(initial.status)) {
        setStreamState('closed');
      } else {
        setStreamState('error');
        setStreamError('SSE 连接中断或无权限访问日志（请确认当前账号有该源的 OPERATE 权限）');
      }
      closeStream();
    };
  };

  useEffect(() => {
    void openStream(execId, true);
    return () => {
      streamReqRef.current += 1;
      closeStream();
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [execId, authEnabled, token]);

  const canOperateCurrent = useMemo(() => {
    if (!currentExec) return false;
    if (isAdmin) return true;
    return Boolean(currentExec.sourceId && canOperateSource(currentExec.sourceId));
  }, [currentExec, isAdmin, canOperateSource]);

  const handleCancel = async () => {
    if (!currentExec) return;
    setActing(true);
    try {
      const updated = await taskService.cancelExecution(currentExec.id);
      setCurrentExec(prev => (prev && !updated.sourceId ? { ...updated, sourceId: prev.sourceId } : updated));
      toast.info('已发送取消指令');
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '取消失败');
    } finally {
      setActing(false);
    }
  };

  const handleRerun = async () => {
    if (!currentExec) return;
    setActing(true);
    try {
      const next = await taskService.rerunExecution(currentExec.id);
      toast.success(`已发起重跑 ${next.id}`);
      await loadExecutions({ page: 0, append: false });
      selectExecution(next.id);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '重跑失败');
    } finally {
      setActing(false);
    }
  };

  const copyText = async (text: string, label: string) => {
    try {
      await navigator.clipboard.writeText(text);
      toast.success(`${label}已复制`);
    } catch {
      toast.warning('复制失败，请手动复制');
    }
  };

  const hasFilters = Boolean(filterColId || filterStatus || filterBizDate || onlyWithLogs);

  const resetFilters = () => {
    pendingAutoSelectRef.current = false;
    setFilterColId('');
    setFilterStatus('');
    setFilterBizDate('');
    setOnlyWithLogs(false);
  };

  const streamBadgeVariant =
    streamState === 'streaming'
      ? 'success'
      : streamState === 'connecting'
        ? 'info'
        : streamState === 'error'
          ? 'destructive'
          : 'secondary';
  const streamText =
    streamState === 'streaming'
      ? '实时流已连接'
      : streamState === 'connecting'
        ? '连接中…'
        : streamState === 'closed'
          ? '流已结束'
          : streamState === 'error'
            ? '连接异常'
            : '未连接';

  const hasMoreExecs = executions.length < execTotal;
  const currentIsTerminal = Boolean(currentExec && isTerminalStatus(currentExec.status));

  const renderExecItem = (ex: Execution, opts?: { pinned?: boolean }) => {
    const active = ex.id === execId;
    const displayTime = formatTimestamp(ex.startedAt || ex.createdAt);
    const noLogs = isTerminalStatus(ex.status) && ex.lastLogSeq <= 0;

    return (
      <button
        key={opts?.pinned ? `pinned-${ex.id}` : ex.id}
        type="button"
        title={ex.id}
        onClick={() => selectExecution(ex.id)}
        className={cn(
          'w-full cursor-pointer border-b border-border/70 px-3 py-2.5 text-left transition-colors last:border-b-0 hover:bg-accent/50',
          active && 'bg-accent/80 ring-1 ring-inset ring-primary/30'
        )}
      >
        <div className="flex items-center justify-between gap-2">
          <div className="flex min-w-0 items-center gap-1.5">
            <StatusBadge status={ex.status} />
            <span className="truncate font-mono text-xs font-medium text-foreground">
              {ex.bizDate || '-'}
            </span>
          </div>
          <div className="flex shrink-0 items-center gap-1">
            {opts?.pinned && (
              <Badge variant="outline" className="px-1.5 py-0 text-[10px]">
                当前
              </Badge>
            )}
            <Badge variant="secondary" className="px-1.5 py-0 text-[10px]">
              {triggerTypeLabel(ex.triggerType)}
            </Badge>
          </div>
        </div>
        {!filterColId && (
          <div className="mt-1 truncate text-xs font-medium text-foreground/90">{ex.jobName}</div>
        )}
        <div className="mt-1 flex flex-wrap items-center justify-between gap-x-2 gap-y-0.5 font-mono text-[11px] text-muted-foreground">
          <span>{displayTime}</span>
          <span>
            {formatDuration(ex.startedAt, ex.finishedAt)} · {formatNumber(ex.totalRows)} 行
          </span>
        </div>
        {noLogs && (
          <div className="mt-0.5 text-[11px] text-muted-foreground/80">无日志输出</div>
        )}
      </button>
    );
  };

  return (
    <div className="space-y-4">
      <PageHeader
        title="实时日志"
        actions={
          <>
            {isAdmin && (
              <Button variant="outline" size="sm" onClick={() => setCleanupOpen(true)}>
                <Trash2 />清理历史日志
              </Button>
            )}
            <Button
              variant="outline"
              size="sm"
              onClick={() => void loadExecutions({ page: 0, append: false })}
              disabled={loadingList}
            >
              <RefreshCw className={loadingList ? 'animate-spin' : ''} />刷新列表
            </Button>
            {currentExec && canOperateCurrent && (
              !currentIsTerminal ? (
                <Button variant="destructive" size="sm" disabled={acting} onClick={() => void handleCancel()}>
                  <Square />取消
                </Button>
              ) : (
                <Button variant="secondary" size="sm" disabled={acting} onClick={() => void handleRerun()}>
                  <RotateCcw />重跑
                </Button>
              )
            )}
          </>
        }
      />

      <Card>
        <CardContent className="flex flex-wrap items-center gap-2.5 py-3">
          <CollectionPicker
            className="w-60"
            value={filterColId}
            onChange={next => {
              pendingAutoSelectRef.current = Boolean(next);
              setFilterColId(next);
            }}
            placeholder="按采集表筛选"
            allLabel="全部采集表"
          />
          <div
            className={cn(
              'relative flex h-9 shrink-0 items-center',
              filterBizDate ? 'w-44' : 'w-32 focus-within:rounded-md focus-within:ring-2 focus-within:ring-ring'
            )}
          >
            {!filterBizDate && (
              <div className="pointer-events-none flex h-9 w-full items-center gap-1.5 rounded-md border border-input bg-background px-2.5 text-xs text-muted-foreground shadow-2xs">
                <Calendar className="size-3.5 shrink-0" />
                <span>全部日期</span>
              </div>
            )}
            <Input
              type="date"
              aria-label="按业务日期筛选"
              className={cn(
                'h-9 min-w-0 flex-1 font-mono text-xs',
                !filterBizDate && 'absolute inset-0 cursor-pointer opacity-0'
              )}
              value={filterBizDate}
              onClick={e => {
                const el = e.currentTarget as HTMLInputElement & { showPicker?: () => void };
                try {
                  el.showPicker?.();
                } catch {
                  // Ignore browsers that block programmatic picker opening
                }
              }}
              onChange={e => setFilterBizDate(e.target.value)}
            />
            {filterBizDate && (
              <button
                type="button"
                aria-label="清除业务日期"
                onClick={() => setFilterBizDate('')}
                className="ml-1 shrink-0 cursor-pointer rounded-sm p-1 text-muted-foreground hover:bg-accent hover:text-foreground"
              >
                <X className="size-3.5" />
              </button>
            )}
          </div>
          <div className="w-32 shrink-0">
            <NativeSelect
              aria-label="按状态筛选"
              className="h-9 text-xs"
              value={filterStatus}
              onChange={e => setFilterStatus(e.target.value)}
            >
              {STATUS_FILTERS.map(opt => (
                <option key={opt.value} value={opt.value}>
                  {opt.label}
                </option>
              ))}
            </NativeSelect>
          </div>
          <div className="flex items-center gap-2 px-1 text-xs">
            <Switch id="only-with-logs" checked={onlyWithLogs} onCheckedChange={setOnlyWithLogs} />
            <label htmlFor="only-with-logs" className="cursor-pointer whitespace-nowrap text-muted-foreground">
              仅看有日志
            </label>
          </div>
          {hasFilters && (
            <Button variant="ghost" size="sm" className="h-8 text-xs" onClick={resetFilters}>
              重置筛选
            </Button>
          )}
          <form
            className="relative ml-auto flex w-full max-w-xs items-center gap-1.5"
            onSubmit={e => {
              e.preventDefault();
              const trimmed = execIdInput.trim();
              if (trimmed) {
                selectExecution(trimmed);
              }
            }}
          >
            <Search className="pointer-events-none absolute left-2.5 size-3.5 text-muted-foreground" />
            <Input
              className="h-9 pl-8 font-mono text-xs"
              placeholder="输入执行 ID 直达"
              value={execIdInput}
              onChange={e => setExecIdInput(e.target.value)}
            />
            <Button type="submit" variant="secondary" size="sm" className="h-9 shrink-0">
              打开
            </Button>
          </form>
        </CardContent>
      </Card>

      <div className="grid grid-cols-1 gap-4 lg:grid-cols-[320px_minmax(0,1fr)]">
        <Card className="flex max-h-[calc(100vh-270px)] min-h-[320px] flex-col overflow-hidden">
          <div className="flex items-center justify-between border-b border-border px-3 py-2 text-xs">
            <span className="font-medium text-foreground">执行记录</span>
            <span className="font-mono text-muted-foreground">
              {executions.length}/{execTotal}
            </span>
          </div>
          <div className="flex-1 overflow-y-auto">
            {currentExec && !currentInList && renderExecItem(currentExec, { pinned: true })}
            {listError ? (
              <div className="p-4 text-center text-xs text-destructive">{listError}</div>
            ) : loadingList && executions.length === 0 ? (
              <div className="flex items-center justify-center gap-2 py-12 text-xs text-muted-foreground">
                <Loader2 className="size-3.5 animate-spin" />
                正在加载…
              </div>
            ) : executions.length === 0 ? (
              <div className="px-4 py-12 text-center text-xs text-muted-foreground">
                暂无匹配的执行记录
              </div>
            ) : (
              executions.map(ex => renderExecItem(ex))
            )}
          </div>
          {hasMoreExecs && (
            <div className="border-t border-border p-2">
              <Button
                variant="outline"
                size="sm"
                className="w-full"
                disabled={loadingList}
                onClick={() => void loadExecutions({ page: execPage + 1, append: true })}
              >
                {loadingList ? '加载中…' : `加载更多（剩余 ${execTotal - executions.length} 条）`}
              </Button>
            </div>
          )}
        </Card>

        <div className="flex min-w-0 flex-col gap-3">
          <Card>
            <CardContent className="flex flex-wrap items-center gap-x-4 gap-y-2 py-2.5 text-xs">
              {currentExec ? (
                <>
                  <StatusBadge status={currentExec.status} />
                  <span className="font-mono">业务日期: {currentExec.bizDate || '-'}</span>
                  <Badge variant="secondary">{triggerTypeLabel(currentExec.triggerType)}</Badge>
                  <span className="font-mono">Worker: {currentExec.workerId || '-'}</span>
                  <span className="font-mono">行数: {formatNumber(currentExec.totalRows)}</span>
                  <span className="font-mono">字节: {formatBytes(currentExec.totalBytes)}</span>
                  <span className="font-mono">
                    耗时: {formatDuration(currentExec.startedAt, currentExec.finishedAt)}
                  </span>
                  <button
                    type="button"
                    className="inline-flex cursor-pointer items-center gap-1 font-mono text-muted-foreground hover:text-foreground"
                    title="复制执行 ID"
                    onClick={() => void copyText(currentExec.id, '执行 ID')}
                  >
                    <Copy className="size-3" />
                    <span className="max-w-[140px] truncate">{currentExec.id}</span>
                  </button>
                </>
              ) : (
                <span className="text-muted-foreground">未选择执行记录</span>
              )}
              <div className="ml-auto flex flex-wrap items-center gap-2">
                <Badge variant={streamBadgeVariant}>{streamText}</Badge>
                <div className="flex items-center gap-1.5">
                  <Switch id="auto-scroll" checked={autoScroll} onCheckedChange={setAutoScroll} />
                  <label htmlFor="auto-scroll" className="cursor-pointer text-muted-foreground">
                    自动滚动
                  </label>
                </div>
                <Button
                  variant="ghost"
                  size="icon"
                  className="size-7"
                  title="上一条（更新）"
                  disabled={currentIndex <= 0}
                  onClick={() => selectExecution(executions[currentIndex - 1].id)}
                >
                  <ChevronUp className="size-4" />
                </Button>
                <Button
                  variant="ghost"
                  size="icon"
                  className="size-7"
                  title="下一条（更早）"
                  disabled={currentIndex < 0 || currentIndex >= executions.length - 1}
                  onClick={() => selectExecution(executions[currentIndex + 1].id)}
                >
                  <ChevronDown className="size-4" />
                </Button>
                <Button
                  variant="ghost"
                  size="sm"
                  className="h-7 px-2"
                  onClick={() => void copyText(logs.map(l => l.data).join(''), '日志')}
                  disabled={logs.length === 0}
                >
                  <Copy />复制
                </Button>
                <Button
                  variant="ghost"
                  size="sm"
                  className="h-7 px-2"
                  onClick={() => execId && void openStream(execId, false)}
                  disabled={!execId}
                >
                  重连
                </Button>
                {currentExec && (
                  <span className="text-muted-foreground">{logs.length} 段</span>
                )}
              </div>
            </CardContent>
          </Card>

          {streamError && <Alert variant="destructive">{streamError}</Alert>}

          <div
            ref={boxRef}
            className="min-h-[420px] max-h-[calc(100vh-340px)] flex-1 overflow-auto rounded-lg border border-border bg-[#0d1117] p-4 font-mono text-xs leading-relaxed text-[#e6edf3]"
          >
            {!execId ? (
              <div className="py-20 text-center text-[#8b949e]">
                请从左侧选择一条执行记录，或输入执行 ID 查看日志
              </div>
            ) : logs.length === 0 && !streamError ? (
              <div className="py-20 text-center text-[#8b949e]">
                {currentIsTerminal && streamState === 'closed'
                  ? '暂无日志输出（可能已超过保留期被清理）'
                  : '等待日志输出…'}
              </div>
            ) : (
              logs.map(entry => (
                <pre
                  key={entry.seq}
                  className={`m-0 whitespace-pre-wrap break-all ${entry.stream === 'stderr' ? 'text-[#ff938a]' : ''}`}
                >
                  {entry.data}
                </pre>
              ))
            )}
          </div>
        </div>
      </div>

      <HistoryCleanupDialog
        mode="logs"
        open={cleanupOpen}
        onOpenChange={setCleanupOpen}
        onCleaned={() => {
          void loadExecutions({ page: 0, append: false });
          if (execId) void openStream(execId, true);
        }}
      />
    </div>
  );
}
