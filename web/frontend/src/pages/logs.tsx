import { useEffect, useMemo, useRef, useState } from 'react';
import { useSearchParams } from 'react-router-dom';
import { Copy, RefreshCw, RotateCcw, Search, Square, Trash2 } from 'lucide-react';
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
import { formatBytes, formatDuration, formatNumber, isTerminalStatus, statusLabel } from '@/lib/format';
import { taskService } from '@/services';
import type { Execution, LogEntry } from '@/types';

const EXEC_PAGE_SIZE = 30;

export function LogsPage() {
  const { authEnabled, token, isAdmin, canOperateSource } = useAuth();
  const [searchParams, setSearchParams] = useSearchParams();
  const execId = searchParams.get('executionId') || '';

  const [filterColId, setFilterColId] = useState('');
  const [execIdInput, setExecIdInput] = useState(execId);
  const [executions, setExecutions] = useState<Execution[]>([]);
  const [execTotal, setExecTotal] = useState(0);
  const [execPage, setExecPage] = useState(0);
  const [loadingList, setLoadingList] = useState(false);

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
  const autoScrollRef = useRef(autoScroll);
  autoScrollRef.current = autoScroll;

  useEffect(() => {
    setExecIdInput(execId);
  }, [execId]);

  const loadExecutions = async (page = 0, append = false, colId = filterColId) => {
    setLoadingList(true);
    try {
      const res = await taskService.listExecutionsPage({
        collectionId: colId || undefined,
        page,
        pageSize: EXEC_PAGE_SIZE,
      });
      setExecTotal(res.total);
      setExecPage(page);
      setExecutions(prev => {
        if (!append) return res.executions;
        const seen = new Set(prev.map(x => x.id));
        return [...prev, ...res.executions.filter(x => !seen.has(x.id))];
      });
    } catch {
      // Non-fatal
    } finally {
      setLoadingList(false);
    }
  };

  useEffect(() => {
    void loadExecutions(0, false, filterColId);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [filterColId]);

  const selectOptions = useMemo(() => {
    if (!currentExec || executions.some(ex => ex.id === currentExec.id)) {
      return executions;
    }
    return [currentExec, ...executions];
  }, [currentExec, executions]);

  const closeStream = () => {
    if (esRef.current) {
      esRef.current.close();
      esRef.current = null;
    }
  };

  const openStream = async (id: string, reset = true) => {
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
      setCurrentExec(initial);
    } catch (err) {
      setStreamState('error');
      setStreamError(err instanceof Error ? err.message : '无法获取执行信息');
      return;
    }

    setStreamState('connecting');
    const url = taskService.buildStreamURL(id, lastSeqRef.current, authEnabled ? token : null);
    const es = new EventSource(url);
    esRef.current = es;

    es.onopen = () => {
      if (esRef.current === es) setStreamState('streaming');
    };

    es.addEventListener('log', (evt: MessageEvent) => {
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
      try {
        const ex = JSON.parse(evt.data) as Execution;
        setCurrentExec(prev => (prev && !ex.sourceId ? { ...ex, sourceId: prev.sourceId } : ex));
        if (isTerminalStatus(ex.status)) {
          setStreamState('closed');
          closeStream();
        }
      } catch {
        // Ignore malformed frame
      }
    });

    es.onerror = () => {
      if (esRef.current !== es) return;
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
    return closeStream;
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
      await loadExecutions(0, false, filterColId);
      setSearchParams({ executionId: next.id }, { replace: true });
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '重跑失败');
    } finally {
      setActing(false);
    }
  };

  const copyLogs = async () => {
    try {
      await navigator.clipboard.writeText(logs.map(l => l.data).join(''));
      toast.success('日志已复制');
    } catch {
      toast.warning('复制失败，请手动复制');
    }
  };

  const streamBadgeVariant =
    streamState === 'streaming' ? 'success' : streamState === 'connecting' ? 'info' : streamState === 'error' ? 'destructive' : 'secondary';
  const streamText =
    streamState === 'streaming' ? '实时流已连接' : streamState === 'connecting' ? '连接中…' : streamState === 'closed' ? '流已结束' : streamState === 'error' ? '连接异常' : '未连接';

  const hasMoreExecs = executions.length < execTotal;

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
            <Button variant="outline" size="sm" onClick={() => void loadExecutions(0, false, filterColId)} disabled={loadingList}>
              <RefreshCw className={loadingList ? 'animate-spin' : ''} />刷新列表
            </Button>
            {currentExec && canOperateCurrent && (
              !isTerminalStatus(currentExec.status) ? (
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
        <CardContent className="space-y-2.5 py-3">
          <div className="flex flex-wrap items-center gap-2.5">
            <CollectionPicker
              className="w-64"
              value={filterColId}
              onChange={next => setFilterColId(next)}
              placeholder="按采集表筛选"
              allLabel="全部采集表"
            />
            <div className="min-w-[260px] flex-1">
              <NativeSelect
                value={execId}
                onChange={e =>
                  e.target.value ? setSearchParams({ executionId: e.target.value }, { replace: true }) : setSearchParams({}, { replace: true })
                }
              >
                <option value="">请选择执行记录（已加载 {executions.length}/{execTotal}）…</option>
                {selectOptions.map(ex => (
                  <option key={ex.id} value={ex.id}>
                    {ex.id} · {ex.jobName} ({statusLabel(ex.status)})
                  </option>
                ))}
              </NativeSelect>
            </div>
            {hasMoreExecs && (
              <Button
                variant="outline"
                size="sm"
                disabled={loadingList}
                onClick={() => void loadExecutions(execPage + 1, true, filterColId)}
              >
                加载更多
              </Button>
            )}
          </div>
          <div className="flex flex-wrap items-center gap-3">
            <form
              className="relative flex w-full max-w-xs items-center gap-1.5"
              onSubmit={e => {
                e.preventDefault();
                const trimmed = execIdInput.trim();
                if (trimmed) {
                  setSearchParams({ executionId: trimmed }, { replace: true });
                }
              }}
            >
              <Search className="pointer-events-none absolute left-2.5 size-3.5 text-muted-foreground" />
              <Input
                className="h-8 pl-8 font-mono text-xs"
                placeholder="输入执行 ID 直接跳转"
                value={execIdInput}
                onChange={e => setExecIdInput(e.target.value)}
              />
              <Button type="submit" variant="secondary" size="sm" className="h-8 shrink-0">
                打开
              </Button>
            </form>
            <Badge variant={streamBadgeVariant}>{streamText}</Badge>
            <div className="flex items-center gap-2 text-xs">
              <Switch id="auto-scroll" checked={autoScroll} onCheckedChange={setAutoScroll} />
              <label htmlFor="auto-scroll" className="cursor-pointer text-muted-foreground">自动滚动</label>
            </div>
            <Button variant="ghost" size="sm" onClick={() => void copyLogs()} disabled={logs.length === 0}>
              <Copy />复制
            </Button>
            <Button variant="ghost" size="sm" onClick={() => execId && void openStream(execId, false)} disabled={!execId}>
              重连
            </Button>
          </div>
        </CardContent>
      </Card>

      {currentExec && (
        <Card>
          <CardContent className="flex flex-wrap items-center gap-4 py-2.5 text-xs">
            <StatusBadge status={currentExec.status} />
            <span className="font-mono">Worker: {currentExec.workerId || '-'}</span>
            <span className="font-mono">行数: {formatNumber(currentExec.totalRows)}</span>
            <span className="font-mono">字节: {formatBytes(currentExec.totalBytes)}</span>
            <span className="font-mono">耗时: {formatDuration(currentExec.startedAt, currentExec.finishedAt)}</span>
            <span className="ml-auto text-muted-foreground">共 {logs.length} 段日志</span>
          </CardContent>
        </Card>
      )}

      {streamError && <Alert variant="destructive">{streamError}</Alert>}

      <div
        ref={boxRef}
        className="min-h-[420px] max-h-[calc(100vh-360px)] overflow-auto rounded-lg border border-border bg-[#0d1117] p-4 font-mono text-xs leading-relaxed text-[#e6edf3]"
      >
        {!execId ? (
          <div className="py-20 text-center text-[#8b949e]">请选择一条执行记录或输入执行 ID 查看日志</div>
        ) : logs.length === 0 && !streamError ? (
          <div className="py-20 text-center text-[#8b949e]">等待日志输出…</div>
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

      <HistoryCleanupDialog
        mode="logs"
        open={cleanupOpen}
        onOpenChange={setCleanupOpen}
        onCleaned={() => {
          void loadExecutions(0, false, filterColId);
          if (execId) void openStream(execId, true);
        }}
      />
    </div>
  );
}
