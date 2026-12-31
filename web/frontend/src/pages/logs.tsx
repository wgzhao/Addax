import { useEffect, useMemo, useRef, useState } from 'react';
import { useSearchParams } from 'react-router-dom';
import { Copy, RefreshCw, RotateCcw, Square, Trash2 } from 'lucide-react';
import { toast } from 'sonner';
import { HistoryCleanupDialog } from '@/components/common/history-cleanup-dialog';
import { PageHeader } from '@/components/common/page-header';
import { StatusBadge } from '@/components/common/status-badge';
import { Alert } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent } from '@/components/ui/card';
import { NativeSelect } from '@/components/ui/native-select';
import { Switch } from '@/components/ui/switch';
import { useAuth } from '@/hooks/use-auth';
import { formatBytes, formatDuration, formatNumber, isTerminalStatus, statusLabel } from '@/lib/format';
import { collectionService, taskService } from '@/services';
import type { Collection, Execution, LogEntry } from '@/types';

export function LogsPage() {
  const { authEnabled, token, isAdmin, canOperateSource } = useAuth();
  const [searchParams, setSearchParams] = useSearchParams();
  const execId = searchParams.get('executionId') || '';

  const [executions, setExecutions] = useState<Execution[]>([]);
  const [collections, setCollections] = useState<Collection[]>([]);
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

  const loadOptions = async () => {
    try {
      const [ex, cols] = await Promise.all([
        taskService.listExecutions({ limit: 100 }),
        collectionService.list({ scope: 'all' }),
      ]);
      setExecutions(ex);
      setCollections(cols);
    } catch {
      // Non-fatal
    }
  };

  useEffect(() => {
    void loadOptions();
  }, []);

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
        setCurrentExec(ex);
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
  }, [execId, authEnabled, token]);

  const canOperateCurrent = useMemo(() => {
    if (!currentExec) return false;
    if (isAdmin) return true;
    const col = currentExec.collectionId ? collections.find(c => c.id === currentExec.collectionId) : undefined;
    return Boolean(col && canOperateSource(col.sourceId));
  }, [currentExec, isAdmin, collections, canOperateSource]);

  const handleCancel = async () => {
    if (!currentExec) return;
    setActing(true);
    try {
      setCurrentExec(await taskService.cancelExecution(currentExec.id));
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
      await loadOptions();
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

  return (
    <div className="space-y-4">
      <PageHeader
        title="实时日志"
        subtitle="通过 SSE 流实时查看执行状态与 stdout/stderr 输出，支持取消与重跑。"
        actions={
          <>
            {isAdmin && (
              <Button variant="outline" size="sm" onClick={() => setCleanupOpen(true)}>
                <Trash2 />清理历史日志
              </Button>
            )}
            <Button variant="outline" size="sm" onClick={() => void loadOptions()}>
              <RefreshCw />刷新列表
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
        <CardContent className="flex flex-wrap items-center gap-3 py-3">
          <div className="min-w-[260px] flex-1">
            <NativeSelect
              value={execId}
              onChange={e =>
                e.target.value ? setSearchParams({ executionId: e.target.value }, { replace: true }) : setSearchParams({}, { replace: true })
              }
            >
              <option value="">请选择执行记录…</option>
              {executions.map(ex => (
                <option key={ex.id} value={ex.id}>
                  {ex.id} · {ex.jobName} ({statusLabel(ex.status)})
                </option>
              ))}
            </NativeSelect>
          </div>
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
        className="min-h-[420px] max-h-[calc(100vh-330px)] overflow-auto rounded-lg border border-border bg-[#0d1117] p-4 font-mono text-xs leading-relaxed text-[#e6edf3]"
      >
        {!execId ? (
          <div className="py-20 text-center text-[#8b949e]">请选择一条执行记录查看日志</div>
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
          void loadOptions();
          if (execId) void openStream(execId, true);
        }}
      />
    </div>
  );
}
