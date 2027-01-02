import { useEffect, useMemo, useState } from 'react';
import { Link } from 'react-router-dom';
import { Copy, Download, FileText, RefreshCw } from 'lucide-react';
import { toast } from 'sonner';
import { StatusBadge } from '@/components/common/status-badge';
import { Alert } from '@/components/ui/alert';
import { Button } from '@/components/ui/button';
import { Card, CardContent } from '@/components/ui/card';
import { formatTimestamp, isTerminalStatus } from '@/lib/format';
import { collectionService, taskService } from '@/services';
import type { Execution } from '@/types';

const PAGE_SIZE = 30;

interface LogsTabProps {
  collectionId: string;
}

export function LogsTab({ collectionId }: LogsTabProps) {
  const [executions, setExecutions] = useState<Execution[]>([]);
  const [total, setTotal] = useState(0);
  const [page, setPage] = useState(0);
  const [listLoading, setListLoading] = useState(false);
  const [selectedId, setSelectedId] = useState<string>('');
  const [content, setContent] = useState('');
  const [contentLoading, setContentLoading] = useState(false);
  const [error, setError] = useState('');

  const loadList = async (targetPage = 0, append = false, preferId?: string) => {
    if (!collectionId) return;
    setListLoading(true);
    setError('');
    try {
      const res = await collectionService.executionsPage(collectionId, {
        page: targetPage,
        pageSize: PAGE_SIZE,
        hasLogs: true,
      });
      setTotal(res.total);
      setPage(targetPage);
      setExecutions(prev => {
        if (!append) return res.executions;
        const seen = new Set(prev.map(ex => ex.id));
        return [...prev, ...res.executions.filter(ex => !seen.has(ex.id))];
      });
      if (!append) {
        setSelectedId(prev => {
          const wanted = preferId || prev;
          if (wanted && res.executions.some(ex => ex.id === wanted)) return wanted;
          return res.executions[0]?.id || '';
        });
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : '加载日志列表失败');
    } finally {
      setListLoading(false);
    }
  };

  useEffect(() => {
    setSelectedId('');
    setContent('');
    setExecutions([]);
    setTotal(0);
    setPage(0);
    void loadList(0, false);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [collectionId]);

  useEffect(() => {
    if (!selectedId) {
      setContent('');
      return;
    }
    let cancelled = false;
    setContentLoading(true);
    setContent('');
    const loadAll = async () => {
      const parts: string[] = [];
      let afterSeq = 0;
      for (let i = 0; i < 40; i += 1) {
        const chunk = await taskService.executionLogs(selectedId, afterSeq, 1000);
        if (!chunk.length) break;
        for (const entry of chunk) parts.push(entry.data);
        afterSeq = chunk[chunk.length - 1].seq;
        if (chunk.length < 1000) break;
      }
      return parts.join('');
    };
    loadAll()
      .then(text => {
        if (!cancelled) setContent(text);
      })
      .catch(err => {
        if (!cancelled) setError(err instanceof Error ? err.message : '加载日志内容失败');
      })
      .finally(() => {
        if (!cancelled) setContentLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [selectedId]);

  const selectedExec = useMemo(() => executions.find(ex => ex.id === selectedId) || null, [executions, selectedId]);
  const hasMore = executions.length < total;

  const copyLog = async () => {
    if (!content) return;
    try {
      await navigator.clipboard.writeText(content);
      toast.success('日志已复制到剪贴板');
    } catch {
      toast.error('复制失败，请手动复制');
    }
  };

  const downloadLog = () => {
    if (!content) return;
    const blob = new Blob([content], { type: 'text/plain;charset=utf-8' });
    const url = URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = url;
    link.download = `log-${selectedId || 'export'}.txt`;
    document.body.appendChild(link);
    link.click();
    document.body.removeChild(link);
    URL.revokeObjectURL(url);
    toast.success('日志已开始下载');
  };

  return (
    <div className="space-y-3">
      {error && <Alert variant="destructive">{error}</Alert>}
      <div className="grid grid-cols-1 gap-3 lg:grid-cols-12">
        <Card className="lg:col-span-3">
          <CardContent className="space-y-3 py-4">
            <div className="flex items-start justify-between gap-2">
              <div>
                <div className="text-sm font-semibold">日志列表</div>
                <div className="text-xs text-muted-foreground">
                  {total > 0 ? `共 ${total} 条有日志记录` : '按运行时间快速定位执行日志。'}
                </div>
              </div>
              <Button variant="ghost" size="icon" title="刷新" onClick={() => void loadList(0, false)} disabled={listLoading}>
                <RefreshCw className={listLoading ? 'animate-spin' : ''} />
              </Button>
            </div>
            {listLoading && executions.length === 0 ? (
              <div className="py-8 text-center text-xs text-muted-foreground">正在加载日志列表…</div>
            ) : executions.length === 0 ? (
              <div className="py-8 text-center text-xs text-muted-foreground">暂无日志记录</div>
            ) : (
              <div className="space-y-2">
                <div className="max-h-[480px] space-y-1 overflow-auto">
                  {executions.map((ex, idx) => (
                    <button
                      key={ex.id}
                      type="button"
                      onClick={() => setSelectedId(ex.id)}
                      className={`flex w-full items-start justify-between gap-2 rounded-md px-2.5 py-2 text-left text-xs transition-colors ${
                        selectedId === ex.id ? 'bg-primary/10 text-primary' : 'hover:bg-muted'
                      }`}
                    >
                      <span className="min-w-0 space-y-1">
                        <span className="block truncate font-medium">{formatTimestamp(ex.startedAt || ex.createdAt)}</span>
                        <span className="block truncate font-mono text-[11px] text-muted-foreground">
                          {ex.bizDate || ex.id}
                        </span>
                      </span>
                      <span className="flex shrink-0 flex-col items-end gap-1">
                        {idx === 0 && <span className="rounded bg-primary/10 px-1.5 py-0.5 text-[10px] text-primary">最新</span>}
                        <StatusBadge status={ex.status} />
                      </span>
                    </button>
                  ))}
                </div>
                {hasMore && (
                  <Button
                    variant="outline"
                    size="sm"
                    className="w-full text-xs"
                    disabled={listLoading}
                    onClick={() => void loadList(page + 1, true)}
                  >
                    {listLoading ? '加载中…' : `加载更多（${executions.length}/${total}）`}
                  </Button>
                )}
              </div>
            )}
          </CardContent>
        </Card>
        <Card className="lg:col-span-9">
          <CardContent className="space-y-3 py-4">
            <div className="flex flex-wrap items-start justify-between gap-2">
              <div>
                <div className="text-sm font-semibold">日志正文</div>
                <div className="text-xs text-muted-foreground">
                  {selectedExec
                    ? `当前执行：${selectedExec.id}（${formatTimestamp(selectedExec.startedAt || selectedExec.createdAt)}，业务日 ${selectedExec.bizDate || '-'}）`
                    : '请选择左侧日志记录查看详细内容'}
                </div>
              </div>
              <div className="flex flex-wrap items-center gap-2">
                {selectedExec && !isTerminalStatus(selectedExec.status) && (
                  <Button size="sm" variant="secondary" asChild>
                    <Link to={`/logs?executionId=${encodeURIComponent(selectedExec.id)}`}>
                      <FileText />实时日志
                    </Link>
                  </Button>
                )}
                <Button size="sm" variant="outline" onClick={() => void copyLog()} disabled={!content}>
                  <Copy />复制
                </Button>
                <Button size="sm" variant="outline" onClick={downloadLog} disabled={!content}>
                  <Download />下载
                </Button>
              </div>
            </div>
            {!selectedId ? (
              <div className="flex h-64 flex-col items-center justify-center gap-1 text-sm text-muted-foreground">
                <FileText className="size-8 opacity-40" />
                尚未选择日志
                <span className="text-xs">请从左侧选择一条执行记录，右侧将展示完整日志。</span>
              </div>
            ) : contentLoading ? (
              <div className="py-16 text-center text-sm text-muted-foreground">正在加载日志内容…</div>
            ) : content ? (
              <pre className="max-h-[520px] overflow-auto rounded-md border border-border bg-muted p-3 font-mono text-xs whitespace-pre-wrap">{content}</pre>
            ) : (
              <div className="py-16 text-center text-sm text-muted-foreground">该执行暂无日志内容</div>
            )}
          </CardContent>
        </Card>
      </div>
    </div>
  );
}
