import { useEffect, useMemo, useState } from 'react';
import { Link } from 'react-router-dom';
import { ChevronLeft, ChevronRight, FileText, History, RefreshCw } from 'lucide-react';
import { toast } from 'sonner';
import { Alert } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import {
  Dialog,
  DialogBody,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { NativeSelect } from '@/components/ui/native-select';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { formatTimestamp } from '@/lib/format';
import { failureService } from '@/services';
import type { FailureFact } from '@/types';

interface FailuresTabProps {
  collectionId: string;
}

const STAGE_LABELS: Record<string, string> = {
  PREPARE: '准备阶段',
  SOURCE_SCHEMA: '源表结构',
  TARGET_SCHEMA: '目标表结构',
  PARTITION: '目标分区',
  TEMPLATE: '任务模板',
  EXECUTION: '采集进程',
  QUEUE: '任务队列',
  RECOVERY: '执行恢复',
};

const CATEGORY_LABELS: Record<string, string> = {
  AUTH: '权限认证',
  NETWORK: '网络连接',
  SCHEMA: '表结构',
  CONTRACT: '目标契约',
  DATA: '数据问题',
  TIMEOUT: '超时',
  RUNTIME: '运行异常',
  UNKNOWN: '未分类',
};

const CATEGORY_VARIANTS: Record<string, 'destructive' | 'warning' | 'info' | 'secondary'> = {
  AUTH: 'warning',
  NETWORK: 'info',
  SCHEMA: 'warning',
  CONTRACT: 'destructive',
  DATA: 'warning',
  TIMEOUT: 'warning',
  RUNTIME: 'destructive',
  UNKNOWN: 'secondary',
};

const PAGE_SIZE = 10;

export function FailuresTab({ collectionId }: FailuresTabProps) {
  const [stage, setStage] = useState('');
  const [category, setCategory] = useState('');
  const [page, setPage] = useState(0);
  const [items, setItems] = useState<FailureFact[]>([]);
  const [total, setTotal] = useState(0);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');
  const [detailOpen, setDetailOpen] = useState(false);
  const [detailLoading, setDetailLoading] = useState(false);
  const [detail, setDetail] = useState<FailureFact | null>(null);
  const [occurrences, setOccurrences] = useState(0);

  const totalPages = Math.max(1, Math.ceil(total / PAGE_SIZE));

  const load = async (p = page) => {
    if (!collectionId) return;
    setLoading(true);
    setError('');
    try {
      const res = await failureService.listPage({
        collectionId,
        stage: stage || undefined,
        category: category || undefined,
        page: p,
        pageSize: PAGE_SIZE,
      });
      setItems(res.failures);
      setTotal(res.total);
    } catch (err) {
      setError(err instanceof Error ? err.message : '加载失败记录失败');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    void load(0);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [collectionId, stage, category]);

  useEffect(() => {
    if (page >= totalPages) {
      setPage(0);
      void load(0);
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [total, totalPages]);

  const openDetail = async (id: string, fingerprint?: string) => {
    setDetailOpen(true);
    setDetail(null);
    setOccurrences(0);
    setDetailLoading(true);
    try {
      const f = await failureService.get(id);
      setDetail(f);
      if (fingerprint) {
        try {
          const aggregates = await failureService.aggregate({ collectionId, fingerprint, limit: 10 });
          const hit = aggregates.find(a => a.fingerprint === fingerprint);
          setOccurrences(hit?.count || 1);
        } catch {
          setOccurrences(1);
        }
      }
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '加载失败详情失败');
    } finally {
      setDetailLoading(false);
    }
  };

  const stageOptions = useMemo(
    () => [...new Set([...Object.keys(STAGE_LABELS), ...items.map(i => i.stage)])].filter(Boolean),
    [items]
  );
  const categoryOptions = useMemo(
    () => [...new Set([...Object.keys(CATEGORY_LABELS), ...items.map(i => i.category)])].filter(Boolean),
    [items]
  );

  const goPage = (next: number) => {
    const p = Math.min(Math.max(0, next), totalPages - 1);
    setPage(p);
    void load(p);
  };

  return (
    <div className="space-y-3">
      <Card>
        <CardHeader className="border-b border-border py-3">
          <div className="flex flex-wrap items-center gap-2">
            <CardTitle className="text-sm">失败记录</CardTitle>
            <span className="text-xs text-muted-foreground">共 {total} 条</span>
            <div className="ml-auto flex flex-wrap items-center gap-2">
              <div className="w-36 shrink-0">
                <NativeSelect
                  className="h-8 text-xs"
                  value={stage}
                  onChange={e => {
                    setPage(0);
                    setStage(e.target.value);
                  }}
                >
                  <option value="">全部阶段</option>
                  {stageOptions.map(s => (
                    <option key={s} value={s}>{STAGE_LABELS[s] || s}</option>
                  ))}
                </NativeSelect>
              </div>
              <div className="w-36 shrink-0">
                <NativeSelect
                  className="h-8 text-xs"
                  value={category}
                  onChange={e => {
                    setPage(0);
                    setCategory(e.target.value);
                  }}
                >
                  <option value="">全部类别</option>
                  {categoryOptions.map(c => (
                    <option key={c} value={c}>{CATEGORY_LABELS[c] || c}</option>
                  ))}
                </NativeSelect>
              </div>
              <Button variant="ghost" size="sm" onClick={() => void load(page)} disabled={loading}>
                <RefreshCw className={loading ? 'animate-spin' : ''} />刷新
              </Button>
            </div>
          </div>
        </CardHeader>
        <CardContent className="pt-4">
          {error && <Alert variant="destructive" className="mb-3">{error}</Alert>}
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead className="w-40">发生时间</TableHead>
                <TableHead className="w-28">阶段</TableHead>
                <TableHead className="w-28">类别</TableHead>
                <TableHead>摘要</TableHead>
                <TableHead className="w-24">证据</TableHead>
                <TableHead className="w-16" />
              </TableRow>
            </TableHeader>
            <TableBody>
              {items.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={6} className="h-24 text-center text-muted-foreground">
                    {loading ? '正在加载失败记录…' : '该采集表暂无失败记录'}
                  </TableCell>
                </TableRow>
              ) : (
                items.map(f => (
                  <TableRow key={f.id}>
                    <TableCell className="font-mono text-xs text-muted-foreground whitespace-nowrap">
                      {formatTimestamp(f.createdAt)}
                    </TableCell>
                    <TableCell>
                      <Badge variant="destructive">{STAGE_LABELS[f.stage] || f.stage}</Badge>
                    </TableCell>
                    <TableCell>
                      <Badge variant={CATEGORY_VARIANTS[f.category] || 'secondary'}>
                        {CATEGORY_LABELS[f.category] || f.category}
                      </Badge>
                    </TableCell>
                    <TableCell>
                      <div className="max-w-xl">
                        <div className="line-clamp-2 text-xs" title={f.summary}>{f.summary}</div>
                        <div className="font-mono text-[11px] text-muted-foreground">{f.fingerprint}</div>
                      </div>
                    </TableCell>
                    <TableCell>
                      <div className="flex items-center gap-1.5">
                        {(f.logRef || f.executionId) && (
                          <Link
                            to={`/logs?executionId=${encodeURIComponent(f.logRef || f.executionId || '')}`}
                            title="有原始日志"
                            className="text-primary hover:opacity-80"
                          >
                            <FileText className="size-4" />
                          </Link>
                        )}
                        {f.executionId && (
                          <span title="有执行快照" className="text-info">
                            <History className="size-4" />
                          </span>
                        )}
                        {!f.logRef && !f.executionId && <span className="text-xs text-muted-foreground">-</span>}
                      </div>
                    </TableCell>
                    <TableCell>
                      <Button variant="ghost" size="sm" onClick={() => void openDetail(f.id, f.fingerprint)}>
                        查看
                      </Button>
                    </TableCell>
                  </TableRow>
                ))
              )}
            </TableBody>
          </Table>
          <div className="flex items-center justify-between pt-3 text-xs text-muted-foreground">
            <span>第 {page + 1} / {totalPages} 页</span>
            <div className="flex items-center gap-1">
              <Button variant="outline" size="sm" onClick={() => goPage(page - 1)} disabled={page <= 0 || loading}>
                <ChevronLeft />上一页
              </Button>
              <Button variant="outline" size="sm" onClick={() => goPage(page + 1)} disabled={page >= totalPages - 1 || loading}>
                下一页<ChevronRight />
              </Button>
            </div>
          </div>
        </CardContent>
      </Card>

      <Dialog open={detailOpen} onOpenChange={setDetailOpen}>
        <DialogContent className="max-w-2xl">
          <DialogHeader>
            <DialogTitle>失败详情</DialogTitle>
          </DialogHeader>
          <DialogBody className="space-y-3">
            {detailLoading ? (
              <div className="py-10 text-center text-sm text-muted-foreground">正在加载失败详情…</div>
            ) : detail ? (
              <>
                <div className="flex flex-wrap items-center gap-1.5">
                  <Badge variant="destructive">{STAGE_LABELS[detail.stage] || detail.stage}</Badge>
                  <Badge variant={CATEGORY_VARIANTS[detail.category] || 'secondary'}>
                    {CATEGORY_LABELS[detail.category] || detail.category}
                  </Badge>
                  {occurrences > 1 && <Badge variant="warning">同类错误共出现 {occurrences} 次</Badge>}
                </div>
                <div className="text-sm font-medium">{detail.summary}</div>
                <div className="grid grid-cols-2 gap-2 rounded-md border border-border bg-muted/30 p-3 text-xs sm:grid-cols-3">
                  <div><div className="text-muted-foreground">发生时间</div><div className="font-mono">{formatTimestamp(detail.createdAt)}</div></div>
                  <div><div className="text-muted-foreground">业务日期</div><div className="font-mono">{detail.bizDate || '-'}</div></div>
                  <div><div className="text-muted-foreground">错误指纹</div><div className="font-mono">{detail.fingerprint}</div></div>
                  <div><div className="text-muted-foreground">执行 ID</div><div className="font-mono break-all">{detail.executionId || '-'}</div></div>
                  <div><div className="text-muted-foreground">日志引用</div><div className="font-mono break-all">{detail.logRef || '-'}</div></div>
                  <div><div className="text-muted-foreground">来源</div><div>{detail.sourceName || detail.sourceId || '-'}</div></div>
                </div>
                <div className="space-y-1">
                  <div className="text-xs font-semibold text-muted-foreground">证据</div>
                  <div className="flex flex-wrap items-center gap-2 text-xs">
                    {(detail.logRef || detail.executionId) ? (
                      <Button variant="outline" size="sm" asChild>
                        <Link to={`/logs?executionId=${encodeURIComponent(detail.logRef || detail.executionId || '')}`} onClick={() => setDetailOpen(false)}>
                          <FileText />查看原始日志
                        </Link>
                      </Button>
                    ) : (
                      <span className="text-muted-foreground">暂无原始日志</span>
                    )}
                    {detail.executionId && (
                      <Button variant="outline" size="sm" asChild>
                        <Link to={`/logs?executionId=${encodeURIComponent(detail.executionId)}`} onClick={() => setDetailOpen(false)}>
                          <History />执行记录
                        </Link>
                      </Button>
                    )}
                  </div>
                </div>
                {detail.detail && (
                  <div className="space-y-1">
                    <div className="text-xs font-semibold text-muted-foreground">详细堆栈</div>
                    <pre className="max-h-64 overflow-auto rounded-md border border-border bg-muted p-3 font-mono text-[11px] whitespace-pre-wrap">{detail.detail}</pre>
                  </div>
                )}
              </>
            ) : (
              <div className="py-10 text-center text-sm text-muted-foreground">未找到失败记录</div>
            )}
          </DialogBody>
          <DialogFooter>
            <Button variant="outline" onClick={() => setDetailOpen(false)}>关闭</Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}
