import { useEffect, useState } from 'react';
import { Link, useNavigate } from 'react-router-dom';
import { keepPreviousData, useQuery, useQueryClient } from '@tanstack/react-query';
import type { ColumnDef, PaginationState } from '@tanstack/react-table';
import { CalendarSync, FileJson, FileText, RefreshCw, RotateCcw, Square } from 'lucide-react';
import { toast } from 'sonner';
import { CollectionMultiPicker } from '@/components/common/collection-multi-picker';
import { CollectionPicker } from '@/components/common/collection-picker';
import { DataTable } from '@/components/common/data-table';
import { ExecutionJobDialog } from '@/components/common/execution-job-dialog';
import { PageHeader } from '@/components/common/page-header';
import { StatusBadge } from '@/components/common/status-badge';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent } from '@/components/ui/card';
import { Dialog, DialogBody, DialogContent, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { NativeSelect } from '@/components/ui/native-select';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { useAuth } from '@/hooks/use-auth';
import { formatBytes, formatDuration, formatNumber, formatTimestamp, isTerminalStatus } from '@/lib/format';
import { dataSourceService, dayCutService, taskService } from '@/services';
import type { Execution, FillbackBatch, FillbackDetail } from '@/types';

const PAGE_SIZE_OPTIONS = [20, 50, 100];

export function TaskPage() {
  const { isAdmin, hasOperateSources, canOperateSource } = useAuth();
  const navigate = useNavigate();
  const qc = useQueryClient();

  const [execColId, setExecColId] = useState('');
  const [execStatus, setExecStatus] = useState('');
  const [execBizDate, setExecBizDate] = useState('');
  const [execPagination, setExecPagination] = useState<PaginationState>({ pageIndex: 0, pageSize: 20 });
  const [batchPagination, setBatchPagination] = useState<PaginationState>({ pageIndex: 0, pageSize: 20 });

  const [fbOpen, setFbOpen] = useState(false);
  const [fbColIds, setFbColIds] = useState<string[]>([]);
  const [fbStart, setFbStart] = useState('');
  const [fbEnd, setFbEnd] = useState('');
  const [fbSubmitting, setFbSubmitting] = useState(false);

  const [detail, setDetail] = useState<FillbackDetail | null>(null);
  const [cancellingBatch, setCancellingBatch] = useState(false);
  const [snapshotExec, setSnapshotExec] = useState<{ id: string; collectionId?: string } | null>(null);

  const { data: dayCutStatus } = useQuery({
    queryKey: ['day-cut-status'],
    queryFn: dayCutService.status,
    staleTime: 30_000,
  });

  const { data: datasources = [] } = useQuery({
    queryKey: ['datasources'],
    queryFn: dataSourceService.listAll,
    staleTime: 60_000,
  });

  const { data: execPage, isFetching: fe, refetch: re } = useQuery({
    queryKey: [
      'executions',
      execColId,
      execStatus,
      execBizDate,
      execPagination.pageIndex,
      execPagination.pageSize,
    ],
    queryFn: () =>
      taskService.listExecutionsPage({
        collectionId: execColId || undefined,
        status: execStatus || undefined,
        bizDate: execBizDate || undefined,
        page: execPagination.pageIndex,
        pageSize: execPagination.pageSize,
      }),
    placeholderData: keepPreviousData,
  });

  const { data: batchPage, isFetching: fb, refetch: rf } = useQuery({
    queryKey: ['fillbacks', batchPagination.pageIndex, batchPagination.pageSize],
    queryFn: () =>
      taskService.listFillbacksPage({
        page: batchPagination.pageIndex,
        pageSize: batchPagination.pageSize,
      }),
    placeholderData: keepPreviousData,
  });

  const executions = execPage?.executions ?? [];
  const execTotal = execPage?.total ?? 0;
  const execTotalPages = execPage?.totalPages ?? 0;

  const batches = batchPage?.batches ?? [];
  const batchTotal = batchPage?.total ?? 0;
  const batchTotalPages = batchPage?.totalPages ?? 0;

  useEffect(() => {
    if (!fe && execPage && execTotalPages > 0 && execPagination.pageIndex >= execTotalPages) {
      setExecPagination(p => ({ ...p, pageIndex: execTotalPages - 1 }));
    }
  }, [fe, execPage, execTotalPages, execPagination.pageIndex]);

  useEffect(() => {
    if (!fb && batchPage && batchTotalPages > 0 && batchPagination.pageIndex >= batchTotalPages) {
      setBatchPagination(p => ({ ...p, pageIndex: batchTotalPages - 1 }));
    }
  }, [fb, batchPage, batchTotalPages, batchPagination.pageIndex]);

  const canOpExec = (ex: Execution) => {
    if (isAdmin) return true;
    return Boolean(ex.sourceId && canOperateSource(ex.sourceId));
  };

  const cancelExec = async (ex: Execution) => {
    try {
      await taskService.cancelExecution(ex.id);
      toast.info(`已取消 ${ex.id}`);
      void qc.invalidateQueries({ queryKey: ['executions'] });
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '取消失败');
    }
  };

  const rerunExec = async (ex: Execution) => {
    try {
      const next = await taskService.rerunExecution(ex.id);
      toast.success(`已发起重跑 ${next.id}`);
      navigate(`/logs?executionId=${encodeURIComponent(next.id)}`);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '重跑失败');
    }
  };

  const submitFillback = async () => {
    if (!fbColIds.length || !fbStart || !fbEnd) {
      toast.warning('请选择采集表及起止日期');
      return;
    }
    setFbSubmitting(true);
    try {
      const res = await taskService.submitFillback({
        collectionIds: fbColIds,
        startDate: fbStart,
        endDate: fbEnd,
      });
      setFbOpen(false);
      setDetail(res);
      toast.success(`补数批次 ${res.batch.id} 已提交`);
      void qc.invalidateQueries({ queryKey: ['fillbacks'] });
      void qc.invalidateQueries({ queryKey: ['executions'] });
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '提交补数失败');
    } finally {
      setFbSubmitting(false);
    }
  };

  const openBatch = async (id: string) => {
    try {
      setDetail(await taskService.getFillback(id));
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '获取批次详情失败');
    }
  };

  const cancelBatch = async () => {
    if (!detail) return;
    setCancellingBatch(true);
    try {
      const res = await taskService.cancelFillback(detail.batch.id);
      setDetail(res);
      toast.info('已取消补数批次');
      void qc.invalidateQueries({ queryKey: ['fillbacks'] });
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '取消失败');
    } finally {
      setCancellingBatch(false);
    }
  };

  const execColumns: ColumnDef<Execution>[] = [
    {
      accessorKey: 'id',
      header: '执行 ID / 任务',
      enableSorting: false,
      cell: ({ row }) => (
        <div>
          <Link to={`/logs?executionId=${encodeURIComponent(row.original.id)}`} className="font-mono font-medium text-primary hover:underline">
            {row.original.id}
          </Link>
          <div className="text-xs text-muted-foreground">{row.original.jobName}</div>
        </div>
      ),
    },
    {
      id: 'trigger',
      header: '触发 / 日期',
      enableSorting: false,
      cell: ({ row }) => (
        <div className="space-y-0.5 text-xs">
          <Badge variant="outline" className="font-mono">{row.original.triggerType || 'manual'}</Badge>
          {row.original.bizDate && <div className="font-mono text-muted-foreground">{row.original.bizDate}</div>}
        </div>
      ),
    },
    {
      accessorKey: 'status',
      header: '状态 / Worker',
      enableSorting: false,
      cell: ({ row }) => {
        const ex = row.original;
        return (
          <div className="space-y-0.5">
            <div className="flex flex-wrap items-center gap-1.5">
              <StatusBadge status={ex.status} />
              {(ex.retryAttempt ?? 0) > 0 && (
                <Badge variant="outline" className="px-1.5 py-0 font-mono text-[10px]">
                  重试 #{ex.retryAttempt}
                </Badge>
              )}
            </div>
            {ex.workerId && <div className="font-mono text-xs text-muted-foreground">{ex.workerId}</div>}
            {ex.status === 'pending' && ex.nextAttemptAt ? (
              <div className="text-[11px] tabular-nums text-muted-foreground">
                下次派发：{formatTimestamp(ex.nextAttemptAt)}
              </div>
            ) : null}
            {ex.status === 'pending' && ex.errorMessage && (
              <div className="max-w-[260px] truncate text-[11px] text-amber-600 dark:text-amber-400" title={ex.errorMessage}>
                {ex.errorMessage}
              </div>
            )}
          </div>
        );
      },
    },
    {
      id: 'metrics',
      header: '进度指标',
      enableSorting: false,
      cell: ({ row }) => (
        <div className="font-mono text-xs">
          <div>{formatNumber(row.original.totalRows)} 行 · {formatBytes(row.original.totalBytes)}</div>
          {row.original.splitsTotal > 0 && (
            <div className="text-muted-foreground">Splits {row.original.splitsDone}/{row.original.splitsTotal}</div>
          )}
        </div>
      ),
    },
    { id: 'dur', header: '耗时', enableSorting: false, cell: ({ row }) => <span className="font-mono text-xs">{formatDuration(row.original.startedAt, row.original.finishedAt)}</span> },
    { accessorKey: 'createdAt', header: '创建时间', enableSorting: false, cell: ({ row }) => <span className="text-xs tabular-nums text-muted-foreground">{formatTimestamp(row.original.createdAt)}</span> },
    {
      id: 'actions',
      header: () => <span className="block text-right">操作</span>,
      enableSorting: false,
      cell: ({ row }) => {
        const ex = row.original;
        return (
          <div className="flex items-center justify-end gap-0.5">
            {ex.hasJobSnapshot && canOpExec(ex) && (
              <Button
                variant="ghost"
                size="icon"
                title="查看任务 JSON 快照"
                onClick={() => setSnapshotExec({ id: ex.id, collectionId: ex.collectionId })}
              >
                <FileJson className="text-muted-foreground" />
              </Button>
            )}
            <Button variant="ghost" size="icon" title="实时日志" asChild>
              <Link to={`/logs?executionId=${encodeURIComponent(ex.id)}`}><FileText className="text-primary" /></Link>
            </Button>
            {canOpExec(ex) && (
              !isTerminalStatus(ex.status) ? (
                <Button variant="ghost" size="icon" title="取消执行" onClick={() => void cancelExec(ex)}>
                  <Square className="text-destructive" />
                </Button>
              ) : (
                <Button variant="ghost" size="icon" title="重跑" onClick={() => void rerunExec(ex)}>
                  <RotateCcw className="text-info" />
                </Button>
              )
            )}
          </div>
        );
      },
    },
  ];

  const batchColumns: ColumnDef<FillbackBatch>[] = [
    {
      accessorKey: 'id',
      header: '批次 ID',
      enableSorting: false,
      cell: ({ row }) => (
        <div>
          <div className="font-mono font-medium">{row.original.id}</div>
          <div className="text-xs text-muted-foreground">提交人：{row.original.submitter || '-'}</div>
        </div>
      ),
    },
    {
      id: 'scope',
      header: '补数范围',
      enableSorting: false,
      cell: ({ row }) => {
        const ds = row.original.dates || [];
        return (
          <div className="text-xs">
            <div>{row.original.collectionIds?.length || 0} 张表 × {ds.length} 天</div>
            <div className="font-mono text-muted-foreground">{ds.length <= 3 ? ds.join(', ') : `${ds[0]} ~ ${ds[ds.length - 1]}`}</div>
          </div>
        );
      },
    },
    {
      id: 'counts',
      header: '任务数',
      enableSorting: false,
      cell: ({ row }) => <span className="font-mono text-xs">总计 {row.original.totalItems} / 跳过 {row.original.skippedCount}</span>,
    },
    { accessorKey: 'createdAt', header: '创建时间', enableSorting: false, cell: ({ row }) => <span className="text-xs tabular-nums text-muted-foreground">{formatTimestamp(row.original.createdAt)}</span> },
    {
      id: 'actions',
      header: () => <span className="block text-right">操作</span>,
      enableSorting: false,
      cell: ({ row }) => (
        <div className="text-right">
          <Button variant="link" size="sm" onClick={() => void openBatch(row.original.id)}>进度详情</Button>
        </div>
      ),
    },
  ];

  const isBatchDone = (st?: string) =>
    ['succeeded', 'failed', 'cancelled', 'partial', 'completed'].includes((st || '').toLowerCase());

  return (
    <div className="space-y-4">
      <PageHeader
        title="任务与补数"
        actions={
          <>
            <Button variant="outline" size="sm" onClick={() => { void re(); void rf(); }} disabled={fe || fb}>
              <RefreshCw className={fe || fb ? 'animate-spin' : ''} />刷新
            </Button>
            {hasOperateSources && (
              <Button
                size="sm"
                onClick={() => {
                  const defaultDate = dayCutStatus?.globalBizDate || '';
                  setFbColIds([]);
                  setFbStart(defaultDate);
                  setFbEnd(defaultDate);
                  setFbOpen(true);
                }}
              >
                <CalendarSync />提交补数批次
              </Button>
            )}
          </>
        }
      />

      <Tabs defaultValue="executions">
        <TabsList>
          <TabsTrigger value="executions">执行历史 ({execTotal})</TabsTrigger>
          <TabsTrigger value="fillbacks">补数批次 ({batchTotal})</TabsTrigger>
        </TabsList>

        <TabsContent value="executions" className="space-y-3">
          <Card>
            <CardContent className="flex flex-wrap items-center gap-3 py-3">
              <CollectionPicker
                className="w-72"
                value={execColId}
                onChange={next => {
                  setExecColId(next);
                  setExecPagination(p => (p.pageIndex === 0 ? p : { ...p, pageIndex: 0 }));
                }}
                placeholder="全部采集表"
                allLabel="全部采集表"
              />
              <div className="w-36">
                <NativeSelect
                  value={execStatus}
                  onChange={e => {
                    setExecStatus(e.target.value);
                    setExecPagination(p => (p.pageIndex === 0 ? p : { ...p, pageIndex: 0 }));
                  }}
                >
                  <option value="">全部状态</option>
                  <option value="pending">等待中</option>
                  <option value="dispatched">已派发</option>
                  <option value="running">运行中</option>
                  <option value="succeeded">成功</option>
                  <option value="failed">失败</option>
                  <option value="cancelled">已取消</option>
                </NativeSelect>
              </div>
              <Input
                type="date"
                className="w-40"
                aria-label="业务日期"
                value={execBizDate}
                onChange={e => {
                  setExecBizDate(e.target.value);
                  setExecPagination(p => (p.pageIndex === 0 ? p : { ...p, pageIndex: 0 }));
                }}
              />
              {(execColId || execStatus || execBizDate) && (
                <Button
                  variant="ghost"
                  size="sm"
                  onClick={() => {
                    setExecColId('');
                    setExecStatus('');
                    setExecBizDate('');
                    setExecPagination(p => (p.pageIndex === 0 ? p : { ...p, pageIndex: 0 }));
                  }}
                >
                  重置筛选
                </Button>
              )}
            </CardContent>
          </Card>
          <Card>
            <DataTable
              columns={execColumns}
              data={executions}
              loading={fe && !execPage}
              emptyText="暂无执行记录"
              manualPagination
              pagination={execPagination}
              onPaginationChange={setExecPagination}
              pageCount={execTotalPages}
              totalRows={execTotal}
              pageSizeOptions={PAGE_SIZE_OPTIONS}
              getRowId={e => e.id}
            />
          </Card>
        </TabsContent>

        <TabsContent value="fillbacks">
          <Card>
            <DataTable
              columns={batchColumns}
              data={batches}
              loading={fb && !batchPage}
              emptyText="暂无补数批次"
              manualPagination
              pagination={batchPagination}
              onPaginationChange={setBatchPagination}
              pageCount={batchTotalPages}
              totalRows={batchTotal}
              pageSizeOptions={PAGE_SIZE_OPTIONS}
              getRowId={b => b.id}
            />
          </Card>
        </TabsContent>
      </Tabs>

      {/* Submit Fillback Dialog */}
      <Dialog open={fbOpen} onOpenChange={setFbOpen}>
        <DialogContent className="max-w-xl">
          <DialogHeader><DialogTitle>提交补数批次</DialogTitle></DialogHeader>
          <DialogBody className="space-y-4">
            <div className="space-y-1.5">
              <Label>选择采集表（已选 {fbColIds.length}）*</Label>
              <CollectionMultiPicker
                value={fbColIds}
                onChange={setFbColIds}
                sources={datasources}
                canOperateSource={canOperateSource}
              />
            </div>
            <div className="grid grid-cols-2 gap-3">
              <div className="space-y-1.5"><Label>开始日期 *</Label><Input type="date" value={fbStart} onChange={e => setFbStart(e.target.value)} /></div>
              <div className="space-y-1.5"><Label>结束日期 *</Label><Input type="date" value={fbEnd} onChange={e => setFbEnd(e.target.value)} /></div>
            </div>
            <p className="text-xs text-muted-foreground">已成功采集的日期将自动跳过，单次最多 366 天。</p>
          </DialogBody>
          <DialogFooter>
            <Button variant="outline" onClick={() => setFbOpen(false)}>取消</Button>
            <Button disabled={fbSubmitting} onClick={() => void submitFillback()}>
              {fbSubmitting ? '提交中…' : '提交补数'}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {/* Fillback Detail Dialog */}
      <Dialog open={Boolean(detail)} onOpenChange={val => !val && setDetail(null)}>
        <DialogContent className="max-w-3xl">
          <DialogHeader>
            <DialogTitle>
              补数批次进度 <span className="ml-2 font-mono text-xs font-normal text-muted-foreground">{detail?.batch.id}</span>
            </DialogTitle>
          </DialogHeader>
          {detail && (
            <DialogBody className="space-y-3">
              <div className="flex flex-wrap items-center gap-2">
                <StatusBadge status={detail.state} />
                <Badge variant="outline">总计 {detail.counts.total}</Badge>
                <Badge variant="info">运行 {detail.counts.running}</Badge>
                <Badge variant="warning">等待 {detail.counts.pending}</Badge>
                <Badge variant="success">成功 {detail.counts.succeeded}</Badge>
                <Badge variant="destructive">失败 {detail.counts.failed}</Badge>
                <Badge variant="secondary">跳过 {detail.counts.skipped}</Badge>
                <Button variant="ghost" size="sm" className="ml-auto" onClick={() => void openBatch(detail.batch.id)}>
                  <RefreshCw />刷新进度
                </Button>
              </div>
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead>采集表</TableHead>
                    <TableHead>业务日期</TableHead>
                    <TableHead>状态</TableHead>
                    <TableHead>说明 / 错误</TableHead>
                    <TableHead className="text-right">日志</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {detail.items.map(it => (
                    <TableRow key={it.id}>
                      <TableCell className="font-mono text-xs">{it.collectionName || it.collectionId}</TableCell>
                      <TableCell className="font-mono text-xs">{it.bizDate}</TableCell>
                      <TableCell><StatusBadge status={it.status} /></TableCell>
                      <TableCell className="text-xs text-muted-foreground">{it.errorMessage || it.skipReason || '-'}</TableCell>
                      <TableCell className="text-right">
                        {it.executionId && (
                          <Button variant="link" size="sm" asChild onClick={() => setDetail(null)}>
                            <Link to={`/logs?executionId=${encodeURIComponent(it.executionId)}`}>查看</Link>
                          </Button>
                        )}
                      </TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            </DialogBody>
          )}
          <DialogFooter className="justify-between">
            <div>
              {detail && hasOperateSources && !isBatchDone(detail.state) && (
                <Button variant="destructive" size="sm" disabled={cancellingBatch} onClick={() => void cancelBatch()}>
                  取消批次
                </Button>
              )}
            </div>
            <Button variant="outline" onClick={() => setDetail(null)}>关闭</Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <ExecutionJobDialog
        open={Boolean(snapshotExec)}
        onOpenChange={open => { if (!open) setSnapshotExec(null); }}
        executionId={snapshotExec?.id || ''}
        collectionId={snapshotExec?.collectionId}
      />
    </div>
  );
}
