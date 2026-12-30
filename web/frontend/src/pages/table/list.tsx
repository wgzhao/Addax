import { useMemo, useState } from 'react';
import { Link, useNavigate } from 'react-router-dom';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import type { ColumnDef } from '@tanstack/react-table';
import {
  ArchiveRestore,
  ArchiveX,
  ExternalLink,
  PauseCircle,
  Play,
  PlayCircle,
  Plus,
  RefreshCw,
  Search,
} from 'lucide-react';
import { toast } from 'sonner';
import { ConfirmDialog } from '@/components/common/confirm-dialog';
import { DataTable } from '@/components/common/data-table';
import { PageHeader } from '@/components/common/page-header';
import { CollectionStatusBadge, StatusBadge } from '@/components/common/status-badge';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent } from '@/components/ui/card';
import {
  Dialog,
  DialogBody,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { NativeSelect } from '@/components/ui/native-select';
import { useAuth } from '@/hooks/use-auth';
import { formatTimestamp, resolveBizDate } from '@/lib/format';
import { collectionService, dataSourceService, dayCutService } from '@/services';
import type { Collection } from '@/types';

const SCOPES = [
  { value: 'active', label: '有效' },
  { value: 'paused', label: '已停采' },
  { value: 'retired', label: '已退役' },
  { value: 'all', label: '全部' },
];

const fmtRoute = (schema?: string, table?: string) =>
  schema ? `${schema}.${table || ''}` : table || '-';

export function TableListPage() {
  const { hasOperateSources, canOperateSource } = useAuth();
  const navigate = useNavigate();
  const qc = useQueryClient();

  const [scope, setScope] = useState('active');
  const [sourceId, setSourceId] = useState('');
  const [targetId, setTargetId] = useState('');
  const [colStatus, setColStatus] = useState('');
  const [keyword, setKeyword] = useState('');
  const [appliedQ, setAppliedQ] = useState('');

  const [retiring, setRetiring] = useState<Collection | null>(null);
  const [retireBusy, setRetireBusy] = useState(false);

  const [runTarget, setRunTarget] = useState<Collection | null>(null);
  const [runBizDate, setRunBizDate] = useState('');
  const [running, setRunning] = useState(false);

  const { data: sources = [] } = useQuery({ queryKey: ['datasources'], queryFn: dataSourceService.listAll });
  const { data: dayCutStatus } = useQuery({
    queryKey: ['day-cut-status'],
    queryFn: dayCutService.status,
    staleTime: 30_000,
  });
  const { data: collections = [], isFetching, refetch } = useQuery({
    queryKey: ['collections', scope, sourceId, targetId, colStatus, appliedQ],
    queryFn: () =>
      collectionService.list({
        scope,
        sourceId: sourceId || undefined,
        targetId: targetId || undefined,
        status: colStatus || undefined,
        q: appliedQ || undefined,
      }),
  });

  const invalidate = () => void qc.invalidateQueries({ queryKey: ['collections'] });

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

  const handleRetire = async () => {
    if (!retiring) return;
    setRetireBusy(true);
    try {
      await collectionService.retire(retiring.id);
      toast.info(`已退役「${retiring.name}」`);
      setRetiring(null);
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

  const handleRun = async () => {
    if (!runTarget) return;
    setRunning(true);
    try {
      const ex = await collectionService.run(runTarget.id, runBizDate || undefined);
      setRunTarget(null);
      toast.success(`已提交执行 ${ex.id}`);
      navigate(`/logs?executionId=${encodeURIComponent(ex.id)}`);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '提交执行失败');
    } finally {
      setRunning(false);
    }
  };

  const columns = useMemo<ColumnDef<Collection>[]>(
    () => [
      {
        id: 'route',
        header: '源表 / ID',
        enableSorting: false,
        cell: ({ row }) => (
          <div>
            <Link to={`/table/detail/${encodeURIComponent(row.original.id)}`} className="font-mono font-medium text-primary hover:underline">
              {fmtRoute(row.original.sourceSchema, row.original.sourceTable)}
            </Link>
            <div className="font-mono text-xs text-muted-foreground">{row.original.id}</div>
          </div>
        ),
      },
      {
        id: 'source',
        header: '采集源',
        enableSorting: false,
        cell: ({ row }) => (
          <div>
            <div className="text-sm">{row.original.sourceName || row.original.sourceId}</div>
            <div className="flex items-center gap-1 font-mono text-xs text-muted-foreground">
              {row.original.sourcePlugin || '-'}
              {!row.original.sourceEnabled && <Badge variant="warning">源已停用</Badge>}
            </div>
          </div>
        ),
      },
      {
        id: 'target',
        header: '目标端 / 目标表',
        enableSorting: false,
        cell: ({ row }) => (
          <div>
            <div className="text-sm">{row.original.targetName || row.original.targetId || '未绑定'}</div>
            <div className="flex items-center gap-1 font-mono text-xs text-muted-foreground">
              {fmtRoute(row.original.targetSchema, row.original.targetTable)}
              {row.original.targetFamily && <Badge variant="outline">{row.original.targetFamily}</Badge>}
            </div>
          </div>
        ),
      },
      {
        id: 'modes',
        header: '写模式 / DDL',
        enableSorting: false,
        cell: ({ row }) => (
          <div className="flex flex-wrap gap-1">
            <Badge variant="secondary" className="font-mono">{row.original.writeMode || 'overwrite'}</Badge>
            <Badge variant={row.original.schemaMode === 'EXTERNAL' ? 'warning' : 'default'} className="font-mono">
              {row.original.schemaMode || 'MANAGED'}
            </Badge>
          </div>
        ),
      },
      {
        id: 'state',
        header: '状态',
        enableSorting: false,
        cell: ({ row }) => <CollectionStatusBadge collection={row.original} />,
      },
      {
        id: 'lastRun',
        header: '最近执行',
        enableSorting: false,
        cell: ({ row }) => (
          <div className="space-y-0.5 text-xs">
            <div className="flex items-center gap-1.5">
              {row.original.lastStatus ? <StatusBadge status={row.original.lastStatus} /> : <span className="text-muted-foreground">-</span>}
              {row.original.lastExecId && (
                <Link to={`/logs?executionId=${encodeURIComponent(row.original.lastExecId)}`} className="text-primary hover:underline">
                  日志
                </Link>
              )}
            </div>
            <div className="text-muted-foreground tabular-nums">
              {row.original.lastBizDate || '-'} · {formatTimestamp(row.original.lastRunAt)}
            </div>
          </div>
        ),
      },
      {
        id: 'actions',
        header: () => <span className="block text-right">操作</span>,
        enableSorting: false,
        cell: ({ row }) => {
          const c = row.original;
          const canOp = canOperateSource(c.sourceId);
          return (
            <div className="flex items-center justify-end gap-0.5">
              <Button variant="ghost" size="icon" title="详情治理" asChild>
                <Link to={`/table/detail/${encodeURIComponent(c.id)}`}><ExternalLink /></Link>
              </Button>
              {canOp && !c.retiredAt && (
                <>
                  <Button
                    variant="ghost"
                    size="icon"
                    title="手动运行"
                    onClick={() => {
                      const src = sources.find(d => d.id === c.sourceId);
                      setRunBizDate(resolveBizDate(dayCutStatus, c.calendar || src?.calendar));
                      setRunTarget(c);
                    }}
                  >
                    <Play className="text-primary" />
                  </Button>
                  <Button variant="ghost" size="icon" title={c.paused ? '恢复采集' : '暂停采集'} onClick={() => void handleTogglePause(c)}>
                    {c.paused ? <PlayCircle className="text-success" /> : <PauseCircle className="text-warning" />}
                  </Button>
                  <Button variant="ghost" size="icon" title="退役" onClick={() => setRetiring(c)}>
                    <ArchiveX className="text-destructive" />
                  </Button>
                </>
              )}
              {canOp && Boolean(c.retiredAt) && (
                <Button variant="ghost" size="icon" title="恢复路由" onClick={() => void handleRestore(c)}>
                  <ArchiveRestore className="text-success" />
                </Button>
              )}
            </div>
          );
        },
      },
    ],
    [canOperateSource, dayCutStatus, sources]
  );

  return (
    <div className="space-y-4">
      <PageHeader
        title="采集表管理"
        subtitle="管理采集路由生命周期（启用 / 停采 / 退役 / 恢复），支持手动触发与跳转详情治理。"
        actions={
          <>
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
        <CardContent className="flex flex-wrap items-center gap-3 py-3">
          <div className="inline-flex rounded-md border border-border bg-muted p-0.5">
            {SCOPES.map(s => (
              <button
                key={s.value}
                type="button"
                onClick={() => setScope(s.value)}
                className={`cursor-pointer rounded-sm px-2.5 py-1 text-xs font-medium transition-colors ${
                  scope === s.value ? 'bg-card text-foreground shadow-2xs' : 'text-muted-foreground hover:text-foreground'
                }`}
              >
                {s.label}
              </button>
            ))}
          </div>

          <div className="w-40">
            <NativeSelect value={sourceId} onChange={e => setSourceId(e.target.value)}>
              <option value="">全部采集源</option>
              {sources.filter(d => d.kind !== 'writer').map(d => (
                <option key={d.id} value={d.id}>{d.name}</option>
              ))}
            </NativeSelect>
          </div>

          <div className="w-40">
            <NativeSelect value={targetId} onChange={e => setTargetId(e.target.value)}>
              <option value="">全部目标端</option>
              {sources.filter(d => d.kind === 'writer').map(d => (
                <option key={d.id} value={d.id}>{d.name}</option>
              ))}
            </NativeSelect>
          </div>

          <div className="w-36">
            <NativeSelect value={colStatus} onChange={e => setColStatus(e.target.value)}>
              <option value="">全部状态</option>
              <option value="N">待采集 (N)</option>
              <option value="W">等待采集 (W)</option>
              <option value="R">采集中 (R)</option>
              <option value="Y">已采集 (Y)</option>
              <option value="E">采集失败 (E)</option>
              <option value="U">待更新结构 (U)</option>
              <option value="X">已停采 (X)</option>
            </NativeSelect>
          </div>

          <form
            className="relative flex w-full items-center gap-2 sm:w-64"
            onSubmit={e => { e.preventDefault(); setAppliedQ(keyword.trim()); }}
          >
            <Search className="pointer-events-none absolute left-2.5 top-1/2 size-4 -translate-y-1/2 text-muted-foreground" />
            <Input
              className="pl-8"
              placeholder="搜索表名 / ID（回车）"
              value={keyword}
              onChange={e => {
                setKeyword(e.target.value);
                if (!e.target.value) setAppliedQ('');
              }}
            />
          </form>

          <span className="ml-auto text-xs text-muted-foreground">共 {collections.length} 条</span>
        </CardContent>
      </Card>

      <Card>
        <DataTable columns={columns} data={collections} loading={isFetching} emptyText="当前筛选条件下暂无采集表" getRowId={c => c.id} />
      </Card>

      <Dialog open={Boolean(runTarget)} onOpenChange={val => !val && setRunTarget(null)}>
        <DialogContent className="max-w-md">
          <DialogHeader>
            <DialogTitle>手动运行采集表</DialogTitle>
          </DialogHeader>
          <DialogBody className="space-y-3">
            <div className="text-sm">
              目标表：<span className="font-mono font-medium">{runTarget?.name}</span>
            </div>
            <div className="space-y-1.5">
              <Label>业务日期（YYYY-MM-DD）</Label>
              <Input type="date" value={runBizDate} onChange={e => setRunBizDate(e.target.value)} />
            </div>
          </DialogBody>
          <DialogFooter>
            <Button variant="outline" onClick={() => setRunTarget(null)}>取消</Button>
            <Button disabled={running} onClick={() => void handleRun()}>
              {running ? '提交中…' : '立即执行'}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <ConfirmDialog
        open={Boolean(retiring)}
        onOpenChange={val => !val && setRetiring(null)}
        title="退役采集路由"
        description={`确定要退役「${retiring?.name}」(${retiring?.id}) 吗？退役后路由仍保留，可在「已退役」视图中恢复。`}
        confirmText="退役"
        destructive
        loading={retireBusy}
        onConfirm={handleRetire}
      />
    </div>
  );
}
