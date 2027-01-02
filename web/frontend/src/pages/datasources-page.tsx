import { useEffect, useMemo, useState } from 'react';
import { useNavigate, useSearchParams } from 'react-router-dom';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import type { ColumnDef } from '@tanstack/react-table';
import {
  PauseCircle,
  Pencil,
  PlayCircle,
  PlugZap,
  Plus,
  RefreshCw,
  Search,
  TableProperties,
  Trash2,
} from 'lucide-react';
import { toast } from 'sonner';
import { ConfirmDialog } from '@/components/common/confirm-dialog';
import { DataSourceDialog } from '@/components/common/data-source-dialog';
import { DataTable } from '@/components/common/data-table';
import { PageHeader } from '@/components/common/page-header';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent } from '@/components/ui/card';
import { Input } from '@/components/ui/input';
import { NativeSelect } from '@/components/ui/native-select';
import { useAuth } from '@/hooks/use-auth';
import { analyzeWorkerLabels, calendarLabel, formatTimestamp, labelsToList } from '@/lib/format';
import { endpointSummary } from '@/lib/plugin-detect';
import { dataSourceService, systemService } from '@/services';
import type { DataSource } from '@/types';

export function DataSourcesPage({ kind }: { kind: 'reader' | 'writer' }) {
  const { isAdmin, canOperateSource } = useAuth();
  const navigate = useNavigate();
  const [searchParams, setSearchParams] = useSearchParams();
  const queryClient = useQueryClient();
  const kindLabel = kind === 'writer' ? '目标端' : '采集源';

  const [keyword, setKeyword] = useState('');
  const [familyFilter, setFamilyFilter] = useState('');
  const [dialogOpen, setDialogOpen] = useState(false);
  const [editing, setEditing] = useState<DataSource | null>(null);
  const [deleting, setDeleting] = useState<DataSource | null>(null);
  const [deleteBusy, setDeleteBusy] = useState(false);
  const [testingId, setTestingId] = useState<string | null>(null);

  useEffect(() => {
    if (searchParams.get('action') !== 'create' || !isAdmin) return;
    setEditing(null);
    setDialogOpen(true);
    const next = new URLSearchParams(searchParams);
    next.delete('action');
    setSearchParams(next, { replace: true });
  }, [isAdmin, searchParams, setSearchParams]);

  const { data: allSources = [], isFetching, refetch } = useQuery({
    queryKey: ['datasources'],
    queryFn: dataSourceService.listAll,
  });
  const { data: plugins = [] } = useQuery({
    queryKey: ['plugins'],
    queryFn: systemService.plugins,
  });
  const {
    data: workers,
    isSuccess: workersLoaded,
    refetch: refetchWorkers,
  } = useQuery({
    queryKey: ['workers'],
    queryFn: systemService.workers,
    refetchInterval: 10000,
  });

  const filtered = useMemo(() => {
    const q = keyword.trim().toLowerCase();
    return allSources
      .filter(ds => (kind === 'writer' ? ds.kind === 'writer' : ds.kind !== 'writer'))
      .filter(ds => {
        if (kind === 'writer' && familyFilter && ds.targetFamily !== familyFilter) return false;
        if (!q) return true;
        const labelsText = labelsToList(ds.workerLabels).join(' ').toLowerCase();
        return (
          ds.name.toLowerCase().includes(q) ||
          ds.plugin.toLowerCase().includes(q) ||
          ds.id.toLowerCase().includes(q) ||
          labelsText.includes(q)
        );
      });
  }, [allSources, kind, keyword, familyFilter]);

  const invalidate = () => void queryClient.invalidateQueries({ queryKey: ['datasources'] });

  const handleTest = async (ds: DataSource) => {
    setTestingId(ds.id);
    try {
      await dataSourceService.testConnection({ datasourceId: ds.id });
      toast.success(`「${ds.name}」连通性测试通过`);
    } catch (err) {
      toast.error(`「${ds.name}」测试失败: ${err instanceof Error ? err.message : err}`);
    } finally {
      setTestingId(null);
    }
  };

  const handleToggle = async (ds: DataSource) => {
    try {
      if (ds.enabled) {
        await dataSourceService.disable(ds.id);
        toast.info(`已停用「${ds.name}」`);
      } else {
        await dataSourceService.enable(ds.id);
        toast.success(`已启用「${ds.name}」`);
      }
      invalidate();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '操作失败');
    }
  };

  const handleDelete = async () => {
    if (!deleting) return;
    setDeleteBusy(true);
    try {
      await dataSourceService.remove(deleting.id);
      toast.success(`已删除「${deleting.name}」`);
      setDeleting(null);
      invalidate();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '删除失败');
    } finally {
      setDeleteBusy(false);
    }
  };

  const columns = useMemo<ColumnDef<DataSource>[]>(
    () => [
      {
        accessorKey: 'name',
        header: '名称 / ID',
        cell: ({ row }) => (
          <div>
            <div className="flex items-center gap-1.5 font-medium">
              <span>{row.original.name}</span>
              {kind === 'writer' && row.original.isDefault && (
                <Badge variant="info" className="text-[10px]">默认</Badge>
              )}
            </div>
            <div className="font-mono text-xs text-muted-foreground">{row.original.id}</div>
          </div>
        ),
      },
      {
        accessorKey: 'plugin',
        header: '插件',
        cell: ({ row }) => (
          <div className="flex flex-wrap items-center gap-1.5">
            <Badge className="font-mono">{row.original.plugin}</Badge>
            {kind === 'writer' && row.original.targetFamily && (
              <Badge variant={row.original.targetFamily === 'HDFS' ? 'info' : 'outline'}>
                {row.original.targetFamily}
              </Badge>
            )}
          </div>
        ),
      },
      {
        id: 'endpoint',
        header: '连接摘要',
        enableSorting: false,
        cell: ({ row }) => (
          <span className="block max-w-[260px] truncate font-mono text-xs text-muted-foreground" title={endpointSummary(row.original.config, row.original.description)}>
            {endpointSummary(row.original.config, row.original.description)}
          </span>
        ),
      },
      {
        id: 'workerLabels',
        header: '标签',
        enableSorting: false,
        cell: ({ row }) => {
          const entries = labelsToList(row.original.workerLabels).sort();
          if (entries.length === 0) {
            return <span className="text-xs text-muted-foreground">不限</span>;
          }
          const analysis = workersLoaded && workers ? analyzeWorkerLabels(workers, entries) : null;
          const missingSet = new Set(analysis?.missingLabels || []);
          return (
            <div className="flex flex-col gap-1">
              <div className="flex flex-wrap gap-1">
                {entries.map(lbl => {
                  const missing = missingSet.has(lbl);
                  return (
                    <Badge
                      key={lbl}
                      variant={missing ? 'warning' : 'outline'}
                      className="font-mono text-[11px]"
                      title={missing ? '当前无在线 Worker 拥有此标签，任务无法调度' : lbl}
                    >
                      {lbl}
                    </Badge>
                  );
                })}
              </div>
              {analysis && analysis.missingLabels.length > 0 && (
                <span className="text-[11px] text-warning">无在线节点匹配</span>
              )}
              {analysis && analysis.missingLabels.length === 0 && analysis.matchedWorkers.length === 0 && (
                <span className="text-[11px] text-warning">无单节点同时满足</span>
              )}
            </div>
          );
        },
      },
      {
        id: 'schedule',
        header: '默认调度',
        enableSorting: false,
        cell: ({ row }) => (
          <div className="text-xs">
            <div className="font-mono">{row.original.scheduleCron || '未配置'}</div>
            <div className="text-muted-foreground">{calendarLabel(row.original.calendar)}</div>
          </div>
        ),
      },
      {
        accessorKey: 'enabled',
        header: '状态',
        cell: ({ row }) => (
          <Badge variant={row.original.enabled ? 'success' : 'secondary'}>
            {row.original.enabled ? '已启用' : '已停用'}
          </Badge>
        ),
      },
      {
        accessorKey: 'updatedAt',
        header: '更新时间',
        cell: ({ row }) => <span className="text-xs tabular-nums text-muted-foreground">{formatTimestamp(row.original.updatedAt)}</span>,
      },
      {
        id: 'actions',
        header: () => <span className="block text-right">操作</span>,
        enableSorting: false,
        cell: ({ row }) => {
          const ds = row.original;
          return (
            <div className="flex items-center justify-end gap-0.5">
              <Button variant="ghost" size="icon" title="测试连通性" disabled={testingId === ds.id} onClick={() => void handleTest(ds)}>
                <PlugZap className="text-info" />
              </Button>
              {kind === 'reader' && canOperateSource(ds.id) && (
                <Button variant="ghost" size="icon" title="批量添加采集表" onClick={() => navigate(`/table/batch-add?sourceId=${encodeURIComponent(ds.id)}`)}>
                  <TableProperties className="text-primary" />
                </Button>
              )}
              {isAdmin && (
                <>
                  <Button variant="ghost" size="icon" title={ds.enabled ? '停用' : '启用'} onClick={() => void handleToggle(ds)}>
                    {ds.enabled ? <PauseCircle className="text-warning" /> : <PlayCircle className="text-success" />}
                  </Button>
                  <Button variant="ghost" size="icon" title="编辑" onClick={() => { setEditing(ds); setDialogOpen(true); }}>
                    <Pencil />
                  </Button>
                  <Button variant="ghost" size="icon" title="删除" onClick={() => setDeleting(ds)}>
                    <Trash2 className="text-destructive" />
                  </Button>
                </>
              )}
            </div>
          );
        },
      },
    ],
    [kind, isAdmin, testingId, canOperateSource, navigate, workers, workersLoaded]
  );

  return (
    <div className="space-y-4">
      <PageHeader
        title={kind === 'writer' ? '目标端管理' : '采集源管理'}
        subtitle={
          kind === 'writer'
            ? '配置数据写入端（HDFS/Hive 或 RDBMS/OLAP）。'
            : '配置数据读取端连接与默认调度，支持连通性测试与表探测。'
        }
        actions={
          <>
            <Button variant="outline" size="sm" onClick={() => { void refetch(); void refetchWorkers(); }} disabled={isFetching}>
              <RefreshCw className={isFetching ? 'animate-spin' : ''} />
              刷新
            </Button>
            {isAdmin && (
              <Button size="sm" onClick={() => { setEditing(null); setDialogOpen(true); }}>
                <Plus />
                新增{kindLabel}
              </Button>
            )}
          </>
        }
      />

      <Card>
        <CardContent className="flex flex-wrap items-center gap-3 py-3">
          <div className="relative w-full sm:w-72">
            <Search className="pointer-events-none absolute left-2.5 top-1/2 size-4 -translate-y-1/2 text-muted-foreground" />
            <Input
              className="pl-8"
              placeholder="搜索名称 / 插件 / ID / 标签"
              value={keyword}
              onChange={e => setKeyword(e.target.value)}
            />
          </div>
          {kind === 'writer' && (
            <div className="w-40">
              <NativeSelect value={familyFilter} onChange={e => setFamilyFilter(e.target.value)}>
                <option value="">全部类型</option>
                <option value="RDBMS">RDBMS</option>
                <option value="HDFS">HDFS</option>
              </NativeSelect>
            </div>
          )}
          <span className="ml-auto text-xs text-muted-foreground">共 {filtered.length} 项</span>
        </CardContent>
      </Card>

      <Card>
        <DataTable columns={columns} data={filtered} loading={isFetching} emptyText={`暂无${kindLabel}配置`} getRowId={r => r.id} />
      </Card>

      <DataSourceDialog
        open={dialogOpen}
        onOpenChange={setDialogOpen}
        kind={kind}
        item={editing}
        plugins={plugins}
        onSaved={invalidate}
      />

      <ConfirmDialog
        open={Boolean(deleting)}
        onOpenChange={val => !val && setDeleting(null)}
        title={`删除${kindLabel}`}
        description={`确定要删除「${deleting?.name}」(${deleting?.id}) 吗？此操作不可撤销。`}
        confirmText="删除"
        destructive
        loading={deleteBusy}
        onConfirm={handleDelete}
      />
    </div>
  );
}
