import { useMemo, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import type { ColumnDef } from '@tanstack/react-table';
import { RefreshCw } from 'lucide-react';
import { DataTable } from '@/components/common/data-table';
import { PageHeader } from '@/components/common/page-header';
import { StatusBadge } from '@/components/common/status-badge';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Input } from '@/components/ui/input';
import { formatTimestamp, formatUptime } from '@/lib/format';
import { systemService } from '@/services';
import type { PluginDescriptor, WorkerInfo } from '@/types';

export function StatusPage() {
  const [pluginFilter, setPluginFilter] = useState('');

  const { data: health, isFetching: fh, refetch: rh } = useQuery({
    queryKey: ['health'],
    queryFn: systemService.health,
    refetchInterval: 10000,
  });
  const { data: workers = [], isFetching: fw, refetch: rw } = useQuery({
    queryKey: ['workers'],
    queryFn: systemService.workers,
    refetchInterval: 10000,
  });
  const { data: plugins = [], isFetching: fp, refetch: rp } = useQuery({
    queryKey: ['plugins'],
    queryFn: systemService.plugins,
  });

  const usedSlots = workers.reduce((s, w) => s + (w.activeSlots || 0), 0);
  const totalSlots = workers.reduce((s, w) => s + ((w.effectiveSlots && w.effectiveSlots > 0 ? w.effectiveSlots : w.maxSlots) || 0), 0);

  const filteredPlugins = useMemo(() => {
    const q = pluginFilter.trim().toLowerCase();
    if (!q) return plugins;
    return plugins.filter(p => p.name.includes(q) || p.family.includes(q) || p.kind.includes(q));
  }, [plugins, pluginFilter]);

  const workerColumns: ColumnDef<WorkerInfo>[] = [
    {
      accessorKey: 'workerId',
      header: 'Worker ID / 主机',
      cell: ({ row }) => (
        <div>
          <div className="font-mono font-medium">{row.original.workerId}</div>
          <div className="text-xs text-muted-foreground">{row.original.hostname}</div>
        </div>
      ),
    },
    {
      id: 'platform',
      header: '平台 / 版本',
      cell: ({ row }) => (
        <div className="font-mono text-xs">
          <div>{row.original.os}/{row.original.arch}</div>
          <div className="text-muted-foreground">{row.original.version}</div>
        </div>
      ),
    },
    {
      id: 'labels',
      header: '标签',
      enableSorting: false,
      cell: ({ row }) => {
        const entries = Object.entries(row.original.labels || {});
        if (entries.length === 0) return <span className="text-xs text-muted-foreground">无</span>;
        return (
          <div className="flex flex-wrap gap-1">
            {entries.map(([k, v]) => (
              <Badge key={k} variant="outline" className="font-mono">{k}={v}</Badge>
            ))}
          </div>
        );
      },
    },
    {
      id: 'slots',
      header: '槽位使用',
      cell: ({ row }) => {
        const eff = row.original.effectiveSlots && row.original.effectiveSlots > 0
          ? row.original.effectiveSlots
          : row.original.maxSlots;
        const pct = eff > 0 ? Math.min(100, (row.original.activeSlots / eff) * 100) : 0;
        const weight = row.original.weight ?? 1;
        return (
          <div className="min-w-[160px] space-y-1">
            <div className="flex items-center gap-2">
              <div className="h-2 flex-1 overflow-hidden rounded-full bg-secondary">
                <div className="h-full rounded-full bg-primary transition-all" style={{ width: `${pct}%` }} />
              </div>
              <span className="font-mono text-xs tabular-nums">
                {row.original.activeSlots}/{eff}
              </span>
            </div>
            {(weight < 1 || eff !== row.original.maxSlots) && (
              <div className="text-[11px] text-muted-foreground tabular-nums">
                权重 {weight} · 原始槽位 {row.original.maxSlots}
              </div>
            )}
          </div>
        );
      },
    },
    {
      accessorKey: 'memAllocMB',
      header: '堆内存',
      cell: ({ row }) => <span className="font-mono text-xs tabular-nums">{row.original.memAllocMB.toFixed(1)} MB</span>,
    },
    {
      accessorKey: 'lastHeartbeat',
      header: '最近心跳',
      cell: ({ row }) => <span className="text-xs tabular-nums text-muted-foreground">{formatTimestamp(row.original.lastHeartbeat)}</span>,
    },
  ];

  const pluginColumns: ColumnDef<PluginDescriptor>[] = [
    { accessorKey: 'name', header: '插件名', cell: ({ row }) => <span className="font-mono font-medium">{row.original.name}</span> },
    {
      accessorKey: 'kind',
      header: '角色',
      cell: ({ row }) => <Badge variant={row.original.kind === 'writer' ? 'info' : 'default'}>{row.original.kind}</Badge>,
    },
    { accessorKey: 'family', header: '家族' },
    {
      id: 'caps',
      header: '能力',
      enableSorting: false,
      cell: ({ row }) => (
        <div className="flex flex-wrap gap-1">
          {(row.original.capabilities || []).map(c => (
            <Badge key={c} variant="outline" className="font-mono">{c}</Badge>
          ))}
        </div>
      ),
    },
  ];

  const refreshAll = () => {
    void rh();
    void rw();
    void rp();
  };

  return (
    <div className="space-y-5">
      <PageHeader
        title="系统状态"
        subtitle="实时查看控制面健康状态与在线 Worker 长连接池容量。"
        actions={
          <Button variant="outline" size="sm" onClick={refreshAll} disabled={fh || fw || fp}>
            <RefreshCw className={fh || fw ? 'animate-spin' : ''} />
            刷新
          </Button>
        }
      />

      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
        <Card><CardContent className="space-y-2 py-4"><div className="text-xs text-muted-foreground">控制面状态</div><StatusBadge status={health?.status} label={health?.status === 'ok' ? '运行正常' : '未知'} /></CardContent></Card>
        <Card><CardContent className="space-y-2 py-4"><div className="text-xs text-muted-foreground">在线 Worker</div><div className="font-mono text-xl font-semibold tabular-nums">{workers.length}</div></CardContent></Card>
        <Card><CardContent className="space-y-2 py-4"><div className="text-xs text-muted-foreground">槽位使用</div><div className="font-mono text-xl font-semibold tabular-nums">{usedSlots} / {totalSlots}</div></CardContent></Card>
        <Card><CardContent className="space-y-2 py-4"><div className="text-xs text-muted-foreground">运行时间 / 版本</div><div className="font-mono text-sm font-semibold">{formatUptime(health?.uptimeSec)} · {health?.version || '-'}</div></CardContent></Card>
      </div>

      <Card>
        <CardHeader className="border-b border-border py-3.5">
          <CardTitle className="text-sm">Worker 连接池</CardTitle>
        </CardHeader>
        <DataTable columns={workerColumns} data={workers} loading={fw} emptyText="当前无在线 Worker" getRowId={w => w.workerId} />
      </Card>

      <Card>
        <CardHeader className="flex-row flex-wrap items-center justify-between gap-2 border-b border-border py-3">
          <CardTitle className="text-sm">内置插件目录（{plugins.length}）</CardTitle>
          <Input
            className="w-60"
            placeholder="筛选插件名 / 家族"
            value={pluginFilter}
            onChange={e => setPluginFilter(e.target.value)}
          />
        </CardHeader>
        <DataTable columns={pluginColumns} data={filteredPlugins} loading={fp} pageSize={15} getRowId={p => p.name} />
      </Card>
    </div>
  );
}
