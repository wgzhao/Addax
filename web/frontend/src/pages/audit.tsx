import { useEffect, useMemo, useState } from 'react';
import { keepPreviousData, useQuery } from '@tanstack/react-query';
import { RefreshCw } from 'lucide-react';
import type { ColumnDef, PaginationState } from '@tanstack/react-table';
import { DataTable } from '@/components/common/data-table';
import { PageHeader } from '@/components/common/page-header';
import { Alert } from '@/components/ui/alert';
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
import { NativeSelect } from '@/components/ui/native-select';
import { useAuth } from '@/hooks/use-auth';
import { formatTimestamp, prettyJSON } from '@/lib/format';
import { auditService } from '@/services';
import type { AuditEvent } from '@/types';

const OUTCOME_VARIANT: Record<string, 'success' | 'warning' | 'destructive' | 'secondary'> = {
  SUCCESS: 'success',
  DENIED: 'warning',
  FAILED: 'destructive',
};

const PAGE_SIZE_OPTIONS = [20, 50, 100];

export function AuditPage() {
  const { isAdmin } = useAuth();
  const [actor, setActor] = useState('');
  const [action, setAction] = useState('');
  const [resourceType, setResourceType] = useState('');
  const [outcome, setOutcome] = useState('');
  const [pagination, setPagination] = useState<PaginationState>({ pageIndex: 0, pageSize: 20 });
  const [selected, setSelected] = useState<AuditEvent | null>(null);

  const resetPage = () => setPagination(p => (p.pageIndex === 0 ? p : { ...p, pageIndex: 0 }));

  const params = useMemo(
    () => ({
      actor: actor.trim() || undefined,
      action: action.trim() || undefined,
      resourceType: resourceType.trim() || undefined,
      outcome: outcome || undefined,
      page: pagination.pageIndex,
      pageSize: pagination.pageSize,
    }),
    [actor, action, resourceType, outcome, pagination.pageIndex, pagination.pageSize]
  );

  const { data: pageData, isFetching, refetch } = useQuery({
    queryKey: ['audit-events', params],
    queryFn: () => auditService.listPage(params),
    enabled: isAdmin,
    placeholderData: keepPreviousData,
  });

  const events = pageData?.auditEvents ?? [];
  const total = pageData?.total ?? 0;
  const totalPages = pageData?.totalPages ?? 0;

  useEffect(() => {
    if (!isFetching && pageData && totalPages > 0 && pagination.pageIndex >= totalPages) {
      setPagination(p => ({ ...p, pageIndex: totalPages - 1 }));
    }
  }, [isFetching, pageData, totalPages, pagination.pageIndex]);

  const columns = useMemo<ColumnDef<AuditEvent>[]>(
    () => [
      {
        accessorKey: 'createdAt',
        header: '时间',
        cell: ({ row }) => (
          <span className="whitespace-nowrap font-mono text-xs text-muted-foreground tabular-nums">
            {formatTimestamp(row.original.createdAt)}
          </span>
        ),
      },
      {
        id: 'actor',
        header: '操作者',
        enableSorting: false,
        cell: ({ row }) => (
          <div className="text-xs">
            <span className="font-mono font-medium">{row.original.actor}</span>
            {row.original.actorRole && (
              <Badge variant="outline" className="ml-1.5 text-[10px]">{row.original.actorRole}</Badge>
            )}
          </div>
        ),
      },
      {
        accessorKey: 'action',
        header: '动作',
        cell: ({ row }) => <span className="font-mono text-xs">{row.original.action}</span>,
      },
      {
        id: 'resource',
        header: '资源',
        enableSorting: false,
        cell: ({ row }) => (
          <div className="max-w-xs truncate font-mono text-xs text-muted-foreground">
            {row.original.resourceType || '-'}
            {row.original.resourceId ? ` / ${row.original.resourceId}` : ''}
          </div>
        ),
      },
      {
        accessorKey: 'outcome',
        header: '结果',
        cell: ({ row }) => (
          <Badge variant={OUTCOME_VARIANT[row.original.outcome] || 'secondary'}>
            {row.original.outcome}
          </Badge>
        ),
      },
      {
        accessorKey: 'ip',
        header: 'IP',
        cell: ({ row }) => <span className="font-mono text-xs text-muted-foreground">{row.original.ip || '-'}</span>,
      },
      {
        id: 'detail',
        header: '详情',
        enableSorting: false,
        cell: ({ row }) => (
          <div className="flex justify-end">
            <Button variant="ghost" size="sm" onClick={() => setSelected(row.original)}>
              查看
            </Button>
          </div>
        ),
      },
    ],
    []
  );

  if (!isAdmin) {
    return (
      <div className="space-y-4">
        <PageHeader title="审计日志" />
        <Alert variant="warning">仅管理员可查看审计日志。</Alert>
      </div>
    );
  }

  return (
    <div className="space-y-4">
      <PageHeader
        title="审计日志"
        actions={
          <Button variant="outline" size="sm" onClick={() => void refetch()} disabled={isFetching}>
            <RefreshCw className={isFetching ? 'animate-spin' : ''} />
            刷新
          </Button>
        }
      />

      <Card>
        <CardContent className="flex flex-wrap items-center gap-3 py-3">
          <Input className="w-36" placeholder="操作者" value={actor} onChange={e => { setActor(e.target.value); resetPage(); }} />
          <Input className="w-44" placeholder="动作（如 auth.login）" value={action} onChange={e => { setAction(e.target.value); resetPage(); }} />
          <Input className="w-36" placeholder="资源类型" value={resourceType} onChange={e => { setResourceType(e.target.value); resetPage(); }} />
          <div className="w-32">
            <NativeSelect value={outcome} onChange={e => { setOutcome(e.target.value); resetPage(); }}>
              <option value="">全部结果</option>
              <option value="SUCCESS">SUCCESS</option>
              <option value="DENIED">DENIED</option>
              <option value="FAILED">FAILED</option>
            </NativeSelect>
          </div>
          <span className="ml-auto text-xs text-muted-foreground">共 {total} 条</span>
        </CardContent>
      </Card>

      <Card>
        <CardContent className="p-0">
          <DataTable
            data={events}
            columns={columns}
            loading={isFetching && !pageData}
            emptyText="暂无审计记录。"
            manualPagination
            pagination={pagination}
            onPaginationChange={setPagination}
            pageCount={totalPages}
            totalRows={total}
            pageSizeOptions={PAGE_SIZE_OPTIONS}
            getRowId={e => e.id}
          />
        </CardContent>
      </Card>

      <Dialog open={Boolean(selected)} onOpenChange={open => { if (!open) setSelected(null); }}>
        <DialogContent className="max-w-2xl">
          <DialogHeader><DialogTitle>审计详情</DialogTitle></DialogHeader>
          <DialogBody className="space-y-3 text-xs">
            <div className="grid gap-2 rounded-md border border-border bg-muted/40 p-3 sm:grid-cols-2">
              <div><span className="text-muted-foreground">操作者：</span><span className="font-mono">{selected?.actor}</span></div>
              <div><span className="text-muted-foreground">角色：</span>{selected?.actorRole || '-'}</div>
              <div><span className="text-muted-foreground">动作：</span><span className="font-mono">{selected?.action}</span></div>
              <div><span className="text-muted-foreground">结果：</span>{selected?.outcome}</div>
              <div><span className="text-muted-foreground">资源：</span><span className="font-mono">{selected?.resourceType} / {selected?.resourceId}</span></div>
              <div><span className="text-muted-foreground">IP：</span><span className="font-mono">{selected?.ip || '-'}</span></div>
            </div>
            {selected?.detail && (
              <pre className="max-h-72 overflow-auto rounded-md border border-border bg-muted p-3 font-mono text-[11px]">
                {prettyJSON(selected.detail)}
              </pre>
            )}
          </DialogBody>
          <DialogFooter>
            <Button onClick={() => setSelected(null)}>关闭</Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}
