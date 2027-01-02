import { useEffect, useMemo, useState } from 'react';
import { Link } from 'react-router-dom';
import type { ColumnDef, PaginationState } from '@tanstack/react-table';
import { FileJson, RefreshCw } from 'lucide-react';
import { DataTable } from '@/components/common/data-table';
import { StatusBadge } from '@/components/common/status-badge';
import { Alert } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { formatBytes, formatDuration, formatNumber, formatTimestamp, shortDigest } from '@/lib/format';
import { collectionService } from '@/services';
import type { Execution } from '@/types';

const DEFAULT_PAGE_SIZE = 20;
const PAGE_SIZE_OPTIONS = [10, 20, 50, 100];

interface ExecutionsTabProps {
  collectionId: string;
  canOperate: boolean;
  refreshKey?: number;
  onViewSnapshot: (executionId: string) => void;
  onTotalChange?: (total: number) => void;
}

export function ExecutionsTab({
  collectionId,
  canOperate,
  refreshKey = 0,
  onViewSnapshot,
  onTotalChange,
}: ExecutionsTabProps) {
  const [pagination, setPagination] = useState<PaginationState>({
    pageIndex: 0,
    pageSize: DEFAULT_PAGE_SIZE,
  });
  const [items, setItems] = useState<Execution[]>([]);
  const [total, setTotal] = useState(0);
  const [totalPages, setTotalPages] = useState(0);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');
  const [localRefresh, setLocalRefresh] = useState(0);

  useEffect(() => {
    setPagination(prev => (prev.pageIndex === 0 ? prev : { ...prev, pageIndex: 0 }));
  }, [collectionId]);

  useEffect(() => {
    if (!collectionId) return;
    let cancelled = false;
    setLoading(true);
    setError('');
    collectionService
      .executionsPage(collectionId, {
        page: pagination.pageIndex,
        pageSize: pagination.pageSize,
      })
      .then(res => {
        if (cancelled) return;
        setItems(res.executions);
        setTotal(res.total);
        setTotalPages(res.totalPages);
        onTotalChange?.(res.total);
        if (res.totalPages > 0 && pagination.pageIndex >= res.totalPages) {
          setPagination(prev => ({ ...prev, pageIndex: res.totalPages - 1 }));
        }
      })
      .catch(err => {
        if (cancelled) return;
        setError(err instanceof Error ? err.message : '加载执行历史失败');
      })
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [collectionId, pagination.pageIndex, pagination.pageSize, refreshKey, localRefresh]);

  const columns = useMemo<ColumnDef<Execution>[]>(
    () => [
      {
        accessorKey: 'id',
        header: '执行 ID',
        enableSorting: false,
        cell: ({ row }) => <span className="font-mono text-xs">{row.original.id}</span>,
      },
      {
        id: 'trigger',
        header: '触发',
        enableSorting: false,
        cell: ({ row }) => (
          <Badge variant="outline" className="font-mono">
            {row.original.triggerType || 'manual'}
          </Badge>
        ),
      },
      {
        accessorKey: 'bizDate',
        header: '业务日期',
        enableSorting: false,
        cell: ({ row }) => <span className="font-mono text-xs">{row.original.bizDate || '-'}</span>,
      },
      {
        accessorKey: 'status',
        header: '状态',
        enableSorting: false,
        cell: ({ row }) => <StatusBadge status={row.original.status} />,
      },
      {
        id: 'metrics',
        header: '行数 / 字节',
        enableSorting: false,
        cell: ({ row }) => (
          <span className="font-mono text-xs">
            {formatNumber(row.original.totalRows)} / {formatBytes(row.original.totalBytes)}
          </span>
        ),
      },
      {
        id: 'duration',
        header: '耗时',
        enableSorting: false,
        cell: ({ row }) => (
          <span className="font-mono text-xs">
            {formatDuration(row.original.startedAt, row.original.finishedAt)}
          </span>
        ),
      },
      {
        accessorKey: 'createdAt',
        header: '创建时间',
        enableSorting: false,
        cell: ({ row }) => (
          <span className="whitespace-nowrap text-xs text-muted-foreground tabular-nums">
            {formatTimestamp(row.original.createdAt)}
          </span>
        ),
      },
      {
        id: 'digest',
        header: '作业摘要',
        enableSorting: false,
        cell: ({ row }) => (
          <span className="font-mono text-xs text-muted-foreground" title={row.original.jobDigest || ''}>
            {shortDigest(row.original.jobDigest)}
          </span>
        ),
      },
      {
        id: 'snapshot',
        header: '任务 JSON',
        enableSorting: false,
        cell: ({ row }) => {
          const ex = row.original;
          if (ex.hasJobSnapshot && canOperate) {
            return (
              <Button
                variant="outline"
                size="sm"
                className="h-7 gap-1 px-2 text-xs"
                onClick={() => onViewSnapshot(ex.id)}
              >
                <FileJson className="h-3.5 w-3.5" />
                查看
              </Button>
            );
          }
          return (
            <span
              className="text-xs text-muted-foreground"
              title={ex.hasJobSnapshot ? '需要该采集源的操作权限' : '已按保留策略清理或生成阶段失败'}
            >
              -
            </span>
          );
        },
      },
      {
        id: 'logs',
        header: () => <span className="block text-right">日志</span>,
        enableSorting: false,
        cell: ({ row }) => (
          <div className="text-right">
            <Button variant="link" size="sm" asChild>
              <Link to={`/logs?executionId=${encodeURIComponent(row.original.id)}`}>查看</Link>
            </Button>
          </div>
        ),
      },
    ],
    [canOperate, onViewSnapshot]
  );

  return (
    <Card>
      <CardHeader className="border-b border-border py-3">
        <div className="flex flex-wrap items-center gap-2">
          <CardTitle className="text-sm">执行历史</CardTitle>
          <span className="text-xs text-muted-foreground">共 {total} 条</span>
          <Button
            className="ml-auto"
            variant="ghost"
            size="sm"
            onClick={() => setLocalRefresh(v => v + 1)}
            disabled={loading}
          >
            <RefreshCw className={loading ? 'animate-spin' : ''} />
            刷新
          </Button>
        </div>
      </CardHeader>
      <CardContent className="p-0">
        {error && (
          <div className="px-4 pt-4">
            <Alert variant="destructive">{error}</Alert>
          </div>
        )}
        <DataTable
          columns={columns}
          data={items}
          loading={loading}
          emptyText="暂无执行记录"
          manualPagination
          pagination={pagination}
          onPaginationChange={setPagination}
          pageCount={totalPages}
          totalRows={total}
          pageSizeOptions={PAGE_SIZE_OPTIONS}
          getRowId={ex => ex.id}
        />
      </CardContent>
    </Card>
  );
}
