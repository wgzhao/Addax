import { useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { keepPreviousData, useQuery } from '@tanstack/react-query';
import type { ColumnDef, PaginationState } from '@tanstack/react-table';
import { RefreshCw } from 'lucide-react';
import { CollectionPicker } from '@/components/common/collection-picker';
import { DataTable } from '@/components/common/data-table';
import { PageHeader } from '@/components/common/page-header';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent } from '@/components/ui/card';
import { NativeSelect } from '@/components/ui/native-select';
import { formatTimestamp } from '@/lib/format';
import { schemaChangeService } from '@/services';
import type { SchemaChange } from '@/types';

const CHANGE_LABEL: Record<string, string> = {
  ADDED: '新增',
  REMOVED: '删除',
  TYPE_CHANGED: '类型变更',
  COMMENT_CHANGED: '注释变更',
};

const PAGE_SIZE_OPTIONS = [20, 50, 100];

export function SchemaChangesPage() {
  const [collectionId, setCollectionId] = useState('');
  const [changeType, setChangeType] = useState('');
  const [pagination, setPagination] = useState<PaginationState>({ pageIndex: 0, pageSize: 20 });

  const { data: pageData, isFetching, refetch } = useQuery({
    queryKey: ['schema-changes', collectionId, changeType, pagination.pageIndex, pagination.pageSize],
    queryFn: () =>
      schemaChangeService.listPage({
        collectionId: collectionId || undefined,
        changeType: changeType || undefined,
        page: pagination.pageIndex,
        pageSize: pagination.pageSize,
      }),
    placeholderData: keepPreviousData,
  });

  const changes = pageData?.changes ?? [];
  const total = pageData?.total ?? 0;
  const totalPages = pageData?.totalPages ?? 0;

  useEffect(() => {
    if (!isFetching && pageData && totalPages > 0 && pagination.pageIndex >= totalPages) {
      setPagination(p => ({ ...p, pageIndex: totalPages - 1 }));
    }
  }, [isFetching, pageData, totalPages, pagination.pageIndex]);

  const columns: ColumnDef<SchemaChange>[] = [
    {
      id: 'table',
      header: '源表 / 采集表 ID',
      enableSorting: false,
      cell: ({ row }) => (
        <div>
          <Link to={`/table/detail/${encodeURIComponent(row.original.collectionId)}`} className="font-mono text-primary hover:underline">
            {row.original.sourceSchema ? `${row.original.sourceSchema}.${row.original.sourceTable}` : row.original.sourceTable}
          </Link>
          <div className="font-mono text-xs text-muted-foreground">{row.original.collectionId}</div>
        </div>
      ),
    },
    { accessorKey: 'columnName', header: '字段名', enableSorting: false, cell: ({ row }) => <span className="font-mono font-medium">{row.original.columnName}</span> },
    {
      accessorKey: 'changeType',
      header: '变更类型',
      enableSorting: false,
      cell: ({ row }) => {
        const t = row.original.changeType;
        const v = t === 'ADDED' ? 'success' : t === 'REMOVED' ? 'destructive' : t === 'TYPE_CHANGED' ? 'warning' : 'info';
        return <Badge variant={v}>{CHANGE_LABEL[t] || t}</Badge>;
      },
    },
    {
      id: 'diff',
      header: '变更内容',
      enableSorting: false,
      cell: ({ row }) =>
        row.original.changeType === 'COMMENT_CHANGED' ? (
          <span className="text-xs">
            <span className="text-muted-foreground">{row.original.oldComment || '(空)'}</span> → {row.original.newComment || '(空)'}
          </span>
        ) : (
          <span className="font-mono text-xs">
            <span className="text-muted-foreground">{row.original.oldSourceType || '-'}</span> → {row.original.newSourceType || '-'}
          </span>
        ),
    },
    {
      accessorKey: 'detectedAt',
      header: '检测时间',
      enableSorting: false,
      cell: ({ row }) => <span className="text-xs tabular-nums text-muted-foreground">{formatTimestamp(row.original.detectedAt)}</span>,
    },
  ];

  return (
    <div className="space-y-4">
      <PageHeader
        title="字段变更记录"
        actions={
          <Button variant="outline" size="sm" onClick={() => void refetch()} disabled={isFetching}>
            <RefreshCw className={isFetching ? 'animate-spin' : ''} />
            刷新
          </Button>
        }
      />

      <Card>
        <CardContent className="flex flex-wrap items-center gap-3 py-3">
          <CollectionPicker
            className="w-72"
            value={collectionId}
            onChange={next => {
              setCollectionId(next);
              setPagination(p => (p.pageIndex === 0 ? p : { ...p, pageIndex: 0 }));
            }}
            placeholder="全部采集表"
            allLabel="全部采集表"
          />
          <div className="w-48">
            <NativeSelect
              value={changeType}
              onChange={e => {
                setChangeType(e.target.value);
                setPagination(p => (p.pageIndex === 0 ? p : { ...p, pageIndex: 0 }));
              }}
            >
              <option value="">全部变更类型</option>
              <option value="ADDED">新增字段 (ADDED)</option>
              <option value="REMOVED">删除字段 (REMOVED)</option>
              <option value="TYPE_CHANGED">类型变更 (TYPE_CHANGED)</option>
              <option value="COMMENT_CHANGED">注释变更 (COMMENT_CHANGED)</option>
            </NativeSelect>
          </div>
          <span className="ml-auto text-xs text-muted-foreground">共 {total} 条</span>
        </CardContent>
      </Card>

      <Card>
        <DataTable
          columns={columns}
          data={changes}
          loading={isFetching && !pageData}
          emptyText="暂无字段变更记录"
          manualPagination
          pagination={pagination}
          onPaginationChange={setPagination}
          pageCount={totalPages}
          totalRows={total}
          pageSizeOptions={PAGE_SIZE_OPTIONS}
          getRowId={c => c.id}
        />
      </Card>
    </div>
  );
}
