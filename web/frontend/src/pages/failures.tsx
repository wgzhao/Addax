import { useEffect, useMemo, useState } from 'react';
import { Link } from 'react-router-dom';
import { keepPreviousData, useQuery } from '@tanstack/react-query';
import { FileText, RefreshCw, Search, Trash2 } from 'lucide-react';
import type { ColumnDef, PaginationState } from '@tanstack/react-table';
import { DataTable } from '@/components/common/data-table';
import { HistoryCleanupDialog } from '@/components/common/history-cleanup-dialog';
import { PageHeader } from '@/components/common/page-header';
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
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { useAuth } from '@/hooks/use-auth';
import { formatTimestamp } from '@/lib/format';
import { failureService } from '@/services';
import type { FailureAggregate, FailureFact } from '@/types';

const STAGES = [
  'PREPARE',
  'SOURCE_SCHEMA',
  'TARGET_SCHEMA',
  'PARTITION',
  'TEMPLATE',
  'EXECUTION',
  'QUEUE',
  'RECOVERY',
];

const CATEGORIES = [
  'AUTH',
  'NETWORK',
  'SCHEMA',
  'CONTRACT',
  'DATA',
  'TIMEOUT',
  'RUNTIME',
  'UNKNOWN',
];

const PAGE_SIZE_OPTIONS = [20, 50, 100];

export function FailuresPage() {
  const { isAdmin } = useAuth();
  const [tab, setTab] = useState('list');
  const [stage, setStage] = useState('');
  const [category, setCategory] = useState('');
  const [keyword, setKeyword] = useState('');
  const [appliedQ, setAppliedQ] = useState('');
  const [fingerprint, setFingerprint] = useState('');
  const [pagination, setPagination] = useState<PaginationState>({ pageIndex: 0, pageSize: 20 });
  const [selected, setSelected] = useState<FailureFact | null>(null);
  const [cleanupOpen, setCleanupOpen] = useState(false);

  const queryParams = useMemo(
    () => ({
      stage: stage || undefined,
      category: category || undefined,
      fingerprint: fingerprint || undefined,
      q: appliedQ || undefined,
      page: pagination.pageIndex,
      pageSize: pagination.pageSize,
    }),
    [stage, category, fingerprint, appliedQ, pagination.pageIndex, pagination.pageSize]
  );

  const { data: failurePage, isFetching: fl, refetch: rf } = useQuery({
    queryKey: ['failures', queryParams],
    queryFn: () => failureService.listPage(queryParams),
    placeholderData: keepPreviousData,
  });

  const failures = failurePage?.failures ?? [];
  const totalFailures = failurePage?.total ?? 0;
  const failureTotalPages = failurePage?.pageSize
    ? Math.ceil(totalFailures / failurePage.pageSize)
    : 0;

  useEffect(() => {
    if (!fl && failurePage && failureTotalPages > 0 && pagination.pageIndex >= failureTotalPages) {
      setPagination(p => ({ ...p, pageIndex: failureTotalPages - 1 }));
    }
  }, [fl, failurePage, failureTotalPages, pagination.pageIndex]);

  const { data: aggregates = [], isFetching: fa, refetch: ra } = useQuery({
    queryKey: ['failures-aggregate', { stage, category, q: appliedQ }],
    queryFn: () =>
      failureService.aggregate({
        stage: stage || undefined,
        category: category || undefined,
        q: appliedQ || undefined,
        limit: 100,
      }),
  });

  const resetPage = () => setPagination(p => (p.pageIndex === 0 ? p : { ...p, pageIndex: 0 }));

  const listColumns = useMemo<ColumnDef<FailureFact>[]>(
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
        id: 'target',
        header: '采集表 / 来源',
        enableSorting: false,
        cell: ({ row }) => (
          <div className="space-y-0.5 text-xs">
            <div className="font-medium">
              {row.original.collectionId ? (
                <Link
                  to={`/table/detail/${encodeURIComponent(row.original.collectionId)}`}
                  className="hover:text-primary hover:underline"
                >
                  {row.original.collectionName || row.original.collectionId}
                </Link>
              ) : (
                row.original.collectionName || '-'
              )}
            </div>
            <div className="text-muted-foreground">{row.original.sourceName || row.original.sourceId || '-'}</div>
          </div>
        ),
      },
      {
        id: 'class',
        header: '阶段 / 类别',
        enableSorting: false,
        cell: ({ row }) => (
          <div className="flex flex-wrap gap-1">
            <Badge variant="outline" className="font-mono text-[11px]">{row.original.stage}</Badge>
            <Badge variant="destructive" className="font-mono text-[11px]">{row.original.category}</Badge>
            {row.original.exitCode ? (
              <Badge variant="secondary" className="font-mono text-[11px]">
                {row.original.exitCode}
                {row.original.exitCodeName ? ` ${row.original.exitCodeName}` : ''}
              </Badge>
            ) : null}
          </div>
        ),
      },
      {
        accessorKey: 'summary',
        header: '摘要',
        enableSorting: false,
        cell: ({ row }) => (
          <div className="max-w-md space-y-0.5 text-xs">
            <div className="line-clamp-2">{row.original.summary}</div>
            <div className="font-mono text-[11px] text-muted-foreground">{row.original.fingerprint}</div>
          </div>
        ),
      },
      {
        accessorKey: 'bizDate',
        header: '业务日',
        cell: ({ row }) => <span className="font-mono text-xs">{row.original.bizDate || '-'}</span>,
      },
      {
        id: 'actions',
        header: '操作',
        enableSorting: false,
        cell: ({ row }) => (
          <div className="flex items-center justify-end gap-1">
            <Button variant="ghost" size="sm" onClick={() => setSelected(row.original)}>
              详情
            </Button>
            {(row.original.logRef || row.original.executionId) && (
              <Button variant="ghost" size="icon" title="查看日志" asChild>
                <Link to={`/logs?executionId=${encodeURIComponent(row.original.logRef || row.original.executionId || '')}`}>
                  <FileText className="text-primary" />
                </Link>
              </Button>
            )}
          </div>
        ),
      },
    ],
    []
  );

  const aggColumns = useMemo<ColumnDef<FailureAggregate>[]>(
    () => [
      {
        accessorKey: 'fingerprint',
        header: '错误指纹',
        cell: ({ row }) => (
          <div className="space-y-0.5 text-xs">
            <div className="font-mono font-medium">{row.original.fingerprint}</div>
            <div className="max-w-md truncate text-muted-foreground">{row.original.sampleSummary}</div>
          </div>
        ),
      },
      {
        id: 'class',
        header: '阶段 / 类别',
        enableSorting: false,
        cell: ({ row }) => (
          <div className="flex flex-wrap gap-1">
            <Badge variant="outline" className="font-mono text-[11px]">{row.original.stage}</Badge>
            <Badge variant="destructive" className="font-mono text-[11px]">{row.original.category}</Badge>
          </div>
        ),
      },
      {
        accessorKey: 'count',
        header: '次数',
        cell: ({ row }) => <span className="font-mono text-xs font-semibold tabular-nums">{row.original.count}</span>,
      },
      {
        accessorKey: 'affectedCollections',
        header: '影响表数',
        cell: ({ row }) => <span className="font-mono text-xs tabular-nums">{row.original.affectedCollections}</span>,
      },
      {
        accessorKey: 'lastSeenAt',
        header: '最近发生',
        cell: ({ row }) => (
          <span className="whitespace-nowrap font-mono text-xs text-muted-foreground tabular-nums">
            {formatTimestamp(row.original.lastSeenAt)}
          </span>
        ),
      },
      {
        id: 'actions',
        header: '操作',
        enableSorting: false,
        cell: ({ row }) => (
          <div className="flex justify-end">
            <Button
              variant="ghost"
              size="sm"
              onClick={() => {
                setFingerprint(row.original.fingerprint);
                resetPage();
                setTab('list');
              }}
            >
              查看明细
            </Button>
          </div>
        ),
      },
    ],
    []
  );

  const refreshAll = () => {
    void rf();
    void ra();
  };

  return (
    <div className="space-y-4">
      <PageHeader
        title="错误中心"
        actions={
          <div className="flex items-center gap-2">
            {isAdmin && (
              <Button variant="outline" size="sm" onClick={() => setCleanupOpen(true)}>
                <Trash2 />
                清理历史
              </Button>
            )}
            <Button variant="outline" size="sm" onClick={refreshAll} disabled={fl || fa}>
              <RefreshCw className={fl || fa ? 'animate-spin' : ''} />
              刷新
            </Button>
          </div>
        }
      />

      <Card>
        <CardContent className="flex flex-wrap items-center gap-3 py-3">
          <div className="w-40">
            <NativeSelect value={stage} onChange={e => { setStage(e.target.value); resetPage(); }}>
              <option value="">全部阶段</option>
              {STAGES.map(s => (
                <option key={s} value={s}>{s}</option>
              ))}
            </NativeSelect>
          </div>
          <div className="w-36">
            <NativeSelect value={category} onChange={e => { setCategory(e.target.value); resetPage(); }}>
              <option value="">全部类别</option>
              {CATEGORIES.map(c => (
                <option key={c} value={c}>{c}</option>
              ))}
            </NativeSelect>
          </div>
          <form
            className="relative flex w-full items-center gap-2 sm:w-64"
            onSubmit={e => {
              e.preventDefault();
              setAppliedQ(keyword.trim());
              resetPage();
            }}
          >
            <Search className="pointer-events-none absolute left-2.5 top-1/2 size-4 -translate-y-1/2 text-muted-foreground" />
            <Input
              className="pl-8"
              placeholder="搜索摘要 / 表名（回车）"
              value={keyword}
              onChange={e => {
                setKeyword(e.target.value);
                if (!e.target.value) {
                  setAppliedQ('');
                  resetPage();
                }
              }}
            />
          </form>
          {fingerprint && (
            <Badge variant="info" className="gap-1.5 font-mono">
              指纹：{fingerprint}
              <button
                type="button"
                className="cursor-pointer hover:underline"
                onClick={() => { setFingerprint(''); resetPage(); }}
              >
                清除
              </button>
            </Badge>
          )}
        </CardContent>
      </Card>

      <Tabs value={tab} onValueChange={setTab}>
        <TabsList>
          <TabsTrigger value="list">失败明细 ({totalFailures})</TabsTrigger>
          <TabsTrigger value="aggregate">指纹聚合 ({aggregates.length})</TabsTrigger>
        </TabsList>

        <TabsContent value="list">
          <Card>
            <CardContent className="p-0">
              <DataTable
                data={failures}
                columns={listColumns}
                loading={fl && !failurePage}
                emptyText="暂无失败记录。"
                manualPagination
                pagination={pagination}
                onPaginationChange={setPagination}
                pageCount={failureTotalPages}
                totalRows={totalFailures}
                pageSizeOptions={PAGE_SIZE_OPTIONS}
                getRowId={f => f.id}
              />
            </CardContent>
          </Card>
        </TabsContent>

        <TabsContent value="aggregate">
          <Card>
            <CardContent className="p-0">
              <DataTable data={aggregates} columns={aggColumns} emptyText="暂无聚合记录。" />
            </CardContent>
          </Card>
        </TabsContent>
      </Tabs>

      <Dialog open={Boolean(selected)} onOpenChange={open => { if (!open) setSelected(null); }}>
        <DialogContent className="max-w-3xl">
          <DialogHeader>
            <DialogTitle>失败详情</DialogTitle>
          </DialogHeader>
          <DialogBody className="space-y-3 text-xs">
            <div className="flex flex-wrap items-center gap-2">
              <Badge variant="outline" className="font-mono">{selected?.stage}</Badge>
              <Badge variant="destructive" className="font-mono">{selected?.category}</Badge>
              {selected?.exitCode ? (
                <Badge variant="secondary" className="font-mono">
                  exit {selected.exitCode}
                  {selected.exitCodeName ? ` (${selected.exitCodeName})` : ''}
                </Badge>
              ) : null}
              <span className="font-mono text-muted-foreground">{selected?.fingerprint}</span>
            </div>
            <div className="grid gap-2 rounded-md border border-border bg-muted/40 p-3 sm:grid-cols-2">
              <div><span className="text-muted-foreground">采集表：</span>{selected?.collectionName || '-'}</div>
              <div><span className="text-muted-foreground">采集源：</span>{selected?.sourceName || '-'}</div>
              <div><span className="text-muted-foreground">业务日期：</span><span className="font-mono">{selected?.bizDate || '-'}</span></div>
              <div><span className="text-muted-foreground">发生时间：</span><span className="font-mono">{formatTimestamp(selected?.createdAt)}</span></div>
            </div>
            <div className="space-y-1">
              <div className="font-medium">摘要</div>
              <div className="rounded-md border border-border p-2.5">{selected?.summary}</div>
            </div>
            {selected?.detail && (
              <div className="space-y-1">
                <div className="font-medium">堆栈 / 日志片段</div>
                <pre className="max-h-72 overflow-auto whitespace-pre-wrap rounded-md border border-border bg-muted p-3 font-mono text-[11px]">
                  {selected.detail}
                </pre>
              </div>
            )}
          </DialogBody>
          <DialogFooter>
            {(selected?.logRef || selected?.executionId) && (
              <Button variant="outline" asChild>
                <Link to={`/logs?executionId=${encodeURIComponent(selected.logRef || selected.executionId || '')}`}>
                  查看完整日志
                </Link>
              </Button>
            )}
            <Button onClick={() => setSelected(null)}>关闭</Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <HistoryCleanupDialog
        mode="failures"
        open={cleanupOpen}
        onOpenChange={setCleanupOpen}
        onCleaned={refreshAll}
      />
    </div>
  );
}
