import { useState, type ReactNode } from 'react';
import {
  flexRender,
  getCoreRowModel,
  getPaginationRowModel,
  getSortedRowModel,
  useReactTable,
  type ColumnDef,
  type OnChangeFn,
  type PaginationState,
  type Row,
  type RowSelectionState,
  type SortingState,
} from '@tanstack/react-table';
import { ArrowDown, ArrowUp, ArrowUpDown, ChevronLeft, ChevronRight, Loader2 } from 'lucide-react';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { Button } from '@/components/ui/button';
import { NativeSelect } from '@/components/ui/native-select';
import { cn } from '@/lib/utils';

interface DataTableProps<T> {
  columns: ColumnDef<T, any>[];
  data: T[];
  loading?: boolean;
  emptyText?: string;
  emptyContent?: ReactNode;
  pageSize?: number;
  pageSizeOptions?: number[];
  pagination?: PaginationState;
  onPaginationChange?: OnChangeFn<PaginationState>;
  manualPagination?: boolean;
  pageCount?: number;
  totalRows?: number;
  sorting?: SortingState;
  onSortingChange?: OnChangeFn<SortingState>;
  manualSorting?: boolean;
  enableRowSelection?: boolean | ((row: Row<T>) => boolean);
  rowSelection?: RowSelectionState;
  onRowSelectionChange?: OnChangeFn<RowSelectionState>;
  getRowClassName?: (row: T) => string | undefined;
  getRowId?: (row: T, index: number) => string;
}

export function DataTable<T>({
  columns,
  data,
  loading = false,
  emptyText = '暂无数据',
  emptyContent,
  pageSize = 20,
  pageSizeOptions,
  pagination: controlledPagination,
  onPaginationChange,
  manualPagination = false,
  pageCount,
  totalRows,
  sorting: controlledSorting,
  onSortingChange,
  manualSorting = false,
  enableRowSelection = false,
  rowSelection,
  onRowSelectionChange,
  getRowClassName,
  getRowId,
}: DataTableProps<T>) {
  const [internalSorting, setInternalSorting] = useState<SortingState>([]);
  const [internalPagination, setInternalPagination] = useState<PaginationState>({
    pageIndex: 0,
    pageSize,
  });

  const sorting = controlledSorting ?? internalSorting;
  const pagination = controlledPagination ?? internalPagination;

  const handlePaginationChange: OnChangeFn<PaginationState> = updater => {
    const next = typeof updater === 'function' ? updater(pagination) : updater;
    if (next.pageIndex === pagination.pageIndex && next.pageSize === pagination.pageSize) {
      return;
    }
    if (onPaginationChange) {
      onPaginationChange(next);
    } else {
      setInternalPagination(next);
    }
  };

  const table = useReactTable({
    data,
    columns,
    state: {
      sorting,
      pagination,
      ...(rowSelection !== undefined ? { rowSelection } : {}),
    },
    manualSorting,
    manualPagination,
    ...(manualPagination ? { pageCount: pageCount ?? -1 } : {}),
    autoResetPageIndex: controlledPagination === undefined && !manualPagination,
    enableRowSelection,
    onSortingChange: onSortingChange ?? setInternalSorting,
    onPaginationChange: handlePaginationChange,
    onRowSelectionChange,
    getCoreRowModel: getCoreRowModel(),
    getSortedRowModel: manualSorting ? undefined : getSortedRowModel(),
    getPaginationRowModel: manualPagination ? undefined : getPaginationRowModel(),
    getRowId,
  });

  const resolvedTotal = manualPagination ? (totalRows ?? data.length) : data.length;
  const resolvedPageCount = manualPagination
    ? Math.max(0, pageCount ?? Math.ceil(resolvedTotal / Math.max(1, pagination.pageSize)))
    : table.getPageCount();

  return (
    <div>
      <Table>
        <TableHeader>
          {table.getHeaderGroups().map(group => (
            <TableRow key={group.id}>
              {group.headers.map(header => {
                const canSort = header.column.getCanSort();
                const sortDir = header.column.getIsSorted();
                return (
                  <TableHead key={header.id} className={cn((header.column.columnDef.meta as any)?.headerClassName)}>
                    {header.isPlaceholder ? null : canSort ? (
                      <button
                        type="button"
                        className="inline-flex cursor-pointer items-center gap-1 hover:text-foreground"
                        onClick={header.column.getToggleSortingHandler()}
                      >
                        {flexRender(header.column.columnDef.header, header.getContext())}
                        {sortDir === 'asc' ? (
                          <ArrowUp className="size-3 text-primary" />
                        ) : sortDir === 'desc' ? (
                          <ArrowDown className="size-3 text-primary" />
                        ) : (
                          <ArrowUpDown className="size-3 opacity-60" />
                        )}
                      </button>
                    ) : (
                      flexRender(header.column.columnDef.header, header.getContext())
                    )}
                  </TableHead>
                );
              })}
            </TableRow>
          ))}
        </TableHeader>
        <TableBody>
          {loading ? (
            <TableRow>
              <TableCell colSpan={columns.length} className="h-28 text-center text-muted-foreground">
                <span className="inline-flex items-center gap-2">
                  <Loader2 className="size-4 animate-spin" />
                  正在加载…
                </span>
              </TableCell>
            </TableRow>
          ) : table.getRowModel().rows.length === 0 ? (
            <TableRow>
              <TableCell colSpan={columns.length} className="h-32 text-center text-muted-foreground">
                {emptyContent ?? emptyText}
              </TableCell>
            </TableRow>
          ) : (
            table.getRowModel().rows.map(row => (
              <TableRow
                key={row.id}
                data-state={row.getIsSelected() ? 'selected' : undefined}
                className={cn(
                  row.getIsSelected() && 'bg-primary/5 hover:bg-primary/10',
                  getRowClassName?.(row.original)
                )}
              >
                {row.getVisibleCells().map(cell => (
                  <TableCell key={cell.id} className={cn((cell.column.columnDef.meta as any)?.className)}>
                    {flexRender(cell.column.columnDef.cell, cell.getContext())}
                  </TableCell>
                ))}
              </TableRow>
            ))
          )}
        </TableBody>
      </Table>

      {(resolvedPageCount > 1 || (pageSizeOptions && resolvedTotal > 0)) && (
        <div className="flex flex-wrap items-center justify-between gap-2 border-t border-border px-4 py-2.5 text-xs text-muted-foreground">
          <div className="flex flex-wrap items-center gap-x-3 gap-y-1.5">
            <span className="whitespace-nowrap">
              共 {resolvedTotal} 条 · 第 {table.getState().pagination.pageIndex + 1} / {Math.max(1, resolvedPageCount)} 页
            </span>
            {pageSizeOptions && pageSizeOptions.length > 0 && (
              <div className="flex shrink-0 items-center gap-1.5">
                <span className="whitespace-nowrap">每页</span>
                <div className="w-[4.5rem] shrink-0">
                  <NativeSelect
                    className="h-7 pl-2.5 pr-7 text-xs"
                    value={String(table.getState().pagination.pageSize)}
                    onChange={e => handlePaginationChange({ pageIndex: 0, pageSize: Number(e.target.value) })}
                  >
                    {pageSizeOptions.map(n => (
                      <option key={n} value={String(n)}>{n}</option>
                    ))}
                  </NativeSelect>
                </div>
              </div>
            )}
          </div>
          {resolvedPageCount > 1 && (
            <div className="flex items-center gap-1.5">
              <Button
                size="sm"
                variant="outline"
                disabled={!table.getCanPreviousPage()}
                onClick={() => table.previousPage()}
              >
                <ChevronLeft className="size-3.5" />
                上一页
              </Button>
              <Button
                size="sm"
                variant="outline"
                disabled={!table.getCanNextPage()}
                onClick={() => table.nextPage()}
              >
                下一页
                <ChevronRight className="size-3.5" />
              </Button>
            </div>
          )}
        </div>
      )}
    </div>
  );
}
