import { useMemo, useState } from 'react';
import { Link } from 'react-router-dom';
import { ChevronLeft, ChevronRight, Loader2, RefreshCw, Search } from 'lucide-react';
import { Alert } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardHeader, CardTitle } from '@/components/ui/card';
import { Checkbox } from '@/components/ui/checkbox';
import { Input } from '@/components/ui/input';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import type { CollectableTableView } from '@/types';

const PAGE_SIZE = 20;

interface BatchTableStepProps {
  tables: CollectableTableView[];
  loading: boolean;
  selectedTables: string[];
  onSelectedChange: (next: string[]) => void;
  onRefresh: () => void;
}

function formatApproxRows(n?: number): string {
  if (n === undefined || n === null || Number.isNaN(n)) return '-';
  if (n >= 1_000_000_000) return `${(n / 1_000_000_000).toFixed(1)}B`;
  if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(1)}M`;
  if (n >= 10_000) return `${(n / 1_000).toFixed(1)}K`;
  return n.toLocaleString();
}

export function BatchTableStep({
  tables,
  loading,
  selectedTables,
  onSelectedChange,
  onRefresh,
}: BatchTableStepProps) {
  const [searchText, setSearchText] = useState('');
  const [page, setPage] = useState(1);

  const availableTables = useMemo(
    () => tables.filter(t => t.state === 'AVAILABLE'),
    [tables]
  );
  const retiredCount = useMemo(
    () => tables.filter(t => t.state === 'RETIRED').length,
    [tables]
  );
  const collectedCount = useMemo(
    () => tables.filter(t => t.state === 'COLLECTED').length,
    [tables]
  );

  const filtered = useMemo(() => {
    const q = searchText.trim().toLowerCase();
    if (!q) return availableTables;
    return availableTables.filter(
      t =>
        t.name.toLowerCase().includes(q) ||
        (t.comment || '').toLowerCase().includes(q)
    );
  }, [availableTables, searchText]);

  const totalPages = Math.max(1, Math.ceil(filtered.length / PAGE_SIZE));
  const safePage = Math.min(page, totalPages);
  const pageItems = useMemo(
    () => filtered.slice((safePage - 1) * PAGE_SIZE, safePage * PAGE_SIZE),
    [filtered, safePage]
  );

  const selectedSet = useMemo(() => new Set(selectedTables), [selectedTables]);

  const allFilteredSelected =
    filtered.length > 0 && filtered.every(t => selectedSet.has(t.name));

  const toggleAllFiltered = (checked: boolean) => {
    if (checked) {
      const merged = new Set(selectedTables);
      filtered.forEach(t => merged.add(t.name));
      onSelectedChange(Array.from(merged));
    } else {
      const filteredSet = new Set(filtered.map(t => t.name));
      onSelectedChange(selectedTables.filter(n => !filteredSet.has(n)));
    }
  };

  const toggleOne = (name: string) => {
    if (selectedSet.has(name)) {
      onSelectedChange(selectedTables.filter(n => n !== name));
    } else {
      onSelectedChange([...selectedTables, name]);
    }
  };

  return (
    <div className="space-y-3">
      {retiredCount > 0 && (
        <Alert variant="warning" className="flex flex-wrap items-center justify-between gap-2">
          <span>
            当前路由下有 <strong>{retiredCount}</strong> 张表处于「已退役」状态，已自动隐藏以避免重复建表。如需重新采集，请前往采集表列表的「已退役」分组直接恢复。
          </span>
          <Button variant="outline" size="sm" asChild>
            <Link to="/table">前往列表恢复</Link>
          </Button>
        </Alert>
      )}

      <Card>
        <CardHeader className="flex-row flex-wrap items-center justify-between gap-3 border-b border-border py-3">
          <div className="flex flex-wrap items-center gap-2">
            <CardTitle className="text-sm">选择待新增的源表</CardTitle>
            <Badge variant="success">可新增 {availableTables.length}</Badge>
            {collectedCount > 0 && <Badge variant="info">已纳管 {collectedCount}</Badge>}
            {retiredCount > 0 && <Badge variant="warning">已退役 {retiredCount}</Badge>}
            <Badge variant="outline">已勾选 {selectedTables.length}</Badge>
          </div>
          <div className="flex items-center gap-2">
            <div className="relative w-64">
              <Search className="pointer-events-none absolute left-2.5 top-2.5 size-4 text-muted-foreground" />
              <Input
                className="pl-8"
                placeholder="搜索表名或注释…"
                value={searchText}
                onChange={e => {
                  setSearchText(e.target.value);
                  setPage(1);
                }}
              />
            </div>
            <Button variant="outline" size="sm" disabled={loading} onClick={onRefresh}>
              {loading ? <Loader2 className="mr-1 size-3.5 animate-spin" /> : <RefreshCw className="mr-1 size-3.5" />}
              重新探测
            </Button>
          </div>
        </CardHeader>

        <Table>
          <TableHeader>
            <TableRow>
              <TableHead className="w-10">
                <Checkbox
                  checked={allFilteredSelected}
                  disabled={filtered.length === 0}
                  onCheckedChange={v => toggleAllFiltered(Boolean(v))}
                />
              </TableHead>
              <TableHead>源表名</TableHead>
              <TableHead className="w-28">类型</TableHead>
              <TableHead className="w-32 text-right">近似行数</TableHead>
              <TableHead>表注释</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {loading ? (
              <TableRow>
                <TableCell colSpan={5} className="h-32 text-center text-muted-foreground">
                  <span className="inline-flex items-center gap-2">
                    <Loader2 className="size-4 animate-spin" />
                    正在探测源端可采集表…
                  </span>
                </TableCell>
              </TableRow>
            ) : pageItems.length === 0 ? (
              <TableRow>
                <TableCell colSpan={5} className="h-28 text-center text-muted-foreground">
                  {availableTables.length === 0
                    ? '当前路由下没有可新增的源表（可能均已纳管或已退役）。'
                    : '没有匹配搜索条件的表。'}
                </TableCell>
              </TableRow>
            ) : (
              pageItems.map(t => (
                <TableRow
                  key={t.name}
                  className="cursor-pointer"
                  onClick={() => toggleOne(t.name)}
                >
                  <TableCell onClick={e => e.stopPropagation()}>
                    <Checkbox
                      checked={selectedSet.has(t.name)}
                      onCheckedChange={() => toggleOne(t.name)}
                    />
                  </TableCell>
                  <TableCell className="font-mono font-medium">{t.name}</TableCell>
                  <TableCell className="text-xs text-muted-foreground">{t.type || 'TABLE'}</TableCell>
                  <TableCell className="text-right font-mono text-xs text-muted-foreground">
                    {formatApproxRows(t.approxRowCount)}
                  </TableCell>
                  <TableCell className="max-w-md truncate text-xs text-muted-foreground">
                    {t.comment || '-'}
                  </TableCell>
                </TableRow>
              ))
            )}
          </TableBody>
        </Table>

        {filtered.length > PAGE_SIZE && (
          <div className="flex items-center justify-between border-t border-border px-4 py-2.5 text-xs text-muted-foreground">
            <span>
              第 {safePage} / {totalPages} 页，共 {filtered.length} 张可选表
            </span>
            <div className="flex items-center gap-1.5">
              <Button
                variant="outline"
                size="sm"
                disabled={safePage <= 1}
                onClick={() => setPage(p => Math.max(1, p - 1))}
              >
                <ChevronLeft className="size-3.5" />
                上一页
              </Button>
              <Button
                variant="outline"
                size="sm"
                disabled={safePage >= totalPages}
                onClick={() => setPage(p => Math.min(totalPages, p + 1))}
              >
                下一页
                <ChevronRight className="size-3.5" />
              </Button>
            </div>
          </div>
        )}
      </Card>
    </div>
  );
}
