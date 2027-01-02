import { useEffect, useMemo, useState } from 'react';
import { ChevronLeft, ChevronRight, Loader2, Search, X } from 'lucide-react';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import { Input } from '@/components/ui/input';
import { NativeSelect } from '@/components/ui/native-select';
import { sortByName } from '@/lib/sort';
import { collectionService } from '@/services';
import type { Collection, DataSource } from '@/types';

const PAGE_SIZE = 20;

interface CollectionMultiPickerProps {
  value: string[];
  onChange: (nextIds: string[]) => void;
  sources: DataSource[];
  canOperateSource: (sourceId: string) => boolean;
}

export function CollectionMultiPicker({
  value,
  onChange,
  sources,
  canOperateSource,
}: CollectionMultiPickerProps) {
  const [sourceId, setSourceId] = useState('');
  const [keyword, setKeyword] = useState('');
  const [debouncedQ, setDebouncedQ] = useState('');
  const [page, setPage] = useState(0);
  const [items, setItems] = useState<Collection[]>([]);
  const [total, setTotal] = useState(0);
  const [loading, setLoading] = useState(false);
  const [labelMap, setLabelMap] = useState<Record<string, string>>({});

  const operableSources = useMemo(
    () => sortByName(sources.filter(s => s.kind !== 'writer' && canOperateSource(s.id))),
    [sources, canOperateSource]
  );

  useEffect(() => {
    const t = window.setTimeout(() => {
      setDebouncedQ(keyword.trim());
      setPage(0);
    }, 180);
    return () => window.clearTimeout(t);
  }, [keyword]);

  useEffect(() => {
    let cancelled = false;
    setLoading(true);
    collectionService
      .listPage({
        scope: 'active',
        sourceId: sourceId || undefined,
        q: debouncedQ || undefined,
        page,
        pageSize: PAGE_SIZE,
        sortField: 'sourceTable',
        sortOrder: 'asc',
      })
      .then(res => {
        if (cancelled) return;
        const operable = res.collections.filter(c => !c.retiredAt && canOperateSource(c.sourceId));
        setItems(operable);
        setTotal(res.total);
        setLabelMap(prev => {
          const next = { ...prev };
          for (const c of operable) next[c.id] = c.name;
          return next;
        });
      })
      .catch(() => {
        if (cancelled) return;
        setItems([]);
        setTotal(0);
      })
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [sourceId, debouncedQ, page]);

  const selectedSet = useMemo(() => new Set(value), [value]);
  const totalPages = Math.max(1, Math.ceil(total / PAGE_SIZE));
  const allPageSelected = items.length > 0 && items.every(c => selectedSet.has(c.id));

  const toggleOne = (col: Collection) => {
    setLabelMap(prev => ({ ...prev, [col.id]: col.name }));
    if (selectedSet.has(col.id)) {
      onChange(value.filter(id => id !== col.id));
    } else {
      onChange([...value, col.id]);
    }
  };

  const togglePage = () => {
    if (allPageSelected) {
      const pageIds = new Set(items.map(c => c.id));
      onChange(value.filter(id => !pageIds.has(id)));
    } else {
      const merged = new Set(value);
      items.forEach(c => merged.add(c.id));
      onChange(Array.from(merged));
    }
  };

  return (
    <div className="space-y-2">
      <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
        <NativeSelect
          className="h-8 text-xs"
          value={sourceId}
          onChange={e => {
            setSourceId(e.target.value);
            setPage(0);
          }}
        >
          <option value="">全部可操作采集源</option>
          {operableSources.map(ds => (
            <option key={ds.id} value={ds.id}>{ds.name}</option>
          ))}
        </NativeSelect>
        <div className="relative">
          <Search className="pointer-events-none absolute left-2.5 top-2 size-3.5 text-muted-foreground" />
          <Input
            className="h-8 pl-8 text-xs"
            placeholder="搜索表名 / 名称 / ID…"
            value={keyword}
            onChange={e => setKeyword(e.target.value)}
          />
        </div>
      </div>

      {value.length > 0 && (
        <div className="flex max-h-20 flex-wrap items-center gap-1 overflow-y-auto rounded-md border border-border bg-muted/30 p-1.5">
          {value.map(id => (
            <Badge key={id} variant="secondary" className="gap-1 pr-1 text-[11px]">
              <span className="max-w-[160px] truncate">{labelMap[id] || id}</span>
              <button
                type="button"
                aria-label={`移除 ${labelMap[id] || id}`}
                onClick={() => onChange(value.filter(x => x !== id))}
                className="cursor-pointer rounded-sm hover:text-foreground"
              >
                <X className="size-3" />
              </button>
            </Badge>
          ))}
          <button
            type="button"
            onClick={() => onChange([])}
            className="ml-1 cursor-pointer text-[11px] text-muted-foreground hover:text-foreground hover:underline"
          >
            清空
          </button>
        </div>
      )}

      <div className="rounded-md border border-border">
        <div className="flex items-center justify-between border-b border-border bg-muted/30 px-2.5 py-1.5 text-[11px] text-muted-foreground">
          <label className="flex cursor-pointer items-center gap-2">
            <Checkbox
              checked={allPageSelected}
              disabled={items.length === 0}
              onCheckedChange={togglePage}
            />
            <span>全选当前页</span>
          </label>
          <span className="inline-flex items-center gap-1.5">
            {loading && <Loader2 className="size-3 animate-spin" />}
            共 {total} 张
          </span>
        </div>
        <div className="max-h-48 space-y-0.5 overflow-y-auto p-1.5">
          {items.length === 0 ? (
            <div className="py-6 text-center text-xs text-muted-foreground">
              {loading ? '正在加载…' : '暂无匹配的可操作采集表'}
            </div>
          ) : (
            items.map(c => (
              <label
                key={c.id}
                className="flex cursor-pointer items-center gap-2 rounded-sm px-2 py-1 text-xs hover:bg-muted"
              >
                <Checkbox
                  checked={selectedSet.has(c.id)}
                  onCheckedChange={() => toggleOne(c)}
                />
                <span className="truncate font-medium">{c.name}</span>
                <span className="ml-auto shrink-0 font-mono text-[11px] text-muted-foreground">
                  {c.sourceName || c.sourceId}
                </span>
              </label>
            ))
          )}
        </div>
        {totalPages > 1 && (
          <div className="flex items-center justify-between border-t border-border px-2.5 py-1.5 text-[11px] text-muted-foreground">
            <span>第 {page + 1} / {totalPages} 页</span>
            <div className="flex items-center gap-1">
              <Button
                type="button"
                variant="outline"
                size="sm"
                className="h-6 px-2 text-[11px]"
                disabled={page <= 0 || loading}
                onClick={() => setPage(p => Math.max(0, p - 1))}
              >
                <ChevronLeft className="size-3" />
                上一页
              </Button>
              <Button
                type="button"
                variant="outline"
                size="sm"
                className="h-6 px-2 text-[11px]"
                disabled={page >= totalPages - 1 || loading}
                onClick={() => setPage(p => Math.min(totalPages - 1, p + 1))}
              >
                下一页
                <ChevronRight className="size-3" />
              </Button>
            </div>
          </div>
        )}
      </div>
    </div>
  );
}
