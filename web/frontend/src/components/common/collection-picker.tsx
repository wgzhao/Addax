import { useEffect, useRef, useState } from 'react';
import { Check, ChevronsUpDown, Loader2, Search, X } from 'lucide-react';
import { Badge } from '@/components/ui/badge';
import { cn } from '@/lib/utils';
import { collectionService } from '@/services';
import type { Collection } from '@/types';

interface CollectionPickerProps {
  value: string;
  onChange: (collectionId: string, collection?: Collection | null) => void;
  placeholder?: string;
  allLabel?: string;
  allowClear?: boolean;
  scope?: 'active' | 'all' | 'retired';
  sourceId?: string;
  disabled?: boolean;
  className?: string;
}

export function CollectionPicker({
  value,
  onChange,
  placeholder = '全部采集表',
  allLabel = '全部采集表',
  allowClear = true,
  scope = 'all',
  sourceId,
  disabled = false,
  className,
}: CollectionPickerProps) {
  const [open, setOpen] = useState(false);
  const [keyword, setKeyword] = useState('');
  const [items, setItems] = useState<Collection[]>([]);
  const [total, setTotal] = useState(0);
  const [loading, setLoading] = useState(false);
  const [selected, setSelected] = useState<Collection | null>(null);
  const rootRef = useRef<HTMLDivElement>(null);
  const inputRef = useRef<HTMLInputElement>(null);

  // Close popover when clicking outside.
  useEffect(() => {
    if (!open) return;
    const onPointerDown = (e: MouseEvent) => {
      if (rootRef.current && !rootRef.current.contains(e.target as Node)) {
        setOpen(false);
      }
    };
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') setOpen(false);
    };
    document.addEventListener('mousedown', onPointerDown);
    document.addEventListener('keydown', onKeyDown);
    return () => {
      document.removeEventListener('mousedown', onPointerDown);
      document.removeEventListener('keydown', onKeyDown);
    };
  }, [open]);

  // Resolve display metadata when value is pre-populated (e.g. from URL).
  useEffect(() => {
    if (!value) {
      setSelected(null);
      return;
    }
    if (selected?.id === value) return;
    const cached = items.find(c => c.id === value);
    if (cached) {
      setSelected(cached);
      return;
    }
    let cancelled = false;
    collectionService
      .get(value)
      .then(col => {
        if (!cancelled) setSelected(col);
      })
      .catch(() => {
        if (!cancelled) setSelected(null);
      });
    return () => {
      cancelled = true;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [value]);

  // Debounced server-side search whenever open.
  useEffect(() => {
    if (!open) return;
    let cancelled = false;
    setLoading(true);
    const timer = window.setTimeout(() => {
      void collectionService
        .listPage({
          scope,
          sourceId: sourceId || undefined,
          q: keyword.trim() || undefined,
          page: 0,
          pageSize: 20,
          sortField: 'sourceTable',
          sortOrder: 'asc',
        })
        .then(res => {
          if (cancelled) return;
          setItems(res.collections);
          setTotal(res.total);
        })
        .catch(() => {
          if (cancelled) return;
          setItems([]);
          setTotal(0);
        })
        .finally(() => {
          if (!cancelled) setLoading(false);
        });
    }, 180);
    return () => {
      cancelled = true;
      window.clearTimeout(timer);
    };
  }, [open, keyword, scope, sourceId]);

  useEffect(() => {
    if (open) {
      const t = window.setTimeout(() => inputRef.current?.focus(), 0);
      return () => window.clearTimeout(t);
    }
    setKeyword('');
  }, [open]);

  const displayLabel = value
    ? selected
      ? selected.name
      : value
    : placeholder;

  return (
    <div ref={rootRef} className={cn('relative', className)}>
      <div className="relative flex items-center">
        <button
          type="button"
          disabled={disabled}
          onClick={() => setOpen(prev => !prev)}
          className={cn(
            'flex h-9 w-full cursor-pointer items-center justify-between gap-1.5 rounded-md border border-input bg-background px-3 text-left text-sm shadow-2xs transition-colors hover:bg-accent/40 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:cursor-not-allowed disabled:opacity-50',
            !value && 'text-muted-foreground',
            allowClear && value && 'pr-12'
          )}
        >
          <span className="truncate">{displayLabel}</span>
          <ChevronsUpDown className="size-3.5 shrink-0 opacity-60" />
        </button>
        {allowClear && value && !disabled && (
          <button
            type="button"
            aria-label="清除选择"
            onClick={e => {
              e.stopPropagation();
              setSelected(null);
              onChange('', null);
            }}
            className="absolute right-7 top-1/2 -translate-y-1/2 cursor-pointer rounded-sm p-0.5 text-muted-foreground hover:bg-accent hover:text-foreground"
          >
            <X className="size-3.5" />
          </button>
        )}
      </div>

      {open && (
        <div className="absolute left-0 top-full z-50 mt-1 w-full min-w-[280px] rounded-md border border-border bg-popover text-popover-foreground shadow-md">
          <div className="flex items-center gap-2 border-b border-border px-2.5 py-2">
            <Search className="size-3.5 shrink-0 text-muted-foreground" />
            <input
              ref={inputRef}
              type="text"
              value={keyword}
              onChange={e => setKeyword(e.target.value)}
              placeholder="输入表名 / 名称 / ID 搜索…"
              className="w-full bg-transparent text-xs outline-none placeholder:text-muted-foreground"
            />
            {loading && <Loader2 className="size-3.5 shrink-0 animate-spin text-muted-foreground" />}
          </div>
          <div className="max-h-64 overflow-y-auto p-1">
            {allowClear && (
              <button
                type="button"
                onClick={() => {
                  setSelected(null);
                  onChange('', null);
                  setOpen(false);
                }}
                className={cn(
                  'flex w-full cursor-pointer items-center justify-between rounded-sm px-2 py-1.5 text-left text-xs transition-colors hover:bg-accent',
                  !value && 'bg-accent/70 font-medium'
                )}
              >
                <span>{allLabel}</span>
                {!value && <Check className="size-3.5 text-primary" />}
              </button>
            )}
            {items.length === 0 ? (
              <div className="px-2 py-6 text-center text-xs text-muted-foreground">
                {loading ? '正在搜索…' : '未找到匹配的采集表'}
              </div>
            ) : (
              items.map(col => {
                const active = col.id === value;
                return (
                  <button
                    key={col.id}
                    type="button"
                    onClick={() => {
                      setSelected(col);
                      onChange(col.id, col);
                      setOpen(false);
                    }}
                    className={cn(
                      'flex w-full cursor-pointer items-start justify-between gap-2 rounded-sm px-2 py-1.5 text-left text-xs transition-colors hover:bg-accent',
                      active && 'bg-accent/70'
                    )}
                  >
                    <div className="min-w-0">
                      <div className="flex items-center gap-1.5">
                        <span className="truncate font-medium">{col.name}</span>
                        {Boolean(col.retiredAt) && (
                          <Badge variant="secondary" className="px-1 py-0 text-[10px]">已退役</Badge>
                        )}
                      </div>
                      <div className="truncate font-mono text-[11px] text-muted-foreground">
                        {col.sourceName || col.sourceId} · {col.id}
                      </div>
                    </div>
                    {active && <Check className="mt-0.5 size-3.5 shrink-0 text-primary" />}
                  </button>
                );
              })
            )}
          </div>
          {total > items.length && (
            <div className="border-t border-border px-2.5 py-1.5 text-[11px] text-muted-foreground">
              仅显示前 {items.length} / {total} 项，请输入关键字缩小范围
            </div>
          )}
        </div>
      )}
    </div>
  );
}
