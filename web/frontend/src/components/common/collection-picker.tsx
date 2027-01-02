import { useEffect, useMemo, useRef, useState } from 'react';
import { Check, ChevronsUpDown, Loader2, Search, X } from 'lucide-react';
import { Badge } from '@/components/ui/badge';
import { cn } from '@/lib/utils';
import { collectionService } from '@/services';
import type { CollectionOption } from '@/types';

const PRELOAD_LIMIT = 500;
const REMOTE_SEARCH_LIMIT = 50;
const REMOTE_DEBOUNCE_MS = 120;

interface CollectionPickerProps {
  value: string;
  onChange: (collectionId: string, collection?: CollectionOption | null) => void;
  placeholder?: string;
  allLabel?: string;
  allowClear?: boolean;
  scope?: 'active' | 'all' | 'retired';
  sourceId?: string;
  disabled?: boolean;
  className?: string;
}

function matchesOption(opt: CollectionOption, keyword: string): boolean {
  if (!keyword) return true;
  const kw = keyword.toLowerCase();
  const qualified = opt.sourceSchema ? `${opt.sourceSchema}.${opt.sourceTable}` : opt.sourceTable;
  return (
    opt.id.toLowerCase().includes(kw) ||
    opt.name.toLowerCase().includes(kw) ||
    qualified.toLowerCase().includes(kw) ||
    (opt.sourceName || '').toLowerCase().includes(kw)
  );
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
  const [preloaded, setPreloaded] = useState<CollectionOption[] | null>(null);
  const [remoteItems, setRemoteItems] = useState<CollectionOption[]>([]);
  const [remoteHasMore, setRemoteHasMore] = useState(false);
  const [mode, setMode] = useState<'loading' | 'local' | 'remote'>('loading');
  const [loading, setLoading] = useState(false);
  const [selected, setSelected] = useState<CollectionOption | null>(null);
  const rootRef = useRef<HTMLDivElement>(null);
  const inputRef = useRef<HTMLInputElement>(null);
  const skipInitialRemoteRef = useRef(false);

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
    const cached =
      preloaded?.find(c => c.id === value) ||
      remoteItems.find(c => c.id === value);
    if (cached) {
      setSelected(cached);
      return;
    }
    let cancelled = false;
    collectionService
      .get(value)
      .then(col => {
        if (!cancelled) {
          setSelected({
            id: col.id,
            name: col.name,
            sourceId: col.sourceId,
            sourceName: col.sourceName,
            sourceSchema: col.sourceSchema,
            sourceTable: col.sourceTable,
            retiredAt: col.retiredAt,
          });
        }
      })
      .catch(() => {
        if (!cancelled) setSelected(null);
      });
    return () => {
      cancelled = true;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [value]);

  // Load lightweight options once per open/(scope, sourceId). Small datasets
  // (<= PRELOAD_LIMIT) switch to instant client-side filtering with zero latency;
  // larger datasets fall back to lightweight remote search without COUNT(*).
  useEffect(() => {
    if (!open) return;
    const controller = new AbortController();
    setMode('loading');
    setLoading(true);
    setPreloaded(null);
    setRemoteItems([]);
    setRemoteHasMore(false);

    collectionService
      .listOptions(
        {
          scope,
          sourceId: sourceId || undefined,
          limit: PRELOAD_LIMIT,
        },
        { signal: controller.signal }
      )
      .then(res => {
        if (controller.signal.aborted) return;
        if (!res.hasMore) {
          setPreloaded(res.options);
          setMode('local');
        } else {
          setRemoteItems(res.options.slice(0, REMOTE_SEARCH_LIMIT));
          setRemoteHasMore(true);
          skipInitialRemoteRef.current = true;
          setMode('remote');
        }
      })
      .catch(() => {
        if (controller.signal.aborted) return;
        setPreloaded([]);
        setRemoteItems([]);
        setMode('local');
      })
      .finally(() => {
        if (!controller.signal.aborted) setLoading(false);
      });

    return () => {
      controller.abort();
    };
  }, [open, scope, sourceId]);

  // Lightweight remote search only when dataset exceeds PRELOAD_LIMIT.
  useEffect(() => {
    if (!open || mode !== 'remote') return;
    const trimmed = keyword.trim();
    if (skipInitialRemoteRef.current) {
      skipInitialRemoteRef.current = false;
      if (!trimmed) return;
    }
    const controller = new AbortController();
    const timer = window.setTimeout(() => {
      setLoading(true);
      void collectionService
        .listOptions(
          {
            scope,
            sourceId: sourceId || undefined,
            q: trimmed || undefined,
            limit: REMOTE_SEARCH_LIMIT,
          },
          { signal: controller.signal }
        )
        .then(res => {
          if (controller.signal.aborted) return;
          setRemoteItems(res.options);
          setRemoteHasMore(res.hasMore);
        })
        .catch(() => {
          if (controller.signal.aborted) return;
          setRemoteItems([]);
          setRemoteHasMore(false);
        })
        .finally(() => {
          if (!controller.signal.aborted) setLoading(false);
        });
    }, REMOTE_DEBOUNCE_MS);

    return () => {
      window.clearTimeout(timer);
      controller.abort();
    };
  }, [open, mode, keyword, scope, sourceId]);

  useEffect(() => {
    if (open) {
      const t = window.setTimeout(() => inputRef.current?.focus(), 0);
      return () => window.clearTimeout(t);
    }
    setKeyword('');
  }, [open]);

  const visibleItems = useMemo(() => {
    if (mode === 'local') {
      const trimmed = keyword.trim();
      const base = preloaded || [];
      return trimmed ? base.filter(opt => matchesOption(opt, trimmed)) : base;
    }
    return remoteItems;
  }, [mode, preloaded, remoteItems, keyword]);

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
            {visibleItems.length === 0 ? (
              <div className="px-2 py-6 text-center text-xs text-muted-foreground">
                {loading ? '正在搜索…' : '未找到匹配的采集表'}
              </div>
            ) : (
              visibleItems.map(col => {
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
                          <Badge variant="secondary" className="px-1 py-0 text-[10px]">已下线</Badge>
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
          {mode === 'remote' && remoteHasMore && (
            <div className="border-t border-border px-2.5 py-1.5 text-[11px] text-muted-foreground">
              仅显示前 {visibleItems.length} 项，请输入关键字缩小范围
            </div>
          )}
        </div>
      )}
    </div>
  );
}
