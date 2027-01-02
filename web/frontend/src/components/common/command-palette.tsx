import { useEffect, useMemo, useRef, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import {
  BookOpen,
  Info,
  LayoutDashboard,
  Loader2,
  Moon,
  Plus,
  Search,
  Sun,
  Table2,
  UserCircle,
  type LucideIcon,
} from 'lucide-react';
import { Dialog, DialogContent, DialogTitle } from '@/components/ui/dialog';
import { useAuth } from '@/hooks/use-auth';
import { useTheme } from '@/hooks/use-theme';
import { filterNavGroups } from '@/lib/navigation';
import { cn } from '@/lib/utils';
import { collectionService } from '@/services';
import type { Collection } from '@/types';

interface PaletteItem {
  id: string;
  group: string;
  label: string;
  hint?: string;
  icon: LucideIcon;
  keywords?: string;
  action: () => void;
}

export function CommandPalette({
  open,
  onOpenChange,
  onOpenVersion,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  onOpenVersion: () => void;
}) {
  const navigate = useNavigate();
  const { isAdmin, authEnabled, isLoggedIn } = useAuth();
  const { resolvedTheme, toggleTheme } = useTheme();

  const [query, setQuery] = useState('');
  const [activeIndex, setActiveIndex] = useState(0);
  const [tables, setTables] = useState<Collection[]>([]);
  const [searchingTables, setSearchingTables] = useState(false);
  const inputRef = useRef<HTMLInputElement>(null);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') {
        e.preventDefault();
        onOpenChange(!open);
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [open, onOpenChange]);

  useEffect(() => {
    if (open) {
      setQuery('');
      setActiveIndex(0);
      setTables([]);
      const timer = window.setTimeout(() => inputRef.current?.focus(), 0);
      return () => window.clearTimeout(timer);
    }
  }, [open]);

  useEffect(() => {
    if (!open) return;
    const keyword = query.trim();
    if (!keyword) {
      setTables([]);
      setSearchingTables(false);
      return;
    }

    let cancelled = false;
    setSearchingTables(true);
    const timer = window.setTimeout(() => {
      void collectionService
        .listPage({ q: keyword, page: 0, pageSize: 8 })
        .then(res => {
          if (!cancelled) setTables(res.collections);
        })
        .catch(() => {
          if (!cancelled) setTables([]);
        })
        .finally(() => {
          if (!cancelled) setSearchingTables(false);
        });
    }, 180);

    return () => {
      cancelled = true;
      window.clearTimeout(timer);
    };
  }, [open, query]);

  const staticItems = useMemo<PaletteItem[]>(() => {
    const go = (to: string) => () => {
      onOpenChange(false);
      navigate(to);
    };

    const items: PaletteItem[] = [
      {
        id: 'nav-home',
        group: '页面导航',
        label: '概览',
        hint: '/',
        icon: LayoutDashboard,
        keywords: 'dashboard home 控制台',
        action: go('/'),
      },
    ];

    for (const group of filterNavGroups(isAdmin)) {
      for (const item of group.items) {
        items.push({
          id: `nav-${item.to}`,
          group: '页面导航',
          label: item.label,
          hint: group.label,
          icon: item.icon,
          keywords: `${group.label} ${item.to}`,
          action: go(item.to),
        });
      }
    }

    items.push({
      id: 'nav-help',
      group: '页面导航',
      label: '帮助中心',
      hint: '/help',
      icon: BookOpen,
      keywords: 'help docs 文档',
      action: go('/help'),
    });

    if (authEnabled && isLoggedIn) {
      items.push({
        id: 'nav-account',
        group: '页面导航',
        label: '我的账号',
        hint: '/account',
        icon: UserCircle,
        keywords: 'account profile password 密码',
        action: go('/account'),
      });
    }

    if (isAdmin) {
      items.push(
        {
          id: 'act-new-source',
          group: '快捷操作',
          label: '新增采集源',
          hint: '创建',
          icon: Plus,
          keywords: 'create source datasource',
          action: go('/source?action=create'),
        },
        {
          id: 'act-new-target',
          group: '快捷操作',
          label: '新增目标端',
          hint: '创建',
          icon: Plus,
          keywords: 'create target writer',
          action: go('/target?action=create'),
        },
        {
          id: 'act-new-table',
          group: '快捷操作',
          label: '批量新增采集表',
          hint: '向导',
          icon: Plus,
          keywords: 'create table batch add',
          action: go('/table/batch-add'),
        }
      );
    }

    items.push(
      {
        id: 'act-theme',
        group: '快捷操作',
        label: resolvedTheme === 'dark' ? '切换为浅色模式' : '切换为深色模式',
        icon: resolvedTheme === 'dark' ? Sun : Moon,
        keywords: 'theme dark light 主题',
        action: () => {
          toggleTheme();
          onOpenChange(false);
        },
      },
      {
        id: 'act-version',
        group: '快捷操作',
        label: '查看系统版本',
        icon: Info,
        keywords: 'version build about 版本',
        action: () => {
          onOpenChange(false);
          onOpenVersion();
        },
      }
    );

    return items;
  }, [authEnabled, isAdmin, isLoggedIn, navigate, onOpenChange, onOpenVersion, resolvedTheme, toggleTheme]);

  const items = useMemo<PaletteItem[]>(() => {
    const q = query.trim().toLowerCase();
    const matchedStatic = q
      ? staticItems.filter(it => {
          const haystack = `${it.label} ${it.hint || ''} ${it.keywords || ''}`.toLowerCase();
          return haystack.includes(q);
        })
      : staticItems;

    const tableItems: PaletteItem[] = tables.map(col => ({
      id: `tbl-${col.id}`,
      group: '采集表',
      label: col.targetTable || col.sourceTable || col.name || col.id,
      hint: [col.sourceName || col.sourceTable, col.collectionStatus].filter(Boolean).join(' · '),
      icon: Table2,
      action: () => {
        onOpenChange(false);
        navigate(`/table/detail/${encodeURIComponent(col.id)}`);
      },
    }));

    return [...matchedStatic, ...tableItems];
  }, [navigate, onOpenChange, query, staticItems, tables]);

  useEffect(() => {
    setActiveIndex(0);
  }, [query]);

  useEffect(() => {
    if (activeIndex >= items.length && items.length > 0) {
      setActiveIndex(items.length - 1);
    }
  }, [activeIndex, items.length]);

  const grouped = useMemo(() => {
    const map = new Map<string, { item: PaletteItem; index: number }[]>();
    items.forEach((item, index) => {
      const list = map.get(item.group) || [];
      list.push({ item, index });
      map.set(item.group, list);
    });
    return Array.from(map.entries()).map(([name, entries]) => ({ name, entries }));
  }, [items]);

  const handleKeyDown = (e: React.KeyboardEvent<HTMLInputElement>) => {
    if (e.key === 'ArrowDown') {
      e.preventDefault();
      if (items.length > 0) setActiveIndex(prev => (prev + 1) % items.length);
    } else if (e.key === 'ArrowUp') {
      e.preventDefault();
      if (items.length > 0) setActiveIndex(prev => (prev - 1 + items.length) % items.length);
    } else if (e.key === 'Enter') {
      const target = items[activeIndex];
      if (target) {
        e.preventDefault();
        target.action();
      }
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-xl gap-0 overflow-hidden p-0 [&>button]:hidden">
        <DialogTitle className="sr-only">全局搜索</DialogTitle>
        <div className="flex items-center gap-2.5 border-b border-border px-4 py-3">
          <Search className="size-4 shrink-0 text-muted-foreground" />
          <input
            ref={inputRef}
            type="text"
            value={query}
            onChange={e => setQuery(e.target.value)}
            onKeyDown={handleKeyDown}
            role="combobox"
            aria-autocomplete="list"
            aria-expanded={open}
            aria-controls="command-palette-listbox"
            aria-activedescendant={items[activeIndex] ? `cmd-opt-${items[activeIndex].id}` : undefined}
            placeholder="搜索页面、采集表，或快捷操作…"
            className="w-full bg-transparent text-sm text-foreground outline-none placeholder:text-muted-foreground"
          />
          {searchingTables && <Loader2 className="size-4 shrink-0 animate-spin text-muted-foreground" />}
          <kbd className="hidden rounded border border-border bg-muted px-1.5 py-0.5 font-mono text-[10px] text-muted-foreground sm:inline-block">
            Esc
          </kbd>
        </div>

        <div
          id="command-palette-listbox"
          role="listbox"
          aria-label="全局搜索结果"
          className="max-h-[380px] overflow-y-auto p-2"
        >
          {grouped.length === 0 ? (
            <div className="py-10 text-center text-xs text-muted-foreground">
              {searchingTables ? '正在搜索采集表…' : `未找到匹配「${query.trim()}」的结果`}
            </div>
          ) : (
            grouped.map(group => (
              <div key={group.name} className="mb-2 last:mb-0">
                <div className="px-2.5 py-1 text-[11px] font-medium text-muted-foreground">
                  {group.name}
                </div>
                {group.entries.map(({ item, index }) => {
                  const Icon = item.icon;
                  const active = index === activeIndex;
                  return (
                    <button
                      key={item.id}
                      id={`cmd-opt-${item.id}`}
                      type="button"
                      role="option"
                      aria-selected={active}
                      onMouseEnter={() => setActiveIndex(index)}
                      onClick={item.action}
                      className={cn(
                        'flex w-full cursor-pointer items-center justify-between gap-3 rounded-md px-2.5 py-2 text-left text-xs transition-colors',
                        active ? 'bg-accent text-foreground' : 'text-foreground/90 hover:bg-accent/50'
                      )}
                    >
                      <span className="flex min-w-0 items-center gap-2.5">
                        <Icon className="size-4 shrink-0 text-muted-foreground" />
                        <span className="truncate font-medium">{item.label}</span>
                      </span>
                      {item.hint && (
                        <span className="shrink-0 truncate font-mono text-[11px] text-muted-foreground">
                          {item.hint}
                        </span>
                      )}
                    </button>
                  );
                })}
              </div>
            ))
          )}
        </div>

        <div className="flex items-center justify-between border-t border-border bg-muted/20 px-4 py-2 text-[11px] text-muted-foreground">
          <div className="flex items-center gap-3">
            <span>↑↓ 选择</span>
            <span>Enter 打开</span>
            <span>Esc 关闭</span>
          </div>
          <span className="font-mono">Ctrl / ⌘ + K</span>
        </div>
      </DialogContent>
    </Dialog>
  );
}
