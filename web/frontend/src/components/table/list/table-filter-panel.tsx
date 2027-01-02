import { useState } from 'react';
import { Search, X } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import {
  Dialog,
  DialogBody,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import { cn } from '@/lib/utils';
import {
  SCHEMA_MODE_OPTIONS,
  TRISTATE_OPTIONS,
  WRITE_MODE_OPTIONS,
  type TableListFilters,
  type Tristate,
} from './filter-fields';

interface Option {
  value: string;
  label: string;
}

interface TableFilterPanelProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  filters: TableListFilters;
  onChange: (next: TableListFilters) => void;
  onReset: () => void;
  sources: Option[];
  targets: Option[];
}

const DATE_RANGES = [
  { key: 'end', label: '完成时间', from: 'endFrom', to: 'endTo' },
  { key: 'created', label: '创建时间', from: 'createdFrom', to: 'createdTo' },
  { key: 'updated', label: '更新时间', from: 'updatedFrom', to: 'updatedTo' },
] as const;

function toggleValue(list: string[], value: string): string[] {
  return list.includes(value) ? list.filter(v => v !== value) : [...list, value];
}

function TristateToggle({
  value,
  onChange,
}: {
  value: Tristate;
  onChange: (next: Tristate) => void;
}) {
  return (
    <div className="inline-flex rounded-md border border-border bg-muted p-0.5">
      {TRISTATE_OPTIONS.map(opt => (
        <button
          key={opt.value}
          type="button"
          onClick={() => onChange(opt.value)}
          className={cn(
            'cursor-pointer rounded-sm px-2.5 py-1 text-xs font-medium transition-colors',
            value === opt.value
              ? 'bg-card text-foreground shadow-2xs'
              : 'text-muted-foreground hover:text-foreground'
          )}
        >
          {opt.label}
        </button>
      ))}
    </div>
  );
}

function MultiCheckList({
  options,
  selected,
  onToggle,
  emptyText,
}: {
  options: Option[];
  selected: string[];
  onToggle: (value: string) => void;
  emptyText?: string;
}) {
  const [query, setQuery] = useState('');
  if (!options.length) {
    return <span className="text-xs text-muted-foreground">{emptyText || '暂无可选项'}</span>;
  }
  const showSearch = options.length > 8;
  const q = query.trim().toLowerCase();
  const visible = showSearch && q
    ? options.filter(opt => opt.label.toLowerCase().includes(q) || opt.value.toLowerCase().includes(q))
    : options;

  return (
    <div className="space-y-1.5">
      {showSearch && (
        <div className="relative">
          <Search className="pointer-events-none absolute left-2.5 top-2 size-3.5 text-muted-foreground" />
          <Input
            className="h-8 pl-8 pr-7 text-xs"
            placeholder={`筛选（共 ${options.length} 项）…`}
            value={query}
            onChange={e => setQuery(e.target.value)}
          />
          {query && (
            <button
              type="button"
              aria-label="清除筛选"
              onClick={() => setQuery('')}
              className="absolute right-2 top-1/2 -translate-y-1/2 cursor-pointer text-muted-foreground hover:text-foreground"
            >
              <X className="size-3.5" />
            </button>
          )}
        </div>
      )}
      <div className="flex max-h-48 flex-wrap gap-2 overflow-y-auto rounded-md border border-border bg-background/50 p-2">
        {visible.length === 0 ? (
          <span className="px-1 py-2 text-xs text-muted-foreground">没有匹配项</span>
        ) : (
          visible.map(opt => {
            const checked = selected.includes(opt.value);
            return (
              <label
                key={opt.value}
                className={cn(
                  'inline-flex cursor-pointer items-center gap-1.5 rounded-sm border px-2 py-1 text-xs transition-colors',
                  checked
                    ? 'border-primary/50 bg-primary/10 text-foreground'
                    : 'border-border bg-card text-muted-foreground hover:text-foreground'
                )}
              >
                <Checkbox checked={checked} onCheckedChange={() => onToggle(opt.value)} />
                <span>{opt.label}</span>
              </label>
            );
          })
        )}
      </div>
    </div>
  );
}

function ClearableDateInput({
  value,
  ariaLabel,
  onChange,
}: {
  value: string;
  ariaLabel: string;
  onChange: (val: string) => void;
}) {
  return (
    <div className="relative flex-1">
      <Input
        type="date"
        aria-label={ariaLabel}
        value={value}
        onChange={e => onChange(e.target.value)}
        className={cn(
          'pr-7 text-xs',
          value ? 'font-semibold text-foreground' : 'text-muted-foreground'
        )}
      />
      {value && (
        <button
          type="button"
          aria-label={`清除${ariaLabel}`}
          onClick={() => onChange('')}
          className="absolute right-7 top-1/2 -translate-y-1/2 cursor-pointer rounded-sm p-0.5 text-muted-foreground hover:bg-accent hover:text-foreground"
        >
          <X className="size-3" />
        </button>
      )}
    </div>
  );
}

export function TableFilterPanel({
  open,
  onOpenChange,
  filters,
  onChange,
  onReset,
  sources,
  targets,
}: TableFilterPanelProps) {
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-2xl">
        <DialogHeader>
          <DialogTitle>高级筛选</DialogTitle>
          <DialogDescription>多条件组合过滤（AND 逻辑，即时生效）。</DialogDescription>
        </DialogHeader>
        <DialogBody className="space-y-5">
          <section className="space-y-2.5">
            <h4 className="text-xs font-semibold uppercase tracking-wider text-muted-foreground">目标端</h4>
            <div className="grid grid-cols-[88px_1fr] items-start gap-3">
              <span className="pt-1.5 text-xs text-muted-foreground">目标端</span>
              <MultiCheckList
                options={targets}
                selected={filters.targetIds}
                onToggle={v => onChange({ ...filters, targetIds: toggleValue(filters.targetIds, v) })}
                emptyText="暂无目标端"
              />
            </div>
            <div className="grid grid-cols-[88px_1fr] items-center gap-3">
              <span className="text-xs text-muted-foreground">目标库</span>
              <div className="relative">
                <Input
                  placeholder="包含，如 dw_"
                  value={filters.targetDb}
                  onChange={e => onChange({ ...filters, targetDb: e.target.value })}
                />
                {filters.targetDb && (
                  <button
                    type="button"
                    aria-label="清除目标库"
                    onClick={() => onChange({ ...filters, targetDb: '' })}
                    className="absolute right-2 top-1/2 -translate-y-1/2 cursor-pointer text-muted-foreground hover:text-foreground"
                  >
                    <X className="size-3.5" />
                  </button>
                )}
              </div>
            </div>
            <div className="grid grid-cols-[88px_1fr] items-center gap-3">
              <span className="text-xs text-muted-foreground">目标端状态</span>
              <TristateToggle
                value={filters.targetEnabled}
                onChange={v => onChange({ ...filters, targetEnabled: v })}
              />
            </div>
          </section>

          <section className="space-y-2.5">
            <h4 className="text-xs font-semibold uppercase tracking-wider text-muted-foreground">采集源</h4>
            <div className="grid grid-cols-[88px_1fr] items-start gap-3">
              <span className="pt-1.5 text-xs text-muted-foreground">采集源</span>
              <MultiCheckList
                options={sources}
                selected={filters.sourceIds}
                onToggle={v => onChange({ ...filters, sourceIds: toggleValue(filters.sourceIds, v) })}
                emptyText="暂无采集源"
              />
            </div>
            <div className="grid grid-cols-[88px_1fr] items-center gap-3">
              <span className="text-xs text-muted-foreground">源状态</span>
              <TristateToggle
                value={filters.sourceEnabled}
                onChange={v => onChange({ ...filters, sourceEnabled: v })}
              />
            </div>
          </section>

          <section className="space-y-2.5">
            <h4 className="text-xs font-semibold uppercase tracking-wider text-muted-foreground">采集行为</h4>
            <div className="grid grid-cols-[88px_1fr] items-start gap-3">
              <span className="pt-1.5 text-xs text-muted-foreground">写入模式</span>
              <MultiCheckList
                options={WRITE_MODE_OPTIONS}
                selected={filters.writeModes}
                onToggle={v => onChange({ ...filters, writeModes: toggleValue(filters.writeModes, v) })}
              />
            </div>
            <div className="grid grid-cols-[88px_1fr] items-start gap-3">
              <span className="pt-1.5 text-xs text-muted-foreground">结构管理</span>
              <MultiCheckList
                options={SCHEMA_MODE_OPTIONS}
                selected={filters.schemaModes}
                onToggle={v => onChange({ ...filters, schemaModes: toggleValue(filters.schemaModes, v) })}
              />
            </div>
            <div className="grid grid-cols-[88px_1fr] items-center gap-3">
              <span className="text-xs text-muted-foreground">耗时 (秒)</span>
              <div className="flex items-center gap-2">
                <Input
                  type="number"
                  min={0}
                  step={1}
                  placeholder="最短"
                  value={filters.durationFrom}
                  onChange={e => onChange({ ...filters, durationFrom: e.target.value })}
                />
                <span className="text-xs text-muted-foreground">~</span>
                <Input
                  type="number"
                  min={0}
                  step={1}
                  placeholder="最长"
                  value={filters.durationTo}
                  onChange={e => onChange({ ...filters, durationTo: e.target.value })}
                />
              </div>
            </div>
          </section>

          <section className="space-y-2.5">
            <h4 className="text-xs font-semibold uppercase tracking-wider text-muted-foreground">时间范围 (UTC)</h4>
            {DATE_RANGES.map(range => (
              <div key={range.key} className="grid grid-cols-[88px_1fr] items-center gap-3">
                <span className="text-xs text-muted-foreground">{range.label}</span>
                <div className="flex items-center gap-2">
                  <ClearableDateInput
                    value={filters[range.from]}
                    ariaLabel={`${range.label}起始日期`}
                    onChange={val => onChange({ ...filters, [range.from]: val })}
                  />
                  <span className="text-xs text-muted-foreground">~</span>
                  <ClearableDateInput
                    value={filters[range.to]}
                    ariaLabel={`${range.label}结束日期`}
                    onChange={val => onChange({ ...filters, [range.to]: val })}
                  />
                </div>
              </div>
            ))}
          </section>
        </DialogBody>
        <DialogFooter>
          <Button variant="ghost" onClick={onReset}>重置</Button>
          <Button onClick={() => onOpenChange(false)}>完成</Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
