import { X } from 'lucide-react';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import type { ChipKey, FilterChip } from './filter-fields';

interface TableFilterChipsProps {
  chips: FilterChip[];
  total: number;
  onRemove: (key: ChipKey) => void;
  onClearAll: () => void;
}

export function TableFilterChips({ chips, total, onRemove, onClearAll }: TableFilterChipsProps) {
  if (!chips.length) return null;
  return (
    <div className="mt-2.5 flex flex-wrap items-center gap-1.5 border-t border-border pt-2.5 text-xs">
      <span className="text-muted-foreground">已筛选：</span>
      {chips.map(chip => (
        <Badge key={chip.key} variant="secondary" className="gap-1 pr-1 font-normal">
          <span className="text-muted-foreground">{chip.label}:</span>
          <span className="max-w-52 truncate font-medium text-foreground" title={chip.text}>
            {chip.text}
          </span>
          <button
            type="button"
            aria-label={`移除筛选 ${chip.label}`}
            onClick={() => onRemove(chip.key)}
            className="ml-0.5 cursor-pointer rounded-sm p-0.5 text-muted-foreground hover:bg-background hover:text-foreground"
          >
            <X className="size-3" />
          </button>
        </Badge>
      ))}
      <Button variant="ghost" size="sm" className="h-6 px-2 text-xs text-muted-foreground" onClick={onClearAll}>
        清除全部
      </Button>
      <span className="ml-auto text-muted-foreground">共 {total} 条（已筛选）</span>
    </div>
  );
}
