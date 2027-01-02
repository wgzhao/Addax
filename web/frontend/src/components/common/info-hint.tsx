import type { ReactNode } from 'react';
import { Link } from 'react-router-dom';
import { ArrowUpRight, Info } from 'lucide-react';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { cn } from '@/lib/utils';

interface InfoHintProps {
  children: ReactNode;
  title?: string;
  label?: string;
  helpTo?: string;
  helpLabel?: string;
  align?: 'start' | 'center' | 'end';
  side?: 'top' | 'right' | 'bottom' | 'left';
  className?: string;
}

/**
 * Click-triggered popover for secondary statistical definitions and rules,
 * keeping card titles and dashboards uncluttered.
 */
export function InfoHint({
  children,
  title,
  label = '查看说明',
  helpTo,
  helpLabel = '查看帮助手册',
  align = 'start',
  side = 'bottom',
  className,
}: InfoHintProps) {
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <button
          type="button"
          aria-label={label}
          title={label}
          onClick={e => e.stopPropagation()}
          className={cn(
            'inline-flex size-4 shrink-0 cursor-pointer items-center justify-center rounded-full text-muted-foreground/80 transition-colors hover:bg-muted hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
            className
          )}
        >
          <Info className="size-3.5" />
        </button>
      </DropdownMenuTrigger>
      <DropdownMenuContent
        align={align}
        side={side}
        className="w-72 max-w-[calc(100vw-2rem)] space-y-2 p-3 text-xs leading-relaxed text-muted-foreground"
        onClick={e => e.stopPropagation()}
      >
        {title && <div className="font-medium text-foreground">{title}</div>}
        <div className="space-y-1">{children}</div>
        {helpTo && (
          <Link
            to={helpTo}
            className="inline-flex items-center gap-0.5 pt-1 text-xs font-medium text-primary hover:underline"
          >
            {helpLabel}
            <ArrowUpRight className="size-3" />
          </Link>
        )}
      </DropdownMenuContent>
    </DropdownMenu>
  );
}
