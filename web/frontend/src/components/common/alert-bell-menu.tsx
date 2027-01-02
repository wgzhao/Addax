import { useState } from 'react';
import { Link } from 'react-router-dom';
import { useQuery } from '@tanstack/react-query';
import { AlertTriangle, Bell, CheckCircle2, RefreshCw } from 'lucide-react';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { formatTimestamp } from '@/lib/format';
import { alertService } from '@/services';

const MAX_FETCH_LIMIT = 100;
const PREVIEW_LIMIT = 12;

export function AlertBellMenu() {
  const [open, setOpen] = useState(false);

  const {
    data: events = [],
    isFetching,
    isError,
    refetch,
  } = useQuery({
    queryKey: ['topbar-open-alerts'],
    queryFn: () => alertService.listEvents({ status: 'OPEN', limit: MAX_FETCH_LIMIT }),
    refetchInterval: 60_000,
  });

  const openCount = events.length;
  const badgeLabel = openCount >= MAX_FETCH_LIMIT ? '99+' : String(openCount);
  const preview = events.slice(0, PREVIEW_LIMIT);

  return (
    <DropdownMenu open={open} onOpenChange={setOpen}>
      <DropdownMenuTrigger asChild>
        <Button
          variant="ghost"
          size="icon"
          className="relative"
          aria-label={openCount > 0 ? `未恢复告警，${badgeLabel} 条` : '未恢复告警'}
          title={openCount > 0 ? `未恢复告警（${badgeLabel}）` : '未恢复告警'}
        >
          <Bell className="size-4" />
          {openCount > 0 && (
            <span className="pointer-events-none absolute right-0.5 top-0.5 flex h-4 min-w-4 items-center justify-center rounded-full bg-destructive px-1 text-[10px] font-semibold leading-none text-destructive-foreground tabular-nums">
              {badgeLabel}
            </span>
          )}
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" className="w-[340px] p-0 sm:w-[380px]">
        <div className="flex items-center justify-between border-b border-border px-3.5 py-2.5">
          <div>
            <div className="text-sm font-semibold leading-tight">未恢复告警</div>
            <div className="mt-0.5 text-[11px] text-muted-foreground tabular-nums">
              {openCount > 0
                ? `${openCount >= MAX_FETCH_LIMIT ? '超过 99' : openCount} 条告警待处理`
                : '当前无未恢复告警'}
            </div>
          </div>
          <Button
            variant="ghost"
            size="icon"
            className="size-7"
            aria-label="刷新告警"
            title="刷新告警"
            disabled={isFetching}
            onClick={e => {
              e.preventDefault();
              void refetch();
            }}
          >
            <RefreshCw className={`size-3.5 ${isFetching ? 'animate-spin' : ''}`} />
          </Button>
        </div>

        <div className="max-h-[340px] overflow-y-auto">
          {isError ? (
            <div className="flex flex-col items-center gap-2 px-4 py-8 text-center text-xs text-muted-foreground">
              <AlertTriangle className="size-5 text-warning" />
              <span>告警加载失败</span>
              <Button variant="outline" size="sm" onClick={() => void refetch()}>
                重试
              </Button>
            </div>
          ) : preview.length === 0 ? (
            <div className="flex flex-col items-center gap-1.5 px-4 py-8 text-center text-xs text-muted-foreground">
              <CheckCircle2 className="size-5 text-success" />
              <span>当前没有未恢复的告警事件</span>
            </div>
          ) : (
            <div className="divide-y divide-border">
              {preview.map(ev => (
                <Link
                  key={ev.id}
                  to="/alert-config?tab=events"
                  onClick={() => setOpen(false)}
                  className="block px-3.5 py-2.5 transition-colors hover:bg-accent/60"
                >
                  <div className="flex items-start justify-between gap-2">
                    <span className="line-clamp-1 text-xs font-medium text-foreground">
                      {ev.title || ev.eventType}
                    </span>
                    <Badge
                      variant={
                        ev.severity === 'CRITICAL' || ev.severity === 'ERROR'
                          ? 'destructive'
                          : 'warning'
                      }
                      className="shrink-0 px-1.5 py-0 text-[10px]"
                    >
                      {ev.severity || 'WARN'}
                    </Badge>
                  </div>
                  {ev.message && (
                    <div className="mt-1 line-clamp-2 text-[11px] text-muted-foreground">
                      {ev.message}
                    </div>
                  )}
                  <div className="mt-1 flex items-center justify-between text-[10px] text-muted-foreground tabular-nums">
                    <span>{formatTimestamp(ev.lastSeenAt || ev.firstSeenAt)}</span>
                    {ev.occurrenceCount > 1 && <span>发生 {ev.occurrenceCount} 次</span>}
                  </div>
                </Link>
              ))}
            </div>
          )}
        </div>

        <div className="flex items-center justify-between border-t border-border bg-muted/20 px-3.5 py-2 text-xs">
          <span className="text-[11px] text-muted-foreground tabular-nums">
            {openCount > PREVIEW_LIMIT ? `仅显示最近 ${PREVIEW_LIMIT} 条` : '自动每分钟刷新'}
          </span>
          <Link
            to="/alert-config?tab=events"
            onClick={() => setOpen(false)}
            className="font-medium text-primary hover:underline"
          >
            查看全部告警
          </Link>
        </div>
      </DropdownMenuContent>
    </DropdownMenu>
  );
}
