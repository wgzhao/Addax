import { Link } from 'react-router-dom';
import { useQuery } from '@tanstack/react-query';
import {
  AlertTriangle,
  Bell,
  Clock,
  RefreshCw,
  Server,
  Table2,
  TrendingUp,
} from 'lucide-react';
import { PageHeader } from '@/components/common/page-header';
import { StatusBadge } from '@/components/common/status-badge';
import { Alert } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { formatBytes, formatNumber, formatTimestamp, formatUptime } from '@/lib/format';
import { systemService } from '@/services';

const STATUS_ITEMS: { code: string; label: string; tone: string }[] = [
  { code: 'Y', label: '已采集', tone: 'bg-success' },
  { code: 'N', label: '待采集', tone: 'bg-muted-foreground/50' },
  { code: 'R', label: '采集中', tone: 'bg-info' },
  { code: 'W', label: '等待采集', tone: 'bg-info/70' },
  { code: 'E', label: '采集失败', tone: 'bg-destructive' },
  { code: 'U', label: '待更新结构', tone: 'bg-warning' },
  { code: 'X', label: '已停采', tone: 'bg-warning/70' },
];

export function HomePage() {
  const { data: summary, isFetching, refetch } = useQuery({
    queryKey: ['dashboard-summary'],
    queryFn: systemService.dashboardSummary,
    refetchInterval: 30_000,
  });

  const trend = summary?.executions7d?.trend || [];
  const maxDayTotal = Math.max(1, ...trend.map(d => d.total));
  const byStatus = summary?.collections?.byStatus || {};
  const colTotal = Math.max(1, summary?.collections?.active || 0);

  return (
    <div className="space-y-4">
      <PageHeader
        title="控制台概览"
        subtitle="实时掌握采集状态、执行趋势、Worker 容量与异常热点。"
        actions={
          <Button variant="outline" size="sm" onClick={() => void refetch()} disabled={isFetching}>
            <RefreshCw className={isFetching ? 'animate-spin' : ''} />
            刷新
          </Button>
        }
      />

      {summary?.dayCut?.calendarWarnings && summary.dayCut.calendarWarnings.length > 0 && (
        <Alert variant="warning">
          <div className="space-y-1 text-xs">
            {summary.dayCut.calendarWarnings.map(msg => (
              <div key={msg}>{msg}</div>
            ))}
          </div>
        </Alert>
      )}

      {/* Top KPI row */}
      <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-4">
        <Link to="/table" className="block">
          <Card className="h-full transition-colors hover:border-primary/40">
            <CardContent className="space-y-1.5 py-4">
              <div className="flex items-center justify-between text-xs text-muted-foreground">
                <span>活跃采集表</span>
                <Table2 className="size-4" />
              </div>
              <div className="font-mono text-2xl font-semibold tabular-nums">
                {summary ? summary.collections.active : '-'}
              </div>
              <div className="text-xs text-muted-foreground tabular-nums">
                已采 {byStatus.Y || 0} · 失败 {byStatus.E || 0} · 停采 {summary?.collections.paused || 0}
              </div>
            </CardContent>
          </Card>
        </Link>

        <Link to="/task" className="block">
          <Card className="h-full transition-colors hover:border-primary/40">
            <CardContent className="space-y-1.5 py-4">
              <div className="flex items-center justify-between text-xs text-muted-foreground">
                <span>近 7 日成功率</span>
                <TrendingUp className="size-4" />
              </div>
              <div className="font-mono text-2xl font-semibold tabular-nums">
                {summary ? `${summary.executions7d.successRate.toFixed(1)}%` : '-'}
              </div>
              <div className="text-xs text-muted-foreground tabular-nums">
                执行 {summary?.executions7d.total ?? 0} 次 · 写入 {formatNumber(summary?.executions7d.totalRows)} 行
              </div>
            </CardContent>
          </Card>
        </Link>

        <Link to="/status" className="block">
          <Card className="h-full transition-colors hover:border-primary/40">
            <CardContent className="space-y-1.5 py-4">
              <div className="flex items-center justify-between text-xs text-muted-foreground">
                <span>在线 Worker</span>
                <Server className="size-4" />
              </div>
              <div className="font-mono text-2xl font-semibold tabular-nums">
                {summary ? summary.workers.online : '-'}
              </div>
              <div className="text-xs text-muted-foreground tabular-nums">
                槽位 {summary ? `${summary.workers.activeSlots} / ${summary.workers.totalSlots}` : '-'} · 运行 {formatUptime(summary?.uptimeSec)}
              </div>
            </CardContent>
          </Card>
        </Link>

        <Link to="/alert-config" className="block">
          <Card className="h-full transition-colors hover:border-primary/40">
            <CardContent className="space-y-1.5 py-4">
              <div className="flex items-center justify-between text-xs text-muted-foreground">
                <span>未恢复告警</span>
                <Bell className="size-4" />
              </div>
              <div className={`font-mono text-2xl font-semibold tabular-nums ${(summary?.alerts.open || 0) > 0 ? 'text-destructive' : ''}`}>
                {summary ? summary.alerts.open : '-'}
              </div>
              <div className="text-xs text-muted-foreground tabular-nums">
                源 {summary?.datasources.readers ?? 0} · 目标 {summary?.datasources.writers ?? 0}
                {(summary?.datasources.disabled || 0) > 0 ? ` · 停用 ${summary?.datasources.disabled}` : ''}
              </div>
            </CardContent>
          </Card>
        </Link>
      </div>

      {/* Day-cut context bar */}
      <Card>
        <CardContent className="flex flex-wrap items-center gap-x-6 gap-y-2 py-3 text-xs">
          <div className="flex items-center gap-1.5 font-medium">
            <Clock className="size-3.5 text-primary" />
            切日时间：<span className="font-mono">{summary?.dayCut.switchTime || '-'}</span>
            <span className="text-muted-foreground">({summary?.dayCut.timezone || '-'})</span>
          </div>
          <div>
            周期日：<span className="font-mono font-medium">{summary?.dayCut.periodDate || '-'}</span>
          </div>
          <div>
            全局业务日：<span className="font-mono font-medium">{summary?.dayCut.globalBizDate || '-'}</span>
          </div>
          <div className="ml-auto flex items-center gap-3">
            <Badge variant={summary?.authEnabled ? 'default' : 'warning'}>
              {summary?.authEnabled ? 'JWT / RBAC' : '免认证'}
            </Badge>
            <Link to="/settings" className="text-primary hover:underline">系统配置</Link>
          </div>
        </CardContent>
      </Card>

      {/* Trend & status distribution */}
      <div className="grid grid-cols-1 gap-4 lg:grid-cols-3">
        <Card className="lg:col-span-2">
          <CardHeader className="flex-row items-center justify-between border-b border-border py-3">
            <CardTitle className="text-sm">近 7 日执行趋势</CardTitle>
            <span className="text-xs text-muted-foreground tabular-nums">
              流量 {formatBytes(summary?.executions7d.totalBytes)}
            </span>
          </CardHeader>
          <CardContent className="py-5">
            {trend.length === 0 ? (
              <div className="py-8 text-center text-xs text-muted-foreground">暂无执行数据</div>
            ) : (
              <div className="grid grid-cols-7 items-end gap-2 pt-2">
                {trend.map(day => {
                  const okH = Math.round((day.succeeded / maxDayTotal) * 120);
                  const failH = Math.round((day.failed / maxDayTotal) * 120);
                  const other = Math.max(0, day.total - day.succeeded - day.failed);
                  const otherH = Math.round((other / maxDayTotal) * 120);
                  return (
                    <div key={day.date} className="flex flex-col items-center gap-1.5">
                      <span className="font-mono text-[11px] text-muted-foreground tabular-nums">
                        {day.total}
                      </span>
                      <div
                        className="flex h-[124px] w-full max-w-[44px] flex-col justify-end gap-0.5 rounded-t bg-muted/40 p-0.5"
                        title={`${day.date} · 成功 ${day.succeeded} / 失败 ${day.failed} / 其它 ${other}`}
                      >
                        {otherH > 0 && <div className="w-full rounded-sm bg-info/70" style={{ height: `${otherH}px` }} />}
                        {failH > 0 && <div className="w-full rounded-sm bg-destructive" style={{ height: `${failH}px` }} />}
                        {okH > 0 && <div className="w-full rounded-sm bg-success" style={{ height: `${okH}px` }} />}
                      </div>
                      <span className="font-mono text-[11px] text-muted-foreground tabular-nums">
                        {day.date.slice(5)}
                      </span>
                    </div>
                  );
                })}
              </div>
            )}
            <div className="mt-4 flex items-center justify-center gap-4 text-[11px] text-muted-foreground">
              <span className="inline-flex items-center gap-1.5"><span className="size-2.5 rounded-xs bg-success" />成功</span>
              <span className="inline-flex items-center gap-1.5"><span className="size-2.5 rounded-xs bg-destructive" />失败</span>
              <span className="inline-flex items-center gap-1.5"><span className="size-2.5 rounded-xs bg-info/70" />运行/取消</span>
            </div>
          </CardContent>
        </Card>

        <Card>
          <CardHeader className="border-b border-border py-3">
            <CardTitle className="text-sm">采集表状态分布</CardTitle>
          </CardHeader>
          <CardContent className="space-y-2.5 py-4">
            {STATUS_ITEMS.map(it => {
              const count = byStatus[it.code] || 0;
              const pct = Math.round((count / colTotal) * 100);
              return (
                <div key={it.code} className="space-y-1">
                  <div className="flex items-center justify-between text-xs">
                    <span className="flex items-center gap-1.5">
                      <span className="font-mono text-[11px] text-muted-foreground">{it.code}</span>
                      <span>{it.label}</span>
                    </span>
                    <span className="font-mono tabular-nums">{count}</span>
                  </div>
                  <div className="h-1.5 overflow-hidden rounded-full bg-muted">
                    <div className={`h-full rounded-full ${it.tone}`} style={{ width: `${count > 0 ? Math.max(4, pct) : 0}%` }} />
                  </div>
                </div>
              );
            })}
            <div className="pt-1 text-right text-xs text-muted-foreground">
              已退役 {summary?.collections.retired ?? 0} 条 · <Link to="/table" className="text-primary hover:underline">查看全部</Link>
            </div>
          </CardContent>
        </Card>
      </div>

      {/* Top failures & recent executions */}
      <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
        <Card>
          <CardHeader className="flex-row items-center justify-between border-b border-border py-3">
            <CardTitle className="flex items-center gap-1.5 text-sm">
              <AlertTriangle className="size-4 text-warning" />
              近 7 日 Top 失败指纹
            </CardTitle>
            <Link to="/failures" className="text-xs text-primary hover:underline">错误中心</Link>
          </CardHeader>
          <CardContent className="divide-y divide-border p-0">
            {!summary?.topFailures?.length ? (
              <div className="py-8 text-center text-xs text-muted-foreground">近 7 日无失败记录。</div>
            ) : (
              summary.topFailures.map(fp => (
                <div key={fp.fingerprint} className="flex items-start justify-between gap-3 px-4 py-2.5 text-xs">
                  <div className="min-w-0 space-y-0.5">
                    <div className="flex items-center gap-1.5">
                      <Badge variant="outline" className="font-mono text-[10px]">{fp.stage}</Badge>
                      <Badge variant="destructive" className="font-mono text-[10px]">{fp.category}</Badge>
                      <span className="truncate font-mono text-[11px] text-muted-foreground">{fp.fingerprint}</span>
                    </div>
                    <div className="truncate">{fp.sampleSummary}</div>
                  </div>
                  <div className="shrink-0 text-right font-mono tabular-nums">
                    <div className="font-semibold text-destructive">{fp.count}</div>
                    <div className="text-[11px] text-muted-foreground">{fp.affectedCollections} 表</div>
                  </div>
                </div>
              ))
            )}
          </CardContent>
        </Card>

        <Card>
          <CardHeader className="flex-row items-center justify-between border-b border-border py-3">
            <CardTitle className="text-sm">最近执行</CardTitle>
            <Link to="/task" className="text-xs text-primary hover:underline">全部任务</Link>
          </CardHeader>
          <CardContent className="divide-y divide-border p-0">
            {!summary?.recentExecutions?.length ? (
              <div className="py-8 text-center text-xs text-muted-foreground">暂无执行记录。</div>
            ) : (
              summary.recentExecutions.map(ex => (
                <div key={ex.id} className="flex items-center justify-between gap-3 px-4 py-2.5 text-xs">
                  <div className="min-w-0 space-y-0.5">
                    <div className="truncate font-medium">{ex.jobName}</div>
                    <div className="font-mono text-[11px] text-muted-foreground tabular-nums">
                      {ex.bizDate || '-'} · {formatTimestamp(ex.createdAt)}
                    </div>
                  </div>
                  <div className="flex shrink-0 items-center gap-2">
                    <StatusBadge status={ex.status} />
                    <Link to={`/logs?executionId=${encodeURIComponent(ex.id)}`} className="text-primary hover:underline">
                      日志
                    </Link>
                  </div>
                </div>
              ))
            )}
          </CardContent>
        </Card>
      </div>
    </div>
  );
}
