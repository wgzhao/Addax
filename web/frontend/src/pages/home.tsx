import { useState } from 'react';
import { Link } from 'react-router-dom';
import { useQuery } from '@tanstack/react-query';
import {
  Activity,
  AlertTriangle,
  Bell,
  Clock,
  Database,
  Gauge,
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
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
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

const RANGE_OPTIONS = [7, 14, 30] as const;

function formatSec(sec?: number | null): string {
  if (sec == null || !Number.isFinite(sec) || sec <= 0) return '-';
  if (sec < 60) return `${sec.toFixed(sec < 10 ? 1 : 0)}s`;
  const m = Math.floor(sec / 60);
  const s = Math.round(sec % 60);
  if (m < 60) return `${m}m ${s}s`;
  const h = Math.floor(m / 60);
  const rm = m % 60;
  return `${h}h ${rm}m`;
}

export function HomePage() {
  const [tab, setTab] = useState('overview');
  const [days, setDays] = useState<number>(7);

  const {
    data: summary,
    isFetching: fs,
    refetch: rs,
  } = useQuery({
    queryKey: ['dashboard-summary', days],
    queryFn: () => systemService.dashboardSummary(days),
    refetchInterval: 30_000,
  });

  const analyticsDays = days < 14 ? 30 : days;
  const {
    data: analytics,
    isFetching: fa,
    refetch: ra,
  } = useQuery({
    queryKey: ['dashboard-analytics', analyticsDays],
    queryFn: () => systemService.dashboardAnalytics(analyticsDays),
    refetchInterval: 60_000,
    enabled: tab !== 'overview',
  });

  const isFetching = fs || fa;
  const refreshAll = () => {
    void rs();
    if (tab !== 'overview') {
      void ra();
    }
  };

  const trend = summary?.executions7d?.trend || [];
  const maxDayTotal = Math.max(1, ...trend.map(d => d.total));
  const byStatus = summary?.collections?.byStatus || {};
  const colTotal = Math.max(1, summary?.collections?.active || 0);
  const sourceRatios = summary?.sourceRatios || [];

  const pulse = analytics?.hourlyPulse24h || [];
  const maxPulse = Math.max(1, ...pulse.map(p => p.total));
  const errorTrend = analytics?.errorRateTrend || [];
  const maxErrPct = Math.max(1, ...errorTrend.map(p => p.errorRatePct));
  const histogram = analytics?.durationHistogram || [];
  const maxHist = Math.max(1, ...histogram.map(h => h.count));

  return (
    <div className="space-y-4">
      <PageHeader
        title="控制台概览"
        subtitle="实时掌握采集完成率、执行节奏、异常热点与耗时 SLA。"
        actions={
          <div className="flex items-center gap-2">
            <div className="inline-flex rounded-md border border-border bg-muted p-0.5">
              {RANGE_OPTIONS.map(opt => (
                <button
                  key={opt}
                  type="button"
                  onClick={() => setDays(opt)}
                  className={`cursor-pointer rounded-sm px-2.5 py-1 text-xs font-medium transition-colors ${
                    days === opt
                      ? 'bg-card text-foreground shadow-2xs'
                      : 'text-muted-foreground hover:text-foreground'
                  }`}
                >
                  近 {opt} 天
                </button>
              ))}
            </div>
            <Button variant="outline" size="sm" onClick={refreshAll} disabled={isFetching}>
              <RefreshCw className={isFetching ? 'animate-spin' : ''} />
              刷新
            </Button>
          </div>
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
                <span>近 {days} 日成功率</span>
                <TrendingUp className="size-4" />
              </div>
              <div className="font-mono text-2xl font-semibold tabular-nums">
                {summary ? `${summary.executions7d.successRate.toFixed(1)}%` : '-'}
              </div>
              <div className="text-xs text-muted-foreground tabular-nums">
                {summary?.executions7d.total ?? 0} 表次 · 写入 {formatNumber(summary?.executions7d.totalRows)} 行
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

      <Tabs value={tab} onValueChange={setTab}>
        <TabsList>
          <TabsTrigger value="overview">运行总览</TabsTrigger>
          <TabsTrigger value="health">健康与来源</TabsTrigger>
          <TabsTrigger value="sla">耗时与 SLA</TabsTrigger>
        </TabsList>

        {/* Tab 1: Overview */}
        <TabsContent value="overview" className="space-y-4">
          <div className="grid grid-cols-1 gap-4 lg:grid-cols-3">
            <Card className="lg:col-span-2">
              <CardHeader className="flex-row items-center justify-between border-b border-border py-3">
                <CardTitle className="text-sm">近 {days} 日执行趋势（按表·业务日去重）</CardTitle>
                <span className="text-xs text-muted-foreground tabular-nums">
                  流量 {formatBytes(summary?.executions7d.totalBytes)}
                </span>
              </CardHeader>
              <CardContent className="py-5">
                {trend.length === 0 ? (
                  <div className="py-8 text-center text-xs text-muted-foreground">暂无执行数据</div>
                ) : (
                  <div
                    className="grid items-end gap-1.5 pt-2"
                    style={{ gridTemplateColumns: `repeat(${trend.length}, minmax(0, 1fr))` }}
                  >
                    {trend.map((day, idx) => {
                      const okH = Math.round((day.succeeded / maxDayTotal) * 120);
                      const failH = Math.round((day.failed / maxDayTotal) * 120);
                      const other = Math.max(0, day.total - day.succeeded - day.failed);
                      const otherH = Math.round((other / maxDayTotal) * 120);
                      const showLabel = trend.length <= 14 || idx % 3 === 0 || idx === trend.length - 1;
                      return (
                        <div key={day.date} className="flex flex-col items-center gap-1.5">
                          <span className="font-mono text-[10px] text-muted-foreground tabular-nums">
                            {trend.length <= 14 ? day.total : ''}
                          </span>
                          <div
                            className="flex h-[124px] w-full max-w-[40px] flex-col justify-end gap-0.5 rounded-t bg-muted/40 p-0.5"
                            title={`${day.date} · 成功 ${day.succeeded} / 失败 ${day.failed} / 其它 ${other} · ${formatNumber(day.rows)} 行 · ${formatBytes(day.bytes)}`}
                          >
                            {otherH > 0 && <div className="w-full rounded-sm bg-info/70" style={{ height: `${otherH}px` }} />}
                            {failH > 0 && <div className="w-full rounded-sm bg-destructive" style={{ height: `${failH}px` }} />}
                            {okH > 0 && <div className="w-full rounded-sm bg-success" style={{ height: `${okH}px` }} />}
                          </div>
                          <span className="h-3.5 font-mono text-[10px] text-muted-foreground tabular-nums">
                            {showLabel ? day.date.slice(5) : ''}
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

          {/* Per-source completion rate sorted ascending to surface risk first */}
          <Card>
            <CardHeader className="flex-row items-center justify-between border-b border-border py-3">
              <div>
                <CardTitle className="flex items-center gap-1.5 text-sm">
                  <Database className="size-4 text-primary" />
                  采集源完成率（按完成率升序）
                </CardTitle>
              </div>
              <Link to="/table" className="text-xs text-primary hover:underline">前往采集表</Link>
            </CardHeader>
            <CardContent className="py-3">
              {sourceRatios.length === 0 ? (
                <div className="py-6 text-center text-xs text-muted-foreground">暂无活跃采集源数据。</div>
              ) : (
                <div className="grid grid-cols-1 gap-3 md:grid-cols-2 lg:grid-cols-3">
                  {sourceRatios.slice(0, 9).map(sr => {
                    const barColor =
                      sr.failed > 0
                        ? 'bg-destructive'
                        : sr.completionRate >= 100
                          ? 'bg-success'
                          : 'bg-info';
                    return (
                      <Link
                        key={sr.sourceId}
                        to={`/table?sourceId=${encodeURIComponent(sr.sourceId)}`}
                        className="block rounded-md border border-border p-3 transition-colors hover:border-primary/40"
                      >
                        <div className="flex items-center justify-between gap-2 text-xs">
                          <span className="truncate font-medium">{sr.sourceName}</span>
                          <span className={`font-mono font-semibold tabular-nums ${sr.failed > 0 ? 'text-destructive' : ''}`}>
                            {sr.completionRate.toFixed(1)}%
                          </span>
                        </div>
                        <div className="mt-2 h-1.5 overflow-hidden rounded-full bg-muted">
                          <div className={`h-full rounded-full ${barColor}`} style={{ width: `${Math.min(100, sr.completionRate)}%` }} />
                        </div>
                        <div className="mt-1.5 flex items-center justify-between text-[11px] text-muted-foreground tabular-nums">
                          <span>已采 {sr.done}/{sr.total}</span>
                          <span>
                            {sr.failed > 0 ? `失败 ${sr.failed}` : sr.running > 0 ? `进行中 ${sr.running}` : sr.pending > 0 ? `待采 ${sr.pending}` : '全部完成'}
                          </span>
                        </div>
                      </Link>
                    );
                  })}
                </div>
              )}
              {sourceRatios.length > 9 && (
                <div className="mt-2 text-right text-xs text-muted-foreground">
                  已优先显示完成率最低的 9 个源（共 {sourceRatios.length} 个）
                </div>
              )}
            </CardContent>
          </Card>

          {/* Top failures & recent executions */}
          <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
            <Card>
              <CardHeader className="flex-row items-center justify-between border-b border-border py-3">
                <CardTitle className="flex items-center gap-1.5 text-sm">
                  <AlertTriangle className="size-4 text-warning" />
                  近 {days} 日 Top 失败指纹
                </CardTitle>
                <Link to="/failures" className="text-xs text-primary hover:underline">错误中心</Link>
              </CardHeader>
              <CardContent className="divide-y divide-border p-0">
                {!summary?.topFailures?.length ? (
                  <div className="py-8 text-center text-xs text-muted-foreground">近 {days} 日无失败记录。</div>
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
        </TabsContent>

        {/* Tab 2: Health & Sources */}
        <TabsContent value="health" className="space-y-4">
          <Card>
            <CardHeader className="flex-row items-center justify-between border-b border-border py-3">
              <CardTitle className="flex items-center gap-1.5 text-sm">
                <Activity className="size-4 text-primary" />
                近 24 小时执行节奏（按实际启动次数）
              </CardTitle>
              <span className="text-xs text-muted-foreground">含重跑，反映日切波峰与堆积</span>
            </CardHeader>
            <CardContent className="py-5">
              {pulse.length === 0 ? (
                <div className="py-6 text-center text-xs text-muted-foreground">加载中…</div>
              ) : (
                <div className="grid grid-cols-12 items-end gap-1 sm:grid-cols-24">
                  {pulse.map((h, i) => {
                    const okH = Math.round((h.succeeded / maxPulse) * 96);
                    const failH = Math.round((h.failed / maxPulse) * 96);
                    const runH = Math.round((h.running / maxPulse) * 96);
                    return (
                      <div key={h.hour} className="flex flex-col items-center gap-1">
                        <div
                          className="flex h-[100px] w-full flex-col justify-end gap-0.5 rounded-t bg-muted/40 p-0.5"
                          title={`${h.hour} · 共 ${h.total}（成功 ${h.succeeded} / 失败 ${h.failed} / 运行 ${h.running}）`}
                        >
                          {runH > 0 && <div className="w-full rounded-sm bg-info/70" style={{ height: `${runH}px` }} />}
                          {failH > 0 && <div className="w-full rounded-sm bg-destructive" style={{ height: `${failH}px` }} />}
                          {okH > 0 && <div className="w-full rounded-sm bg-success" style={{ height: `${okH}px` }} />}
                        </div>
                        <span className="font-mono text-[9px] text-muted-foreground tabular-nums">
                          {i % 3 === 0 ? h.hour.slice(0, 2) : ''}
                        </span>
                      </div>
                    );
                  })}
                </div>
              )}
            </CardContent>
          </Card>

          <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
            <Card>
              <CardHeader className="border-b border-border py-3">
                <CardTitle className="text-sm">近 {analyticsDays} 日采集源数据量贡献</CardTitle>
              </CardHeader>
              <CardContent className="space-y-3 py-4">
                {!analytics?.sourceContribution?.length ? (
                  <div className="py-6 text-center text-xs text-muted-foreground">暂无数据量记录。</div>
                ) : (
                  analytics.sourceContribution.map(sc => (
                    <div key={sc.sourceId} className="space-y-1">
                      <div className="flex items-center justify-between gap-2 text-xs">
                        <span className="truncate font-medium">{sc.sourceName}</span>
                        <span className="shrink-0 font-mono text-[11px] text-muted-foreground tabular-nums">
                          {formatBytes(sc.bytes)} · {sc.sharePct.toFixed(1)}% · {formatNumber(sc.rows)} 行
                        </span>
                      </div>
                      <div className="h-2 overflow-hidden rounded-full bg-muted">
                        <div
                          className="h-full rounded-full bg-primary"
                          style={{ width: `${Math.max(2, sc.sharePct)}%` }}
                        />
                      </div>
                    </div>
                  ))
                )}
              </CardContent>
            </Card>

            <Card>
              <CardHeader className="flex-row items-center justify-between border-b border-border py-3">
                <CardTitle className="text-sm">近 {analyticsDays} 日失败表 Top 10（含重跑）</CardTitle>
                <Link to="/failures" className="text-xs text-primary hover:underline">错误中心</Link>
              </CardHeader>
              <CardContent className="divide-y divide-border p-0">
                {!analytics?.topFailTables?.length ? (
                  <div className="py-8 text-center text-xs text-muted-foreground">近 {analyticsDays} 日无失败表。</div>
                ) : (
                  analytics.topFailTables.map(ft => (
                    <div key={`${ft.collectionId}-${ft.collectionName}`} className="flex items-center justify-between gap-3 px-4 py-2.5 text-xs">
                      <div className="min-w-0">
                        {ft.collectionId ? (
                          <Link
                            to={`/table/detail/${encodeURIComponent(ft.collectionId)}`}
                            className="block truncate font-medium hover:text-primary hover:underline"
                          >
                            {ft.collectionName}
                          </Link>
                        ) : (
                          <div className="truncate font-medium">{ft.collectionName}</div>
                        )}
                        <div className="text-[11px] text-muted-foreground">
                          {ft.sourceName || '-'} · 最近 {formatTimestamp(ft.lastFailedAt)}
                        </div>
                      </div>
                      <Badge variant="destructive" className="shrink-0 font-mono tabular-nums">
                        {ft.failCount} 次
                      </Badge>
                    </div>
                  ))
                )}
              </CardContent>
            </Card>
          </div>

          <Card>
            <CardHeader className="flex-row items-center justify-between border-b border-border py-3">
              <CardTitle className="text-sm">近 {analyticsDays} 日错误行占比（%）</CardTitle>
              <span className="text-xs text-muted-foreground">脏数据 / 失败行 ÷ (成功行 + 失败行)</span>
            </CardHeader>
            <CardContent className="py-5">
              {errorTrend.length === 0 ? (
                <div className="py-6 text-center text-xs text-muted-foreground">暂无趋势数据。</div>
              ) : (
                <div
                  className="grid items-end gap-1"
                  style={{ gridTemplateColumns: `repeat(${errorTrend.length}, minmax(0, 1fr))` }}
                >
                  {errorTrend.map((pt, idx) => {
                    const h = pt.errorRatePct > 0 ? Math.max(4, Math.round((pt.errorRatePct / maxErrPct) * 80)) : 0;
                    const showLbl = idx % 5 === 0 || idx === errorTrend.length - 1;
                    return (
                      <div key={pt.date} className="flex flex-col items-center gap-1">
                        <div
                          className="flex h-[84px] w-full flex-col justify-end rounded-t bg-muted/40 p-0.5"
                          title={`${pt.date} · 错误率 ${pt.errorRatePct}%（失败 ${formatNumber(pt.failedRows)} / 成功 ${formatNumber(pt.totalRows)} 行）`}
                        >
                          {h > 0 && <div className="w-full rounded-sm bg-warning" style={{ height: `${h}px` }} />}
                        </div>
                        <span className="h-3.5 font-mono text-[9px] text-muted-foreground tabular-nums">
                          {showLbl ? pt.date.slice(5) : ''}
                        </span>
                      </div>
                    );
                  })}
                </div>
              )}
            </CardContent>
          </Card>
        </TabsContent>

        {/* Tab 3: Duration & SLA */}
        <TabsContent value="sla" className="space-y-4">
          <div className="grid grid-cols-2 gap-3 lg:grid-cols-4">
            <Card>
              <CardContent className="space-y-1 py-4">
                <div className="flex items-center justify-between text-xs text-muted-foreground">
                  <span>平均耗时</span>
                  <Gauge className="size-4" />
                </div>
                <div className="font-mono text-xl font-semibold tabular-nums">
                  {formatSec(analytics?.durationStats?.avgSec)}
                </div>
                <div className="text-[11px] text-muted-foreground tabular-nums">
                  样本 {analytics?.durationStats?.sampleCount ?? 0} 条成功记录
                </div>
              </CardContent>
            </Card>
            <Card>
              <CardContent className="space-y-1 py-4">
                <div className="text-xs text-muted-foreground">P50 中位耗时</div>
                <div className="font-mono text-xl font-semibold tabular-nums">
                  {formatSec(analytics?.durationStats?.p50Sec)}
                </div>
              </CardContent>
            </Card>
            <Card>
              <CardContent className="space-y-1 py-4">
                <div className="text-xs text-muted-foreground">P95 长尾耗时</div>
                <div className="font-mono text-xl font-semibold tabular-nums text-warning">
                  {formatSec(analytics?.durationStats?.p95Sec)}
                </div>
              </CardContent>
            </Card>
            <Card>
              <CardContent className="space-y-1 py-4">
                <div className="text-xs text-muted-foreground">最大耗时</div>
                <div className="font-mono text-xl font-semibold tabular-nums">
                  {formatSec(analytics?.durationStats?.maxSec)}
                </div>
              </CardContent>
            </Card>
          </div>

          <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
            <Card>
              <CardHeader className="border-b border-border py-3">
                <CardTitle className="text-sm">近 {analyticsDays} 日耗时分布直方图</CardTitle>
              </CardHeader>
              <CardContent className="space-y-2.5 py-4">
                {histogram.length === 0 ? (
                  <div className="py-6 text-center text-xs text-muted-foreground">暂无耗时样本。</div>
                ) : (
                  histogram.map(b => {
                    const pct = Math.round((b.count / maxHist) * 100);
                    return (
                      <div key={b.label} className="space-y-1">
                        <div className="flex items-center justify-between text-xs">
                          <span className="font-mono">{b.label}</span>
                          <span className="font-mono tabular-nums">{b.count}</span>
                        </div>
                        <div className="h-2 overflow-hidden rounded-full bg-muted">
                          <div
                            className="h-full rounded-full bg-info"
                            style={{ width: `${b.count > 0 ? Math.max(3, pct) : 0}%` }}
                          />
                        </div>
                      </div>
                    );
                  })
                )}
              </CardContent>
            </Card>

            <Card>
              <CardHeader className="border-b border-border py-3">
                <CardTitle className="text-sm">慢表 Top 10（按平均耗时）</CardTitle>
              </CardHeader>
              <CardContent className="divide-y divide-border p-0">
                {!analytics?.slowTopTables?.length ? (
                  <div className="py-8 text-center text-xs text-muted-foreground">暂无成功耗时数据。</div>
                ) : (
                  analytics.slowTopTables.map(st => (
                    <div key={`${st.collectionId}-${st.collectionName}`} className="flex items-center justify-between gap-3 px-4 py-2.5 text-xs">
                      <div className="min-w-0">
                        {st.collectionId ? (
                          <Link
                            to={`/table/detail/${encodeURIComponent(st.collectionId)}`}
                            className="block truncate font-medium hover:text-primary hover:underline"
                          >
                            {st.collectionName}
                          </Link>
                        ) : (
                          <div className="truncate font-medium">{st.collectionName}</div>
                        )}
                        <div className="text-[11px] text-muted-foreground tabular-nums">
                          {st.sourceName || '-'} · {st.runs} 次 · 平均 {formatNumber(st.avgRows)} 行
                        </div>
                      </div>
                      <div className="shrink-0 text-right font-mono tabular-nums">
                        <div className="font-semibold">{formatSec(st.avgSec)}</div>
                        <div className="text-[11px] text-muted-foreground">max {formatSec(st.maxSec)}</div>
                      </div>
                    </div>
                  ))
                )}
              </CardContent>
            </Card>
          </div>
        </TabsContent>
      </Tabs>
    </div>
  );
}
