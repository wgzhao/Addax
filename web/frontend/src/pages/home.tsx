import { useMemo, useState } from 'react';
import { Link } from 'react-router-dom';
import { useQuery } from '@tanstack/react-query';
import {
  Activity,
  AlertTriangle,
  ArrowRight,
  Bell,
  CheckCircle2,
  Clock,
  Database,
  Gauge,
  Layers,
  RefreshCw,
  Search,
  Server,
  Table2,
  TrendingUp,
} from 'lucide-react';
import { InfoHint } from '@/components/common/info-hint';
import { PageHeader } from '@/components/common/page-header';
import { StatusBadge } from '@/components/common/status-badge';
import { Alert } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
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
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { formatBytes, formatNumber, formatTimestamp } from '@/lib/format';
import { systemService } from '@/services';
import type { DashboardSourceRatio } from '@/types';

const ELIGIBLE_STATUS_ITEMS: { code: string; label: string; tone: string }[] = [
  { code: 'Y', label: '已采集', tone: 'bg-success' },
  { code: 'N', label: '待采集', tone: 'bg-muted-foreground/50' },
  { code: 'R', label: '采集中', tone: 'bg-info' },
  { code: 'W', label: '等待采集', tone: 'bg-info/70' },
  { code: 'E', label: '采集失败', tone: 'bg-destructive' },
  { code: 'U', label: '待更新结构', tone: 'bg-warning' },
];

// Floor incomplete percentages so 99.96% never displays as 100.0%.
function floorPct(done: number, total: number): number {
  if (total <= 0) return 0;
  if (done >= total) return 100;
  return Math.floor((done * 1000) / total) / 10;
}

function formatPctText(count: number, total: number): string {
  if (total <= 0) return '—';
  if (count >= total) return '100%';
  const v = floorPct(count, total);
  if (v === 0) return count === 0 ? '0%' : '<0.1%';
  return `${v.toFixed(1)}%`;
}

const RANGE_OPTIONS = [7, 14, 30] as const;
const SOURCE_RATIO_PREVIEW = 9;

type SourceRatioFilter = 'all' | 'unfinished' | 'failed';
type SourceRatioSort = 'rate' | 'name';

function getSourceRatioMeta(sr: DashboardSourceRatio) {
  const gap = Math.max(0, sr.total - sr.done);
  const rest = Math.max(0, sr.total - sr.done - sr.failed);
  const pctValue = sr.total > 0 ? floorPct(sr.done, sr.total) : 0;
  const pctText = formatPctText(sr.done, sr.total);
  const valueTone =
    gap === 0 ? 'text-success' : sr.failed > 0 ? 'text-destructive' : 'text-warning';
  const gapText =
    sr.failed > 0
      ? `失败 ${sr.failed}`
      : sr.running > 0
        ? `进行中 ${sr.running}`
        : gap > 0
          ? `差 ${gap} 张`
          : '全部完成';
  const tooltip = `${sr.sourceName}：当期已完成 ${sr.done} / ${sr.total}，失败 ${sr.failed}，待采 ${sr.pending}，排队/进行中 ${sr.running}${sr.offDay ? `，另有休市 ${sr.offDay} 张` : ''}`;
  return { gap, rest, pctValue, pctText, valueTone, gapText, tooltip };
}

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
  const [ratioDialogOpen, setRatioDialogOpen] = useState(false);
  const [ratioFilter, setRatioFilter] = useState<SourceRatioFilter>('all');
  const [ratioSort, setRatioSort] = useState<SourceRatioSort>('rate');
  const [ratioSearch, setRatioSearch] = useState('');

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
  const colTotal = summary?.collections?.total ?? (summary ? summary.collections.active + summary.collections.retired : 0);
  const colPaused = summary?.collections?.paused ?? byStatus.X ?? 0;
  const colSourceDisabled = summary?.collections?.sourceDisabled ?? 0;
  const colOffDay = summary?.collections?.offDay ?? 0;
  const colOffDayFailed = summary?.collections?.offDayFailed ?? 0;
  const colOffDayRunning = summary?.collections?.offDayRunning ?? 0;
  const colCalendarExpired = summary?.collections?.calendarExpired ?? 0;
  const colRetired = summary?.collections?.retired ?? 0;
  const colActive = summary?.collections?.active ?? 0;
  // Denominator strictly uses period-eligible tables (current business period due,
  // unretired, not paused X, source enabled).
  const colEligible =
    summary?.collections?.eligible ?? Math.max(0, colActive - colPaused - colSourceDisabled - colOffDay);
  const doneCount = byStatus.Y || 0;
  const failedCount = byStatus.E || 0;
  const runningCount = (byStatus.R || 0) + (byStatus.W || 0);
  const pendingCount = (byStatus.N || 0) + (byStatus.U || 0);
  const waitSchemaCount = byStatus.U || 0;
  const restCount = Math.max(0, colEligible - doneCount - failedCount);
  const completionRate =
    summary?.collections?.completionRate != null
      ? summary.collections.completionRate
      : floorPct(doneCount, colEligible);
  const colCumulative = summary?.cumulative;
  const healthStatus = (() => {
    if (!summary) return { label: '-', variant: 'secondary' as const, message: '加载中…' };
    if (colEligible === 0) {
      return {
        label: '无当期应采',
        variant: 'secondary' as const,
        message: colOffDay > 0 ? '当前业务周期无应采表（仅含非采集日/排除表）' : '当前没有纳入采集范围的启用表',
      };
    }
    if (failedCount > 0) {
      return { label: '需关注', variant: 'destructive' as const, message: `${failedCount} 张当期应采表失败` };
    }
    if (runningCount > 0) {
      return { label: '进行中', variant: 'default' as const, message: `${runningCount} 张当期应采表正在执行/排队` };
    }
    if (pendingCount > 0) {
      const msg =
        waitSchemaCount > 0 && byStatus.N === 0
          ? `${waitSchemaCount} 张当期应采表待更新结构`
          : `${pendingCount} 张当期应采表待完成`;
      return { label: '待完成', variant: 'warning' as const, message: msg };
    }
    return { label: '健康', variant: 'success' as const, message: '当期应采表全部完成' };
  })();
  const sourceRatios = useMemo(() => summary?.sourceRatios || [], [summary?.sourceRatios]);
  const dueSourceRatios = useMemo(
    () => sourceRatios.filter(sr => sr.dueToday !== false && sr.total > 0),
    [sourceRatios]
  );
  const offDaySourceRatios = useMemo(
    () => sourceRatios.filter(sr => sr.total === 0 && (sr.offDay || 0) > 0),
    [sourceRatios]
  );
  const ratioFailedCount = useMemo(
    () => dueSourceRatios.filter(sr => sr.failed > 0).length,
    [dueSourceRatios]
  );
  const ratioUnfinishedCount = useMemo(
    () => dueSourceRatios.filter(sr => sr.done < sr.total).length,
    [dueSourceRatios]
  );
  const filteredDialogRatios = useMemo(() => {
    const q = ratioSearch.trim().toLowerCase();
    const filtered = dueSourceRatios.filter(sr => {
      if (ratioFilter === 'failed' && sr.failed <= 0) return false;
      if (ratioFilter === 'unfinished' && sr.done >= sr.total) return false;
      if (q && !sr.sourceName.toLowerCase().includes(q)) return false;
      return true;
    });
    if (ratioSort === 'name') {
      return [...filtered].sort((a, b) => a.sourceName.localeCompare(b.sourceName, 'zh-CN'));
    }
    return filtered;
  }, [dueSourceRatios, ratioFilter, ratioSearch, ratioSort]);
  const hiddenDueRatioCount = Math.max(0, dueSourceRatios.length - SOURCE_RATIO_PREVIEW);
  const allDueSourcesComplete =
    dueSourceRatios.length > SOURCE_RATIO_PREVIEW && ratioUnfinishedCount === 0;
  const openRatioDialog = (initialFilter: SourceRatioFilter = 'all') => {
    setRatioFilter(initialFilter);
    setRatioSearch('');
    setRatioSort('rate');
    setRatioDialogOpen(true);
  };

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

      {/* Today collection health hero (aligned with addax-admin HealthHero) */}
      <Card>
        <CardContent className="grid grid-cols-1 items-center gap-5 py-4 lg:grid-cols-[minmax(0,1.25fr)_minmax(280px,0.75fr)]">
          <div className="space-y-2">
            <div className="flex items-center gap-1.5 text-xs font-medium text-muted-foreground">
              <span>今日采集健康度</span>
              <InfoHint
                title="今日采集健康度口径"
                helpTo="/help?chapter=operations/01-monitoring"
              >
                <p>分母仅计入当前业务周期应采表（源启用、未停采、未退役且命中当期日历）。</p>
                <p>停采（X）、源停用与非采集日（休市）表不计入分母。</p>
                <p>未完成时百分比向下取整，避免误判为 100%。</p>
              </InfoHint>
            </div>
            <div className="flex flex-wrap items-center gap-2.5">
              <div className="font-mono text-3xl font-bold leading-none tabular-nums">
                {summary ? completionRate.toFixed(1) : '-'}
                <span className="ml-0.5 text-lg font-semibold text-muted-foreground">%</span>
              </div>
              <Badge variant={healthStatus.variant}>{healthStatus.label}</Badge>
              <span className="text-xs text-muted-foreground">{healthStatus.message}</span>
            </div>
            <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-xs text-muted-foreground tabular-nums">
              <span className="inline-flex items-center gap-1.5">
                <span className="size-2 rounded-full bg-success" />
                已采 <b className="font-semibold text-foreground">{doneCount}</b>
              </span>
              <span className="inline-flex items-center gap-1.5">
                <span className="size-2 rounded-full bg-info" />
                进行中 <b className="font-semibold text-foreground">{runningCount}</b>
              </span>
              <span className="inline-flex items-center gap-1.5">
                <span className="size-2 rounded-full bg-destructive" />
                失败 <b className={`font-semibold ${failedCount > 0 ? 'text-destructive' : 'text-foreground'}`}>{failedCount}</b>
              </span>
              <span className="inline-flex items-center gap-1.5">
                <span className="size-2 rounded-full bg-muted-foreground/50" />
                待采 <b className="font-semibold text-foreground">{pendingCount}</b>
              </span>
              <span className="text-muted-foreground/80">
                应采 {colEligible} / {colTotal}
              </span>
            </div>
            {(colOffDayFailed > 0 || colOffDayRunning > 0 || colCalendarExpired > 0) && (
              <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-[11px] tabular-nums">
                {colOffDayFailed > 0 && (
                  <span className="font-medium text-destructive">
                    非采集日存在 {colOffDayFailed} 张未解决失败（未计入当期分母）
                  </span>
                )}
                {colOffDayRunning > 0 && (
                  <span className="text-info">
                    非采集日有 {colOffDayRunning} 张正在执行/排队
                  </span>
                )}
                {colCalendarExpired > 0 && (
                  <span className="text-warning">
                    含 {colCalendarExpired} 张日历已过期表（未按休市排除）
                  </span>
                )}
              </div>
            )}
          </div>

          <div className="rounded-lg border border-border bg-muted/30 px-4 py-3">
            <div className="mb-2 flex items-center justify-between text-[11px] text-muted-foreground tabular-nums">
              <span>当期应采进度</span>
              <span className="font-mono font-medium text-foreground">{doneCount} / {colEligible}</span>
            </div>
            <div className="flex h-3 gap-0.5 overflow-hidden rounded-full bg-muted">
              {doneCount > 0 && (
                <div className="bg-success" style={{ flexGrow: doneCount, flexBasis: 0 }} />
              )}
              {failedCount > 0 && (
                <div className="min-w-[4px] bg-destructive" style={{ flexGrow: failedCount, flexBasis: 0 }} />
              )}
              {restCount > 0 && (
                <div className="min-w-[3px] bg-muted-foreground/30" style={{ flexGrow: restCount, flexBasis: 0 }} />
              )}
            </div>
            <div className="mt-2 flex items-center justify-between gap-2 text-[11px] text-muted-foreground tabular-nums">
              <span>完成率 {summary ? `${completionRate.toFixed(1)}%` : '-'}</span>
              <span>周期 {summary?.dayCut?.periodDate || '-'}</span>
            </div>
          </div>
        </CardContent>
      </Card>

      {/* Scale & value summary (aligned with addax-admin ValueScale) */}
      <Card>
        <CardHeader className="flex-row items-center justify-between border-b border-border py-2.5">
          <CardTitle className="flex items-center gap-1.5 text-sm">
            <Layers className="size-4 text-primary" />
            规模与价值
            <InfoHint
              title="规模与价值口径"
              helpTo="/help?chapter=operations/01-monitoring"
            >
              <p>累计采集量、行数与天数基于成功执行的采集表记录，按（采集表，业务日）去重取最新一次汇总；补数同样计入对应业务日。</p>
              <p>采集源为已配置的采集端数量；采集表为当期应采 / 全部表。</p>
            </InfoHint>
          </CardTitle>
        </CardHeader>
        <CardContent className="grid grid-cols-2 gap-4 py-4 lg:grid-cols-4">
          <div className="space-y-1">
            <div className="text-xs text-muted-foreground">累计采集量</div>
            <div className="font-mono text-2xl font-semibold tabular-nums">
              {colCumulative ? formatBytes(colCumulative.totalBytes) : '-'}
            </div>
          </div>
          <div className="space-y-1">
            <div className="text-xs text-muted-foreground">累计采集行数</div>
            <div className="font-mono text-2xl font-semibold tabular-nums">
              {colCumulative ? formatNumber(colCumulative.totalRows) : '-'}
              {colCumulative && (
                <span className="ml-1 text-sm font-normal text-muted-foreground">行</span>
              )}
            </div>
          </div>
          <div className="space-y-1">
            <div className="text-xs text-muted-foreground">累计采集天数</div>
            <div className="font-mono text-2xl font-semibold tabular-nums">
              {colCumulative ? formatNumber(colCumulative.totalDays) : '-'}
              {colCumulative && (
                <span className="ml-1 text-sm font-normal text-muted-foreground">天</span>
              )}
            </div>
          </div>
          <div className="space-y-1">
            <div className="text-xs text-muted-foreground">采集源 / 采集表</div>
            <div className="font-mono text-2xl font-semibold tabular-nums">
              {summary ? summary.datasources.readers : '-'}
              <span className="mx-1 text-sm font-normal text-muted-foreground">源</span>
              <span className="text-muted-foreground/60">·</span>
              <span className="ml-1">{summary ? colEligible : '-'}</span>
              {summary && (
                <span className="ml-0.5 text-sm font-normal text-muted-foreground">/ {colTotal} 表</span>
              )}
            </div>
          </div>
        </CardContent>
      </Card>

      {/* Top KPI row */}
      <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-4">
        <Link to="/table" className="block">
          <Card className="h-full transition-colors hover:border-primary/40">
            <CardContent className="space-y-1.5 py-4">
              <div className="flex items-center justify-between text-xs text-muted-foreground">
                <span>当期应采表</span>
                <Table2 className="size-4" />
              </div>
              <div className="font-mono text-2xl font-semibold tabular-nums">
                {summary ? colEligible : '-'}
                {summary && (
                  <span className="ml-1.5 text-sm font-normal text-muted-foreground">/ {colTotal}</span>
                )}
              </div>
              <div className="text-xs text-muted-foreground tabular-nums">
                停采(X) {colPaused}
                {colSourceDisabled > 0 ? ` · 源停用 ${colSourceDisabled}` : ''}
                {colOffDay > 0 ? ` · 休市 ${colOffDay}` : ''}
                {' · '}退役 {colRetired}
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
                {summary?.executions7d.total ?? 0} 表次 · {formatNumber(summary?.executions7d.totalRows)} 行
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
                槽位 {summary ? `${summary.workers.activeSlots} / ${summary.workers.totalSlots}` : '-'}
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
                <CardTitle className="flex items-center gap-1.5 text-sm">
                  近 {days} 日执行趋势
                  <InfoHint
                    title="执行趋势口径"
                    helpTo="/help?chapter=operations/01-monitoring"
                  >
                    <p>按（采集表，业务日）去重保留最后一次执行；无业务日的独立任务单独计入。</p>
                  </InfoHint>
                </CardTitle>
                <span className="text-xs text-muted-foreground tabular-nums">
                  {formatBytes(summary?.executions7d.totalBytes)}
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
              <CardHeader className="flex-row items-center justify-between border-b border-border py-3">
                <CardTitle className="flex items-center gap-1.5 text-sm">
                  采集表状态分布
                  <InfoHint
                    title="状态分布口径"
                    helpTo="/help?chapter=operations/01-monitoring"
                  >
                    <p>进度条占比以当期应采表数（{colEligible}）为分母。</p>
                    <p>停采（X）、源停用、非采集日与已退役表单独列出，不计入分母。</p>
                  </InfoHint>
                </CardTitle>
                <span className="text-[11px] text-muted-foreground tabular-nums">应采 {colEligible}</span>
              </CardHeader>
              <CardContent className="space-y-2.5 py-4">
                {ELIGIBLE_STATUS_ITEMS.map(it => {
                  const count = byStatus[it.code] || 0;
                  const pct = colEligible > 0 ? (count >= colEligible ? 100 : floorPct(count, colEligible)) : 0;
                  return (
                    <div key={it.code} className="space-y-1">
                      <div className="flex items-center justify-between text-xs">
                        <span className="flex items-center gap-1.5">
                          <span className="font-mono text-[11px] text-muted-foreground">{it.code}</span>
                          <span>{it.label}</span>
                        </span>
                        <span className="font-mono tabular-nums">
                          {count}
                          <span className="ml-1.5 inline-block w-11 text-right text-[11px] text-muted-foreground">
                            {formatPctText(count, colEligible)}
                          </span>
                        </span>
                      </div>
                      <div className="h-1.5 overflow-hidden rounded-full bg-muted">
                        <div className={`h-full rounded-full ${it.tone}`} style={{ width: `${count > 0 ? Math.max(4, pct) : 0}%` }} />
                      </div>
                    </div>
                  );
                })}
                <div className="space-y-1 border-t border-border pt-2.5 text-xs text-muted-foreground">
                  <div className="flex items-center justify-between">
                    <span className="flex items-center gap-1.5">
                      <span className="font-mono text-[11px]">X</span>
                      <span>已停采</span>
                    </span>
                    <span className="font-mono tabular-nums text-foreground">{colPaused}</span>
                  </div>
                  {colOffDay > 0 && (
                    <div className="flex items-center justify-between">
                      <span>
                        非当期日历 / 休市
                        {colOffDayFailed > 0 && (
                          <span className="ml-1 text-[11px] font-medium text-destructive">含失败 {colOffDayFailed}</span>
                        )}
                      </span>
                      <span className="font-mono tabular-nums text-foreground">{colOffDay}</span>
                    </div>
                  )}
                  {colSourceDisabled > 0 && (
                    <div className="flex items-center justify-between">
                      <span>源已停用</span>
                      <span className="font-mono tabular-nums text-foreground">{colSourceDisabled}</span>
                    </div>
                  )}
                  <div className="flex items-center justify-between pt-0.5 text-[11px]">
                    <span>退役 {colRetired} / 总计 {colTotal}</span>
                    <Link to="/table" className="text-primary hover:underline">查看全部</Link>
                  </div>
                </div>
              </CardContent>
            </Card>
          </div>

          {/* Per-source completion rate sorted ascending to surface risk first */}
          <Card>
            <CardHeader className="flex-row items-center justify-between gap-3 border-b border-border py-3">
              <CardTitle className="flex items-center gap-1.5 text-sm">
                <Database className="size-4 text-primary" />
                采集源完成率
                <InfoHint
                  title="采集源完成率口径"
                  helpTo="/help?chapter=operations/01-monitoring"
                >
                  <p>按完成率升序排列，优先暴露风险源。</p>
                  <p>仅统计启用源、未停采（X）、未退役且命中当期日历的表；未完成时向下取整。</p>
                </InfoHint>
              </CardTitle>
              <div className="flex shrink-0 items-center gap-2">
                {dueSourceRatios.length > SOURCE_RATIO_PREVIEW && (
                  <Button
                    variant="outline"
                    size="sm"
                    onClick={() => openRatioDialog('all')}
                  >
                    查看全部 {dueSourceRatios.length}
                    <ArrowRight className="size-3.5" />
                  </Button>
                )}
                <Link to="/table" className="text-xs text-primary hover:underline">前往采集表</Link>
              </div>
            </CardHeader>
            <CardContent className="space-y-3 py-3">
              {dueSourceRatios.length === 0 ? (
                <div className="py-6 text-center text-xs text-muted-foreground">当前周期暂无应采采集源数据。</div>
              ) : allDueSourcesComplete ? (
                <div className="flex flex-wrap items-center justify-between gap-3 rounded-md border border-success/30 bg-success/5 px-4 py-3 text-xs">
                  <div className="flex items-center gap-2 font-medium text-success">
                    <CheckCircle2 className="size-4 shrink-0" />
                    <span>全部 {dueSourceRatios.length} 个当期应采源已完成（100%）</span>
                  </div>
                  <button
                    type="button"
                    onClick={() => openRatioDialog('all')}
                    className="cursor-pointer text-xs text-primary hover:underline"
                  >
                    查看明细
                  </button>
                </div>
              ) : (
                <div className="grid grid-cols-1 gap-3 md:grid-cols-2 lg:grid-cols-3">
                  {dueSourceRatios.slice(0, SOURCE_RATIO_PREVIEW).map(sr => {
                    const { gap, rest, pctValue, pctText, valueTone, gapText, tooltip } =
                      getSourceRatioMeta(sr);
                    return (
                      <Link
                        key={sr.sourceId}
                        to={`/table?sourceId=${encodeURIComponent(sr.sourceId)}`}
                        title={tooltip}
                        className={`block rounded-md border p-3 transition-colors hover:border-primary/40 ${
                          sr.failed > 0 ? 'border-destructive/35 bg-destructive/5' : 'border-border'
                        }`}
                      >
                        <div className="flex items-center justify-between gap-2 text-xs">
                          <span className="truncate font-medium">{sr.sourceName}</span>
                          <span className={`font-mono font-semibold tabular-nums ${valueTone}`}>
                            {pctText}
                          </span>
                        </div>
                        <div
                          className="mt-2 flex h-2 gap-0.5 overflow-hidden rounded-full bg-muted"
                          role="progressbar"
                          aria-label={`${sr.sourceName} 完成率`}
                          aria-valuenow={pctValue}
                          aria-valuemin={0}
                          aria-valuemax={100}
                        >
                          {sr.done > 0 && (
                            <div className="bg-success" style={{ flexGrow: sr.done, flexBasis: 0 }} />
                          )}
                          {sr.failed > 0 && (
                            <div className="min-w-[4px] bg-destructive" style={{ flexGrow: sr.failed, flexBasis: 0 }} />
                          )}
                          {rest > 0 && (
                            <div className="min-w-[3px] bg-muted-foreground/30" style={{ flexGrow: rest, flexBasis: 0 }} />
                          )}
                        </div>
                        <div className="mt-1.5 flex items-center justify-between text-[11px] text-muted-foreground tabular-nums">
                          <span>
                            已采 {sr.done}/{sr.total}
                            {(sr.offDay || 0) > 0 && <span className="ml-1">· 休市 {sr.offDay}</span>}
                          </span>
                          <span className={sr.failed > 0 ? 'text-destructive' : gap > 0 ? 'text-warning' : 'text-success'}>
                            {gapText}
                          </span>
                        </div>
                      </Link>
                    );
                  })}
                </div>
              )}
              {hiddenDueRatioCount > 0 && !allDueSourcesComplete && (
                <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-muted-foreground">
                  <span className="tabular-nums">
                    已显示完成率最低的 {SOURCE_RATIO_PREVIEW} / {dueSourceRatios.length} 个
                    {ratioFailedCount > 0 && <> · <span className="text-destructive">{ratioFailedCount} 个有失败</span></>}
                    {ratioUnfinishedCount > 0 && <> · {ratioUnfinishedCount} 个未完成</>}
                  </span>
                  <div className="flex items-center gap-3">
                    {ratioUnfinishedCount > 0 && (
                      <button
                        type="button"
                        onClick={() => openRatioDialog('unfinished')}
                        className="cursor-pointer text-primary hover:underline"
                      >
                        仅看未完成 ({ratioUnfinishedCount})
                      </button>
                    )}
                    <button
                      type="button"
                      onClick={() => openRatioDialog('all')}
                      className="cursor-pointer text-primary hover:underline"
                    >
                      展开全部
                    </button>
                  </div>
                </div>
              )}
              {offDaySourceRatios.length > 0 && (
                <div className="flex flex-wrap items-center gap-2 border-t border-border pt-2.5 text-xs">
                  <span className="text-muted-foreground">非当期日历（休市）：</span>
                  {offDaySourceRatios.map(sr => (
                    <Link
                      key={sr.sourceId}
                      to={`/table?sourceId=${encodeURIComponent(sr.sourceId)}`}
                      className={`inline-flex items-center gap-1 rounded border px-2 py-0.5 text-[11px] transition-colors hover:border-primary/40 ${
                        (sr.offDayFailed || 0) > 0
                          ? 'border-destructive/40 bg-destructive/5 text-destructive'
                          : 'border-border bg-muted/40 text-muted-foreground'
                      }`}
                    >
                      <span>{sr.sourceName}</span>
                      <span className="font-mono tabular-nums">({sr.offDay}表)</span>
                      {(sr.offDayFailed || 0) > 0 && (
                        <span className="font-medium">· 遗留失败 {sr.offDayFailed}</span>
                      )}
                    </Link>
                  ))}
                </div>
              )}
            </CardContent>
          </Card>

          <Dialog open={ratioDialogOpen} onOpenChange={setRatioDialogOpen}>
            <DialogContent className="max-w-3xl">
              <DialogHeader>
                <DialogTitle>采集源完成率</DialogTitle>
                <DialogDescription className="tabular-nums">
                  共 {dueSourceRatios.length} 个当期应采源 · {ratioFailedCount} 个有失败 · {ratioUnfinishedCount} 个未完成
                </DialogDescription>
              </DialogHeader>
              <div className="flex flex-wrap items-center justify-between gap-2 border-b border-border bg-muted/20 px-5 py-2.5">
                <div className="inline-flex rounded-md border border-border bg-muted p-0.5 text-xs">
                  {([
                    { key: 'all', label: `全部 (${dueSourceRatios.length})` },
                    { key: 'unfinished', label: `未完成 (${ratioUnfinishedCount})` },
                    { key: 'failed', label: `有失败 (${ratioFailedCount})` },
                  ] as const).map(opt => (
                    <button
                      key={opt.key}
                      type="button"
                      onClick={() => setRatioFilter(opt.key)}
                      className={`cursor-pointer rounded-sm px-2.5 py-1 font-medium tabular-nums transition-colors ${
                        ratioFilter === opt.key
                          ? 'bg-card text-foreground shadow-2xs'
                          : 'text-muted-foreground hover:text-foreground'
                      }`}
                    >
                      {opt.label}
                    </button>
                  ))}
                </div>
                <div className="flex items-center gap-2">
                  <div className="relative">
                    <Search className="pointer-events-none absolute left-2.5 top-1/2 size-3.5 -translate-y-1/2 text-muted-foreground" />
                    <Input
                      value={ratioSearch}
                      onChange={e => setRatioSearch(e.target.value)}
                      placeholder="搜索源名…"
                      aria-label="搜索采集源名称"
                      className="h-8 w-44 pl-8 text-xs sm:w-52"
                    />
                  </div>
                  <Button
                    variant="outline"
                    size="sm"
                    onClick={() => setRatioSort(prev => (prev === 'rate' ? 'name' : 'rate'))}
                  >
                    {ratioSort === 'rate' ? '完成率升序' : '按名称排序'}
                  </Button>
                </div>
              </div>
              <DialogBody className="divide-y divide-border p-0">
                {filteredDialogRatios.length === 0 ? (
                  <div className="py-10 text-center text-xs text-muted-foreground">
                    {ratioSearch.trim()
                      ? `未找到匹配「${ratioSearch.trim()}」的采集源`
                      : ratioFilter === 'failed'
                        ? '当前没有失败的采集源'
                        : ratioFilter === 'unfinished'
                          ? '当前没有未完成的采集源'
                          : '暂无当期应采采集源数据'}
                  </div>
                ) : (
                  filteredDialogRatios.map(sr => {
                    const { gap, rest, pctValue, pctText, valueTone, gapText, tooltip } =
                      getSourceRatioMeta(sr);
                    return (
                      <Link
                        key={sr.sourceId}
                        to={`/table?sourceId=${encodeURIComponent(sr.sourceId)}`}
                        onClick={() => setRatioDialogOpen(false)}
                        title={tooltip}
                        className={`grid grid-cols-1 items-center gap-2 px-5 py-2.5 text-xs transition-colors hover:bg-accent/60 sm:grid-cols-[minmax(0,1fr)_140px_76px_76px_58px] sm:gap-3 ${
                          sr.failed > 0 ? 'bg-destructive/5' : ''
                        }`}
                      >
                        <div className="flex min-w-0 items-center gap-2">
                          <span className="truncate font-medium text-foreground">{sr.sourceName}</span>
                          {(sr.offDay || 0) > 0 && (
                            <span className="shrink-0 text-[11px] text-muted-foreground tabular-nums">
                              休市 {sr.offDay}
                            </span>
                          )}
                        </div>
                        <div
                          className="flex h-2 gap-0.5 overflow-hidden rounded-full bg-muted"
                          role="progressbar"
                          aria-label={`${sr.sourceName} 完成率`}
                          aria-valuenow={pctValue}
                          aria-valuemin={0}
                          aria-valuemax={100}
                        >
                          {sr.done > 0 && (
                            <div className="bg-success" style={{ flexGrow: sr.done, flexBasis: 0 }} />
                          )}
                          {sr.failed > 0 && (
                            <div className="min-w-[4px] bg-destructive" style={{ flexGrow: sr.failed, flexBasis: 0 }} />
                          )}
                          {rest > 0 && (
                            <div className="min-w-[3px] bg-muted-foreground/30" style={{ flexGrow: rest, flexBasis: 0 }} />
                          )}
                        </div>
                        <div className="flex items-center justify-between gap-2 tabular-nums sm:contents">
                          <span className="font-mono text-[11px] text-muted-foreground sm:text-right">
                            {sr.done} / {sr.total}
                          </span>
                          <span
                            className={`text-[11px] sm:text-right ${
                              sr.failed > 0 ? 'text-destructive' : gap > 0 ? 'text-warning' : 'text-success'
                            }`}
                          >
                            {gapText}
                          </span>
                          <span className={`font-mono font-semibold sm:text-right ${valueTone}`}>
                            {pctText}
                          </span>
                        </div>
                      </Link>
                    );
                  })
                )}
              </DialogBody>
              <DialogFooter className="justify-between">
                <span className="text-[11px] text-muted-foreground tabular-nums">
                  显示 {filteredDialogRatios.length} / {dueSourceRatios.length}
                </span>
                <Button variant="outline" size="sm" onClick={() => setRatioDialogOpen(false)}>
                  关闭
                </Button>
              </DialogFooter>
            </DialogContent>
          </Dialog>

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
                近 24 小时执行节奏
                <InfoHint
                  title="执行节奏口径"
                  helpTo="/help?chapter=operations/01-monitoring"
                >
                  <p>按实际启动次数统计（含重跑），用于识别切日波峰与队列堆积。</p>
                </InfoHint>
              </CardTitle>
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
                <CardTitle className="flex items-center gap-1.5 text-sm">
                  近 {analyticsDays} 日采集源数据量贡献
                  <InfoHint>
                    <p>展示数据量前 8 的采集源，其余合并为「其他」。</p>
                  </InfoHint>
                </CardTitle>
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
                <CardTitle className="flex items-center gap-1.5 text-sm">
                  近 {analyticsDays} 日失败表 Top 10
                  <InfoHint helpTo="/help?chapter=operations/01-monitoring">
                    <p>按实际失败次数统计（不去重），完整反映重试与震荡。</p>
                  </InfoHint>
                </CardTitle>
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
              <CardTitle className="flex items-center gap-1.5 text-sm">
                近 {analyticsDays} 日错误行占比（%）
                <InfoHint helpTo="/help?chapter=operations/01-monitoring">
                  <p>计算公式：失败行 ÷（成功行 + 失败行）。</p>
                </InfoHint>
              </CardTitle>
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
                <CardTitle className="flex items-center gap-1.5 text-sm">
                  慢表 Top 10
                  <InfoHint helpTo="/help?chapter=operations/01-monitoring">
                    <p>基于去重后的成功执行记录，按平均耗时降序排列。</p>
                  </InfoHint>
                </CardTitle>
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
