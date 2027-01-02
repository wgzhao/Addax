import { useMemo, useState } from 'react';
import { Link } from 'react-router-dom';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import {
  AlertTriangle,
  ArrowUpDown,
  BellOff,
  ChevronLeft,
  ChevronRight,
  PauseCircle,
  RefreshCw,
  RotateCcw,
  Search,
  Undo2,
} from 'lucide-react';
import { toast } from 'sonner';
import { InfoHint } from '@/components/common/info-hint';
import { PageHeader } from '@/components/common/page-header';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent } from '@/components/ui/card';
import {
  Dialog,
  DialogBody,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import { NativeSelect } from '@/components/ui/native-select';
import { useAuth } from '@/hooks/use-auth';
import { formatTimestamp } from '@/lib/format';
import { cn } from '@/lib/utils';
import { collectionService, dataSourceService, insightService } from '@/services';
import type { InsightAnomalyType, InsightItem } from '@/types';

const ANOMALY_META: Record<
  InsightAnomalyType,
  { label: string; variant: 'destructive' | 'warning' | 'info' | 'secondary' | 'outline' }
> = {
  missingCollect: { label: '缺采', variant: 'destructive' },
  emptyCollect: { label: '空采', variant: 'warning' },
  noChange: { label: '无变化', variant: 'secondary' },
  lowChange: { label: '低变化', variant: 'outline' },
  highChange: { label: '高变化', variant: 'warning' },
  timeChange: { label: '耗时异常', variant: 'info' },
};

const ANOMALY_ORDER: InsightAnomalyType[] = [
  'missingCollect',
  'emptyCollect',
  'noChange',
  'highChange',
  'timeChange',
  'lowChange',
];

const CALENDAR_LABELS: Record<string, string> = {
  NATURAL_DAY: '自然日',
  WORK_DAY: '工作日',
  TRADE_DAY: '交易日',
};

const DAY_PRESETS = [7, 14, 30, 60, 90];

function addDays(dateStr: string, offset: number): string {
  const parts = dateStr.split('-').map(Number);
  if (parts.length !== 3 || parts.some(n => Number.isNaN(n))) return dateStr;
  const d = new Date(Date.UTC(parts[0], parts[1] - 1, parts[2]));
  d.setUTCDate(d.getUTCDate() + offset);
  return d.toISOString().slice(0, 10);
}

function formatNumber(n?: number): string {
  if (n === undefined || n === null) return '-';
  return n.toLocaleString('zh-CN');
}

function renderMetricSummary(item: InsightItem) {
  const lines: string[] = [];
  if (item.types.includes('missingCollect') && item.missingDays !== undefined) {
    const range =
      item.firstMissingDate && item.lastMissingDate
        ? item.firstMissingDate === item.lastMissingDate
          ? item.firstMissingDate
          : `${item.firstMissingDate} ~ ${item.lastMissingDate}`
        : '';
    lines.push(`缺采 ${item.missingDays}/${item.expectedDays ?? '-'} 天${range ? ` (${range})` : ''}`);
  }
  if (item.types.includes('emptyCollect') && item.zeroDays !== undefined) {
    lines.push(`空采 ${item.zeroDays}/${item.dayCount ?? '-'} 天`);
  }
  if (item.types.includes('noChange')) {
    const sd = item.staticDays !== undefined ? `静态 ${item.staticDays} 天` : '窗口内无变化';
    lines.push(`${sd} · ${formatNumber(item.minRows)} 行`);
  } else if (item.types.includes('lowChange') || item.types.includes('highChange')) {
    lines.push(
      `行数 ${formatNumber(item.minRows)} ~ ${formatNumber(item.maxRows)} (${item.changeRatePct ?? 0}%)`
    );
  }
  if (item.types.includes('timeChange')) {
    lines.push(
      `耗时 ${item.minSecs ?? '-'}s ~ ${item.maxSecs ?? '-'}s (${item.timeChangeRatePct ?? 0}%)`
    );
  }
  return lines;
}

export function InsightsPage() {
  const queryClient = useQueryClient();
  const { canOperateSource } = useAuth();

  const [days, setDays] = useState(14);
  const [useCustomRange, setUseCustomRange] = useState(false);
  const [customFrom, setCustomFrom] = useState('');
  const [customTo, setCustomTo] = useState('');
  const [activeType, setActiveType] = useState<'' | InsightAnomalyType>('');
  const [sourceId, setSourceId] = useState('');
  const [targetId, setTargetId] = useState('');
  const [calendar, setCalendar] = useState('');
  const [minStaticDays, setMinStaticDays] = useState('');
  const [keyword, setKeyword] = useState('');
  const [appliedKeyword, setAppliedKeyword] = useState('');
  const [sortBy, setSortBy] = useState('severity');
  const [sortDir, setSortDir] = useState<'asc' | 'desc'>('desc');
  const [page, setPage] = useState(1);
  const pageSize = 50;

  const [ackTarget, setAckTarget] = useState<InsightItem | null>(null);
  const [ackType, setAckType] = useState<InsightAnomalyType>('noChange');
  const [ackExpiresOn, setAckExpiresOn] = useState('');
  const [ackReason, setAckReason] = useState('');
  const [acksOpen, setAcksOpen] = useState(false);
  const [includeExpiredAcks, setIncludeExpiredAcks] = useState(false);
  const [pauseTarget, setPauseTarget] = useState<InsightItem | null>(null);

  const { data: datasources = [] } = useQuery({
    queryKey: ['datasources'],
    queryFn: () => dataSourceService.listAll(),
  });

  const sortedSources = useMemo(
    () =>
      datasources
        .filter(ds => ds.kind !== 'writer')
        .sort((a, b) => a.name.localeCompare(b.name, 'zh-CN')),
    [datasources]
  );
  const sortedTargets = useMemo(
    () =>
      datasources
        .filter(ds => ds.kind === 'writer')
        .sort((a, b) => a.name.localeCompare(b.name, 'zh-CN')),
    [datasources]
  );

  const queryParams = useMemo(() => {
    const parsedMinStatic = Number(minStaticDays);
    return {
      days: useCustomRange && customFrom && customTo ? undefined : days,
      from: useCustomRange && customFrom && customTo ? customFrom : undefined,
      to: useCustomRange && customFrom && customTo ? customTo : undefined,
      sourceId: sourceId || undefined,
      targetId: targetId || undefined,
      calendar: calendar || undefined,
      types: activeType || undefined,
      keyword: appliedKeyword || undefined,
      minStaticDays: Number.isFinite(parsedMinStatic) && parsedMinStatic > 0 ? Math.floor(parsedMinStatic) : undefined,
      sortBy,
      sortDir,
      page,
      pageSize,
    };
  }, [
    days,
    useCustomRange,
    customFrom,
    customTo,
    sourceId,
    targetId,
    calendar,
    activeType,
    appliedKeyword,
    minStaticDays,
    sortBy,
    sortDir,
    page,
  ]);

  const { data, isFetching, isError, error, refetch } = useQuery({
    queryKey: ['insights', queryParams],
    queryFn: () => insightService.query(queryParams),
  });

  const { data: acksData, isFetching: acksFetching, refetch: refetchAcks } = useQuery({
    queryKey: ['insight-acks', includeExpiredAcks],
    queryFn: () => insightService.listAcks(includeExpiredAcks),
    enabled: acksOpen,
  });

  const createAckMutation = useMutation({
    mutationFn: insightService.createAck,
    onSuccess: () => {
      toast.success('已忽略该异常提醒');
      setAckTarget(null);
      void queryClient.invalidateQueries({ queryKey: ['insights'] });
      void queryClient.invalidateQueries({ queryKey: ['insight-acks'] });
    },
    onError: err => {
      toast.error(err instanceof Error ? err.message : '忽略失败');
    },
  });

  const deleteAckMutation = useMutation({
    mutationFn: ({ collectionId, anomalyType }: { collectionId: string; anomalyType: InsightAnomalyType }) =>
      insightService.deleteAck(collectionId, anomalyType),
    onSuccess: () => {
      toast.success('已取消忽略，异常已恢复显示');
      void queryClient.invalidateQueries({ queryKey: ['insights'] });
      void queryClient.invalidateQueries({ queryKey: ['insight-acks'] });
    },
    onError: err => {
      toast.error(err instanceof Error ? err.message : '取消忽略失败');
    },
  });

  const pauseMutation = useMutation({
    mutationFn: (id: string) => collectionService.pause(id),
    onSuccess: () => {
      toast.info('已停采该表');
      setPauseTarget(null);
      void queryClient.invalidateQueries({ queryKey: ['insights'] });
    },
    onError: err => {
      toast.error(err instanceof Error ? err.message : '停采失败');
    },
  });

  const openAckDialog = (item: InsightItem) => {
    setAckTarget(item);
    setAckType(item.types[0] || 'noChange');
    const baseDate = data?.bizDate || new Date().toISOString().slice(0, 10);
    setAckExpiresOn(addDays(baseDate, 7));
    setAckReason('');
  };

  const resetFilters = () => {
    setDays(14);
    setUseCustomRange(false);
    setCustomFrom('');
    setCustomTo('');
    setActiveType('');
    setSourceId('');
    setTargetId('');
    setCalendar('');
    setMinStaticDays('');
    setKeyword('');
    setAppliedKeyword('');
    setSortBy('severity');
    setSortDir('desc');
    setPage(1);
  };

  const handleSort = (key: string) => {
    if (sortBy === key) {
      setSortDir(prev => (prev === 'desc' ? 'asc' : 'desc'));
    } else {
      setSortBy(key);
      setSortDir(key === 'lastSuccessBizDate' || key === 'sourceName' ? 'asc' : 'desc');
    }
    setPage(1);
  };

  const summary = data?.summary;
  const totalPages = Math.max(1, Math.ceil((data?.total ?? 0) / pageSize));
  const thresholds = data?.thresholds;

  return (
    <div className="space-y-4">
      <PageHeader
        title="数据洞察"
        subtitle={
          data
            ? `业务日窗口 ${data.from} ~ ${data.to}（${data.days} 天）· 有效表 ${summary?.monitoredTables ?? 0} 张`
            : undefined
        }
        actions={
          <div className="flex items-center gap-2">
            <InfoHint
              title="检测规则与默认阈值"
              helpTo="/help?chapter=operations/01-monitoring"
              align="end"
            >
              <p>基于成功执行记录检测缺采、空采、静态无变化、行数波动与耗时异常。</p>
              <p>
                默认阈值：低波动 {thresholds?.lowChangeRatePct ?? 2}% / 高波动{' '}
                {thresholds?.highChangeRatePct ?? 40}% / 耗时 {thresholds?.timeChangeRatePct ?? 40}% / 最少{' '}
                {thresholds?.minDays ?? 2} 天。
              </p>
            </InfoHint>
            <Button variant="outline" size="sm" onClick={() => setAcksOpen(true)}>
              <BellOff className="size-3.5" />
              已忽略{summary?.ackedCount ? ` (${summary.ackedCount})` : ''}
            </Button>
            <Button variant="outline" size="sm" onClick={() => void refetch()} disabled={isFetching}>
              <RefreshCw className={cn('size-3.5', isFetching && 'animate-spin')} />
              刷新
            </Button>
          </div>
        }
      />

      {data?.calendarWarnings && data.calendarWarnings.length > 0 && (
        <div className="flex items-start gap-2 rounded-lg border border-warning/40 bg-warning/10 px-3 py-2 text-xs text-warning">
          <AlertTriangle className="mt-0.5 size-4 shrink-0" />
          <div className="space-y-0.5">
            {data.calendarWarnings.map(msg => (
              <div key={msg}>{msg}</div>
            ))}
          </div>
        </div>
      )}

      {/* Summary KPI strip acting as category filter */}
      <div className="grid grid-cols-2 gap-2.5 sm:grid-cols-4 lg:grid-cols-7">
        <button
          type="button"
          onClick={() => {
            setActiveType('');
            setPage(1);
          }}
          className={cn(
            'rounded-lg border px-3 py-2.5 text-left transition-colors',
            activeType === ''
              ? 'border-primary bg-primary/8'
              : 'border-border bg-card hover:bg-accent/60'
          )}
        >
          <div className="text-[11px] text-muted-foreground">全部异常</div>
          <div className="mt-0.5 font-mono text-xl font-semibold tabular-nums">
            {summary?.anomalyTables ?? 0}
          </div>
        </button>

        {ANOMALY_ORDER.map(type => {
          const meta = ANOMALY_META[type];
          const count = summary?.byType?.[type] ?? 0;
          const active = activeType === type;
          return (
            <button
              key={type}
              type="button"
              onClick={() => {
                setActiveType(active ? '' : type);
                setPage(1);
              }}
              className={cn(
                'rounded-lg border px-3 py-2.5 text-left transition-colors',
                active
                  ? 'border-primary bg-primary/8'
                  : 'border-border bg-card hover:bg-accent/60'
              )}
            >
              <div className="text-[11px] text-muted-foreground">{meta.label}</div>
              <div className="mt-0.5 font-mono text-xl font-semibold tabular-nums">{count}</div>
            </button>
          );
        })}
      </div>

      {/* Filters */}
      <Card>
        <CardContent className="flex flex-wrap items-center gap-2.5 py-3">
          <div className="flex items-center gap-1 rounded-md border border-border bg-muted/30 p-0.5">
            {DAY_PRESETS.map(d => (
              <button
                key={d}
                type="button"
                onClick={() => {
                  setUseCustomRange(false);
                  setDays(d);
                  setPage(1);
                }}
                className={cn(
                  'rounded px-2 py-1 text-xs font-medium transition-colors',
                  !useCustomRange && days === d
                    ? 'bg-background text-foreground shadow-xs'
                    : 'text-muted-foreground hover:text-foreground'
                )}
              >
                近{d}天
              </button>
            ))}
            <button
              type="button"
              onClick={() => {
                setUseCustomRange(true);
                if (!customFrom && data?.from) setCustomFrom(data.from);
                if (!customTo && data?.to) setCustomTo(data.to);
                setPage(1);
              }}
              className={cn(
                'rounded px-2 py-1 text-xs font-medium transition-colors',
                useCustomRange
                  ? 'bg-background text-foreground shadow-xs'
                  : 'text-muted-foreground hover:text-foreground'
              )}
            >
              自定义
            </button>
          </div>

          {useCustomRange && (
            <div className="flex items-center gap-1.5">
              <Input
                type="date"
                className="h-8 w-36 text-xs"
                value={customFrom}
                onChange={e => {
                  setCustomFrom(e.target.value);
                  setPage(1);
                }}
              />
              <span className="text-xs text-muted-foreground">至</span>
              <Input
                type="date"
                className="h-8 w-36 text-xs"
                value={customTo}
                onChange={e => {
                  setCustomTo(e.target.value);
                  setPage(1);
                }}
              />
            </div>
          )}

          <div className="w-40 shrink-0">
            <NativeSelect
              className="h-8 text-xs"
              value={sourceId}
              onChange={e => {
                setSourceId(e.target.value);
                setPage(1);
              }}
            >
              <option value="">全部采集源</option>
              {sortedSources.map(ds => (
                <option key={ds.id} value={ds.id}>
                  {ds.name}
                </option>
              ))}
            </NativeSelect>
          </div>

          <div className="w-40 shrink-0">
            <NativeSelect
              className="h-8 text-xs"
              value={targetId}
              onChange={e => {
                setTargetId(e.target.value);
                setPage(1);
              }}
            >
              <option value="">全部目标端</option>
              {sortedTargets.map(ds => (
                <option key={ds.id} value={ds.id}>
                  {ds.name}
                </option>
              ))}
            </NativeSelect>
          </div>

          <div className="w-28 shrink-0">
            <NativeSelect
              className="h-8 text-xs"
              value={calendar}
              onChange={e => {
                setCalendar(e.target.value);
                setPage(1);
              }}
            >
              <option value="">全部日历</option>
              <option value="NATURAL_DAY">自然日</option>
              <option value="WORK_DAY">工作日</option>
              <option value="TRADE_DAY">交易日</option>
            </NativeSelect>
          </div>

          <Input
            type="number"
            min={0}
            className="h-8 w-32 text-xs"
            placeholder="最小无变化天数"
            value={minStaticDays}
            onChange={e => {
              setMinStaticDays(e.target.value);
              setPage(1);
            }}
          />

          <div className="relative flex-1 min-w-[180px]">
            <Search className="pointer-events-none absolute left-2.5 top-2 size-3.5 text-muted-foreground" />
            <Input
              className="h-8 pl-8 text-xs"
              placeholder="搜索源表、目标表或采集源…"
              value={keyword}
              onChange={e => setKeyword(e.target.value)}
              onKeyDown={e => {
                if (e.key === 'Enter') {
                  setAppliedKeyword(keyword.trim());
                  setPage(1);
                }
              }}
            />
          </div>

          <Button
            variant="secondary"
            size="sm"
            className="h-8"
            onClick={() => {
              setAppliedKeyword(keyword.trim());
              setPage(1);
            }}
          >
            筛选
          </Button>
          <Button variant="ghost" size="sm" className="h-8" onClick={resetFilters}>
            <RotateCcw className="size-3.5" />
            重置
          </Button>
        </CardContent>
      </Card>

      {isError && (
        <div className="rounded-lg border border-destructive/40 bg-destructive/10 px-3 py-2 text-xs text-destructive">
          加载数据洞察失败：{error instanceof Error ? error.message : String(error)}
        </div>
      )}

      {/* Anomaly table */}
      <Card className="overflow-hidden">
        <div className="overflow-x-auto">
          <table className="w-full border-collapse text-left text-xs">
            <thead className="border-b border-border bg-muted/40 text-muted-foreground">
              <tr>
                <th className="px-3 py-2.5 font-medium">采集表 / 目标表</th>
                <th className="px-3 py-2.5 font-medium">
                  <button
                    type="button"
                    className="inline-flex items-center gap-1 hover:text-foreground"
                    onClick={() => handleSort('sourceName')}
                  >
                    采集源
                    <ArrowUpDown className="size-3" />
                  </button>
                </th>
                <th className="px-3 py-2.5 font-medium">异常类型</th>
                <th className="px-3 py-2.5 font-medium">
                  <button
                    type="button"
                    className="inline-flex items-center gap-1 hover:text-foreground"
                    onClick={() => handleSort('severity')}
                  >
                    异常指标
                    <ArrowUpDown className="size-3" />
                  </button>
                </th>
                <th className="px-3 py-2.5 font-medium">
                  <button
                    type="button"
                    className="inline-flex items-center gap-1 hover:text-foreground"
                    onClick={() => handleSort('staticDays')}
                  >
                    静态天数
                    <ArrowUpDown className="size-3" />
                  </button>
                </th>
                <th className="px-3 py-2.5 font-medium">
                  <button
                    type="button"
                    className="inline-flex items-center gap-1 hover:text-foreground"
                    onClick={() => handleSort('lastSuccessBizDate')}
                  >
                    最近成功业务日
                    <ArrowUpDown className="size-3" />
                  </button>
                </th>
                <th className="px-3 py-2.5 text-right font-medium">操作</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-border">
              {(!data || data.items.length === 0) && (
                <tr>
                  <td colSpan={7} className="px-3 py-10 text-center text-muted-foreground">
                    {isFetching ? '正在分析执行记录…' : '当前筛选范围内未检测到异常采集表'}
                  </td>
                </tr>
              )}
              {data?.items.map(item => {
                const metrics = renderMetricSummary(item);
                const canOperate = canOperateSource(item.sourceId);
                return (
                  <tr key={item.collectionId} className="hover:bg-accent/40">
                    <td className="px-3 py-2.5">
                      <Link
                        to={`/table/detail/${encodeURIComponent(item.collectionId)}`}
                        className="font-medium hover:text-primary hover:underline"
                      >
                        {item.collectionName || `${item.sourceSchema ? item.sourceSchema + '.' : ''}${item.sourceTable}`}
                      </Link>
                      <div className="mt-0.5 font-mono text-[11px] text-muted-foreground">
                        {item.targetSchema ? `${item.targetSchema}.` : ''}
                        {item.targetTable}
                      </div>
                    </td>
                    <td className="px-3 py-2.5">
                      <div>{item.sourceName || item.sourceId}</div>
                      <div className="mt-0.5 text-[11px] text-muted-foreground">
                        {CALENDAR_LABELS[item.calendar] || item.calendar}
                      </div>
                    </td>
                    <td className="px-3 py-2.5">
                      <div className="flex flex-wrap gap-1">
                        {item.types.map(t => (
                          <Badge key={t} variant={ANOMALY_META[t].variant}>
                            {ANOMALY_META[t].label}
                          </Badge>
                        ))}
                      </div>
                    </td>
                    <td className="px-3 py-2.5">
                      <div className="space-y-0.5 font-mono text-[11px] tabular-nums">
                        {metrics.map(line => (
                          <div key={line}>{line}</div>
                        ))}
                      </div>
                    </td>
                    <td className="px-3 py-2.5 font-mono tabular-nums text-muted-foreground">
                      {item.staticDays !== undefined ? `${item.staticDays} 天` : '-'}
                    </td>
                    <td className="px-3 py-2.5 font-mono tabular-nums text-muted-foreground">
                      {item.lastSuccessBizDate || '-'}
                    </td>
                    <td className="px-3 py-2.5">
                      <div className="flex justify-end gap-1">
                        <Button
                          variant="ghost"
                          size="sm"
                          className="h-7 px-2 text-xs"
                          disabled={!canOperate}
                          onClick={() => openAckDialog(item)}
                        >
                          <BellOff className="size-3.5" />
                          忽略
                        </Button>
                        <Button
                          variant="ghost"
                          size="sm"
                          className="h-7 px-2 text-xs text-warning hover:text-warning"
                          disabled={!canOperate}
                          onClick={() => setPauseTarget(item)}
                        >
                          <PauseCircle className="size-3.5" />
                          停采
                        </Button>
                      </div>
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>

        {/* Pagination */}
        <div className="flex flex-wrap items-center justify-between gap-2 border-t border-border px-3 py-2 text-xs text-muted-foreground">
          <div>
            共 <span className="font-mono font-medium text-foreground">{data?.total ?? 0}</span> 条异常记录
            {thresholds ? ` · 静态天数回看上限 ${thresholds.lookbackDays} 天（受执行记录保留期影响）` : ''}
          </div>
          <div className="flex items-center gap-2">
            <Button
              variant="outline"
              size="sm"
              className="h-7 px-2"
              disabled={page <= 1 || isFetching}
              onClick={() => setPage(p => Math.max(1, p - 1))}
            >
              <ChevronLeft className="size-3.5" />
              上一页
            </Button>
            <span className="font-mono tabular-nums">
              {page} / {totalPages}
            </span>
            <Button
              variant="outline"
              size="sm"
              className="h-7 px-2"
              disabled={page >= totalPages || isFetching}
              onClick={() => setPage(p => Math.min(totalPages, p + 1))}
            >
              下一页
              <ChevronRight className="size-3.5" />
            </Button>
          </div>
        </div>
      </Card>

      {/* Ack dialog */}
      <Dialog open={!!ackTarget} onOpenChange={open => !open && setAckTarget(null)}>
        <DialogContent className="max-w-md">
          <DialogHeader>
            <DialogTitle>忽略异常提醒</DialogTitle>
          </DialogHeader>
          <DialogBody className="space-y-3 text-sm">
            <div className="text-xs text-muted-foreground">
              表：<span className="font-medium text-foreground">{ackTarget?.collectionName || ackTarget?.sourceTable}</span>
              。忽略仅隐藏提示，不影响正常采集；到期业务日期过后将自动恢复。
            </div>
            <div className="space-y-1">
              <label className="text-xs font-medium">异常类型</label>
              <NativeSelect
                value={ackType}
                onChange={e => setAckType(e.target.value as InsightAnomalyType)}
              >
                {ackTarget?.types.map(t => (
                  <option key={t} value={t}>
                    {ANOMALY_META[t].label}
                  </option>
                ))}
              </NativeSelect>
            </div>
            <div className="space-y-1">
              <label className="text-xs font-medium">忽略至业务日期（含当日）</label>
              <Input
                type="date"
                value={ackExpiresOn}
                min={data?.bizDate}
                onChange={e => setAckExpiresOn(e.target.value)}
              />
            </div>
            <div className="space-y-1">
              <label className="text-xs font-medium">忽略原因（可选）</label>
              <Input
                placeholder="例如：已知历史维表，无需每日波动"
                maxLength={500}
                value={ackReason}
                onChange={e => setAckReason(e.target.value)}
              />
            </div>
          </DialogBody>
          <DialogFooter>
            <Button variant="outline" onClick={() => setAckTarget(null)}>
              取消
            </Button>
            <Button
              disabled={!ackTarget || !ackExpiresOn || createAckMutation.isPending}
              onClick={() => {
                if (!ackTarget) return;
                createAckMutation.mutate({
                  collectionId: ackTarget.collectionId,
                  anomalyType: ackType,
                  expiresOn: ackExpiresOn,
                  reason: ackReason.trim(),
                });
              }}
            >
              确认忽略
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {/* Pause confirm dialog */}
      <Dialog open={!!pauseTarget} onOpenChange={open => !open && setPauseTarget(null)}>
        <DialogContent className="max-w-md">
          <DialogHeader>
            <DialogTitle>确认停采</DialogTitle>
          </DialogHeader>
          <DialogBody className="text-sm text-muted-foreground">
            确定暂停采集表{' '}
            <span className="font-medium text-foreground">
              {pauseTarget?.collectionName || pauseTarget?.sourceTable}
            </span>{' '}
            吗？停采后将不再参与定时调度和异常检测，后续可在采集表列表中恢复。
          </DialogBody>
          <DialogFooter>
            <Button variant="outline" onClick={() => setPauseTarget(null)}>
              取消
            </Button>
            <Button
              variant="destructive"
              disabled={!pauseTarget || pauseMutation.isPending}
              onClick={() => pauseTarget && pauseMutation.mutate(pauseTarget.collectionId)}
            >
              确认停采
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {/* Active acks list dialog */}
      <Dialog open={acksOpen} onOpenChange={setAcksOpen}>
        <DialogContent className="max-w-3xl">
          <DialogHeader>
            <DialogTitle>已忽略的异常提醒</DialogTitle>
          </DialogHeader>
          <DialogBody className="space-y-3">
            <div className="flex items-center justify-between text-xs text-muted-foreground">
              <label className="inline-flex cursor-pointer items-center gap-1.5">
                <input
                  type="checkbox"
                  checked={includeExpiredAcks}
                  onChange={e => setIncludeExpiredAcks(e.target.checked)}
                />
                显示已过期记录
              </label>
              <Button variant="ghost" size="sm" onClick={() => void refetchAcks()} disabled={acksFetching}>
                <RefreshCw className={cn('size-3.5', acksFetching && 'animate-spin')} />
                刷新
              </Button>
            </div>
            <div className="max-h-[420px] overflow-auto rounded-md border border-border">
              <table className="w-full border-collapse text-left text-xs">
                <thead className="sticky top-0 border-b border-border bg-muted/60 text-muted-foreground">
                  <tr>
                    <th className="px-3 py-2 font-medium">采集表</th>
                    <th className="px-3 py-2 font-medium">采集源</th>
                    <th className="px-3 py-2 font-medium">类型</th>
                    <th className="px-3 py-2 font-medium">到期业务日</th>
                    <th className="px-3 py-2 font-medium">原因</th>
                    <th className="px-3 py-2 font-medium">操作人</th>
                    <th className="px-3 py-2 text-right font-medium">操作</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-border">
                  {(!acksData || acksData.acks.length === 0) && (
                    <tr>
                      <td colSpan={7} className="px-3 py-8 text-center text-muted-foreground">
                        暂无忽略记录
                      </td>
                    </tr>
                  )}
                  {acksData?.acks.map(ack => (
                    <tr key={`${ack.collectionId}-${ack.anomalyType}`}>
                      <td className="px-3 py-2 font-medium">
                        {ack.collectionName || ack.sourceTable || ack.collectionId}
                      </td>
                      <td className="px-3 py-2 text-muted-foreground">{ack.sourceName || '-'}</td>
                      <td className="px-3 py-2">
                        <Badge variant={ANOMALY_META[ack.anomalyType]?.variant || 'outline'}>
                          {ANOMALY_META[ack.anomalyType]?.label || ack.anomalyType}
                        </Badge>
                      </td>
                      <td className="px-3 py-2 font-mono tabular-nums">
                        {ack.expiresOn}
                        {ack.expired && <span className="ml-1 text-muted-foreground">(已过期)</span>}
                      </td>
                      <td className="max-w-[180px] truncate px-3 py-2 text-muted-foreground" title={ack.reason}>
                        {ack.reason || '-'}
                      </td>
                      <td className="px-3 py-2 text-muted-foreground">
                        <div>{ack.createdBy || '-'}</div>
                        <div className="text-[10px]">{formatTimestamp(ack.createdAt)}</div>
                      </td>
                      <td className="px-3 py-2 text-right">
                        <Button
                          variant="ghost"
                          size="sm"
                          className="h-7 px-2 text-xs"
                          disabled={
                            deleteAckMutation.isPending ||
                            (!!ack.sourceId && !canOperateSource(ack.sourceId))
                          }
                          onClick={() =>
                            deleteAckMutation.mutate({
                              collectionId: ack.collectionId,
                              anomalyType: ack.anomalyType,
                            })
                          }
                        >
                          <Undo2 className="size-3.5" />
                          取消
                        </Button>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </DialogBody>
          <DialogFooter>
            <Button variant="outline" onClick={() => setAcksOpen(false)}>
              关闭
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}
