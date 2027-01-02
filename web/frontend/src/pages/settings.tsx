import { useEffect, useMemo, useState } from 'react';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import {
  AlertTriangle,
  CalendarDays,
  CalendarPlus,
  Clock,
  CloudDownload,
  Edit3,
  Play,
  Plus,
  RefreshCw,
  Save,
  Trash2,
  X,
} from 'lucide-react';
import { toast } from 'sonner';
import { ConfirmDialog } from '@/components/common/confirm-dialog';
import { InfoHint } from '@/components/common/info-hint';
import { PageHeader } from '@/components/common/page-header';
import { StatusBadge } from '@/components/common/status-badge';
import { Alert } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Checkbox } from '@/components/ui/checkbox';
import {
  Dialog,
  DialogBody,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { NativeSelect } from '@/components/ui/native-select';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { Textarea } from '@/components/ui/textarea';
import { useAuth } from '@/hooks/use-auth';
import { formatDuration, formatTimestamp } from '@/lib/format';
import { calendarService, dayCutService, settingsService, systemService, typeMappingService } from '@/services';
import type { DayCutRun, SysItem, TradeCalendarRefreshResult, TypeMapping, WorkerInfo } from '@/types';

const COMMON_TIMEZONES = [
  'Asia/Shanghai',
  'Asia/Hong_Kong',
  'Asia/Singapore',
  'Asia/Tokyo',
  'UTC',
];

const CORE_SETTING_KEYS = new Set([
  'SWITCH_TIME',
  'TIMEZONE',
  'SCHEMA_REFRESH_TIMEOUT',
  'NODE_WEIGHTS',
  // Removed in Go addax-server in favor of per-worker --max-slots; hide legacy rows if present.
  'CONCURRENT_LIMIT',
]);

function parseNodeWeightsInput(raw?: string): Record<string, string> {
  if (!raw || !raw.trim()) return {};
  try {
    const parsed = JSON.parse(raw) as unknown;
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return {};
    const out: Record<string, string> = {};
    for (const [k, v] of Object.entries(parsed as Record<string, unknown>)) {
      const host = k.trim();
      if (!host || typeof v !== 'number' || !Number.isFinite(v)) continue;
      out[host] = String(v);
    }
    return out;
  } catch {
    return {};
  }
}

const TRIGGER_LABELS: Record<string, string> = {
  schedule: '定时',
  catch_up: '补跑',
  retry: '重试',
  manual: '手动',
};

const TABLE_RESULT_LABELS: Record<string, { label: string; variant: 'success' | 'info' | 'warning' | 'destructive' | 'secondary' }> = {
  unchanged: { label: '无变更', variant: 'secondary' },
  changed: { label: '已变更', variant: 'info' },
  skipped: { label: '已跳过', variant: 'warning' },
  failed: { label: '失败', variant: 'destructive' },
};

export function SettingsPage() {
  const { isAdmin } = useAuth();
  const [tab, setTab] = useState('general');

  return (
    <div className="space-y-4">
      <PageHeader
        title="系统配置"
      />

      {!isAdmin && (
        <Alert variant="warning">当前账号为只读权限，仅管理员可修改系统配置、日历或触发切日刷新。</Alert>
      )}

      <Tabs value={tab} onValueChange={setTab}>
        <TabsList>
          <TabsTrigger value="general">基础参数</TabsTrigger>
          <TabsTrigger value="daycut">切日状态</TabsTrigger>
          <TabsTrigger value="calendar">日历维护</TabsTrigger>
          <TabsTrigger value="type-mappings">类型映射</TabsTrigger>
          <TabsTrigger value="dicts">字典与模板</TabsTrigger>
        </TabsList>

        <TabsContent value="general">
          <GeneralSettingsTab isAdmin={isAdmin} />
        </TabsContent>
        <TabsContent value="daycut">
          <DayCutStatusTab isAdmin={isAdmin} />
        </TabsContent>
        <TabsContent value="calendar">
          <CalendarTab isAdmin={isAdmin} />
        </TabsContent>
        <TabsContent value="type-mappings">
          <TypeMappingsTab isAdmin={isAdmin} />
        </TabsContent>
        <TabsContent value="dicts">
          <DictTemplatesTab isAdmin={isAdmin} />
        </TabsContent>
      </Tabs>
    </div>
  );
}

// --- Tab 1: Basic Settings (Dict 1000) ---

function GeneralSettingsTab({ isAdmin }: { isAdmin: boolean }) {
  const qc = useQueryClient();
  const { data, isFetching, refetch } = useQuery({
    queryKey: ['settings'],
    queryFn: settingsService.get,
  });

  const { data: workers = [] } = useQuery({
    queryKey: ['workers'],
    queryFn: systemService.workers,
  });

  const [form, setForm] = useState<Record<string, string>>({});
  const [nodeWeights, setNodeWeights] = useState<Record<string, string>>({});
  const [newWeightHost, setNewWeightHost] = useState('');
  const [customTz, setCustomTz] = useState('');
  const [saving, setSaving] = useState(false);

  useEffect(() => {
    if (!data?.settings) return;
    setForm({ ...data.settings });
    setNodeWeights(parseNodeWeightsInput(data.settings.NODE_WEIGHTS));
    const tz = data.settings.TIMEZONE || 'Asia/Shanghai';
    setCustomTz(COMMON_TIMEZONES.includes(tz) ? '' : tz);
  }, [data]);

  const nodeWeightRows = useMemo(() => {
    const byHost = new Map<string, WorkerInfo[]>();
    for (const wk of workers) {
      const key = (wk.hostname || wk.workerId || '').trim();
      if (!key) continue;
      const list = byHost.get(key) || [];
      list.push(wk);
      byHost.set(key, list);
    }
    const hosts = new Set<string>([...Object.keys(nodeWeights), ...byHost.keys()]);
    return Array.from(hosts)
      .sort((a, b) => a.localeCompare(b))
      .map(host => {
        const list = byHost.get(host) || [];
        return { host, onlineWorkers: list };
      });
  }, [workers, nodeWeights]);

  const extraItems = useMemo(
    () => (data?.items || []).filter(it => !CORE_SETTING_KEYS.has(it.itemKey)),
    [data]
  );

  const selectedTz = customTz
    ? '__custom__'
    : COMMON_TIMEZONES.includes(form.TIMEZONE || '')
      ? form.TIMEZONE
      : '__custom__';

  const handleAddWeightHost = () => {
    const host = newWeightHost.trim();
    if (!host) return;
    setNodeWeights(prev => (host in prev ? prev : { ...prev, [host]: '1' }));
    setNewWeightHost('');
  };

  const handleSave = async () => {
    const serializedWeights: Record<string, number> = {};
    for (const [host, rawVal] of Object.entries(nodeWeights)) {
      const trimmed = rawVal.trim();
      if (trimmed === '') continue;
      const num = Number(trimmed);
      if (!Number.isFinite(num) || num < 0 || num > 1) {
        toast.warning(`节点「${host}」的权重必须在 0 到 1 之间`);
        return;
      }
      serializedWeights[host.trim()] = num;
    }

    setSaving(true);
    try {
      const payload: Record<string, string> = {
        ...form,
        TIMEZONE: selectedTz === '__custom__' ? customTz.trim() || form.TIMEZONE || '' : selectedTz,
        NODE_WEIGHTS: JSON.stringify(serializedWeights),
      };
      await settingsService.update(payload);
      toast.success('系统配置已保存');
      await Promise.all([
        qc.invalidateQueries({ queryKey: ['settings'] }),
        qc.invalidateQueries({ queryKey: ['day-cut-status'] }),
        qc.invalidateQueries({ queryKey: ['workers'] }),
      ]);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '保存失败');
    } finally {
      setSaving(false);
    }
  };

  return (
    <div className="space-y-4">
      <Card>
        <CardHeader className="flex-row items-center justify-between border-b border-border py-3">
          <CardTitle className="text-sm">运行与切日参数</CardTitle>
          <div className="flex items-center gap-2">
            <Button variant="outline" size="sm" onClick={() => void refetch()} disabled={isFetching}>
              <RefreshCw className={isFetching ? 'animate-spin' : ''} />
              刷新
            </Button>
            {isAdmin && (
              <Button size="sm" onClick={() => void handleSave()} disabled={saving}>
                <Save />
                保存配置
              </Button>
            )}
          </div>
        </CardHeader>
        <CardContent className="grid gap-4 py-4 md:grid-cols-2">
          <div className="space-y-1.5">
            <div className="flex items-center gap-1.5">
              <Label htmlFor="switch-time">切日时间（HH:mm）</Label>
              <InfoHint>
                <p>切日之前触发的任务仍归属上一业务日。</p>
              </InfoHint>
            </div>
            <Input
              id="switch-time"
              type="time"
              disabled={!isAdmin}
              value={form.SWITCH_TIME || '16:30'}
              onChange={e => setForm(prev => ({ ...prev, SWITCH_TIME: e.target.value }))}
            />
          </div>

          <div className="space-y-1.5">
            <div className="flex items-center gap-1.5">
              <Label htmlFor="timezone">业务时区</Label>
              <InfoHint>
                <p>调度匹配、切日时刻与默认业务日期均按该时区计算。</p>
              </InfoHint>
            </div>
            <div className="flex gap-2">
              <NativeSelect
                id="timezone"
                disabled={!isAdmin}
                value={selectedTz}
                onChange={e => {
                  const val = e.target.value;
                  if (val === '__custom__') {
                    setCustomTz(form.TIMEZONE || 'Asia/Shanghai');
                  } else {
                    setCustomTz('');
                    setForm(prev => ({ ...prev, TIMEZONE: val }));
                  }
                }}
              >
                {COMMON_TIMEZONES.map(tz => (
                  <option key={tz} value={tz}>{tz}</option>
                ))}
                <option value="__custom__">自定义…</option>
              </NativeSelect>
              {selectedTz === '__custom__' && (
                <Input
                  disabled={!isAdmin}
                  placeholder="例如 Asia/Shanghai"
                  value={customTz}
                  onChange={e => setCustomTz(e.target.value)}
                />
              )}
            </div>
          </div>

          <div className="space-y-1.5">
            <Label htmlFor="refresh-timeout">切日刷新超时（秒）</Label>
            <Input
              id="refresh-timeout"
              type="number"
              min={10}
              disabled={!isAdmin}
              value={form.SCHEMA_REFRESH_TIMEOUT || '600'}
              onChange={e => setForm(prev => ({ ...prev, SCHEMA_REFRESH_TIMEOUT: e.target.value }))}
            />
          </div>
        </CardContent>
      </Card>

      <Card>
        <CardHeader className="border-b border-border py-3">
          <CardTitle className="flex items-center gap-1.5 text-sm">
            节点并发权重
            <InfoHint title="并发权重说明">
              <p>单机最大物理并发由 Worker 启动参数决定（默认 20）。</p>
              <p>按主机名或节点标识设置权重（0.0 ~ 1.0），有效槽位 = max(1, floor(最大槽位 × 权重))；留空默认 1.0。</p>
              <p>调度按负载率优先分配，保存后实时生效。</p>
            </InfoHint>
          </CardTitle>
        </CardHeader>
        <CardContent className="space-y-3 py-4">
          {nodeWeightRows.length === 0 ? (
            <div className="text-xs text-muted-foreground">暂无在线节点，且尚未配置任何节点权重。</div>
          ) : (
            <div className="divide-y divide-border rounded-md border border-border">
              {nodeWeightRows.map(row => {
                const rawVal = nodeWeights[row.host] ?? '';
                const parsed = rawVal.trim() === '' ? 1 : Number(rawVal);
                const validWeight = Number.isFinite(parsed) && parsed >= 0 && parsed <= 1;
                const online = row.onlineWorkers.length > 0;
                const firstWk = row.onlineWorkers[0];
                const baseSlots = firstWk?.maxSlots || 0;
                const previewSlots = validWeight && baseSlots > 0 ? Math.max(1, Math.floor(baseSlots * parsed)) : 0;
                return (
                  <div key={row.host} className="flex flex-wrap items-center justify-between gap-3 px-3 py-2.5">
                    <div className="min-w-0">
                      <div className="flex items-center gap-2">
                        <span className="font-mono text-xs font-medium">{row.host}</span>
                        <Badge variant={online ? 'success' : 'secondary'}>
                          {online ? `在线 (${row.onlineWorkers.length})` : '未上线'}
                        </Badge>
                      </div>
                      <div className="mt-0.5 text-xs text-muted-foreground tabular-nums">
                        {online
                          ? validWeight && parsed < 1
                            ? `最大槽位 ${baseSlots} → 生效 ${previewSlots}`
                            : `最大槽位 ${baseSlots}`
                          : validWeight
                            ? `预设权重（${parsed}）`
                            : '权重需在 0 ~ 1 之间'}
                      </div>
                    </div>
                    <div className="flex items-center gap-2">
                      <Input
                        type="number"
                        min={0}
                        max={1}
                        step={0.05}
                        disabled={!isAdmin}
                        placeholder="默认 1.0"
                        className="w-28 font-mono text-xs"
                        aria-label={`${row.host} 节点权重`}
                        value={rawVal}
                        onChange={e =>
                          setNodeWeights(prev => ({ ...prev, [row.host]: e.target.value }))
                        }
                      />
                      {isAdmin && !online && (
                        <Button
                          variant="ghost"
                          size="icon"
                          title="移除预设"
                          onClick={() =>
                            setNodeWeights(prev => {
                              const next = { ...prev };
                              delete next[row.host];
                              return next;
                            })
                          }
                        >
                          <Trash2 className="text-destructive" />
                        </Button>
                      )}
                    </div>
                  </div>
                );
              })}
            </div>
          )}

          {isAdmin && (
            <div className="flex flex-wrap items-center gap-2 pt-1">
              <Input
                value={newWeightHost}
                onChange={e => setNewWeightHost(e.target.value)}
                placeholder="预设未上线主机名或 Worker ID"
                className="w-64 font-mono text-xs"
                onKeyDown={e => {
                  if (e.key === 'Enter') {
                    e.preventDefault();
                    handleAddWeightHost();
                  }
                }}
              />
              <Button variant="outline" size="sm" onClick={handleAddWeightHost} disabled={!newWeightHost.trim()}>
                <Plus />
                添加节点
              </Button>
            </div>
          )}
        </CardContent>
      </Card>

      {extraItems.length > 0 && (
        <Card>
          <CardHeader className="border-b border-border py-3">
            <CardTitle className="text-sm">其他系统参数</CardTitle>
          </CardHeader>
          <CardContent className="grid gap-4 py-4 md:grid-cols-2">
            {extraItems.map(it => (
              <div key={it.itemKey} className="space-y-1.5">
                <Label htmlFor={`cfg-${it.itemKey}`}>
                  <span className="font-mono text-xs">{it.itemKey}</span>
                  {it.remark && <span className="ml-2 font-normal text-muted-foreground">{it.remark}</span>}
                </Label>
                <Input
                  id={`cfg-${it.itemKey}`}
                  disabled={!isAdmin}
                  value={form[it.itemKey] ?? it.itemValue}
                  onChange={e => setForm(prev => ({ ...prev, [it.itemKey]: e.target.value }))}
                />
              </div>
            ))}
          </CardContent>
        </Card>
      )}
    </div>
  );
}

// --- Tab 2: Day-Cut Status & History ---

function DayCutStatusTab({ isAdmin }: { isAdmin: boolean }) {
  const qc = useQueryClient();
  const [triggering, setTriggering] = useState(false);
  const [selectedRun, setSelectedRun] = useState<DayCutRun | null>(null);

  const { data: status, isFetching: fs, refetch: rs } = useQuery({
    queryKey: ['day-cut-status'],
    queryFn: dayCutService.status,
  });
  const { data: runs = [], isFetching: fr, refetch: rr } = useQuery({
    queryKey: ['day-cut-runs'],
    queryFn: () => dayCutService.runs(30),
  });

  const refreshAll = () => {
    void rs();
    void rr();
  };

  const handleTrigger = async () => {
    setTriggering(true);
    try {
      const run = await dayCutService.trigger();
      toast.success(`切日刷新完成：${run.bizDate}（变更 ${run.tablesChanged}，失败 ${run.tablesFailed}）`);
      await Promise.all([
        qc.invalidateQueries({ queryKey: ['day-cut-status'] }),
        qc.invalidateQueries({ queryKey: ['day-cut-runs'] }),
        qc.invalidateQueries({ queryKey: ['collections'] }),
      ]);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '触发切日刷新失败');
    } finally {
      setTriggering(false);
    }
  };

  const calCards = [
    { key: 'NATURAL_DAY' as const, label: '自然日历', data: status?.calendars?.NATURAL_DAY },
    { key: 'WORK_DAY' as const, label: '工作日历', data: status?.calendars?.WORK_DAY },
    { key: 'TRADE_DAY' as const, label: '交易日历', data: status?.calendars?.TRADE_DAY },
  ];

  return (
    <div className="space-y-4">
      <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-5">
        <Card>
          <CardContent className="space-y-1 py-3">
            <div className="flex items-center gap-1.5 text-xs text-muted-foreground">
              <Clock className="size-3.5" />
              切日时间
            </div>
            <div className="font-mono text-lg font-semibold tabular-nums">{status?.switchTime || '-'}</div>
            <div className="text-xs text-muted-foreground">{status?.timezone || '-'}</div>
          </CardContent>
        </Card>
        <Card>
          <CardContent className="space-y-1 py-3">
            <div className="flex items-center gap-1.5 text-xs text-muted-foreground">
              <CalendarDays className="size-3.5" />
              当前周期日
            </div>
            <div className="font-mono text-lg font-semibold tabular-nums">{status?.periodDate || '-'}</div>
            <div className="text-xs text-muted-foreground">全局业务日：{status?.globalBizDate || '-'}</div>
          </CardContent>
        </Card>
        {calCards.map(c => (
          <Card key={c.key}>
            <CardContent className="space-y-1 py-3">
              <div className="flex items-center justify-between text-xs text-muted-foreground">
                <span>{c.label}</span>
                {c.data?.coverageWarning && <AlertTriangle className="size-3.5 text-warning" />}
              </div>
              <div className="font-mono text-lg font-semibold tabular-nums">{c.data?.businessDate || '-'}</div>
              <div className="truncate text-xs text-muted-foreground">
                {c.key === 'NATURAL_DAY'
                  ? '每日有效'
                  : c.data?.maxCoveredDate
                    ? `覆盖至 ${c.data.maxCoveredDate}`
                    : '未导入日期'}
              </div>
            </CardContent>
          </Card>
        ))}
      </div>

      {calCards.some(c => c.data?.coverageWarning) && (
        <Alert variant="warning">
          <div className="space-y-1 text-xs">
            {calCards.map(
              c => c.data?.coverageWarning && <div key={c.key}>{c.data.coverageWarning}</div>
            )}
          </div>
        </Alert>
      )}

      <Card>
        <CardHeader className="flex-row items-center justify-between border-b border-border py-3">
          <CardTitle className="text-sm">切日刷新历史</CardTitle>
          <div className="flex items-center gap-2">
            <Button variant="outline" size="sm" onClick={refreshAll} disabled={fs || fr}>
              <RefreshCw className={fs || fr ? 'animate-spin' : ''} />
              刷新
            </Button>
            {isAdmin && (
              <Button size="sm" onClick={() => void handleTrigger()} disabled={triggering}>
                <Play className={triggering ? 'animate-pulse' : ''} />
                立即执行切日刷新
              </Button>
            )}
          </div>
        </CardHeader>
        <CardContent className="p-0">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>业务日期</TableHead>
                <TableHead>触发</TableHead>
                <TableHead>状态</TableHead>
                <TableHead>表统计</TableHead>
                <TableHead>耗时</TableHead>
                <TableHead>开始时间</TableHead>
                <TableHead className="text-right">明细</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {runs.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={7} className="py-8 text-center text-sm text-muted-foreground">
                    暂无切日刷新记录。
                  </TableCell>
                </TableRow>
              ) : (
                runs.map(run => (
                  <TableRow key={run.id}>
                    <TableCell className="font-mono text-xs">{run.bizDate}</TableCell>
                    <TableCell>
                      <Badge variant="outline">{TRIGGER_LABELS[run.triggerType] || run.triggerType}</Badge>
                    </TableCell>
                    <TableCell>
                      <StatusBadge status={run.status} />
                    </TableCell>
                    <TableCell className="text-xs tabular-nums">
                      共 {run.tablesTotal} · 变更 {run.tablesChanged} · 跳过 {run.tablesSkipped} · 失败 {run.tablesFailed}
                      {run.contractErrors > 0 && (
                        <span className="ml-1 text-destructive">· 契约错误 {run.contractErrors}</span>
                      )}
                    </TableCell>
                    <TableCell className="text-xs tabular-nums">
                      {run.finishedAt ? formatDuration(run.startedAt, run.finishedAt) : '-'}
                    </TableCell>
                    <TableCell className="text-xs text-muted-foreground tabular-nums">
                      {formatTimestamp(run.startedAt)}
                    </TableCell>
                    <TableCell className="text-right">
                      <Button variant="ghost" size="sm" onClick={() => setSelectedRun(run)}>
                        查看
                      </Button>
                    </TableCell>
                  </TableRow>
                ))
              )}
            </TableBody>
          </Table>
        </CardContent>
      </Card>

      <Dialog open={Boolean(selectedRun)} onOpenChange={open => { if (!open) setSelectedRun(null); }}>
        <DialogContent className="max-w-3xl">
          <DialogHeader>
            <DialogTitle>切日刷新明细：{selectedRun?.bizDate}</DialogTitle>
          </DialogHeader>
          <DialogBody className="space-y-3">
            {selectedRun?.errorMessage && <Alert variant="destructive">{selectedRun.errorMessage}</Alert>}
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>采集表</TableHead>
                  <TableHead>日历 / 业务日</TableHead>
                  <TableHead>结果</TableHead>
                  <TableHead>说明</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {!selectedRun?.details?.length ? (
                  <TableRow>
                    <TableCell colSpan={4} className="py-6 text-center text-sm text-muted-foreground">
                      本轮无表级明细。
                    </TableCell>
                  </TableRow>
                ) : (
                  selectedRun.details.map(d => {
                    const meta = TABLE_RESULT_LABELS[d.status] || { label: d.status, variant: 'secondary' as const };
                    return (
                      <TableRow key={d.collectionId}>
                        <TableCell className="text-xs font-medium">{d.collectionName}</TableCell>
                        <TableCell className="font-mono text-xs">{d.calendar} · {d.bizDate}</TableCell>
                        <TableCell>
                          <Badge variant={meta.variant}>
                            {meta.label}
                            {d.changes ? ` (${d.changes})` : ''}
                          </Badge>
                        </TableCell>
                        <TableCell className="max-w-xs truncate text-xs text-muted-foreground" title={d.error || ''}>
                          {d.error || (d.contractErrors ? `契约错误 ${d.contractErrors}` : '-')}
                        </TableCell>
                      </TableRow>
                    );
                  })
                )}
              </TableBody>
            </Table>
          </DialogBody>
          <DialogFooter>
            <Button variant="outline" onClick={() => setSelectedRun(null)}>关闭</Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}

// --- Tab 3: Calendar Maintenance (TRADE_DAY / WORK_DAY) ---

function CalendarTab({ isAdmin }: { isAdmin: boolean }) {
  const qc = useQueryClient();
  const [calendar, setCalendar] = useState<'TRADE_DAY' | 'WORK_DAY'>('TRADE_DAY');
  const [year, setYear] = useState(() => new Date().getFullYear());
  const [newDate, setNewDate] = useState('');
  const [newRemark, setNewRemark] = useState('');
  const [genOpen, setGenOpen] = useState(false);
  const [genIncludeWeekend, setGenIncludeWeekend] = useState(false);
  const [syncOpen, setSyncOpen] = useState(false);
  const [syncYear, setSyncYear] = useState(() => new Date().getFullYear());
  const [syncResult, setSyncResult] = useState<TradeCalendarRefreshResult | null>(null);
  const [busy, setBusy] = useState(false);

  const { data, isFetching, refetch } = useQuery({
    queryKey: ['calendar-dates', calendar, year],
    queryFn: () => calendarService.listDates(calendar, year),
  });

  const groupedByMonth = useMemo(() => {
    const groups = new Map<string, string[]>();
    for (const d of data?.dates || []) {
      const ym = d.slice(0, 7);
      const list = groups.get(ym) || [];
      list.push(d);
      groups.set(ym, list);
    }
    return Array.from(groups.entries()).sort((a, b) => a[0].localeCompare(b[0]));
  }, [data]);

  const invalidate = () => {
    void qc.invalidateQueries({ queryKey: ['calendar-dates', calendar, year] });
    void qc.invalidateQueries({ queryKey: ['day-cut-status'] });
  };

  const handleAdd = async () => {
    if (!newDate) return;
    setBusy(true);
    try {
      const res = await calendarService.addDate(calendar, newDate, newRemark.trim());
      toast.success(res.added ? `已添加 ${res.date}` : `${res.date} 已存在`);
      setNewDate('');
      setNewRemark('');
      invalidate();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '添加日期失败');
    } finally {
      setBusy(false);
    }
  };

  const handleRemove = async (d: string) => {
    try {
      await calendarService.deleteDate(calendar, d);
      toast.success(`已移除 ${d}`);
      invalidate();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '移除日期失败');
    }
  };

  const handleGenerate = async () => {
    setBusy(true);
    try {
      const res = await calendarService.generate(calendar, year, genIncludeWeekend);
      setGenOpen(false);
      toast.success(`已生成 ${res.year} 年日历，新增 ${res.added} 天`);
      invalidate();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '生成日历失败');
    } finally {
      setBusy(false);
    }
  };

  const handleSyncTrade = async () => {
    if (!Number.isInteger(syncYear) || syncYear < 2000 || syncYear > 2100) {
      toast.warning('年份需在 2000 ~ 2100 之间');
      return;
    }
    setBusy(true);
    try {
      const res = await calendarService.refreshTrade(syncYear);
      setSyncOpen(false);
      setSyncResult(res);
      if (res.year !== year) {
        setYear(res.year);
      }
      if (res.source === 'SSE') {
        toast.success(
          `已同步 ${res.year} 年官方交易日历（共 ${res.tradingDays} 天，新增 ${res.added} 天，移除 ${res.removed} 天）`
        );
      } else {
        toast.warning(
          `外部接口不可用，已按默认规则补全 ${res.year} 年交易日历（新增 ${res.added} 天），请人工核对`
        );
      }
      void qc.invalidateQueries({ queryKey: ['calendar-dates', 'TRADE_DAY', res.year] });
      void qc.invalidateQueries({ queryKey: ['day-cut-status'] });
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '同步交易日历失败');
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="space-y-4">
      <Card>
        <CardContent className="flex flex-wrap items-center gap-3 py-3">
          <div className="inline-flex rounded-md border border-border bg-muted p-0.5">
            {([
              { key: 'TRADE_DAY', label: '交易日历 (1021)' },
              { key: 'WORK_DAY', label: '工作日历 (1022)' },
            ] as const).map(item => (
              <button
                key={item.key}
                type="button"
                onClick={() => setCalendar(item.key)}
                className={`cursor-pointer rounded-sm px-3 py-1 text-xs font-medium transition-colors ${
                  calendar === item.key ? 'bg-card text-foreground shadow-2xs' : 'text-muted-foreground hover:text-foreground'
                }`}
              >
                {item.label}
              </button>
            ))}
          </div>

          <div className="flex items-center gap-1.5">
            <Button variant="outline" size="sm" onClick={() => setYear(y => y - 1)}>←</Button>
            <span className="w-16 text-center font-mono text-sm font-medium tabular-nums">{year}</span>
            <Button variant="outline" size="sm" onClick={() => setYear(y => y + 1)}>→</Button>
          </div>

          <span className="text-xs text-muted-foreground tabular-nums">
            共 {data?.dates?.length || 0} 天
            {data?.maxCoveredDate ? ` · 最大覆盖至 ${data.maxCoveredDate}` : ''}
          </span>

          <div className="ml-auto flex items-center gap-2">
            <Button variant="outline" size="sm" onClick={() => void refetch()} disabled={isFetching}>
              <RefreshCw className={isFetching ? 'animate-spin' : ''} />
              刷新
            </Button>
            {isAdmin && calendar === 'TRADE_DAY' && (
              <Button
                variant="outline"
                size="sm"
                onClick={() => {
                  setSyncYear(year);
                  setSyncOpen(true);
                }}
              >
                <CloudDownload />
                年度补全交易日历
              </Button>
            )}
            {isAdmin && (
              <Button size="sm" onClick={() => setGenOpen(true)}>
                <CalendarPlus />
                生成 {year} 年
              </Button>
            )}
          </div>
        </CardContent>
      </Card>

      {data?.coverageWarning && <Alert variant="warning">{data.coverageWarning}</Alert>}

      {calendar === 'TRADE_DAY' && syncResult && (
        <Alert variant={syncResult.source === 'SSE' ? 'info' : 'warning'} className="flex items-start justify-between gap-3">
          <div className="space-y-1 text-xs">
            <div className="font-medium">
              {syncResult.year} 年交易日历同步结果（来源：{syncResult.source === 'SSE' ? '柜台官方接口 (SSE)' : '固定规则降级'}）
              ：共 {syncResult.tradingDays} 个交易日，新增 {syncResult.added} 天，移除 {syncResult.removed} 天。
            </div>
            {syncResult.warning && <div>{syncResult.warning}</div>}
            {syncResult.removedDates.length > 0 && (
              <div className="text-muted-foreground">
                已移除休市日：{syncResult.removedDates.slice(0, 20).join('、')}
                {syncResult.removedDates.length > 20 ? ` 等 ${syncResult.removedDates.length} 天` : ''}
              </div>
            )}
          </div>
          <button
            type="button"
            aria-label="关闭同步提示"
            onClick={() => setSyncResult(null)}
            className="cursor-pointer text-muted-foreground hover:text-foreground"
          >
            <X className="size-3.5" />
          </button>
        </Alert>
      )}

      {isAdmin && (
        <Card>
          <CardContent className="flex flex-wrap items-end gap-3 py-3">
            <div className="space-y-1">
              <Label htmlFor="cal-new-date" className="text-xs">新增日期（调休上班 / 补录交易日）</Label>
              <Input
                id="cal-new-date"
                type="date"
                className="w-44"
                value={newDate}
                onChange={e => setNewDate(e.target.value)}
              />
            </div>
            <div className="space-y-1">
              <Label htmlFor="cal-new-remark" className="text-xs">备注（可选）</Label>
              <Input
                id="cal-new-remark"
                className="w-48"
                placeholder="例如 调休上班"
                value={newRemark}
                onChange={e => setNewRemark(e.target.value)}
              />
            </div>
            <Button size="sm" disabled={!newDate || busy} onClick={() => void handleAdd()}>
              <Plus />
              添加
            </Button>
          </CardContent>
        </Card>
      )}

      {groupedByMonth.length === 0 ? (
        <Card>
          <CardContent className="py-10 text-center text-sm text-muted-foreground">
            {year} 年暂无日历数据。{isAdmin ? '可点击右上角「生成」初始化周一至周五日期。' : ''}
          </CardContent>
        </Card>
      ) : (
        <div className="grid gap-3 md:grid-cols-2 lg:grid-cols-3">
          {groupedByMonth.map(([ym, dates]) => (
            <Card key={ym}>
              <CardHeader className="flex-row items-center justify-between border-b border-border py-2">
                <CardTitle className="font-mono text-xs">{ym}</CardTitle>
                <span className="text-xs text-muted-foreground tabular-nums">{dates.length} 天</span>
              </CardHeader>
              <CardContent className="flex flex-wrap gap-1.5 py-3">
                {dates.map(d => (
                  <span
                    key={d}
                    className="inline-flex items-center gap-1 rounded-md border border-border bg-muted/50 px-2 py-0.5 font-mono text-xs tabular-nums"
                  >
                    {d.slice(8, 10)}
                    {isAdmin && (
                      <button
                        type="button"
                        aria-label={`移除 ${d}`}
                        onClick={() => void handleRemove(d)}
                        className="cursor-pointer text-muted-foreground hover:text-destructive"
                      >
                        <X className="size-3" />
                      </button>
                    )}
                  </span>
                ))}
              </CardContent>
            </Card>
          ))}
        </div>
      )}

      <Dialog open={genOpen} onOpenChange={setGenOpen}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle>生成 {year} 年{calendar === 'TRADE_DAY' ? '交易日历' : '工作日历'}</DialogTitle>
          </DialogHeader>
          <DialogBody className="space-y-3 text-sm">
            <p className="text-muted-foreground">仅补充缺失日期，不会覆盖已人工增删的节假日或调休记录。</p>
            <label className="flex cursor-pointer items-center gap-2">
              <Checkbox checked={genIncludeWeekend} onCheckedChange={v => setGenIncludeWeekend(Boolean(v))} />
              <span>包含周六和周日</span>
            </label>
          </DialogBody>
          <DialogFooter>
            <Button variant="outline" onClick={() => setGenOpen(false)}>取消</Button>
            <Button disabled={busy} onClick={() => void handleGenerate()}>确认生成</Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <Dialog open={syncOpen} onOpenChange={setSyncOpen}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle>年度补全交易日历（1021）</DialogTitle>
          </DialogHeader>
          <DialogBody className="space-y-3 text-sm">
            <div className="space-y-1.5">
              <Label htmlFor="trade-sync-year">年份</Label>
              <Input
                id="trade-sync-year"
                type="number"
                min={2000}
                max={2100}
                value={syncYear}
                onChange={e => setSyncYear(Number(e.target.value))}
              />
            </div>
            <Alert variant="info" className="space-y-1 text-xs">
              <div>优先请求外部柜台接口获取 SSE 休市日，并用「工作日 − 休市日」权威同步该年日历（会移除官方休市日）。</div>
              <div>若接口超时、结构变化或年份未发布，则自动退化为固定规则（不含周六日，扣除元旦 1 月 1-3 日、国庆 10 月 1-7 日），且只增不删，不覆盖人工维护的节假日。</div>
            </Alert>
          </DialogBody>
          <DialogFooter>
            <Button variant="outline" onClick={() => setSyncOpen(false)}>取消</Button>
            <Button disabled={busy} onClick={() => void handleSyncTrade()}>
              {busy ? '同步中…' : '开始同步'}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}

// --- Tab 4: Type Mappings (Dict 2011) ---

function TypeMappingsTab({ isAdmin }: { isAdmin: boolean }) {
  const qc = useQueryClient();
  const [search, setSearch] = useState('');
  const [editing, setEditing] = useState<{ isNew: boolean; sourceType: string; targetType: string; remark: string } | null>(null);
  const [deleting, setDeleting] = useState<TypeMapping | null>(null);
  const [busy, setBusy] = useState(false);

  const { data: mappings = [], isFetching, refetch } = useQuery({
    queryKey: ['type-mappings'],
    queryFn: typeMappingService.list,
  });

  const filtered = useMemo(() => {
    const q = search.trim().toLowerCase();
    if (!q) return mappings;
    return mappings.filter(
      m =>
        m.sourceType.toLowerCase().includes(q) ||
        m.targetType.toLowerCase().includes(q) ||
        (m.remark || '').toLowerCase().includes(q)
    );
  }, [mappings, search]);

  const handleSave = async () => {
    if (!editing) return;
    const src = editing.sourceType.trim();
    const dst = editing.targetType.trim();
    if (!src || !dst) {
      toast.warning('源类型和目标类型均不能为空');
      return;
    }
    setBusy(true);
    try {
      if (editing.isNew) {
        await typeMappingService.create({ sourceType: src, targetType: dst, remark: editing.remark.trim() });
        toast.success(`已新增类型映射 ${src} → ${dst}`);
      } else {
        await typeMappingService.update(editing.sourceType, { targetType: dst, remark: editing.remark.trim() });
        toast.success(`已更新类型映射 ${editing.sourceType} → ${dst}`);
      }
      setEditing(null);
      void qc.invalidateQueries({ queryKey: ['type-mappings'] });
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '保存映射失败');
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="space-y-4">
      <Alert variant="info">
        该映射表（字典 2011）仅作用于 HDFS / Hive 目标端的 Schema 推导与 DDL 计划；未命中的源类型回退内置默认映射。
        若目标类型填 <code>decimal</code>（无括号），则自动保留源列精度与小数位。保存后立即生效。
      </Alert>

      <Card>
        <CardHeader className="flex-row flex-wrap items-center justify-between gap-2 border-b border-border py-3">
          <div className="flex items-center gap-2">
            <Input
              value={search}
              onChange={e => setSearch(e.target.value)}
              placeholder="搜索源类型、目标类型或说明…"
              className="w-64"
            />
            <span className="text-xs text-muted-foreground tabular-nums">共 {filtered.length} 条</span>
          </div>
          <div className="flex items-center gap-2">
            <Button variant="outline" size="sm" onClick={() => void refetch()} disabled={isFetching}>
              <RefreshCw className={isFetching ? 'animate-spin' : ''} />
              刷新
            </Button>
            {isAdmin && (
              <Button
                size="sm"
                onClick={() => setEditing({ isNew: true, sourceType: '', targetType: '', remark: '' })}
              >
                <Plus />
                新增映射
              </Button>
            )}
          </div>
        </CardHeader>
        <CardContent className="p-0">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead className="w-[220px]">源类型</TableHead>
                <TableHead className="w-[220px]">目标类型</TableHead>
                <TableHead>说明</TableHead>
                {isAdmin && <TableHead className="w-[140px] text-right">操作</TableHead>}
              </TableRow>
            </TableHeader>
            <TableBody>
              {filtered.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={isAdmin ? 4 : 3} className="py-8 text-center text-sm text-muted-foreground">
                    暂无匹配的类型映射。
                  </TableCell>
                </TableRow>
              ) : (
                filtered.map(m => (
                  <TableRow key={m.sourceType}>
                    <TableCell className="font-mono text-xs font-medium">{m.sourceType}</TableCell>
                    <TableCell className="font-mono text-xs">{m.targetType}</TableCell>
                    <TableCell className="text-xs text-muted-foreground">{m.remark || '-'}</TableCell>
                    {isAdmin && (
                      <TableCell className="text-right">
                        <div className="inline-flex items-center gap-1">
                          <Button
                            variant="ghost"
                            size="icon"
                            title="编辑"
                            onClick={() =>
                              setEditing({
                                isNew: false,
                                sourceType: m.sourceType,
                                targetType: m.targetType,
                                remark: m.remark || '',
                              })
                            }
                          >
                            <Edit3 />
                          </Button>
                          <Button
                            variant="ghost"
                            size="icon"
                            title="删除"
                            onClick={() => setDeleting(m)}
                          >
                            <Trash2 className="text-destructive" />
                          </Button>
                        </div>
                      </TableCell>
                    )}
                  </TableRow>
                ))
              )}
            </TableBody>
          </Table>
        </CardContent>
      </Card>

      <Dialog open={Boolean(editing)} onOpenChange={open => { if (!open) setEditing(null); }}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle>{editing?.isNew ? '新增类型映射' : `编辑类型映射：${editing?.sourceType}`}</DialogTitle>
          </DialogHeader>
          {editing && (
            <DialogBody className="space-y-3">
              <div className="space-y-1.5">
                <Label htmlFor="tm-source">源类型 *</Label>
                <Input
                  id="tm-source"
                  disabled={!editing.isNew}
                  placeholder="例如 varchar、decimal、bigint unsigned"
                  value={editing.sourceType}
                  onChange={e => setEditing({ ...editing, sourceType: e.target.value })}
                />
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="tm-target">目标类型（ODS / Hive） *</Label>
                <Input
                  id="tm-target"
                  placeholder="例如 string、decimal、bigint"
                  value={editing.targetType}
                  onChange={e => setEditing({ ...editing, targetType: e.target.value })}
                />
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="tm-remark">说明</Label>
                <Input
                  id="tm-remark"
                  value={editing.remark}
                  onChange={e => setEditing({ ...editing, remark: e.target.value })}
                />
              </div>
            </DialogBody>
          )}
          <DialogFooter>
            <Button variant="outline" onClick={() => setEditing(null)}>取消</Button>
            <Button disabled={busy} onClick={() => void handleSave()}>保存</Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <ConfirmDialog
        open={Boolean(deleting)}
        onOpenChange={open => { if (!open) setDeleting(null); }}
        title="删除类型映射"
        description={`确定删除源类型「${deleting?.sourceType}」到「${deleting?.targetType}」的映射吗？删除后将回退到默认映射规则。`}
        confirmText="确认删除"
        destructive
        onConfirm={async () => {
          if (!deleting) return;
          try {
            await typeMappingService.remove(deleting.sourceType);
            toast.success('类型映射已删除');
            setDeleting(null);
            void qc.invalidateQueries({ queryKey: ['type-mappings'] });
          } catch (err) {
            toast.error(err instanceof Error ? err.message : '删除失败');
          }
        }}
      />
    </div>
  );
}

// --- Tab 5: Dictionaries & Job Templates ---

function DictTemplatesTab({ isAdmin }: { isAdmin: boolean }) {
  const qc = useQueryClient();
  const [dictCode, setDictCode] = useState(5000);
  const [editing, setEditing] = useState<{ isNew: boolean; key: string; value: string; remark: string } | null>(null);
  const [deleting, setDeleting] = useState<SysItem | null>(null);
  const [busy, setBusy] = useState(false);

  const { data: dicts = [] } = useQuery({
    queryKey: ['dicts'],
    queryFn: settingsService.listDicts,
  });

  const visibleDicts = useMemo(
    () => dicts.filter(d => d.code !== 1021 && d.code !== 1022 && d.code !== 2011),
    [dicts]
  );

  const { data: items = [], isFetching, refetch } = useQuery({
    queryKey: ['dict-items', dictCode],
    queryFn: () => settingsService.listDictItems(dictCode),
  });

  const isTemplateDict = dictCode === 5000 || dictCode === 5001;

  const handleSave = async () => {
    if (!editing || !editing.key.trim()) return;
    setBusy(true);
    try {
      await settingsService.upsertDictItem(dictCode, editing.key.trim(), {
        itemValue: editing.value,
        remark: editing.remark,
      });
      toast.success('字典项已保存');
      setEditing(null);
      await Promise.all([
        qc.invalidateQueries({ queryKey: ['dict-items', dictCode] }),
        ...(dictCode === 1000
          ? [qc.invalidateQueries({ queryKey: ['settings'] }), qc.invalidateQueries({ queryKey: ['day-cut-status'] })]
          : []),
      ]);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '保存失败');
    } finally {
      setBusy(false);
    }
  };

  const handleDelete = async () => {
    if (!deleting) return;
    setBusy(true);
    try {
      await settingsService.deleteDictItem(dictCode, deleting.itemKey);
      toast.success(`已删除 ${deleting.itemKey}`);
      setDeleting(null);
      await qc.invalidateQueries({ queryKey: ['dict-items', dictCode] });
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '删除失败');
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="space-y-4">
      <Card>
        <CardContent className="flex flex-wrap items-center gap-3 py-3">
          <div className="flex flex-wrap gap-1.5">
            {visibleDicts.map(d => (
              <Button
                key={d.code}
                variant={dictCode === d.code ? 'default' : 'outline'}
                size="sm"
                onClick={() => setDictCode(d.code)}
              >
                <span className="font-mono text-xs">{d.code}</span>
                {d.name}
              </Button>
            ))}
          </div>
          <div className="ml-auto flex items-center gap-2">
            <Button variant="outline" size="sm" onClick={() => void refetch()} disabled={isFetching}>
              <RefreshCw className={isFetching ? 'animate-spin' : ''} />
              刷新
            </Button>
            {isAdmin && !isTemplateDict && (
              <Button size="sm" onClick={() => setEditing({ isNew: true, key: '', value: '', remark: '' })}>
                <Plus />
                新增项
              </Button>
            )}
          </div>
        </CardContent>
      </Card>

      <Card>
        <CardContent className="p-0">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead className="w-44">键</TableHead>
                <TableHead>值</TableHead>
                <TableHead className="w-48">备注</TableHead>
                {isAdmin && <TableHead className="w-28 text-right">操作</TableHead>}
              </TableRow>
            </TableHeader>
            <TableBody>
              {items.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={isAdmin ? 4 : 3} className="py-8 text-center text-sm text-muted-foreground">
                    暂无字典项。
                  </TableCell>
                </TableRow>
              ) : (
                items.map(it => (
                  <TableRow key={it.itemKey}>
                    <TableCell className="font-mono text-xs font-medium">{it.itemKey}</TableCell>
                    <TableCell className="max-w-xl">
                      {isTemplateDict ? (
                        <pre className="max-h-24 overflow-hidden whitespace-pre-wrap break-all font-mono text-[11px] text-muted-foreground">
                          {it.itemValue}
                        </pre>
                      ) : (
                        <span className="font-mono text-xs break-all">{it.itemValue}</span>
                      )}
                    </TableCell>
                    <TableCell className="text-xs text-muted-foreground">{it.remark || '-'}</TableCell>
                    {isAdmin && (
                      <TableCell className="text-right">
                        <div className="inline-flex items-center gap-1">
                          <Button
                            variant="ghost"
                            size="icon"
                            title="编辑"
                            onClick={() =>
                              setEditing({
                                isNew: false,
                                key: it.itemKey,
                                value: it.itemValue,
                                remark: it.remark || '',
                              })
                            }
                          >
                            <Edit3 />
                          </Button>
                          {!isTemplateDict && (
                            <Button
                              variant="ghost"
                              size="icon"
                              title="删除"
                              onClick={() => setDeleting(it)}
                            >
                              <Trash2 className="text-destructive" />
                            </Button>
                          )}
                        </div>
                      </TableCell>
                    )}
                  </TableRow>
                ))
              )}
            </TableBody>
          </Table>
        </CardContent>
      </Card>

      <Dialog open={Boolean(editing)} onOpenChange={open => { if (!open) setEditing(null); }}>
        <DialogContent className={isTemplateDict ? 'max-w-3xl' : 'max-w-lg'}>
          <DialogHeader>
            <DialogTitle>{editing?.isNew ? '新增字典项' : `编辑：${editing?.key}`}</DialogTitle>
          </DialogHeader>
          <DialogBody className="space-y-3">
            <div className="space-y-1.5">
              <Label>键</Label>
              <Input
                disabled={!editing?.isNew}
                value={editing?.key || ''}
                onChange={e => setEditing(prev => (prev ? { ...prev, key: e.target.value } : prev))}
              />
            </div>
            <div className="space-y-1.5">
              <Label>值{isTemplateDict ? '（JSON 模板，保留原有 ${...} 占位符）' : ''}</Label>
              {isTemplateDict ? (
                <Textarea
                  rows={16}
                  className="font-mono text-xs"
                  value={editing?.value || ''}
                  onChange={e => setEditing(prev => (prev ? { ...prev, value: e.target.value } : prev))}
                />
              ) : (
                <Input
                  value={editing?.value || ''}
                  onChange={e => setEditing(prev => (prev ? { ...prev, value: e.target.value } : prev))}
                />
              )}
            </div>
            <div className="space-y-1.5">
              <Label>备注</Label>
              <Input
                value={editing?.remark || ''}
                onChange={e => setEditing(prev => (prev ? { ...prev, remark: e.target.value } : prev))}
              />
            </div>
          </DialogBody>
          <DialogFooter>
            <Button variant="outline" onClick={() => setEditing(null)}>取消</Button>
            <Button disabled={busy || !editing?.key.trim()} onClick={() => void handleSave()}>保存</Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <ConfirmDialog
        open={Boolean(deleting)}
        onOpenChange={open => { if (!open) setDeleting(null); }}
        title="删除字典项"
        description={`确定删除 ${dictCode} / ${deleting?.itemKey} 吗？`}
        confirmText="确认删除"
        destructive
        loading={busy}
        onConfirm={handleDelete}
      />
    </div>
  );
}
