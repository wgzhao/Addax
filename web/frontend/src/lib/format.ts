export function formatTimestamp(value?: number | null): string {
  if (!value) return '-';
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return '-';
  return date.toLocaleString('zh-CN', { hour12: false });
}

export function formatDuration(startMs?: number | null, endMs?: number | null): string {
  if (!startMs) return '-';
  const end = endMs && endMs >= startMs ? endMs : Date.now();
  const sec = Math.max(0, Math.floor((end - startMs) / 1000));
  if (sec < 60) return `${sec}s`;
  const m = Math.floor(sec / 60);
  const s = sec % 60;
  if (m < 60) return `${m}m ${s}s`;
  const h = Math.floor(m / 60);
  const rm = m % 60;
  return `${h}h ${rm}m`;
}

export function formatBytes(bytes?: number | null): string {
  if (bytes == null || bytes < 0) return '-';
  if (bytes === 0) return '0 B';
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  let val = bytes;
  let idx = 0;
  while (val >= 1024 && idx < units.length - 1) {
    val /= 1024;
    idx += 1;
  }
  return `${val >= 10 || idx === 0 ? val.toFixed(0) : val.toFixed(1)} ${units[idx]}`;
}

export function formatNumber(value?: number | null): string {
  if (value == null) return '-';
  return value.toLocaleString('zh-CN');
}

export function shortDigest(digest?: string | null): string {
  const d = (digest || '').trim();
  if (!d) return '-';
  if (d.length <= 18) return d;
  return `${d.slice(0, 12)}…${d.slice(-6)}`;
}

export function formatUptime(sec?: number | null): string {
  if (sec == null) return '-';
  const d = Math.floor(sec / 86400);
  const h = Math.floor((sec % 86400) / 3600);
  const m = Math.floor((sec % 3600) / 60);
  const s = sec % 60;
  if (d > 0) return `${d}d ${h}h ${m}m`;
  if (h > 0) return `${h}h ${m}m ${s}s`;
  if (m > 0) return `${m}m ${s}s`;
  return `${s}s`;
}

export function isTerminalStatus(status?: string | null): boolean {
  const s = (status || '').toLowerCase();
  return s === 'succeeded' || s === 'failed' || s === 'cancelled' || s === 'skipped';
}

export function statusLabel(status?: string | null): string {
  switch ((status || '').toLowerCase()) {
    case 'pending': return '等待中';
    case 'dispatched': return '已派发';
    case 'queued': return '排队中';
    case 'running': return '运行中';
    case 'succeeded': return '成功';
    case 'failed': return '失败';
    case 'cancelled': return '已取消';
    case 'skipped': return '已跳过';
    case 'completed': return '已完成';
    case 'partial': return '部分失败';
    case 'ready': return 'READY';
    case 'warning': return 'WARNING';
    case 'error': return 'ERROR';
    default: return status || '-';
  }
}

export function roleLabel(role?: string | null): string {
  switch ((role || '').toLowerCase()) {
    case 'admin': return '管理员';
    case 'user': return '操作员';
    default: return '访客';
  }
}

export function calendarLabel(calendar?: string | null): string {
  switch ((calendar || '').toUpperCase()) {
    case 'WORK_DAY': return '工作日';
    case 'TRADE_DAY': return '交易日';
    default: return '自然日';
  }
}

export function triggerTypeLabel(triggerType?: string | null): string {
  switch ((triggerType || '').toLowerCase()) {
    case 'schedule': return '定时';
    case 'manual': return '手动';
    case 'fillback': return '补数';
    case 'rerun': return '重跑';
    default: return triggerType || '-';
  }
}

export function labelsToList(labels?: Record<string, string> | null): string[] {
  if (!labels) return [];
  return Object.entries(labels).map(([k, v]) => `${k}=${v}`);
}

export function parseLabelsList(items: string[]): Record<string, string> {
  const out: Record<string, string> = {};
  for (const item of items) {
    const trimmed = item.trim();
    const eq = trimmed.indexOf('=');
    if (eq <= 0) continue;
    const key = trimmed.slice(0, eq).trim();
    const val = trimmed.slice(eq + 1).trim();
    if (key) out[key] = val;
  }
  return out;
}

export interface WorkerLabelAnalysis<T> {
  availableLabels: string[];
  missingLabels: string[];
  matchedWorkers: T[];
}

export function analyzeWorkerLabels<T extends { labels?: Record<string, string> | null }>(
  workers: T[],
  selected: string[]
): WorkerLabelAnalysis<T> {
  const availableSet = new Set<string>();
  for (const w of workers) {
    for (const [k, v] of Object.entries(w.labels || {})) {
      const key = k.trim();
      if (key) availableSet.add(`${key}=${v}`);
    }
  }
  const availableLabels = Array.from(availableSet).sort();

  const entries = Object.entries(parseLabelsList(selected));
  const missingLabels = entries
    .map(([k, v]) => `${k}=${v}`)
    .filter(lbl => !availableSet.has(lbl))
    .sort();

  const matchedWorkers =
    entries.length === 0
      ? workers
      : workers.filter(w =>
          entries.every(
            ([k, v]) =>
              Boolean(w.labels) &&
              Object.prototype.hasOwnProperty.call(w.labels, k) &&
              String(w.labels![k]) === v
          )
        );

  return { availableLabels, missingLabels, matchedWorkers };
}

export function prettyJSON(value: unknown): string {
  if (value == null) return '{}';
  if (typeof value === 'string') return value;
  try {
    return JSON.stringify(value, null, 2);
  } catch {
    return String(value);
  }
}

export function resolveSafeRedirect(raw: string | null | undefined): string {
  if (!raw || !raw.startsWith('/') || raw.startsWith('//')) return '/';
  const pathname = raw.split(/[?#]/, 1)[0];
  if (pathname === '/login' || pathname === '/force-change-password') return '/';
  return raw;
}

export function resolveBizDate(
  status: { globalBizDate?: string; calendars?: Record<string, { businessDate?: string } | undefined> } | null | undefined,
  calendar?: string
): string {
  if (!status) return '';
  const key = (calendar || '').trim().toUpperCase() || 'NATURAL_DAY';
  return status.calendars?.[key]?.businessDate || status.globalBizDate || '';
}

export interface CalendarBizDateGroup {
  calendar: string;
  label: string;
  bizDate: string;
  count: number;
}

export function groupBizDatesByCalendar(
  targets: Array<{ calendar?: string }>,
  status: { globalBizDate?: string; calendars?: Record<string, { businessDate?: string } | undefined> } | null | undefined
): CalendarBizDateGroup[] {
  const order: string[] = [];
  const counts = new Map<string, number>();
  for (const t of targets) {
    const key = (t.calendar || '').trim().toUpperCase() || 'NATURAL_DAY';
    if (!counts.has(key)) {
      order.push(key);
      counts.set(key, 0);
    }
    counts.set(key, (counts.get(key) || 0) + 1);
  }
  return order.map(calendar => ({
    calendar,
    label: calendarLabel(calendar),
    bizDate: resolveBizDate(status, calendar),
    count: counts.get(calendar) || 0,
  }));
}
