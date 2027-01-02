import { describe, expect, it } from 'vitest';
import {
  analyzeWorkerLabels,
  calendarLabel,
  formatBytes,
  formatDuration,
  formatNumber,
  formatTimestamp,
  formatUptime,
  groupBizDatesByCalendar,
  isTerminalStatus,
  labelsToList,
  parseLabelsList,
  prettyJSON,
  resolveBizDate,
  resolveSafeRedirect,
  roleLabel,
  shortDigest,
  statusLabel,
  triggerTypeLabel,
} from '@/lib/format';

describe('format helpers', () => {
  it('handles empty and invalid timestamps', () => {
    expect(formatTimestamp(undefined)).toBe('-');
    expect(formatTimestamp(0)).toBe('-');
    expect(formatTimestamp(Number.NaN)).toBe('-');
    expect(formatTimestamp(Date.UTC(2026, 0, 2, 3, 4, 5))).toContain('2026');
  });

  it('formats durations across seconds, minutes and hours', () => {
    expect(formatDuration(undefined, 1000)).toBe('-');
    expect(formatDuration(1000, 45000)).toBe('44s');
    expect(formatDuration(0, 1000)).toBe('-');
    expect(formatDuration(1000, 126000)).toBe('2m 5s');
    expect(formatDuration(1000, 1000 + 3660 * 1000)).toBe('1h 1m');
  });

  it('formats bytes with unit scaling and precision rules', () => {
    expect(formatBytes(null)).toBe('-');
    expect(formatBytes(-1)).toBe('-');
    expect(formatBytes(0)).toBe('0 B');
    expect(formatBytes(512)).toBe('512 B');
    expect(formatBytes(1536)).toBe('1.5 KB');
    expect(formatBytes(10 * 1024 * 1024)).toBe('10 MB');
  });

  it('formats numbers, digests and uptimes', () => {
    expect(formatNumber(null)).toBe('-');
    expect(formatNumber(12345)).toBe('12,345');
    expect(shortDigest('')).toBe('-');
    expect(shortDigest('abcdef')).toBe('abcdef');
    expect(shortDigest('123456789012345678901234')).toBe('123456789012…901234');
    expect(formatUptime(null)).toBe('-');
    expect(formatUptime(42)).toBe('42s');
    expect(formatUptime(3665)).toBe('1h 1m 5s');
    expect(formatUptime(90061)).toBe('1d 1h 1m');
  });
});

describe('status, label and JSON helpers', () => {
  it('recognizes terminal statuses and maps labels', () => {
    expect(isTerminalStatus('succeeded')).toBe(true);
    expect(isTerminalStatus('FAILED')).toBe(true);
    expect(isTerminalStatus('cancelled')).toBe(true);
    expect(isTerminalStatus('skipped')).toBe(true);
    expect(isTerminalStatus('running')).toBe(false);
    expect(isTerminalStatus('pending')).toBe(false);
    expect(statusLabel('pending')).toBe('等待中');
    expect(statusLabel('custom_state')).toBe('custom_state');
    expect(roleLabel('admin')).toBe('管理员');
    expect(roleLabel('user')).toBe('操作员');
    expect(roleLabel('guest')).toBe('访客');
    expect(calendarLabel('TRADE_DAY')).toBe('交易日');
    expect(calendarLabel('WORK_DAY')).toBe('工作日');
    expect(calendarLabel('')).toBe('自然日');
    expect(triggerTypeLabel('schedule')).toBe('定时');
    expect(triggerTypeLabel('MANUAL')).toBe('手动');
    expect(triggerTypeLabel('fillback')).toBe('补数');
    expect(triggerTypeLabel('rerun')).toBe('重跑');
    expect(triggerTypeLabel('custom')).toBe('custom');
    expect(triggerTypeLabel('')).toBe('-');
  });

  it('round-trips worker labels and ignores malformed entries', () => {
    const parsed = parseLabelsList(['zone=az1', 'tier = fast=1', 'invalid', '=novalue', '   ']);
    expect(parsed).toEqual({ zone: 'az1', tier: 'fast=1' });
    expect(labelsToList(parsed)).toEqual(['zone=az1', 'tier=fast=1']);
    expect(labelsToList(null)).toEqual([]);
  });

  it('analyzes online, missing, and unsatisfiable worker label selections', () => {
    const workers: Array<{ id: string; labels: Record<string, string> }> = [
      { id: 'w1', labels: { zone: 'b', env: 'prod' } },
      { id: 'w2', labels: { zone: 'c', flag: '' } },
    ];
    const missing = analyzeWorkerLabels(workers, ['zone=a', 'env=prod']);
    expect(missing.availableLabels).toEqual(['env=prod', 'flag=', 'zone=b', 'zone=c']);
    expect(missing.missingLabels).toEqual(['zone=a']);
    expect(missing.matchedWorkers).toEqual([]);

    const conflict = analyzeWorkerLabels(workers, ['zone=b', 'flag=']);
    expect(conflict.missingLabels).toEqual([]);
    expect(conflict.matchedWorkers).toEqual([]);

    const matched = analyzeWorkerLabels(workers, ['zone=c', 'flag=']);
    expect(matched.missingLabels).toEqual([]);
    expect(matched.matchedWorkers.map(w => w.id)).toEqual(['w2']);

    const protoSafe = analyzeWorkerLabels(workers, ['toString=']);
    expect(protoSafe.missingLabels).toEqual(['toString=']);
    expect(protoSafe.matchedWorkers).toEqual([]);

    const unrestricted = analyzeWorkerLabels(workers, []);
    expect(unrestricted.missingLabels).toEqual([]);
    expect(unrestricted.matchedWorkers).toHaveLength(2);
  });

  it('pretty-prints JSON safely including circular objects', () => {
    expect(prettyJSON(null)).toBe('{}');
    expect(prettyJSON('raw')).toBe('raw');
    expect(prettyJSON({ a: 1 })).toBe('{\n  "a": 1\n}');
    const circular: Record<string, unknown> = {};
    circular.self = circular;
    expect(prettyJSON(circular)).toBe('[object Object]');
  });
});

describe('redirect and business date guards', () => {
  it('rejects open redirects and auth loops', () => {
    expect(resolveSafeRedirect('/table?page=2')).toBe('/table?page=2');
    expect(resolveSafeRedirect('https://evil.example')).toBe('/');
    expect(resolveSafeRedirect('//evil.example/path')).toBe('/');
    expect(resolveSafeRedirect('/login?redirect=/x')).toBe('/');
    expect(resolveSafeRedirect('/force-change-password')).toBe('/');
    expect(resolveSafeRedirect(null)).toBe('/');
  });

  it('resolves calendar business date with fallback to globalBizDate', () => {
    const status = {
      globalBizDate: '2026-12-31',
      calendars: {
        NATURAL_DAY: { businessDate: '2027-01-01' },
        TRADE_DAY: { businessDate: '2026-12-30' },
      },
    };
    expect(resolveBizDate(status)).toBe('2027-01-01');
    expect(resolveBizDate(status, 'trade_day')).toBe('2026-12-30');
    expect(resolveBizDate(status, 'WORK_DAY')).toBe('2026-12-31');
    expect(resolveBizDate(null)).toBe('');
  });

  it('groups batch targets by calendar and resolves each business date independently', () => {
    const status = {
      globalBizDate: '2026-12-31',
      calendars: {
        NATURAL_DAY: { businessDate: '2027-01-01' },
        TRADE_DAY: { businessDate: '2026-12-30' },
      },
    };
    expect(
      groupBizDatesByCalendar(
        [{ calendar: 'natural_day' }, { calendar: '' }, { calendar: 'TRADE_DAY' }, { calendar: 'WORK_DAY' }],
        status
      )
    ).toEqual([
      { calendar: 'NATURAL_DAY', label: '自然日', bizDate: '2027-01-01', count: 2 },
      { calendar: 'TRADE_DAY', label: '交易日', bizDate: '2026-12-30', count: 1 },
      { calendar: 'WORK_DAY', label: '工作日', bizDate: '2026-12-31', count: 1 },
    ]);
    expect(groupBizDatesByCalendar([{ calendar: 'TRADE_DAY' }], null)).toEqual([
      { calendar: 'TRADE_DAY', label: '交易日', bizDate: '', count: 1 },
    ]);
  });
});
