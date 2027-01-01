import { useEffect, useMemo, useState } from 'react';
import { Download, RefreshCw } from 'lucide-react';
import { toast } from 'sonner';
import { Alert } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { formatNumber, formatTimestamp } from '@/lib/format';
import { collectionService } from '@/services';
import type { Execution } from '@/types';

interface ResultTabProps {
  collectionId: string;
}

interface ResultRow {
  id: string;
  bizDate: string;
  startAt: string;
  endAt: string;
  takeSecs: number;
  byteSpeed: number;
  recSpeed: number;
  totalRecs: number;
  totalErrors: number;
  status: string;
}

export function ResultTab({ collectionId }: ResultTabProps) {
  const [rows, setRows] = useState<ResultRow[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');

  const load = async () => {
    if (!collectionId) return;
    setLoading(true);
    setError('');
    try {
      const executions = await collectionService.executions(collectionId, 50);
      const mapped: ResultRow[] = executions
        .filter(ex => ex.startedAt || ex.finishedAt)
        .slice(0, 15)
        .map((ex: Execution) => {
          const takeSecs = ex.startedAt && ex.finishedAt && ex.finishedAt >= ex.startedAt
            ? Math.floor((ex.finishedAt - ex.startedAt) / 1000)
            : 0;
          const byteSpeed = takeSecs > 0
            ? Math.round(ex.totalBytes / takeSecs)
            : Math.round((ex.mbPerSec || 0) * 1024 * 1024);
          return {
            id: ex.id,
            bizDate: ex.bizDate || '-',
            startAt: formatTimestamp(ex.startedAt),
            endAt: formatTimestamp(ex.finishedAt),
            takeSecs,
            byteSpeed,
            recSpeed: Math.round(ex.rowsPerSec || 0),
            totalRecs: ex.totalRows || 0,
            totalErrors: ex.failedRows || 0,
            status: ex.status,
          };
        });
      setRows(mapped);
    } catch (err) {
      setError(err instanceof Error ? err.message : '加载采集结果失败');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    void load();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [collectionId]);

  const summary = useMemo(() => {
    const latest = rows[0];
    return {
      latestBizDate: latest?.bizDate || '-',
      totalRecords: rows.reduce((sum, r) => sum + r.totalRecs, 0),
      totalErrors: rows.reduce((sum, r) => sum + r.totalErrors, 0),
      peakRecSpeed: rows.reduce((max, r) => Math.max(max, r.recSpeed), 0),
    };
  }, [rows]);

  const exportCsv = () => {
    if (!rows.length) return;
    const headers = ['业务日期', '任务开始时间', '任务结束时间', '运行耗时(秒)', '字节/秒', '行/秒', '总记录数', '错误记录数', '状态'];
    const escape = (v: unknown) => `"${String(v ?? '').replace(/"/g, '""')}"`;
    const lines = [
      headers.map(escape).join(','),
      ...rows.map(r =>
        [r.bizDate, r.startAt, r.endAt, r.takeSecs, r.byteSpeed, r.recSpeed, r.totalRecs, r.totalErrors, r.status]
          .map(escape)
          .join(',')
      ),
    ];
    const blob = new Blob([lines.join('\n')], { type: 'text/csv;charset=utf-8' });
    const url = URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = url;
    link.download = `collection-result-${collectionId}.csv`;
    document.body.appendChild(link);
    link.click();
    document.body.removeChild(link);
    URL.revokeObjectURL(url);
    toast.success('采集结果已导出');
  };

  return (
    <div className="space-y-3">
      <div className="grid grid-cols-2 gap-3 lg:grid-cols-4">
        {[
          { label: '最近业务日期', value: summary.latestBizDate },
          { label: '累计记录数', value: formatNumber(summary.totalRecords) },
          { label: '累计错误数', value: formatNumber(summary.totalErrors), danger: summary.totalErrors > 0 },
          { label: '峰值行速', value: `${formatNumber(summary.peakRecSpeed)} 行/秒` },
        ].map(card => (
          <Card key={card.label}>
            <CardContent className="space-y-1 py-3">
              <div className="text-[11px] uppercase tracking-wide text-muted-foreground">{card.label}</div>
              <div className={`text-lg font-semibold ${card.danger ? 'text-destructive' : ''}`}>{card.value}</div>
            </CardContent>
          </Card>
        ))}
      </div>

      {error && <Alert variant="destructive">{error}</Alert>}

      <Card>
        <CardHeader className="flex-row flex-wrap items-center justify-between gap-2 border-b border-border py-3">
          <div className="flex items-center gap-2">
            <CardTitle className="text-sm">结果明细表</CardTitle>
            <span className="text-xs text-muted-foreground">最近 15 次执行统计</span>
          </div>
          <div className="flex items-center gap-2">
            <Button variant="ghost" size="sm" onClick={() => void load()} disabled={loading}>
              <RefreshCw className={loading ? 'animate-spin' : ''} />刷新
            </Button>
            <Button variant="outline" size="sm" onClick={exportCsv} disabled={!rows.length}>
              <Download />导出 CSV
            </Button>
          </div>
        </CardHeader>
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>业务日期</TableHead>
              <TableHead>任务开始时间</TableHead>
              <TableHead>任务结束时间</TableHead>
              <TableHead>运行耗时</TableHead>
              <TableHead>字节/秒</TableHead>
              <TableHead>行/秒</TableHead>
              <TableHead>总记录数</TableHead>
              <TableHead>错误记录数</TableHead>
              <TableHead>状态</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {rows.length === 0 ? (
              <TableRow>
                <TableCell colSpan={9} className="h-24 text-center text-muted-foreground">
                  {loading ? '正在加载统计结果…' : '暂无采集结果'}
                </TableCell>
              </TableRow>
            ) : (
              rows.map(r => (
                <TableRow key={r.id}>
                  <TableCell className="font-mono text-xs font-medium">{r.bizDate}</TableCell>
                  <TableCell className="text-xs text-muted-foreground">{r.startAt}</TableCell>
                  <TableCell className="text-xs text-muted-foreground">{r.endAt}</TableCell>
                  <TableCell>
                    <Badge>{r.takeSecs}s</Badge>
                  </TableCell>
                  <TableCell className="font-mono text-xs">{formatNumber(r.byteSpeed)}</TableCell>
                  <TableCell className="font-mono text-xs">{formatNumber(r.recSpeed)}</TableCell>
                  <TableCell className="font-mono text-xs font-medium">{formatNumber(r.totalRecs)}</TableCell>
                  <TableCell>
                    <Badge variant={r.totalErrors > 0 ? 'destructive' : 'success'}>{formatNumber(r.totalErrors)}</Badge>
                  </TableCell>
                  <TableCell className="text-xs">{r.status}</TableCell>
                </TableRow>
              ))
            )}
          </TableBody>
        </Table>
      </Card>
    </div>
  );
}
