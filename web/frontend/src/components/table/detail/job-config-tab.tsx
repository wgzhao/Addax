import { useCallback, useEffect, useState } from 'react';
import { Copy, RefreshCw } from 'lucide-react';
import { toast } from 'sonner';
import { Link } from 'react-router-dom';
import { Alert } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { prettyJSON } from '@/lib/format';
import { collectionService } from '@/services';
import type { AddaxJobViewResponse } from '@/types';

interface JobConfigTabProps {
  collectionId: string;
  retiredAt?: number;
}

export function JobConfigTab({ collectionId, retiredAt }: JobConfigTabProps) {
  const [view, setView] = useState<AddaxJobViewResponse | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');

  const load = useCallback(async () => {
    if (!collectionId) return;
    setLoading(true);
    setError('');
    try {
      setView(await collectionService.addaxJob(collectionId));
    } catch (err) {
      setError(err instanceof Error ? err.message : '获取任务配置失败');
      setView(null);
    } finally {
      setLoading(false);
    }
  }, [collectionId]);

  useEffect(() => {
    void load();
  }, [load]);

  const jobText = view ? prettyJSON(view.job) : '';
  const isSnapshot = view?.kind === 'snapshot';

  const copy = async () => {
    if (!jobText) return;
    try {
      await navigator.clipboard.writeText(jobText);
      toast.success('任务配置已复制到剪贴板');
    } catch {
      toast.error('复制失败，请手动复制');
    }
  };

  return (
    <Card>
      <CardHeader className="flex-row flex-wrap items-start justify-between gap-3 border-b border-border py-3">
        <div className="space-y-1">
          <div className="flex flex-wrap items-center gap-2">
            <CardTitle className="text-sm">
              {isSnapshot ? '最近执行快照（不可直接执行）' : '采集任务配置（模板）'}
            </CardTitle>
            {view && (
              <Badge variant={isSnapshot ? 'secondary' : 'info'}>
                {isSnapshot ? '执行快照 · 已脱敏' : '任务模板 · 已脱敏'}
              </Badge>
            )}
            <Badge variant="outline">只读</Badge>
            {retiredAt ? <Badge variant="secondary">已退役</Badge> : null}
          </div>
          <p className="text-xs text-muted-foreground">
            {isSnapshot
              ? '最近一次执行的不可变脱敏快照，敏感字段已替换为 [REDACTED]，不可直接执行，仅供排障与审计。'
              : '该表暂无执行快照，展示按当前配置渲染的脱敏模板；敏感字段已替换为 [REDACTED]，手工执行前请替换为实际凭据。'}
          </p>
        </div>
        <div className="flex items-center gap-2">
          <Button variant="ghost" size="sm" onClick={() => void load()} disabled={loading}>
            <RefreshCw className={loading ? 'animate-spin' : ''} />刷新
          </Button>
          <Button variant="outline" size="sm" onClick={() => void copy()} disabled={!jobText}>
            <Copy />复制
          </Button>
        </div>
      </CardHeader>
      <CardContent className="space-y-3 pt-4">
        <Alert>
          密码等敏感信息不会出现在任何页面或复制内容中；如需手工执行，请复制任务配置后替换脱敏值为实际凭据。
        </Alert>
        {isSnapshot && view?.executionId && (
          <div className="text-xs text-muted-foreground">
            快照来源执行：
            <Link className="font-mono text-primary hover:underline" to={`/logs?executionId=${encodeURIComponent(view.executionId)}`}>
              {view.executionId}
            </Link>
          </div>
        )}
        {loading && !view ? (
          <div className="py-10 text-center text-sm text-muted-foreground">正在加载任务配置…</div>
        ) : error ? (
          <Alert variant="destructive">任务配置加载失败：{error}</Alert>
        ) : jobText ? (
          <pre className="max-h-[520px] overflow-auto rounded-md border border-border bg-muted p-3 font-mono text-xs">{jobText}</pre>
        ) : (
          <div className="py-10 text-center text-sm text-muted-foreground">暂无配置内容</div>
        )}
      </CardContent>
    </Card>
  );
}
