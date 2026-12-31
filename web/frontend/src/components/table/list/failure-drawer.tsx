import { Link } from 'react-router-dom';
import { useQuery } from '@tanstack/react-query';
import { FileText, Loader2 } from 'lucide-react';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogBody,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { formatTimestamp } from '@/lib/format';
import { failureService } from '@/services';

const STAGE_LABELS: Record<string, string> = {
  EXECUTION: '采集执行',
  SOURCE_SCHEMA: '源表结构刷新',
  TARGET_SCHEMA: '目标建表 / DDL',
  PARTITION: '分区处理',
  TEMPLATE: '任务模板渲染',
  PREPARE: '任务准备',
  QUEUE: '调度排队',
  RECOVERY: '恢复处理',
};

interface FailureDrawerProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  collectionId: string | null;
  collectionLabel?: string;
  fallbackExecutionId?: string;
}

export function FailureDrawer({
  open,
  onOpenChange,
  collectionId,
  collectionLabel,
  fallbackExecutionId,
}: FailureDrawerProps) {
  const { data: failures = [], isFetching } = useQuery({
    queryKey: ['collection-failures', collectionId],
    queryFn: () => failureService.list({ collectionId: collectionId || undefined, limit: 20 }),
    enabled: open && Boolean(collectionId),
  });

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-2xl">
        <DialogHeader>
          <DialogTitle>失败原因与日志</DialogTitle>
          <DialogDescription>
            {collectionLabel || collectionId || '-'}（覆盖采集执行、源表结构刷新与目标建表/DDL 阶段，最近 20 条）
          </DialogDescription>
        </DialogHeader>
        <DialogBody>
          {isFetching ? (
            <div className="flex h-32 items-center justify-center gap-2 text-sm text-muted-foreground">
              <Loader2 className="size-4 animate-spin" />
              正在加载失败记录…
            </div>
          ) : failures.length === 0 ? (
            <div className="flex h-32 flex-col items-center justify-center gap-3 text-sm text-muted-foreground">
              <span>暂无失败事实记录</span>
              {fallbackExecutionId && (
                <Button variant="outline" size="sm" asChild>
                  <Link
                    to={`/logs?executionId=${encodeURIComponent(fallbackExecutionId)}`}
                    onClick={() => onOpenChange(false)}
                  >
                    <FileText className="size-3.5" />
                    查看最近执行日志
                  </Link>
                </Button>
              )}
            </div>
          ) : (
            <div className="space-y-2.5">
              {failures.map(f => (
                <div key={f.id} className="space-y-1.5 rounded-md border border-border bg-muted/20 p-3 text-xs">
                  <div className="flex flex-wrap items-center gap-1.5">
                    <Badge variant="outline" className="text-[11px]" title={f.stage}>
                      {STAGE_LABELS[f.stage] || f.stage}
                    </Badge>
                    <Badge variant="destructive" className="font-mono text-[11px]">{f.category}</Badge>
                    {f.bizDate && <span className="font-mono text-muted-foreground">业务日 {f.bizDate}</span>}
                    <span className="ml-auto font-mono text-muted-foreground tabular-nums">
                      {formatTimestamp(f.createdAt)}
                    </span>
                  </div>
                  <div className="text-sm text-foreground">{f.summary}</div>
                  {f.detail && (
                    <pre className="max-h-40 overflow-auto rounded-sm border border-border bg-card p-2 font-mono text-[11px] text-muted-foreground whitespace-pre-wrap">
                      {f.detail}
                    </pre>
                  )}
                  <div className="flex items-center justify-between pt-0.5 text-[11px] text-muted-foreground">
                    <span className="font-mono truncate" title={f.fingerprint}>指纹: {f.fingerprint}</span>
                    {(f.logRef || f.executionId) && (
                      <Link
                        to={`/logs?executionId=${encodeURIComponent(f.logRef || f.executionId || '')}`}
                        className="inline-flex shrink-0 items-center gap-1 text-primary hover:underline"
                        onClick={() => onOpenChange(false)}
                      >
                        <FileText className="size-3" />
                        查看采集日志
                      </Link>
                    )}
                  </div>
                </div>
              ))}
            </div>
          )}
        </DialogBody>
        <DialogFooter>
          <Button variant="outline" asChild>
            <Link to="/failures" onClick={() => onOpenChange(false)}>前往错误中心</Link>
          </Button>
          <Button onClick={() => onOpenChange(false)}>关闭</Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
