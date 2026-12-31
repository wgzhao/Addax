import { useEffect, useState } from 'react';
import { Copy, FileJson, Loader2, ShieldCheck } from 'lucide-react';
import { toast } from 'sonner';
import { Alert } from '@/components/ui/alert';
import { Button } from '@/components/ui/button';
import { Dialog, DialogBody, DialogContent, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog';
import { prettyJSON } from '@/lib/format';
import { collectionService, taskService } from '@/services';
import type { ExecutionJobSnapshotResponse } from '@/types';

interface ExecutionJobDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  executionId: string;
  collectionId?: string;
}

export function ExecutionJobDialog({ open, onOpenChange, executionId, collectionId }: ExecutionJobDialogProps) {
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');
  const [data, setData] = useState<ExecutionJobSnapshotResponse | null>(null);

  useEffect(() => {
    if (!open || !executionId) {
      return;
    }
    let cancelled = false;
    setLoading(true);
    setError('');
    setData(null);
    const req = collectionId
      ? collectionService.executionJob(collectionId, executionId)
      : taskService.executionJob(executionId);
    req
      .then(res => {
        if (!cancelled) setData(res);
      })
      .catch(err => {
        if (!cancelled) {
          setError(`加载任务 JSON 失败：${err instanceof Error ? err.message : String(err)}`);
        }
      })
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [open, executionId, collectionId]);

  const formatted = data ? prettyJSON(data.jobSnapshot) : '';

  const copyJob = async () => {
    if (!formatted) return;
    try {
      await navigator.clipboard.writeText(formatted);
      toast.success('任务 JSON 已复制');
    } catch {
      toast.error('复制失败，请手动复制');
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-4xl">
        <DialogHeader>
          <DialogTitle className="flex items-center gap-2">
            <FileJson className="h-5 w-5 text-primary" />
            <span>执行 {executionId} 的任务 JSON</span>
          </DialogTitle>
          <p className="text-xs text-muted-foreground">该次采集实际提交给 Addax 的作业内容，只读。</p>
        </DialogHeader>
        <DialogBody className="space-y-3">
          <Alert variant="info" className="flex items-start gap-2 text-xs">
            <ShieldCheck className="mt-0.5 h-4 w-4 shrink-0" />
            <span>
              密码不会出现在任何页面、复制内容和执行快照中；如需手工执行，请复制任务配置，把占位符替换为实际密码后使用。
            </span>
          </Alert>
          {data && (data.bizDate || data.jobDigest) && (
            <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-xs text-muted-foreground">
              {data.bizDate && (
                <span>
                  业务日期：<span className="font-mono text-foreground">{data.bizDate}</span>
                </span>
              )}
              {data.jobDigest && (
                <span className="break-all">
                  摘要：<span className="font-mono text-foreground">{data.jobDigest}</span>
                </span>
              )}
            </div>
          )}
          {loading ? (
            <div className="flex items-center justify-center py-10 text-muted-foreground">
              <Loader2 className="mr-2 h-5 w-5 animate-spin" />
              正在加载任务快照…
            </div>
          ) : error ? (
            <Alert variant="destructive">{error}</Alert>
          ) : formatted ? (
            <pre className="max-h-[60vh] overflow-auto rounded-md border border-border bg-muted p-3 font-mono text-xs leading-relaxed">
              {formatted}
            </pre>
          ) : null}
        </DialogBody>
        <DialogFooter className="items-center sm:justify-between">
          <span className="text-xs text-muted-foreground">只读快照，内容不可修改</span>
          <div className="flex items-center gap-2">
            <Button size="sm" variant="outline" disabled={!formatted || loading} onClick={() => void copyJob()}>
              <Copy className="h-4 w-4" />复制
            </Button>
            <Button size="sm" variant="ghost" onClick={() => onOpenChange(false)}>关闭</Button>
          </div>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
