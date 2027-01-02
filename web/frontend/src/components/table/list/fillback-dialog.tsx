import { useEffect, useMemo, useState } from 'react';
import { Link } from 'react-router-dom';
import { AlertCircle, CheckCircle2 } from 'lucide-react';
import { toast } from 'sonner';
import { Alert } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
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
import { taskService } from '@/services';
import type { FillbackDetail } from '@/types';

const MAX_RECOMMENDED_TASKS = 200;

interface FillbackDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  collectionIds: string[];
  defaultDate?: string;
  onSubmitted?: (detail: FillbackDetail) => void;
}

export function FillbackDialog({
  open,
  onOpenChange,
  collectionIds,
  defaultDate = '',
  onSubmitted,
}: FillbackDialogProps) {
  const [startDate, setStartDate] = useState(defaultDate);
  const [endDate, setEndDate] = useState(defaultDate);
  const [submitting, setSubmitting] = useState(false);
  const [result, setResult] = useState<FillbackDetail | null>(null);

  useEffect(() => {
    if (open) {
      setStartDate(defaultDate);
      setEndDate(defaultDate);
      setResult(null);
    }
  }, [open, defaultDate]);

  const dayCount = useMemo(() => {
    if (!startDate || !endDate) return 0;
    const s = Date.parse(`${startDate}T00:00:00Z`);
    const e = Date.parse(`${endDate}T00:00:00Z`);
    if (Number.isNaN(s) || Number.isNaN(e) || s > e) return 0;
    return Math.floor((e - s) / 86_400_000) + 1;
  }, [startDate, endDate]);

  const totalTasks = collectionIds.length * dayCount;
  const exceedsLimit = totalTasks > MAX_RECOMMENDED_TASKS;
  const canSubmit = collectionIds.length > 0 && dayCount > 0 && !exceedsLimit && !submitting;

  const handleSubmit = async () => {
    if (!canSubmit) return;
    setSubmitting(true);
    try {
      const res = await taskService.submitFillback({
        collectionIds,
        startDate,
        endDate,
      });
      setResult(res);
      onSubmitted?.(res);
      const queued = res.counts.total - res.counts.skipped;
      if (queued > 0) {
        toast.success(`补采批次 ${res.batch.id} 已提交（入队 ${queued} 个）`);
      } else {
        toast.warning('所有任务均被跳过，请查看详情');
      }
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '补采提交失败');
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-xl">
        <DialogHeader>
          <div className="flex items-center gap-2">
            <DialogTitle>补采数据</DialogTitle>
            <Badge variant="default">{collectionIds.length} 张表</Badge>
          </div>
        </DialogHeader>
        <DialogBody className="space-y-4">
          <Alert variant="info">
            对选中的采集表在指定日期范围内逐日重新采集，使用补数日期作为业务日期。已下线或无分区的表按后端策略跳过。
          </Alert>

          <div className="grid gap-4 sm:grid-cols-2">
            <div className="space-y-1.5 rounded-md border border-border bg-muted/20 p-3.5">
              <Label>开始日期（含）</Label>
              <Input
                type="date"
                value={startDate}
                max={endDate || undefined}
                disabled={Boolean(result)}
                onChange={e => setStartDate(e.target.value)}
              />
            </div>
            <div className="space-y-1.5 rounded-md border border-border bg-muted/20 p-3.5">
              <Label>结束日期（含）</Label>
              <Input
                type="date"
                value={endDate}
                min={startDate || undefined}
                disabled={Boolean(result)}
                onChange={e => setEndDate(e.target.value)}
              />
            </div>
          </div>

          <div className="flex items-center gap-2 rounded-md border border-border bg-muted/30 px-3 py-2 text-xs">
            {dayCount > 0 ? (
              <>
                {exceedsLimit ? (
                  <AlertCircle className="size-4 text-destructive" />
                ) : (
                  <CheckCircle2 className="size-4 text-success" />
                )}
                <span className={exceedsLimit ? 'font-medium text-destructive' : 'font-medium text-foreground'}>
                  共 {collectionIds.length} 张表 × {dayCount} 天 = {totalTasks} 个任务
                </span>
                {exceedsLimit && (
                  <span className="text-muted-foreground">（单次上限 {MAX_RECOMMENDED_TASKS}，请缩小范围）</span>
                )}
              </>
            ) : (
              <span className="text-muted-foreground">请选择有效的起止日期范围</span>
            )}
          </div>

          {result && (
            <div className="space-y-2.5 border-t border-border pt-3">
              <div className="flex flex-wrap items-center gap-2 text-xs">
                <Badge variant="success">入队 {result.counts.total - result.counts.skipped}</Badge>
                {result.counts.skipped > 0 && <Badge variant="warning">跳过 {result.counts.skipped}</Badge>}
                <Link
                  to="/tasks"
                  className="ml-auto text-primary hover:underline"
                  onClick={() => onOpenChange(false)}
                >
                  前往任务中心查看批次 {result.batch.id}
                </Link>
              </div>
              <div className="max-h-48 space-y-1.5 overflow-y-auto">
                {result.items.map(it => (
                  <div
                    key={it.id}
                    className={`flex items-center justify-between gap-2 rounded-md border px-2.5 py-1.5 text-xs ${
                      it.status === 'skipped' ? 'border-warning/40 bg-warning/5' : 'border-border bg-card'
                    }`}
                  >
                    <div className="min-w-0">
                      <div className="truncate font-medium">
                        {it.collectionName || it.collectionId} · <span className="font-mono">{it.bizDate}</span>
                      </div>
                      {it.skipReason && <div className="text-warning">{it.skipReason}</div>}
                    </div>
                    <Badge variant={it.status === 'skipped' ? 'warning' : 'success'}>
                      {it.status === 'skipped' ? '跳过' : '已入队'}
                    </Badge>
                  </div>
                ))}
              </div>
            </div>
          )}
        </DialogBody>
        <DialogFooter>
          {result ? (
            <Button onClick={() => onOpenChange(false)}>完成</Button>
          ) : (
            <>
              <Button variant="outline" onClick={() => onOpenChange(false)} disabled={submitting}>取消</Button>
              <Button disabled={!canSubmit} onClick={() => void handleSubmit()}>
                {submitting ? '提交中…' : '提交补采'}
              </Button>
            </>
          )}
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
