import { useEffect, useState } from 'react';
import { toast } from 'sonner';
import { Alert } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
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
import { collectionService } from '@/services';
import { COLLECTION_STATUS_OPTIONS } from './filter-fields';

interface BatchUpdateDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  collectionIds: string[];
  onUpdated: () => void;
}

export function BatchUpdateDialog({
  open,
  onOpenChange,
  collectionIds,
  onUpdated,
}: BatchUpdateDialogProps) {
  const [updateStatus, setUpdateStatus] = useState(true);
  const [status, setStatus] = useState('N');
  const [updateRetry, setUpdateRetry] = useState(true);
  const [retryCount, setRetryCount] = useState('3');
  const [submitting, setSubmitting] = useState(false);

  useEffect(() => {
    if (open) {
      setUpdateStatus(true);
      setStatus('N');
      setUpdateRetry(true);
      setRetryCount('3');
    }
  }, [open]);

  const parsedRetry = Number(retryCount);
  const retryValid = !updateRetry || (Number.isInteger(parsedRetry) && parsedRetry >= 0 && parsedRetry <= 99);
  const canSubmit = collectionIds.length > 0 && (updateStatus || updateRetry) && retryValid && !submitting;

  const handleSubmit = async () => {
    if (!canSubmit) return;
    setSubmitting(true);
    try {
      const payload: { collectionIds: string[]; status?: string; retryCount?: number } = {
        collectionIds,
      };
      if (updateStatus) payload.status = status;
      if (updateRetry) payload.retryCount = parsedRetry;
      const res = await collectionService.batchUpdateStatus(payload);
      toast.success(
        res.skipped > 0
          ? `已更新 ${res.updated} 条（跳过 ${res.skipped} 条）`
          : `批量更新成功 ${res.updated} 条记录`
      );
      onOpenChange(false);
      onUpdated();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '批量更新失败');
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-lg">
        <DialogHeader>
          <div className="flex items-center gap-2">
            <DialogTitle>批量修改采集表</DialogTitle>
            <Badge variant="default">{collectionIds.length} 条记录</Badge>
          </div>
        </DialogHeader>
        <DialogBody className="space-y-4">
          <Alert variant="info">
            勾选需要覆盖的字段，提交后会批量应用于选中的非退役采集表；设为「已停采 (X)」将暂停自动调度，设为其它状态会同步解除暂停。
          </Alert>

          <div className="grid gap-4 sm:grid-cols-2">
            <div className="space-y-2 rounded-md border border-border bg-muted/20 p-3.5">
              <label className="flex cursor-pointer items-center gap-2">
                <Checkbox checked={updateStatus} onCheckedChange={v => setUpdateStatus(v === true)} />
                <Label className="cursor-pointer">采集状态</Label>
              </label>
              <NativeSelect
                value={status}
                disabled={!updateStatus}
                onChange={e => setStatus(e.target.value)}
              >
                {COLLECTION_STATUS_OPTIONS.map(opt => (
                  <option key={opt.value} value={opt.value}>{opt.label}</option>
                ))}
              </NativeSelect>
            </div>

            <div className="space-y-2 rounded-md border border-border bg-muted/20 p-3.5">
              <label className="flex cursor-pointer items-center gap-2">
                <Checkbox checked={updateRetry} onCheckedChange={v => setUpdateRetry(v === true)} />
                <Label className="cursor-pointer">剩余运行次数</Label>
              </label>
              <Input
                type="number"
                min={0}
                max={99}
                step={1}
                disabled={!updateRetry}
                value={retryCount}
                onChange={e => setRetryCount(e.target.value)}
              />
              {!retryValid && <p className="text-xs text-destructive">请输入 0 ~ 99 的整数</p>}
            </div>
          </div>
        </DialogBody>
        <DialogFooter>
          <Button variant="outline" onClick={() => onOpenChange(false)} disabled={submitting}>取消</Button>
          <Button disabled={!canSubmit} onClick={() => void handleSubmit()}>
            {submitting ? '应用中…' : '应用修改'}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
