import { useState } from 'react';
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
import { collectionService } from '@/services';
import type { BatchSchemaRefreshResponse } from '@/types';

interface SchemaUpdateAllDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  onCompleted: () => void;
}

export function SchemaUpdateAllDialog({
  open,
  onOpenChange,
  onCompleted,
}: SchemaUpdateAllDialogProps) {
  const [loading, setLoading] = useState(false);
  const [result, setResult] = useState<BatchSchemaRefreshResponse | null>(null);

  const handleClose = (val: boolean) => {
    if (!val && !loading) {
      setResult(null);
      onOpenChange(false);
    }
  };

  const handleConfirm = async () => {
    setLoading(true);
    try {
      const res = await collectionService.batchRefreshSchema({ mode: 'all' });
      setResult(res);
      if (res.failed > 0) {
        toast.warning(`强制更新完成：成功 ${res.refreshed}，变更 ${res.changed}，失败 ${res.failed}`);
      } else {
        toast.success(`强制更新完成：共刷新 ${res.refreshed} 张表，检测到 ${res.changed} 张表变更`);
      }
      onCompleted();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '强制更新全部表信息失败');
    } finally {
      setLoading(false);
    }
  };

  return (
    <Dialog open={open} onOpenChange={handleClose}>
      <DialogContent className="max-w-lg">
        <DialogHeader>
          <DialogTitle>请确认：强制更新全部表信息</DialogTitle>
        </DialogHeader>
        <DialogBody className="space-y-3">
          {!result ? (
            <Alert variant="warning">
              该操作会对所有有效（未下线）采集表重新探测源表结构并刷新字段映射，可能耗时较长并产生结构变更记录。请确认需要执行此操作。
            </Alert>
          ) : (
            <div className="space-y-2.5">
              <div className="flex flex-wrap items-center gap-2 text-xs">
                <Badge variant="secondary">总数 {result.total}</Badge>
                <Badge variant="success">成功 {result.refreshed}</Badge>
                {result.changed > 0 && <Badge variant="warning">有变更 {result.changed}</Badge>}
                {result.failed > 0 && <Badge variant="destructive">失败 {result.failed}</Badge>}
                {result.skipped > 0 && <Badge variant="outline">跳过 {result.skipped}</Badge>}
              </div>
              {result.items.some(i => i.status === 'failed' || i.status === 'changed') && (
                <div className="max-h-52 space-y-1.5 overflow-y-auto">
                  {result.items
                    .filter(i => i.status === 'failed' || i.status === 'changed')
                    .map(it => (
                      <div key={it.collectionId} className="flex items-center justify-between gap-2 rounded-md border border-border px-2.5 py-1.5 text-xs">
                        <div className="min-w-0">
                          <div className="truncate font-medium">{it.name || it.collectionId}</div>
                          {it.error && <div className="truncate text-destructive" title={it.error}>{it.error}</div>}
                        </div>
                        <Badge variant={it.status === 'failed' ? 'destructive' : 'warning'}>
                          {it.status === 'failed' ? '失败' : `变更 ${it.changes || 0}`}
                        </Badge>
                      </div>
                    ))}
                </div>
              )}
            </div>
          )}
        </DialogBody>
        <DialogFooter>
          {result ? (
            <Button onClick={() => handleClose(false)}>关闭</Button>
          ) : (
            <>
              <Button variant="outline" disabled={loading} onClick={() => handleClose(false)}>取消</Button>
              <Button variant="destructive" disabled={loading} onClick={() => void handleConfirm()}>
                {loading ? '更新中…' : '确认并执行'}
              </Button>
            </>
          )}
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
