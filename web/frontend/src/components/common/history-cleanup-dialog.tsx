import { useEffect, useMemo, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { Loader2, Trash2 } from 'lucide-react';
import { toast } from 'sonner';
import { CollectionPicker } from '@/components/common/collection-picker';
import { Alert } from '@/components/ui/alert';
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
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { NativeSelect } from '@/components/ui/native-select';
import { sortByName } from '@/lib/sort';
import { dataSourceService, failureService, taskService } from '@/services';
import type { CleanupResult } from '@/types';

const FAILURE_STAGES = [
  'PREPARE',
  'SOURCE_SCHEMA',
  'TARGET_SCHEMA',
  'PARTITION',
  'TEMPLATE',
  'EXECUTION',
  'QUEUE',
  'RECOVERY',
];

function defaultCutoffDate(daysAgo: number): string {
  const d = new Date();
  d.setDate(d.getDate() - daysAgo);
  const y = d.getFullYear();
  const m = String(d.getMonth() + 1).padStart(2, '0');
  const day = String(d.getDate()).padStart(2, '0');
  return `${y}-${m}-${day}`;
}

interface HistoryCleanupDialogProps {
  mode: 'logs' | 'failures';
  open: boolean;
  onOpenChange: (open: boolean) => void;
  onCleaned?: (result: CleanupResult) => void;
}

export function HistoryCleanupDialog({
  mode,
  open,
  onOpenChange,
  onCleaned,
}: HistoryCleanupDialogProps) {
  const isFailures = mode === 'failures';
  const [before, setBefore] = useState(() => defaultCutoffDate(isFailures ? 365 : 180));
  const [stage, setStage] = useState('');
  const [sourceId, setSourceId] = useState('');
  const [collectionId, setCollectionId] = useState('');
  const [preview, setPreview] = useState<CleanupResult | null>(null);
  const [submitting, setSubmitting] = useState(false);

  const { data: datasources = [] } = useQuery({
    queryKey: ['datasources'],
    queryFn: dataSourceService.listAll,
    enabled: open && isFailures,
    staleTime: 60_000,
  });
  const readerSources = useMemo(
    () => sortByName(datasources.filter(d => d.kind !== 'writer')),
    [datasources]
  );

  useEffect(() => {
    if (open) {
      setBefore(defaultCutoffDate(isFailures ? 365 : 180));
      setStage('');
      setSourceId('');
      setCollectionId('');
      setPreview(null);
    }
  }, [open, isFailures]);

  const clearPreview = () => setPreview(null);

  const runCleanup = async (dryRun: boolean) => {
    if (!before) {
      toast.warning('请选择清理截止日期');
      return;
    }
    setSubmitting(true);
    try {
      const result = isFailures
        ? await failureService.cleanup({
            before,
            stage: stage || undefined,
            sourceId: sourceId.trim() || undefined,
            collectionId: collectionId.trim() || undefined,
            dryRun,
          })
        : await taskService.cleanupLogs({ before, dryRun });

      if (dryRun) {
        setPreview(result);
        return;
      }
      toast.success(
        isFailures
          ? `已清理 ${result.deleted} 条失败事实记录`
          : `已清理 ${result.deleted} 条历史日志分片`
      );
      onCleaned?.(result);
      onOpenChange(false);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '清理失败');
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-lg">
        <DialogHeader>
          <DialogTitle>{isFailures ? '清理历史失败事实' : '清理历史执行日志'}</DialogTitle>
          <DialogDescription>
            {isFailures
              ? '按截止日期（业务时区 00:00）清理早于该日期的失败事实，原始日志与执行记录不受影响。'
              : '按截止日期（业务时区 00:00）清理早于该日期的原始日志分片，执行记录与失败事实不受影响。'}
          </DialogDescription>
        </DialogHeader>
        <DialogBody className="space-y-4">
          <div className="space-y-1.5">
            <Label htmlFor={`cleanup-before-${mode}`}>截止日期（不含当天）</Label>
            <Input
              id={`cleanup-before-${mode}`}
              type="date"
              value={before}
              onChange={e => {
                setBefore(e.target.value);
                clearPreview();
              }}
            />
          </div>

          {isFailures && (
            <div className="space-y-3">
              <div className="grid gap-3 sm:grid-cols-2">
                <div className="space-y-1.5">
                  <Label htmlFor="cleanup-stage">阶段（可选）</Label>
                  <NativeSelect
                    id="cleanup-stage"
                    value={stage}
                    onChange={e => {
                      setStage(e.target.value);
                      clearPreview();
                    }}
                  >
                    <option value="">全部阶段</option>
                    {FAILURE_STAGES.map(s => (
                      <option key={s} value={s}>{s}</option>
                    ))}
                  </NativeSelect>
                </div>
                <div className="space-y-1.5">
                  <Label htmlFor="cleanup-source">采集源（可选）</Label>
                  <NativeSelect
                    id="cleanup-source"
                    value={sourceId}
                    onChange={e => {
                      setSourceId(e.target.value);
                      setCollectionId('');
                      clearPreview();
                    }}
                  >
                    <option value="">全部采集源</option>
                    {readerSources.map(ds => (
                      <option key={ds.id} value={ds.id}>{ds.name}</option>
                    ))}
                  </NativeSelect>
                </div>
              </div>
              <div className="space-y-1.5">
                <Label>采集表（可选）</Label>
                <CollectionPicker
                  value={collectionId}
                  sourceId={sourceId || undefined}
                  onChange={next => {
                    setCollectionId(next);
                    clearPreview();
                  }}
                  placeholder="全部采集表"
                  allLabel="全部采集表"
                />
              </div>
            </div>
          )}

          {preview && (
            <Alert variant={preview.matched > 0 ? 'warning' : 'info'}>
              预览结果：{preview.before} 之前共匹配 <strong>{preview.matched}</strong> 条记录。
              {preview.matched > 0 ? '点击“确认清理”将永久删除这些记录（不可恢复）。' : '无需清理。'}
            </Alert>
          )}
        </DialogBody>
        <DialogFooter>
          <Button variant="outline" onClick={() => onOpenChange(false)} disabled={submitting}>
            取消
          </Button>
          <Button variant="secondary" onClick={() => void runCleanup(true)} disabled={submitting || !before}>
            {submitting ? <Loader2 className="animate-spin" /> : null}
            预览数量
          </Button>
          <Button
            variant="destructive"
            onClick={() => void runCleanup(false)}
            disabled={submitting || !preview || preview.matched === 0}
          >
            {submitting ? <Loader2 className="animate-spin" /> : <Trash2 />}
            确认清理
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
