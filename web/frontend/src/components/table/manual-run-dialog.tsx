import { CalendarSync } from 'lucide-react';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogBody,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { groupBizDatesByCalendar } from '@/lib/format';
import type { Collection, DayCutStatus } from '@/types';

interface ManualRunDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  targets: Collection[];
  dayCutStatus?: DayCutStatus | null;
  getSourceCalendar?: (sourceId: string) => string | undefined;
  running: boolean;
  onConfirm: () => void;
  onSwitchToFillback?: () => void;
}

export function ManualRunDialog({
  open,
  onOpenChange,
  targets,
  dayCutStatus,
  getSourceCalendar,
  running,
  onConfirm,
  onSwitchToFillback,
}: ManualRunDialogProps) {
  const isBatch = targets.length > 1;
  const groups = groupBizDatesByCalendar(
    targets.map(t => ({ calendar: t.calendar || getSourceCalendar?.(t.sourceId) })),
    dayCutStatus
  );

  return (
    <Dialog open={open} onOpenChange={val => !val && onOpenChange(false)}>
      <DialogContent className="max-w-md">
        <DialogHeader>
          <DialogTitle>
            {isBatch ? `批量采集 (${targets.length} 张表)` : '手动运行采集表'}
          </DialogTitle>
        </DialogHeader>
        <DialogBody className="space-y-3">
          {targets.length === 1 ? (
            <div className="text-sm">
              目标表：<span className="font-mono font-medium">{targets[0].name}</span>
            </div>
          ) : (
            <div className="text-sm text-muted-foreground">
              将为选中的 <span className="font-semibold text-foreground">{targets.length}</span> 张采集表提交当前业务日期的手动采集任务。
            </div>
          )}

          <div className="space-y-1.5 rounded-md border border-border bg-muted/30 px-3 py-2.5 text-sm">
            <div className="text-xs text-muted-foreground">
              将由后端按各表所属日历的当前业务日期执行：
            </div>
            {groups.length > 0 ? (
              <div className="space-y-1">
                {groups.map(g => (
                  <div key={g.calendar} className="flex items-center justify-between gap-2 text-xs">
                    <span className="text-muted-foreground">
                      {g.label}
                      {isBatch ? `（${g.count} 张）` : ''}
                    </span>
                    <span className="font-mono font-medium text-foreground">
                      {g.bizDate || '提交时解析'}
                    </span>
                  </div>
                ))}
              </div>
            ) : (
              <div className="text-xs font-medium text-foreground">提交时按当前业务日期自动解析</div>
            )}
          </div>

          {onSwitchToFillback && (
            <div className="flex items-center justify-between gap-2 rounded-md border border-dashed border-border px-3 py-2 text-xs text-muted-foreground">
              <span>需要采集历史或其他指定日期？</span>
              <Button
                type="button"
                variant="link"
                size="sm"
                className="h-auto gap-1 p-0 text-xs"
                disabled={running}
                onClick={onSwitchToFillback}
              >
                <CalendarSync className="size-3.5" />
                改用补采数据
              </Button>
            </div>
          )}
        </DialogBody>
        <DialogFooter>
          <Button variant="outline" onClick={() => onOpenChange(false)} disabled={running}>
            取消
          </Button>
          <Button disabled={running || targets.length === 0} onClick={onConfirm}>
            {running ? '提交中…' : '立即执行'}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
