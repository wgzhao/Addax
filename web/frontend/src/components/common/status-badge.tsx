import { Badge } from '@/components/ui/badge';
import { statusLabel } from '@/lib/format';
import type { Collection } from '@/types';

export function StatusBadge({ status, label }: { status?: string | null; label?: string }) {
  const s = (status || '').toLowerCase();
  const variant =
    s === 'succeeded' || s === 'ready' || s === 'ok' || s === 'active' || s === 'completed'
      ? 'success'
      : s === 'running' || s === 'dispatched' || s === 'queued'
        ? 'info'
        : s === 'pending' || s === 'warning' || s === 'paused' || s === 'partial'
          ? 'warning'
          : s === 'failed' || s === 'error'
            ? 'destructive'
            : 'secondary';
  return <Badge variant={variant}>{label || statusLabel(status)}</Badge>;
}

const COLLECTION_STATUS_META: Record<string, { label: string; variant: 'success' | 'info' | 'warning' | 'destructive' | 'secondary' | 'outline' }> = {
  N: { label: '待采集', variant: 'outline' },
  W: { label: '等待采集', variant: 'info' },
  R: { label: '采集中', variant: 'info' },
  Y: { label: '已采集', variant: 'success' },
  E: { label: '采集失败', variant: 'destructive' },
  U: { label: '待更新结构', variant: 'warning' },
  X: { label: '已停采', variant: 'warning' },
};

export function CollectionStatusBadge({ collection }: { collection: Pick<Collection, 'retiredAt' | 'paused' | 'sourceEnabled' | 'targetId' | 'targetEnabled' | 'collectionStatus' | 'retryCount' | 'maxRetries'> }) {
  if (collection.retiredAt) return <Badge variant="secondary">已下线</Badge>;
  if (collection.paused) return <Badge variant="warning">已停采</Badge>;
  if (!collection.sourceEnabled || (collection.targetId && !collection.targetEnabled)) {
    return <Badge variant="warning">端点停用</Badge>;
  }
  const code = (collection.collectionStatus || 'N').toUpperCase();
  const meta = COLLECTION_STATUS_META[code] || { label: code, variant: 'secondary' as const };
  const showRetry = code === 'E' && typeof collection.retryCount === 'number' && collection.retryCount >= 0;
  return (
    <Badge variant={meta.variant} title={code}>
      {meta.label}
      {showRetry ? `（余 ${collection.retryCount} 次）` : ''}
    </Badge>
  );
}
