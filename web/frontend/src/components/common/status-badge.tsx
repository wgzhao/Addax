import { Badge } from '@/components/ui/badge';
import { statusLabel } from '@/lib/format';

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
