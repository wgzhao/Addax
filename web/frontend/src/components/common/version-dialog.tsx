import { ExternalLink } from 'lucide-react';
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

const RELEASES_URL = 'https://github.com/wgzhao/Addax/releases';
const REPO_URL = 'https://github.com/wgzhao/Addax';
const FEEDBACK_URL = 'https://github.com/wgzhao/Addax/issues/new';

function formatBuildTime(raw?: string): string {
  if (!raw) return '未知';
  const date = new Date(raw);
  return Number.isNaN(date.getTime()) ? raw : date.toLocaleString('zh-CN');
}

function formatEnvLabel(env?: string): string {
  const normalized = (env || '').trim().toLowerCase();
  if (!normalized || normalized === 'production' || normalized === 'prod') return '生产环境';
  if (normalized === 'development' || normalized === 'dev') return '开发环境';
  return env!.trim();
}

export function VersionDialog({
  open,
  onOpenChange,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
}) {
  const version = import.meta.env.VITE_APP_VERSION || 'dev';
  const buildSha = import.meta.env.VITE_APP_BUILD_SHA || '-';
  const buildTime = formatBuildTime(import.meta.env.VITE_APP_BUILD_TIME);
  const envLabel = formatEnvLabel(import.meta.env.VITE_APP_ENV);
  const year = new Date().getFullYear();

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-md">
        <DialogHeader>
          <DialogTitle>系统版本</DialogTitle>
          <DialogDescription>Addax 离线数据采集控制台运行信息</DialogDescription>
        </DialogHeader>
        <DialogBody className="flex flex-col items-center gap-3 py-5">
          <div className="flex size-16 items-center justify-center rounded-2xl bg-primary/10">
            <img src="/brand-mark.svg" alt="Addax Logo" className="size-11 rounded-lg" />
          </div>
          <div className="text-center">
            <div className="text-lg font-semibold leading-tight">Addax Admin</div>
            <div className="mt-0.5 text-xs text-muted-foreground">离线数据采集控制台</div>
          </div>
          <Badge variant="secondary">Apache-2.0 开源许可</Badge>

          <div className="mt-1 w-full divide-y divide-border rounded-lg border border-border bg-muted/30 px-4 text-xs">
            <div className="flex items-center justify-between gap-4 py-2">
              <span className="text-muted-foreground">版本</span>
              <span className="font-mono font-semibold tabular-nums">v{version}</span>
            </div>
            <div className="flex items-center justify-between gap-4 py-2">
              <span className="text-muted-foreground">构建标识</span>
              <span className="font-mono font-semibold tabular-nums">{buildSha}</span>
            </div>
            <div className="flex items-center justify-between gap-4 py-2">
              <span className="text-muted-foreground">运行环境</span>
              <span className="font-medium">{envLabel}</span>
            </div>
            <div className="flex items-center justify-between gap-4 py-2">
              <span className="text-muted-foreground">构建时间</span>
              <span className="font-mono tabular-nums">{buildTime}</span>
            </div>
          </div>

          <div className="flex flex-wrap items-center justify-center gap-4 pt-1 text-xs">
            <a
              href={RELEASES_URL}
              target="_blank"
              rel="noopener noreferrer"
              className="inline-flex items-center gap-1 text-primary hover:underline"
            >
              更新日志
              <ExternalLink className="size-3" />
            </a>
            <a
              href={REPO_URL}
              target="_blank"
              rel="noopener noreferrer"
              className="inline-flex items-center gap-1 text-primary hover:underline"
            >
              项目仓库
              <ExternalLink className="size-3" />
            </a>
            <a
              href={FEEDBACK_URL}
              target="_blank"
              rel="noopener noreferrer"
              className="inline-flex items-center gap-1 text-primary hover:underline"
            >
              问题反馈
              <ExternalLink className="size-3" />
            </a>
          </div>
          <div className="text-[11px] text-muted-foreground">&copy; {year} Addax</div>
        </DialogBody>
        <DialogFooter>
          <Button variant="outline" size="sm" onClick={() => onOpenChange(false)}>
            关闭
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
