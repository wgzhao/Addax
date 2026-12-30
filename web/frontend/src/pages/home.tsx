import { Link } from 'react-router-dom';
import { useQuery } from '@tanstack/react-query';
import {
  Database,
  DatabaseBackup,
  FileText,
  GitCompare,
  PlaySquare,
  RefreshCw,
  Server,
  Table2,
  UserCircle,
} from 'lucide-react';
import { PageHeader } from '@/components/common/page-header';
import { StatusBadge } from '@/components/common/status-badge';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { useAuth } from '@/hooks/use-auth';
import { formatUptime, roleLabel } from '@/lib/format';
import { systemService } from '@/services';

const SHORTCUTS = [
  { to: '/source', label: '采集源管理', desc: '配置读取端与连通性探测', icon: Database },
  { to: '/target', label: '目标端管理', desc: '配置 HDFS / RDBMS 写入端', icon: DatabaseBackup },
  { to: '/table', label: '采集表管理', desc: '生命周期、映射、契约与 DDL', icon: Table2 },
  { to: '/schema-changes', label: '字段变更', desc: '源表字段漂移追踪', icon: GitCompare },
  { to: '/task', label: '任务与补数', desc: '执行历史、补数批次与重跑', icon: PlaySquare },
  { to: '/logs', label: '实时日志', desc: 'SSE 实时流日志查看', icon: FileText },
  { to: '/status', label: '系统状态', desc: 'Worker 池与插件目录', icon: Server },
];

export function HomePage() {
  const { authEnabled, isLoggedIn, user, role } = useAuth();
  const { data: health, isFetching, refetch } = useQuery({
    queryKey: ['health'],
    queryFn: systemService.health,
  });

  return (
    <div className="space-y-5">
      <PageHeader
        title="控制台概览"
        subtitle="统一管理数据源、采集任务与运行状态。"
        actions={
          <Button variant="outline" size="sm" onClick={() => void refetch()} disabled={isFetching}>
            <RefreshCw className={isFetching ? 'animate-spin' : ''} />
            刷新状态
          </Button>
        }
      />

      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
        <Card>
          <CardContent className="space-y-2 py-4">
            <div className="text-xs text-muted-foreground">服务状态</div>
            <div>
              <StatusBadge status={health?.status} label={health?.status === 'ok' ? '运行正常' : '探测中'} />
            </div>
          </CardContent>
        </Card>
        <Card>
          <CardContent className="space-y-2 py-4">
            <div className="text-xs text-muted-foreground">服务端版本</div>
            <div className="font-mono text-lg font-semibold">{health?.version || '-'}</div>
          </CardContent>
        </Card>
        <Card>
          <CardContent className="space-y-2 py-4">
            <div className="text-xs text-muted-foreground">在线 Worker</div>
            <div className="font-mono text-lg font-semibold tabular-nums">{health?.workerCount ?? '-'}</div>
          </CardContent>
        </Card>
        <Card>
          <CardContent className="space-y-2 py-4">
            <div className="text-xs text-muted-foreground">认证模式</div>
            <div>
              <Badge variant={authEnabled ? 'default' : 'warning'}>
                {authEnabled ? 'JWT / RBAC' : '免认证'}
              </Badge>
            </div>
          </CardContent>
        </Card>
      </div>

      <Card>
        <CardHeader className="flex-row items-center justify-between border-b border-border py-3.5">
          <CardTitle className="text-sm">会话信息</CardTitle>
          {authEnabled && isLoggedIn && (
            <Button variant="outline" size="sm" asChild>
              <Link to="/account">
                <UserCircle />
                我的账号
              </Link>
            </Button>
          )}
        </CardHeader>
        <CardContent className="grid grid-cols-1 gap-3 text-sm sm:grid-cols-2">
          <div>
            <span className="text-muted-foreground">运行时间：</span>
            <span className="font-mono tabular-nums">{formatUptime(health?.uptimeSec)}</span>
          </div>
          <div>
            <span className="text-muted-foreground">当前账号：</span>
            <span>
              {authEnabled && isLoggedIn
                ? `${user?.displayName || user?.username}（${roleLabel(role)}）`
                : !authEnabled
                  ? '免认证模式（管理员）'
                  : '未登录'}
            </span>
          </div>
        </CardContent>
      </Card>

      <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-4">
        {SHORTCUTS.map(item => (
          <Link
            key={item.to}
            to={item.to}
            className="group rounded-lg border border-border bg-card p-4 transition-colors hover:border-primary/40 hover:bg-accent/40"
          >
            <div className="mb-2 inline-flex rounded-md bg-primary/10 p-2 text-primary">
              <item.icon className="size-4" />
            </div>
            <div className="text-sm font-medium group-hover:text-primary">{item.label}</div>
            <div className="mt-0.5 text-xs text-muted-foreground">{item.desc}</div>
          </Link>
        ))}
      </div>
    </div>
  );
}
