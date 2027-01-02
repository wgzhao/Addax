import {
  Activity,
  AlertTriangle,
  Bell,
  Database,
  DatabaseBackup,
  FileSearch,
  FileText,
  GitCompare,
  PlaySquare,
  Server,
  Settings,
  Table2,
  Users,
  type LucideIcon,
} from 'lucide-react';

export interface NavItemConfig {
  to: string;
  label: string;
  icon: LucideIcon;
  adminOnly: boolean;
}

export interface NavGroupConfig {
  label: string;
  items: NavItemConfig[];
}

export const NAV_GROUPS: NavGroupConfig[] = [
  {
    label: '采集配置',
    items: [
      { to: '/source', label: '采集源', icon: Database, adminOnly: false },
      { to: '/target', label: '目标端', icon: DatabaseBackup, adminOnly: false },
      { to: '/table', label: '采集表', icon: Table2, adminOnly: false },
      { to: '/schema-changes', label: '字段变更', icon: GitCompare, adminOnly: false },
    ],
  },
  {
    label: '运行监控',
    items: [
      { to: '/task', label: '任务与补数', icon: PlaySquare, adminOnly: false },
      { to: '/logs', label: '实时日志', icon: FileText, adminOnly: false },
      { to: '/failures', label: '错误中心', icon: AlertTriangle, adminOnly: false },
      { to: '/insights', label: '数据洞察', icon: Activity, adminOnly: false },
      { to: '/status', label: '系统状态', icon: Server, adminOnly: false },
    ],
  },
  {
    label: '系统管理',
    items: [
      { to: '/alert-config', label: '告警配置', icon: Bell, adminOnly: false },
      { to: '/accounts', label: '账号权限', icon: Users, adminOnly: true },
      { to: '/audit', label: '审计日志', icon: FileSearch, adminOnly: true },
      // Non-admin users get read-only access to system settings.
      { to: '/settings', label: '系统配置', icon: Settings, adminOnly: false },
    ],
  },
];

export function filterNavGroups(isAdmin: boolean): NavGroupConfig[] {
  return NAV_GROUPS.map(group => ({
    ...group,
    items: group.items.filter(item => !item.adminOnly || isAdmin),
  })).filter(group => group.items.length > 0);
}

export function isNavPathActive(currentPath: string, targetPath: string): boolean {
  if (!targetPath) return false;
  if (targetPath === '/') return currentPath === '/';
  return currentPath === targetPath || currentPath.startsWith(`${targetPath}/`);
}

export function isNavGroupActive(currentPath: string, group: Pick<NavGroupConfig, 'items'>): boolean {
  return group.items.some(item => isNavPathActive(currentPath, item.to));
}
