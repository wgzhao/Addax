import { useState } from 'react';
import { Link, NavLink, Outlet, useNavigate } from 'react-router-dom';
import {
  Activity,
  AlertTriangle,
  Bell,
  BookOpen,
  ChevronDown,
  Database,
  DatabaseBackup,
  FileSearch,
  FileText,
  GitCompare,
  LayoutDashboard,
  LogOut,
  Menu,
  Moon,
  PlaySquare,
  Server,
  Settings,
  ShieldOff,
  Sun,
  Table2,
  UserCircle,
  Users,
  X,
} from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Badge } from '@/components/ui/badge';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { useAuth } from '@/hooks/use-auth';
import { useTheme } from '@/hooks/use-theme';
import { cn } from '@/lib/utils';

const NAV_GROUPS = [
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
      { to: '/settings', label: '系统配置', icon: Settings, adminOnly: false },
    ],
  },
];

export function AppLayout() {
  const { authEnabled, authChecked, isLoggedIn, isAdmin, user, logout } = useAuth();
  const { resolvedTheme, toggleTheme } = useTheme();
  const navigate = useNavigate();
  const [mobileOpen, setMobileOpen] = useState(false);

  const visibleGroups = NAV_GROUPS.map(g => ({
    ...g,
    items: g.items.filter(it => !it.adminOnly || isAdmin),
  })).filter(g => g.items.length > 0);

  const handleLogout = async () => {
    await logout();
    navigate('/login', { replace: true });
  };

  return (
    <div className="flex min-h-screen flex-col bg-background text-foreground">
      <header className="sticky top-0 z-40 h-14 border-b border-border bg-card/95 backdrop-blur">
        <div className="flex h-full w-full items-center justify-between px-4 sm:px-5 lg:px-6 2xl:px-8">
          <div className="flex items-center gap-5">
            <Button
              variant="ghost"
              size="icon"
              className="md:hidden"
              aria-label="打开菜单"
              onClick={() => setMobileOpen(true)}
            >
              <Menu className="size-4" />
            </Button>

            <Link to="/" className="flex items-center gap-2.5">
              <img src="/brand-mark.svg" alt="" className="size-7 rounded-md" />
              <div className="leading-tight">
                <div className="text-sm font-semibold tracking-tight">Addax Admin</div>
                <div className="hidden text-[11px] text-muted-foreground sm:block">离线数据采集控制台</div>
              </div>
            </Link>

            <nav className="hidden items-center gap-1 md:flex" aria-label="主导航">
              <NavLink
                to="/"
                end
                className={({ isActive }) =>
                  cn(
                    'inline-flex h-8 items-center gap-1.5 rounded-md px-2.5 text-sm font-medium transition-colors',
                    isActive
                      ? 'bg-primary/10 text-primary'
                      : 'text-muted-foreground hover:bg-accent hover:text-foreground'
                  )
                }
              >
                <LayoutDashboard className="size-3.5" />
                概览
              </NavLink>

              {visibleGroups.map(group => (
                <DropdownMenu key={group.label}>
                  <DropdownMenuTrigger asChild>
                    <button
                      type="button"
                      className="inline-flex h-8 cursor-pointer items-center gap-1 rounded-md px-2.5 text-sm font-medium text-muted-foreground transition-colors hover:bg-accent hover:text-foreground"
                    >
                      {group.label}
                      <ChevronDown className="size-3.5 opacity-70" />
                    </button>
                  </DropdownMenuTrigger>
                  <DropdownMenuContent align="start">
                    {group.items.map(item => (
                      <DropdownMenuItem key={item.to} asChild>
                        <Link to={item.to}>
                          <item.icon className="text-muted-foreground" />
                          {item.label}
                        </Link>
                      </DropdownMenuItem>
                    ))}
                  </DropdownMenuContent>
                </DropdownMenu>
              ))}
            </nav>
          </div>

          <div className="flex items-center gap-2">
            {authChecked && !authEnabled && (
              <Badge variant="warning" className="hidden gap-1 sm:inline-flex">
                <ShieldOff className="size-3" />
                免认证模式
              </Badge>
            )}

            <Button
              variant="ghost"
              size="icon"
              aria-label="帮助中心"
              title="帮助中心"
              asChild
            >
              <Link to="/help">
                <BookOpen className="size-4" />
              </Link>
            </Button>

            <Button
              variant="ghost"
              size="icon"
              aria-label={resolvedTheme === 'dark' ? '切换浅色模式' : '切换深色模式'}
              title={resolvedTheme === 'dark' ? '切换浅色模式' : '切换深色模式'}
              onClick={toggleTheme}
            >
              {resolvedTheme === 'dark' ? <Sun className="size-4" /> : <Moon className="size-4" />}
            </Button>

            {isLoggedIn ? (
              <DropdownMenu>
                <DropdownMenuTrigger asChild>
                  <Button variant="ghost" size="sm" className="gap-1.5">
                    <UserCircle className="size-4" />
                    <span className="max-w-[120px] truncate">{user?.displayName || user?.username}</span>
                    <ChevronDown className="size-3.5 opacity-70" />
                  </Button>
                </DropdownMenuTrigger>
                <DropdownMenuContent align="end">
                  <DropdownMenuItem asChild>
                    <Link to="/account">
                      <UserCircle className="text-muted-foreground" />
                      我的账号
                    </Link>
                  </DropdownMenuItem>
                  <DropdownMenuSeparator />
                  <DropdownMenuItem onSelect={handleLogout}>
                    <LogOut className="text-muted-foreground" />
                    注销
                  </DropdownMenuItem>
                </DropdownMenuContent>
              </DropdownMenu>
            ) : authEnabled ? (
              <Button variant="outline" size="sm" asChild>
                <Link to="/login">登录</Link>
              </Button>
            ) : null}
          </div>
        </div>
      </header>

      {/* Mobile drawer */}
      {mobileOpen && (
        <div className="fixed inset-0 z-50 md:hidden">
          <div className="fixed inset-0 bg-black/50" onClick={() => setMobileOpen(false)} />
          <aside className="fixed inset-y-0 left-0 w-64 border-r border-border bg-card p-4 shadow-xl">
            <div className="mb-4 flex items-center justify-between">
              <span className="text-sm font-semibold">Addax Admin</span>
              <Button variant="ghost" size="icon" onClick={() => setMobileOpen(false)}>
                <X className="size-4" />
              </Button>
            </div>
            <div className="space-y-4">
              <Link
                to="/"
                onClick={() => setMobileOpen(false)}
                className="flex items-center gap-2 rounded-md px-2 py-1.5 text-sm hover:bg-accent"
              >
                <LayoutDashboard className="size-4" />
                概览
              </Link>
              {visibleGroups.map(group => (
                <div key={group.label}>
                  <div className="mb-1 px-2 text-xs font-medium text-muted-foreground">{group.label}</div>
                  <div className="space-y-0.5">
                    {group.items.map(item => (
                      <Link
                        key={item.to}
                        to={item.to}
                        onClick={() => setMobileOpen(false)}
                        className="flex items-center gap-2 rounded-md px-2 py-1.5 text-sm hover:bg-accent"
                      >
                        <item.icon className="size-4 text-muted-foreground" />
                        {item.label}
                      </Link>
                    ))}
                  </div>
                </div>
              ))}
              <Link
                to="/help"
                onClick={() => setMobileOpen(false)}
                className="flex items-center gap-2 rounded-md px-2 py-1.5 text-sm hover:bg-accent"
              >
                <BookOpen className="size-4 text-muted-foreground" />
                帮助中心
              </Link>
            </div>
          </aside>
        </div>
      )}

      <main className="w-full flex-1 px-4 py-5 sm:px-5 lg:px-6 2xl:px-8">
        <Outlet />
      </main>

      <footer className="border-t border-border bg-card py-3">
        <div className="flex w-full items-center justify-between px-4 text-xs text-muted-foreground sm:px-5 lg:px-6 2xl:px-8">
          <div className="flex items-center gap-4">
            <Link to="/status" className="hover:text-foreground">系统状态</Link>
            <Link to="/help" className="hover:text-foreground">帮助中心</Link>
            <a href="https://github.com/wgzhao/Addax" target="_blank" rel="noreferrer" className="hover:text-foreground">
              GitHub
            </a>
          </div>
          <span className="tabular-nums">
            v{import.meta.env.VITE_APP_VERSION} · {import.meta.env.VITE_APP_BUILD_SHA}
          </span>
        </div>
      </footer>
    </div>
  );
}
