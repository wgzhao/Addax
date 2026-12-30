import { useState } from 'react';
import { Link, NavLink, Outlet, useNavigate } from 'react-router-dom';
import {
  ChevronDown,
  Database,
  DatabaseBackup,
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
      { to: '/source', label: '采集源', icon: Database },
      { to: '/target', label: '目标端', icon: DatabaseBackup },
      { to: '/table', label: '采集表', icon: Table2 },
      { to: '/schema-changes', label: '字段变更', icon: GitCompare },
    ],
  },
  {
    label: '运行监控',
    items: [
      { to: '/task', label: '任务与补数', icon: PlaySquare },
      { to: '/logs', label: '实时日志', icon: FileText },
      { to: '/status', label: '系统状态', icon: Server },
    ],
  },
  {
    label: '系统管理',
    items: [
      { to: '/settings', label: '系统配置', icon: Settings },
    ],
  },
];

export function AppLayout() {
  const { authEnabled, authChecked, isLoggedIn, user, logout } = useAuth();
  const { resolvedTheme, toggleTheme } = useTheme();
  const navigate = useNavigate();
  const [mobileOpen, setMobileOpen] = useState(false);

  const handleLogout = () => {
    logout();
    navigate('/login', { replace: true });
  };

  return (
    <div className="flex min-h-screen flex-col bg-background text-foreground">
      <header className="sticky top-0 z-40 h-14 border-b border-border bg-card/95 backdrop-blur">
        <div className="mx-auto flex h-full max-w-[1440px] items-center justify-between px-4 sm:px-6">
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

              {NAV_GROUPS.map(group => (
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
              {NAV_GROUPS.map(group => (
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
            </div>
          </aside>
        </div>
      )}

      <main className="mx-auto w-full max-w-[1440px] flex-1 px-4 py-6 sm:px-6">
        <Outlet />
      </main>

      <footer className="border-t border-border bg-card py-3">
        <div className="mx-auto flex max-w-[1440px] items-center justify-between px-4 text-xs text-muted-foreground sm:px-6">
          <div className="flex items-center gap-4">
            <Link to="/status" className="hover:text-foreground">系统状态</Link>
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
