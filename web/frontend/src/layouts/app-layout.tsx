import { useState } from 'react';
import { Link, NavLink, Outlet, useLocation, useNavigate } from 'react-router-dom';
import {
  BookOpen,
  ChevronDown,
  Database,
  DatabaseBackup,
  Info,
  LayoutDashboard,
  LogOut,
  Menu,
  MessageSquare,
  Moon,
  PlusCircle,
  Search,
  ShieldOff,
  Sun,
  Table2,
  UserCircle,
  X,
} from 'lucide-react';
import { AlertBellMenu } from '@/components/common/alert-bell-menu';
import { CommandPalette } from '@/components/common/command-palette';
import { VersionDialog } from '@/components/common/version-dialog';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { useAuth } from '@/hooks/use-auth';
import { useTheme } from '@/hooks/use-theme';
import { filterNavGroups, isNavGroupActive, isNavPathActive } from '@/lib/navigation';
import { cn } from '@/lib/utils';

const FEEDBACK_URL = 'https://github.com/wgzhao/Addax/issues/new';

export function AppLayout() {
  const { authEnabled, authChecked, isLoggedIn, isAdmin, user, logout } = useAuth();
  const { resolvedTheme, toggleTheme } = useTheme();
  const navigate = useNavigate();
  const location = useLocation();
  const [mobileOpen, setMobileOpen] = useState(false);
  const [paletteOpen, setPaletteOpen] = useState(false);
  const [versionOpen, setVersionOpen] = useState(false);

  const visibleGroups = filterNavGroups(isAdmin);

  const handleLogout = async () => {
    setMobileOpen(false);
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

              {visibleGroups.map(group => {
                const groupActive = isNavGroupActive(location.pathname, group);
                return (
                  <DropdownMenu key={group.label}>
                    <DropdownMenuTrigger asChild>
                      <button
                        type="button"
                        aria-current={groupActive ? 'true' : undefined}
                        className={cn(
                          'inline-flex h-8 cursor-pointer items-center gap-1 rounded-md px-2.5 text-sm font-medium transition-colors',
                          groupActive
                            ? 'bg-primary/10 text-primary'
                            : 'text-muted-foreground hover:bg-accent hover:text-foreground'
                        )}
                      >
                        {group.label}
                        <ChevronDown className="size-3.5 opacity-70" />
                      </button>
                    </DropdownMenuTrigger>
                    <DropdownMenuContent align="start">
                      {group.items.map(item => {
                        const active = isNavPathActive(location.pathname, item.to);
                        return (
                          <DropdownMenuItem
                            key={item.to}
                            asChild
                            className={cn(active && 'bg-primary/10 text-primary font-medium')}
                          >
                            <Link to={item.to} aria-current={active ? 'page' : undefined}>
                              <item.icon className={cn(active ? 'text-primary' : 'text-muted-foreground')} />
                              {item.label}
                            </Link>
                          </DropdownMenuItem>
                        );
                      })}
                    </DropdownMenuContent>
                  </DropdownMenu>
                );
              })}

              {isAdmin && (
                <DropdownMenu>
                  <DropdownMenuTrigger asChild>
                    <button
                      type="button"
                      className="inline-flex h-8 cursor-pointer items-center gap-1 rounded-md px-2.5 text-sm font-medium text-muted-foreground transition-colors hover:bg-accent hover:text-foreground"
                    >
                      <PlusCircle className="size-3.5" />
                      新增
                      <ChevronDown className="size-3.5 opacity-70" />
                    </button>
                  </DropdownMenuTrigger>
                  <DropdownMenuContent align="start">
                    <DropdownMenuItem asChild>
                      <Link to="/source?action=create">
                        <Database className="text-muted-foreground" />
                        新增采集源
                      </Link>
                    </DropdownMenuItem>
                    <DropdownMenuItem asChild>
                      <Link to="/target?action=create">
                        <DatabaseBackup className="text-muted-foreground" />
                        新增目标端
                      </Link>
                    </DropdownMenuItem>
                    <DropdownMenuItem asChild>
                      <Link to="/table/batch-add">
                        <Table2 className="text-muted-foreground" />
                        新增采集表
                      </Link>
                    </DropdownMenuItem>
                  </DropdownMenuContent>
                </DropdownMenu>
              )}
            </nav>
          </div>

          <div className="flex items-center gap-1.5">
            {authChecked && !authEnabled && (
              <Badge variant="warning" className="mr-1 hidden gap-1 sm:inline-flex">
                <ShieldOff className="size-3" />
                免认证模式
              </Badge>
            )}

            <Button
              variant="ghost"
              size="icon"
              aria-label="全局搜索"
              title="全局搜索 (Ctrl+K)"
              onClick={() => setPaletteOpen(true)}
            >
              <Search className="size-4" />
            </Button>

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

            <AlertBellMenu />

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
                  <DropdownMenuItem onSelect={() => setVersionOpen(true)}>
                    <Info className="text-muted-foreground" />
                    系统版本
                  </DropdownMenuItem>
                  <DropdownMenuItem asChild>
                    <a href={FEEDBACK_URL} target="_blank" rel="noopener noreferrer">
                      <MessageSquare className="text-muted-foreground" />
                      我要反馈
                    </a>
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
          <aside className="fixed inset-y-0 left-0 flex w-64 flex-col border-r border-border bg-card p-4 shadow-xl">
            <div className="mb-4 flex items-center justify-between">
              <span className="text-sm font-semibold">Addax Admin</span>
              <Button
                variant="ghost"
                size="icon"
                aria-label="关闭菜单"
                onClick={() => setMobileOpen(false)}
              >
                <X className="size-4" />
              </Button>
            </div>
            <div className="flex-1 space-y-4 overflow-y-auto">
              <Link
                to="/"
                onClick={() => setMobileOpen(false)}
                aria-current={isNavPathActive(location.pathname, '/') ? 'page' : undefined}
                className={cn(
                  'flex items-center gap-2 rounded-md px-2 py-1.5 text-sm transition-colors',
                  isNavPathActive(location.pathname, '/')
                    ? 'bg-primary/10 font-medium text-primary'
                    : 'hover:bg-accent'
                )}
              >
                <LayoutDashboard className="size-4" />
                概览
              </Link>
              {visibleGroups.map(group => (
                <div key={group.label}>
                  <div className="mb-1 px-2 text-xs font-medium text-muted-foreground">{group.label}</div>
                  <div className="space-y-0.5">
                    {group.items.map(item => {
                      const active = isNavPathActive(location.pathname, item.to);
                      return (
                        <Link
                          key={item.to}
                          to={item.to}
                          onClick={() => setMobileOpen(false)}
                          aria-current={active ? 'page' : undefined}
                          className={cn(
                            'flex items-center gap-2 rounded-md px-2 py-1.5 text-sm transition-colors',
                            active
                              ? 'bg-primary/10 font-medium text-primary'
                              : 'hover:bg-accent'
                          )}
                        >
                          <item.icon className={cn('size-4', active ? 'text-primary' : 'text-muted-foreground')} />
                          {item.label}
                        </Link>
                      );
                    })}
                  </div>
                </div>
              ))}
              <Link
                to="/help"
                onClick={() => setMobileOpen(false)}
                aria-current={isNavPathActive(location.pathname, '/help') ? 'page' : undefined}
                className={cn(
                  'flex items-center gap-2 rounded-md px-2 py-1.5 text-sm transition-colors',
                  isNavPathActive(location.pathname, '/help')
                    ? 'bg-primary/10 font-medium text-primary'
                    : 'hover:bg-accent'
                )}
              >
                <BookOpen className="size-4 text-muted-foreground" />
                帮助中心
              </Link>
            </div>
            {isLoggedIn && (
              <div className="mt-4 space-y-1 border-t border-border pt-3">
                <Link
                  to="/account"
                  onClick={() => setMobileOpen(false)}
                  aria-current={isNavPathActive(location.pathname, '/account') ? 'page' : undefined}
                  className={cn(
                    'flex items-center gap-2 rounded-md px-2 py-1.5 text-sm transition-colors',
                    isNavPathActive(location.pathname, '/account')
                      ? 'bg-primary/10 font-medium text-primary'
                      : 'hover:bg-accent'
                  )}
                >
                  <UserCircle className="size-4 text-muted-foreground" />
                  我的账号
                </Link>
                <button
                  type="button"
                  onClick={() => void handleLogout()}
                  className="flex w-full cursor-pointer items-center gap-2 rounded-md px-2 py-1.5 text-left text-sm transition-colors hover:bg-accent"
                >
                  <LogOut className="size-4 text-muted-foreground" />
                  注销
                </button>
              </div>
            )}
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
            <a href="https://github.com/wgzhao/Addax" target="_blank" rel="noopener noreferrer" className="hover:text-foreground">
              GitHub
            </a>
          </div>
          <button
            type="button"
            onClick={() => setVersionOpen(true)}
            className="cursor-pointer tabular-nums transition-colors hover:text-foreground"
            title="查看系统版本"
          >
            v{import.meta.env.VITE_APP_VERSION} · {import.meta.env.VITE_APP_BUILD_SHA}
          </button>
        </div>
      </footer>

      <CommandPalette
        open={paletteOpen}
        onOpenChange={setPaletteOpen}
        onOpenVersion={() => setVersionOpen(true)}
      />
      <VersionDialog open={versionOpen} onOpenChange={setVersionOpen} />
    </div>
  );
}
