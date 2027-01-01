import { lazy, Suspense, type ReactNode } from 'react';
import { createBrowserRouter, Navigate, useLocation } from 'react-router-dom';
import { Loader2 } from 'lucide-react';
import { useAuth } from '@/hooks/use-auth';
import { AppLayout } from '@/layouts/app-layout';

const AccountPage = lazy(() => import('@/pages/account').then(m => ({ default: m.AccountPage })));
const AccountsPage = lazy(() => import('@/pages/accounts').then(m => ({ default: m.AccountsPage })));
const AlertConfigPage = lazy(() => import('@/pages/alert-config').then(m => ({ default: m.AlertConfigPage })));
const AuditPage = lazy(() => import('@/pages/audit').then(m => ({ default: m.AuditPage })));
const DataSourcesPage = lazy(() => import('@/pages/datasources-page').then(m => ({ default: m.DataSourcesPage })));
const ForbiddenPage = lazy(() => import('@/pages/error-pages').then(m => ({ default: m.ForbiddenPage })));
const NotFoundPage = lazy(() => import('@/pages/error-pages').then(m => ({ default: m.NotFoundPage })));
const FailuresPage = lazy(() => import('@/pages/failures').then(m => ({ default: m.FailuresPage })));
const HelpPage = lazy(() => import('@/pages/help').then(m => ({ default: m.HelpPage })));
const ForceChangePasswordPage = lazy(() =>
  import('@/pages/force-change-password').then(m => ({ default: m.ForceChangePasswordPage }))
);
const HomePage = lazy(() => import('@/pages/home').then(m => ({ default: m.HomePage })));
const InsightsPage = lazy(() => import('@/pages/insights').then(m => ({ default: m.InsightsPage })));
const LoginPage = lazy(() => import('@/pages/login').then(m => ({ default: m.LoginPage })));
const LogsPage = lazy(() => import('@/pages/logs').then(m => ({ default: m.LogsPage })));
const SchemaChangesPage = lazy(() => import('@/pages/schema-changes').then(m => ({ default: m.SchemaChangesPage })));
const SettingsPage = lazy(() => import('@/pages/settings').then(m => ({ default: m.SettingsPage })));
const StatusPage = lazy(() => import('@/pages/status').then(m => ({ default: m.StatusPage })));
const BatchAddPage = lazy(() => import('@/pages/table/batch-add').then(m => ({ default: m.BatchAddPage })));
const TableDetailPage = lazy(() => import('@/pages/table/detail').then(m => ({ default: m.TableDetailPage })));
const TableListPage = lazy(() => import('@/pages/table/list').then(m => ({ default: m.TableListPage })));
const TaskPage = lazy(() => import('@/pages/task').then(m => ({ default: m.TaskPage })));

function PageLoader() {
  return (
    <div className="flex min-h-[240px] items-center justify-center text-sm text-muted-foreground">
      <Loader2 className="mr-2 size-4 animate-spin" />
      正在加载页面…
    </div>
  );
}

function withSuspense(node: ReactNode) {
  return <Suspense fallback={<PageLoader />}>{node}</Suspense>;
}

function RequireAuth({ children }: { children: ReactNode }) {
  const { authEnabled, authChecked, authenticated, mustChangePassword, token } = useAuth();
  const location = useLocation();

  if (!authChecked) {
    return (
      <div className="flex min-h-screen items-center justify-center bg-background text-sm text-muted-foreground">
        <Loader2 className="mr-2 size-4 animate-spin" />
        正在加载控制台…
      </div>
    );
  }
  if (!authEnabled) return <>{children}</>;
  if (!token || !authenticated) {
    const redirect = encodeURIComponent(location.pathname + location.search);
    return <Navigate to={`/login?redirect=${redirect}`} replace />;
  }
  if (mustChangePassword) {
    const rawTarget = location.pathname + location.search;
    const redirect = rawTarget && rawTarget !== '/' ? `?redirect=${encodeURIComponent(rawTarget)}` : '';
    return <Navigate to={`/force-change-password${redirect}`} replace />;
  }
  return <>{children}</>;
}

function ForcePasswordGuard() {
  const { authEnabled, authChecked, authenticated, mustChangePassword, token } = useAuth();
  const location = useLocation();
  if (!authChecked) return null;
  if (!authEnabled) return <Navigate to="/" replace />;
  if (!token || !authenticated) return <Navigate to="/login" replace />;
  if (!mustChangePassword) {
    const params = new URLSearchParams(location.search);
    const next = params.get('redirect');
    return <Navigate to={next && next.startsWith('/') && !next.startsWith('//') ? next : '/'} replace />;
  }
  return withSuspense(<ForceChangePasswordPage />);
}

function LoginGuard() {
  const { authEnabled, authChecked, authenticated, mustChangePassword, token } = useAuth();
  if (!authChecked) return null;
  if (!authEnabled) return <Navigate to="/" replace />;
  if (authenticated && token) {
    return <Navigate to={mustChangePassword ? '/force-change-password' : '/'} replace />;
  }
  return withSuspense(<LoginPage />);
}

function AccountGuard() {
  const { authEnabled } = useAuth();
  if (!authEnabled) return <Navigate to="/" replace />;
  return withSuspense(<AccountPage />);
}

export const router = createBrowserRouter([
  {
    path: '/login',
    element: <LoginGuard />,
  },
  {
    path: '/force-change-password',
    element: <ForcePasswordGuard />,
  },
  {
    path: '/',
    element: (
      <RequireAuth>
        <AppLayout />
      </RequireAuth>
    ),
    children: [
      { index: true, element: withSuspense(<HomePage />) },
      { path: 'account', element: <AccountGuard /> },
      { path: 'source', element: withSuspense(<DataSourcesPage kind="reader" />) },
      { path: 'target', element: withSuspense(<DataSourcesPage kind="writer" />) },
      { path: 'table', element: withSuspense(<TableListPage />) },
      { path: 'table/batch-add', element: withSuspense(<BatchAddPage />) },
      { path: 'table/detail/:id', element: withSuspense(<TableDetailPage />) },
      { path: 'schema-changes', element: withSuspense(<SchemaChangesPage />) },
      { path: 'task', element: withSuspense(<TaskPage />) },
      { path: 'logs', element: withSuspense(<LogsPage />) },
      { path: 'failures', element: withSuspense(<FailuresPage />) },
      { path: 'insights', element: withSuspense(<InsightsPage />) },
      { path: 'status', element: withSuspense(<StatusPage />) },
      { path: 'alert-config', element: withSuspense(<AlertConfigPage />) },
      { path: 'accounts', element: withSuspense(<AccountsPage />) },
      { path: 'audit', element: withSuspense(<AuditPage />) },
      { path: 'settings', element: withSuspense(<SettingsPage />) },
      { path: 'help', element: withSuspense(<HelpPage />) },
      { path: 'forbidden', element: withSuspense(<ForbiddenPage />) },
      { path: '*', element: withSuspense(<NotFoundPage />) },
    ],
  },
]);
