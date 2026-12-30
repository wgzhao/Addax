import type { ReactNode } from 'react';
import { createBrowserRouter, Navigate, useLocation } from 'react-router-dom';
import { Loader2 } from 'lucide-react';
import { useAuth } from '@/hooks/use-auth';
import { AppLayout } from '@/layouts/app-layout';
import { AccountPage } from '@/pages/account';
import { DataSourcesPage } from '@/pages/datasources-page';
import { ForbiddenPage, NotFoundPage } from '@/pages/error-pages';
import { HomePage } from '@/pages/home';
import { LoginPage } from '@/pages/login';
import { LogsPage } from '@/pages/logs';
import { SchemaChangesPage } from '@/pages/schema-changes';
import { SettingsPage } from '@/pages/settings';
import { StatusPage } from '@/pages/status';
import { BatchAddPage } from '@/pages/table/batch-add';
import { TableDetailPage } from '@/pages/table/detail';
import { TableListPage } from '@/pages/table/list';
import { TaskPage } from '@/pages/task';

function RequireAuth({ children }: { children: ReactNode }) {
  const { authEnabled, authChecked, authenticated, token } = useAuth();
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
  return <>{children}</>;
}

function LoginGuard() {
  const { authEnabled, authChecked, authenticated, token } = useAuth();
  if (!authChecked) return null;
  if (!authEnabled || (authenticated && token)) return <Navigate to="/" replace />;
  return <LoginPage />;
}

function AccountGuard() {
  const { authEnabled } = useAuth();
  if (!authEnabled) return <Navigate to="/" replace />;
  return <AccountPage />;
}

export const router = createBrowserRouter([
  {
    path: '/login',
    element: <LoginGuard />,
  },
  {
    path: '/',
    element: (
      <RequireAuth>
        <AppLayout />
      </RequireAuth>
    ),
    children: [
      { index: true, element: <HomePage /> },
      { path: 'account', element: <AccountGuard /> },
      { path: 'source', element: <DataSourcesPage kind="reader" /> },
      { path: 'target', element: <DataSourcesPage kind="writer" /> },
      { path: 'table', element: <TableListPage /> },
      { path: 'table/batch-add', element: <BatchAddPage /> },
      { path: 'table/detail/:id', element: <TableDetailPage /> },
      { path: 'schema-changes', element: <SchemaChangesPage /> },
      { path: 'task', element: <TaskPage /> },
      { path: 'logs', element: <LogsPage /> },
      { path: 'status', element: <StatusPage /> },
      { path: 'settings', element: <SettingsPage /> },
      { path: 'forbidden', element: <ForbiddenPage /> },
      { path: '*', element: <NotFoundPage /> },
    ],
  },
]);
