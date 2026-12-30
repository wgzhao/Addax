import type { RouteLocationNormalized, RouteLocationRaw } from 'vue-router';
import { resolveSafeRedirect } from '@/utils/auth-redirect';

export interface AuthGuardStore {
  token: string | null;
  role: string;
  authEnabled: boolean;
  authChecked: boolean;
  authenticated: boolean;
  isTokenExpired?: () => boolean;
  loadCurrentUser: (force?: boolean) => Promise<void>;
  logout: () => void;
}

export type AuthGuardTarget = Pick<RouteLocationNormalized, 'path' | 'fullPath' | 'meta' | 'query'>;

export async function evaluateAuthGuard(
  to: AuthGuardTarget,
  authStore: AuthGuardStore
): Promise<boolean | RouteLocationRaw> {
  if (!authStore.authChecked) {
    await authStore.loadCurrentUser();
  }

  // When server auth is disabled, allow direct console entry and keep /login unreachable.
  if (!authStore.authEnabled) {
    if (to.path === '/login' || to.path === '/account') {
      return { path: '/' };
    }
    return true;
  }

  if (to.path === '/login') {
    if (authStore.authenticated && authStore.token) {
      return { path: resolveSafeRedirect(to.query.redirect) };
    }
    return true;
  }

  if (to.meta.requiresAuth === false) {
    return true;
  }

  if (authStore.token && authStore.isTokenExpired && authStore.isTokenExpired()) {
    authStore.logout();
  }

  if (!authStore.token || !authStore.authenticated) {
    return { path: '/login', query: { redirect: to.fullPath } };
  }

  const requiredRoles = Array.isArray(to.meta.roles) ? (to.meta.roles as string[]) : null;
  if (requiredRoles && !requiredRoles.includes(authStore.role)) {
    return { path: '/forbidden' };
  }

  return true;
}
