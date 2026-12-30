import { defineStore } from 'pinia';
import type { ServerUser } from '@/types/user';
import { normalizeRole, type Role } from '@/utils/roles';

const TOKEN_STORAGE_KEY = 'addax.authToken';
const USERNAME_STORAGE_KEY = 'addax.authUsername';

// Deduplicate concurrent startup probes triggered by main.ts and the router guard.
let inflightLoad: Promise<void> | null = null;

export const useAuthStore = defineStore('auth', {
  state: () => ({
    token: null as string | null,
    user: null as ServerUser | null,
    username: null as string | null,
    role: 'guest' as Role,
    displayName: '' as string,
    operateSources: [] as string[],
    authEnabled: true,
    authChecked: false,
    authenticated: false,
    probeError: null as string | null,
  }),
  actions: {
    loadTokenFromStorage() {
      const token = localStorage.getItem(TOKEN_STORAGE_KEY);
      if (token) {
        this.token = token;
      }
      const username = localStorage.getItem(USERNAME_STORAGE_KEY);
      if (username) {
        this.username = username;
      }
    },

    applyLogin(token: string, user: ServerUser, operateSources: string[] = []) {
      this.token = token;
      this.user = user;
      this.username = user.username;
      this.role = normalizeRole(user.role);
      this.displayName = user.displayName || '';
      this.operateSources = [...operateSources];
      this.authEnabled = true;
      this.authChecked = true;
      this.authenticated = true;
      this.probeError = null;
      localStorage.setItem(TOKEN_STORAGE_KEY, token);
      localStorage.setItem(USERNAME_STORAGE_KEY, user.username);
    },

    applyUserProfile(user: ServerUser) {
      this.user = user;
      this.username = user.username;
      this.role = normalizeRole(user.role);
      this.displayName = user.displayName || '';
      localStorage.setItem(USERNAME_STORAGE_KEY, user.username);
    },

    clearSession() {
      this.token = null;
      this.user = null;
      this.username = null;
      this.displayName = '';
      this.operateSources = [];
      this.authenticated = false;
      this.role = this.authEnabled ? 'guest' : 'admin';
      localStorage.removeItem(TOKEN_STORAGE_KEY);
      localStorage.removeItem(USERNAME_STORAGE_KEY);
    },

    logout() {
      this.clearSession();
    },

    async loadCurrentUser(force = false): Promise<void> {
      if (inflightLoad && !force) {
        return inflightLoad;
      }
      const task = (async () => {
        this.probeError = null;
        try {
          // Dynamic import avoids module cycles: requests -> auth store -> auth service -> requests.
          const { authService } = await import('@/service/auth-service');
          const me = await authService.me();
          this.authEnabled = Boolean(me.authEnabled);
          this.authChecked = true;

          if (!this.authEnabled) {
            this.authenticated = false;
            this.user = null;
            this.username = null;
            this.displayName = '';
            this.operateSources = [];
            this.role = 'admin';
            return;
          }

          if (me.authenticated && me.user) {
            this.authenticated = true;
            this.user = me.user;
            this.username = me.user.username;
            this.role = normalizeRole(me.user.role);
            this.displayName = me.user.displayName || '';
            this.operateSources = [...(me.operateSources || [])];
            localStorage.setItem(USERNAME_STORAGE_KEY, me.user.username);
          } else {
            // Token is missing, expired, or rejected by the server.
            this.clearSession();
          }
        } catch (err: any) {
          if (err?.status === 401) {
            // Older servers reject unauthenticated /auth/me with 401 when auth is enabled.
            this.authEnabled = true;
            this.authChecked = true;
            this.clearSession();
            return;
          }
          // Fail closed on network/5xx errors instead of assuming auth is disabled.
          this.authEnabled = true;
          this.authChecked = true;
          this.probeError = err?.message || '无法连接服务以确认认证状态';
          this.clearSession();
        }
      })();

      inflightLoad = task;
      try {
        await task;
      } finally {
        if (inflightLoad === task) {
          inflightLoad = null;
        }
      }
    },

    isTokenExpired(): boolean {
      if (!this.token) return true;
      try {
        const segment = this.token.split('.')[1];
        if (!segment) return false;
        const normalized = segment.replace(/-/g, '+').replace(/_/g, '/');
        const payload = JSON.parse(atob(normalized));
        if (typeof payload.exp !== 'number') return false;
        return payload.exp <= Date.now() / 1000;
      } catch {
        // Defer malformed-token rejection to the server.
        return false;
      }
    },
  },
  getters: {
    isLoggedIn: state => state.authEnabled && state.authenticated && Boolean(state.token),
    currentUserName: state => state.username,
    isAdmin: state => !state.authEnabled || state.role === 'admin',
    isGuest: state => state.authEnabled && state.role === 'guest',
    canWrite: state => !state.authEnabled || state.role === 'admin',
    canOperateSource: state => (sourceId?: string | null) => {
      if (!state.authEnabled || state.role === 'admin') return true;
      if (state.role === 'guest' || !sourceId) return false;
      return state.operateSources.includes(sourceId);
    },
    hasOperateSources: state =>
      !state.authEnabled || state.role === 'admin' || state.operateSources.length > 0,
  },
});
