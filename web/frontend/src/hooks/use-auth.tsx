import { createContext, useCallback, useContext, useEffect, useMemo, useRef, useState, type ReactNode } from 'react';
import { ApiError, clearStoredSession, getStoredToken, setStoredSession, setUnauthorizedHandler } from '@/lib/api';
import { authService } from '@/services';
import type { Role, ServerUser } from '@/types';

interface AuthContextValue {
  token: string | null;
  user: ServerUser | null;
  role: Role;
  operateSources: string[];
  authEnabled: boolean;
  authChecked: boolean;
  authenticated: boolean;
  probeError: string | null;
  isAdmin: boolean;
  isGuest: boolean;
  isLoggedIn: boolean;
  hasOperateSources: boolean;
  canOperateSource: (sourceId?: string | null) => boolean;
  applyLogin: (token: string, user: ServerUser, operateSources: string[]) => void;
  applyProfile: (user: ServerUser) => void;
  logout: () => void;
  reloadAuth: () => Promise<void>;
}

const AuthContext = createContext<AuthContextValue | null>(null);

function normalizeRole(role?: string): Role {
  const r = (role || '').toLowerCase();
  if (r === 'admin') return 'admin';
  if (r === 'user') return 'user';
  return 'guest';
}

export function AuthProvider({ children }: { children: ReactNode }) {
  const [token, setToken] = useState<string | null>(() => getStoredToken());
  const [user, setUser] = useState<ServerUser | null>(null);
  const [operateSources, setOperateSources] = useState<string[]>([]);
  const [authEnabled, setAuthEnabled] = useState(true);
  const [authChecked, setAuthChecked] = useState(false);
  const [authenticated, setAuthenticated] = useState(false);
  const [probeError, setProbeError] = useState<string | null>(null);
  const inflightRef = useRef<Promise<void> | null>(null);

  const clearSessionState = useCallback((keepAuthDisabledRole = false) => {
    clearStoredSession();
    setToken(null);
    setUser(null);
    setOperateSources([]);
    setAuthenticated(false);
    if (!keepAuthDisabledRole) {
      // authEnabled state stays untouched so logout does not trigger a re-probe.
    }
  }, []);

  const logout = useCallback(() => {
    clearSessionState();
  }, [clearSessionState]);

  const reloadAuth = useCallback(async () => {
    if (inflightRef.current) return inflightRef.current;
    const task = (async () => {
      setProbeError(null);
      try {
        const me = await authService.me();
        setAuthEnabled(Boolean(me.authEnabled));
        setAuthChecked(true);
        if (!me.authEnabled) {
          setUser(null);
          setOperateSources([]);
          setAuthenticated(false);
          return;
        }
        if (me.authenticated && me.user) {
          setAuthenticated(true);
          setUser(me.user);
          setOperateSources(me.operateSources || []);
          setToken(getStoredToken());
        } else {
          clearSessionState();
        }
      } catch (err) {
        if (err instanceof ApiError && err.status === 401) {
          setAuthEnabled(true);
          setAuthChecked(true);
          clearSessionState();
          return;
        }
        // Fail closed when auth mode cannot be confirmed.
        setAuthEnabled(true);
        setAuthChecked(true);
        setProbeError(err instanceof Error ? err.message : '无法确认服务端认证状态');
        clearSessionState();
      }
    })();
    inflightRef.current = task;
    try {
      await task;
    } finally {
      if (inflightRef.current === task) inflightRef.current = null;
    }
  }, [clearSessionState]);

  useEffect(() => {
    setUnauthorizedHandler(() => {
      clearSessionState();
    });
    void reloadAuth();
    return () => setUnauthorizedHandler(null);
  }, [clearSessionState, reloadAuth]);

  const applyLogin = useCallback((nextToken: string, nextUser: ServerUser, sources: string[]) => {
    setStoredSession(nextToken, nextUser.username);
    setToken(nextToken);
    setUser(nextUser);
    setOperateSources(sources || []);
    setAuthEnabled(true);
    setAuthChecked(true);
    setAuthenticated(true);
    setProbeError(null);
  }, []);

  const applyProfile = useCallback((nextUser: ServerUser) => {
    setUser(nextUser);
  }, []);

  const value = useMemo<AuthContextValue>(() => {
    const role: Role = !authEnabled ? 'admin' : normalizeRole(user?.role);
    const isAdmin = !authEnabled || role === 'admin';
    const isGuest = authEnabled && role === 'guest';
    const isLoggedIn = authEnabled && authenticated && Boolean(token);
    const canOperateSource = (sourceId?: string | null) => {
      if (isAdmin) return true;
      if (isGuest || !sourceId) return false;
      return operateSources.includes(sourceId);
    };
    return {
      token,
      user,
      role,
      operateSources,
      authEnabled,
      authChecked,
      authenticated,
      probeError,
      isAdmin,
      isGuest,
      isLoggedIn,
      hasOperateSources: isAdmin || operateSources.length > 0,
      canOperateSource,
      applyLogin,
      applyProfile,
      logout,
      reloadAuth,
    };
  }, [
    token,
    user,
    operateSources,
    authEnabled,
    authChecked,
    authenticated,
    probeError,
    applyLogin,
    applyProfile,
    logout,
    reloadAuth,
  ]);

  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
}

export function useAuth() {
  const ctx = useContext(AuthContext);
  if (!ctx) throw new Error('useAuth must be used within AuthProvider');
  return ctx;
}
