const TOKEN_STORAGE_KEY = 'addax.authToken';
const USERNAME_STORAGE_KEY = 'addax.authUsername';

export const API_BASE = (import.meta.env.VITE_API_BASE_URL || '/api/v1').replace(/\/+$/, '');

export function getStoredToken(): string | null {
  return localStorage.getItem(TOKEN_STORAGE_KEY);
}

export function setStoredSession(token: string, username: string) {
  localStorage.setItem(TOKEN_STORAGE_KEY, token);
  localStorage.setItem(USERNAME_STORAGE_KEY, username);
}

export function clearStoredSession() {
  localStorage.removeItem(TOKEN_STORAGE_KEY);
  localStorage.removeItem(USERNAME_STORAGE_KEY);
}

export class ApiError extends Error {
  status: number;
  errorCode?: string;
  constructor(message: string, status: number, errorCode?: string) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.errorCode = errorCode;
  }
}

let unauthorizedHandler: (() => void) | null = null;
let passwordChangeRequiredHandler: (() => void) | null = null;

export function setUnauthorizedHandler(handler: (() => void) | null) {
  unauthorizedHandler = handler;
}

export function setPasswordChangeRequiredHandler(handler: (() => void) | null) {
  passwordChangeRequiredHandler = handler;
}

const SILENT_401_PATHS = ['/auth/login', '/auth/me', '/auth/logout'];

interface RequestOptions {
  params?: Record<string, string | number | boolean | undefined | null>;
  body?: unknown;
  timeoutMs?: number;
  signal?: AbortSignal;
}

export async function apiRequest<T>(
  method: string,
  path: string,
  opts: RequestOptions = {}
): Promise<T> {
  const url = new URL(`${API_BASE}${path.startsWith('/') ? path : `/${path}`}`, window.location.origin);
  if (opts.params) {
    for (const [key, val] of Object.entries(opts.params)) {
      if (val !== undefined && val !== null && val !== '') {
        url.searchParams.set(key, String(val));
      }
    }
  }

  const headers: Record<string, string> = {};
  const token = getStoredToken();
  if (token) {
    headers.Authorization = `Bearer ${token}`;
  }
  if (opts.body !== undefined) {
    headers['Content-Type'] = 'application/json';
  }

  const controller = new AbortController();
  const timeoutMs = opts.timeoutMs ?? 20000;
  const timer = window.setTimeout(() => controller.abort(), timeoutMs);
  if (opts.signal) {
    opts.signal.addEventListener('abort', () => controller.abort(), { once: true });
  }

  try {
    const res = await fetch(url.pathname + url.search, {
      method,
      headers,
      body: opts.body !== undefined ? JSON.stringify(opts.body) : undefined,
      signal: controller.signal,
    });

    const contentType = res.headers.get('content-type') || '';
    const isJson = contentType.includes('application/json');
    const data = isJson ? await res.json().catch(() => null) : await res.text().catch(() => '');

    if (!res.ok) {
      const errorCode =
        data && typeof data === 'object' && 'errorCode' in data
          ? String((data as { errorCode: unknown }).errorCode)
          : undefined;
      if (res.status === 401 && !SILENT_401_PATHS.some(p => path.includes(p))) {
        unauthorizedHandler?.();
      }
      if (res.status === 403 && errorCode === 'PASSWORD_CHANGE_REQUIRED') {
        passwordChangeRequiredHandler?.();
      }
      const message =
        (data && typeof data === 'object' && 'error' in data && String((data as { error: unknown }).error)) ||
        (data && typeof data === 'object' && 'message' in data && String((data as { message: unknown }).message)) ||
        (typeof data === 'string' && data.trim()) ||
        `请求失败 (${res.status})`;
      throw new ApiError(message, res.status, errorCode);
    }

    return data as T;
  } catch (err) {
    if (err instanceof ApiError) throw err;
    if (err instanceof DOMException && err.name === 'AbortError') {
      throw new ApiError('请求超时或已取消', 0);
    }
    throw new ApiError(err instanceof Error ? err.message : '网络连接失败', 0);
  } finally {
    window.clearTimeout(timer);
  }
}

export const api = {
  get: <T>(path: string, params?: RequestOptions['params'], opts?: Omit<RequestOptions, 'params' | 'body'>) =>
    apiRequest<T>('GET', path, { ...opts, params }),
  post: <T>(path: string, body?: unknown, opts?: Omit<RequestOptions, 'body'>) =>
    apiRequest<T>('POST', path, { ...opts, body }),
  put: <T>(path: string, body?: unknown, opts?: Omit<RequestOptions, 'body'>) =>
    apiRequest<T>('PUT', path, { ...opts, body }),
  delete: <T>(path: string, opts?: Omit<RequestOptions, 'body'>) =>
    apiRequest<T>('DELETE', path, opts),
};
