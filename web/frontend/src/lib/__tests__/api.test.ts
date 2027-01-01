import { beforeEach, describe, expect, it, vi } from 'vitest';
import {
  ApiError,
  apiRequest,
  clearStoredSession,
  getStoredToken,
  setPasswordChangeRequiredHandler,
  setStoredSession,
  setUnauthorizedHandler,
} from '@/lib/api';

function createMemoryStorage() {
  const store = new Map<string, string>();
  return {
    getItem: (k: string) => store.get(k) ?? null,
    setItem: (k: string, v: string) => {
      store.set(k, String(v));
    },
    removeItem: (k: string) => {
      store.delete(k);
    },
    clear: () => store.clear(),
  };
}

function jsonResponse(body: unknown, status = 200) {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'content-type': 'application/json' },
  });
}

describe('api client', () => {
  const storage = createMemoryStorage();

  beforeEach(() => {
    storage.clear();
    setUnauthorizedHandler(null);
    setPasswordChangeRequiredHandler(null);
    vi.stubGlobal('localStorage', storage);
    vi.stubGlobal('window', {
      location: { origin: 'http://127.0.0.1:8080' },
      setTimeout: globalThis.setTimeout.bind(globalThis),
      clearTimeout: globalThis.clearTimeout.bind(globalThis),
    });
  });

  it('stores and clears session tokens', () => {
    expect(getStoredToken()).toBeNull();
    setStoredSession('tok-123', 'alice');
    expect(getStoredToken()).toBe('tok-123');
    clearStoredSession();
    expect(getStoredToken()).toBeNull();
  });

  it('serializes query params, omits empties, and attaches Bearer token and JSON body', async () => {
    setStoredSession('tok-abc', 'alice');
    const fetchMock = vi.fn().mockResolvedValue(jsonResponse({ ok: true }));
    vi.stubGlobal('fetch', fetchMock);

    const res = await apiRequest<{ ok: boolean }>('POST', 'collections', {
      params: { page: 2, q: 'orders', skipEmpty: '', skipNull: null, skipUndef: undefined, active: false },
      body: { name: 'orders' },
    });

    expect(res).toEqual({ ok: true });
    expect(fetchMock).toHaveBeenCalledTimes(1);
    const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
    expect(url).toBe('/api/v1/collections?page=2&q=orders&active=false');
    expect(init.method).toBe('POST');
    expect(init.body).toBe('{"name":"orders"}');
    expect(init.headers).toEqual({
      Authorization: 'Bearer tok-abc',
      'Content-Type': 'application/json',
    });
  });

  it('invokes unauthorized handler on 401 except for silent auth endpoints', async () => {
    const onUnauth = vi.fn();
    setUnauthorizedHandler(onUnauth);
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(jsonResponse({ error: 'expired' }, 401)));

    await expect(apiRequest('GET', '/collections')).rejects.toMatchObject({
      name: 'ApiError',
      status: 401,
      message: 'expired',
    });
    expect(onUnauth).toHaveBeenCalledTimes(1);

    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(jsonResponse({ error: 'bad creds' }, 401)));
    await expect(apiRequest('POST', '/auth/login', { body: {} })).rejects.toBeInstanceOf(ApiError);
    expect(onUnauth).toHaveBeenCalledTimes(1);
  });

  it('invokes password-change-required handler on 403 PASSWORD_CHANGE_REQUIRED', async () => {
    const onPwdRequired = vi.fn();
    setPasswordChangeRequiredHandler(onPwdRequired);
    vi.stubGlobal(
      'fetch',
      vi.fn().mockResolvedValue(jsonResponse({ error: 'must change', errorCode: 'PASSWORD_CHANGE_REQUIRED' }, 403))
    );

    await expect(apiRequest('GET', '/datasources')).rejects.toMatchObject({
      status: 403,
      errorCode: 'PASSWORD_CHANGE_REQUIRED',
      message: 'must change',
    });
    expect(onPwdRequired).toHaveBeenCalledTimes(1);
  });

  it('wraps AbortError as timeout ApiError with status 0', async () => {
    vi.stubGlobal('fetch', vi.fn().mockRejectedValue(new DOMException('aborted', 'AbortError')));
    await expect(apiRequest('GET', '/health')).rejects.toMatchObject({
      name: 'ApiError',
      status: 0,
      message: '请求超时或已取消',
    });
  });
});
