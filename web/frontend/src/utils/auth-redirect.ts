const BLOCKED_REDIRECT_PATHS = new Set(['/login', '/force-change-password']);

/**
 * Normalizes a post-login or post-password-change redirect target. Only same-origin absolute paths
 * (starting with "/" and not "//") outside the auth entry pages are honored.
 */
export function resolveSafeRedirect(raw: unknown): string {
  if (typeof raw !== 'string') {
    return '/';
  }
  if (!raw.startsWith('/') || raw.startsWith('//')) {
    return '/';
  }
  const pathname = raw.split(/[?#]/, 1)[0];
  if (BLOCKED_REDIRECT_PATHS.has(pathname)) {
    return '/';
  }
  return raw;
}
