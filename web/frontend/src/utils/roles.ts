export type Role = 'admin' | 'user' | 'guest';

export function normalizeRole(role?: string | null): Role {
  const value = (role || '').trim().toLowerCase();
  if (value === 'admin') return 'admin';
  if (value === 'user') return 'user';
  return 'guest';
}

export function roleLabel(role?: string | null): string {
  switch (normalizeRole(role)) {
    case 'admin':
      return '管理员';
    case 'user':
      return '操作员';
    default:
      return '访客';
  }
}
