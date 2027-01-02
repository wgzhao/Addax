import { describe, expect, it } from 'vitest';
import { filterNavGroups, isNavGroupActive, isNavPathActive } from '@/lib/navigation';

describe('navigation helpers', () => {
  it('matches root strictly and prefixes on sub-routes', () => {
    expect(isNavPathActive('/', '/')).toBe(true);
    expect(isNavPathActive('/table', '/')).toBe(false);
    expect(isNavPathActive('/table', '/table')).toBe(true);
    expect(isNavPathActive('/table/detail/123', '/table')).toBe(true);
    expect(isNavPathActive('/table/batch-add', '/table')).toBe(true);
    expect(isNavPathActive('/tables', '/table')).toBe(false);
  });

  it('highlights parent group when any visible child route is active', () => {
    const groups = filterNavGroups(true);
    const config = groups.find(g => g.label === '采集配置')!;
    const run = groups.find(g => g.label === '运行监控')!;
    expect(isNavGroupActive('/table/detail/42', config)).toBe(true);
    expect(isNavGroupActive('/table/detail/42', run)).toBe(false);
    expect(isNavGroupActive('/insights', run)).toBe(true);
    expect(isNavGroupActive('/', config)).toBe(false);
  });

  it('keeps settings and alert-config visible for non-admins while hiding admin-only entries', () => {
    const nonAdminGroups = filterNavGroups(false);
    const systemGroup = nonAdminGroups.find(g => g.label === '系统管理')!;
    const paths = systemGroup.items.map(i => i.to);
    expect(paths).toContain('/settings');
    expect(paths).toContain('/alert-config');
    expect(paths).not.toContain('/accounts');
    expect(paths).not.toContain('/audit');

    const adminGroups = filterNavGroups(true);
    const adminSystemGroup = adminGroups.find(g => g.label === '系统管理')!;
    const adminPaths = adminSystemGroup.items.map(i => i.to);
    expect(adminPaths).toContain('/accounts');
    expect(adminPaths).toContain('/audit');
  });
});
