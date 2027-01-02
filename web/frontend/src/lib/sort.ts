const zhCollator = new Intl.Collator('zh-CN', { numeric: true, sensitivity: 'base' });

export function compareByName(a: { name?: string }, b: { name?: string }): number {
  return zhCollator.compare(a.name || '', b.name || '');
}

export function sortByName<T extends { name?: string }>(items: readonly T[]): T[] {
  return [...items].sort(compareByName);
}
