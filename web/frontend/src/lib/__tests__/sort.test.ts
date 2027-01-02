import { describe, expect, it } from 'vitest';
import { sortByName } from '../sort';

describe('sortByName', () => {
  it('sorts names naturally with zh-CN collation without mutating input', () => {
    const input = [
      { id: '3', name: 'pg_10' },
      { id: '1', name: 'pg_2' },
      { id: '2', name: 'mysql_a' },
      { id: '4', name: 'Oracle_B' },
    ];
    const sorted = sortByName(input);
    expect(sorted.map(x => x.name)).toEqual(['mysql_a', 'Oracle_B', 'pg_2', 'pg_10']);
    expect(input.map(x => x.name)).toEqual(['pg_10', 'pg_2', 'mysql_a', 'Oracle_B']);
  });
});
