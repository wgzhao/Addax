import { describe, expect, it } from 'vitest';
import { buildCsv } from '@/lib/csv';

describe('buildCsv', () => {
  it('prepends UTF-8 BOM and uses CRLF line endings', () => {
    const csv = buildCsv(
      [
        { title: 'ID', key: 'id' },
        { title: 'Name', key: 'name' },
      ],
      [{ id: 1, name: 'orders' }]
    );
    expect(csv).toBe('\uFEFFID,Name\r\n1,orders');
  });

  it('escapes commas, quotes, newlines and neutralizes spreadsheet formulas', () => {
    const csv = buildCsv(
      [{ title: 'Value', key: 'v' }],
      [
        { v: 'a,b' },
        { v: 'say "hi"' },
        { v: 'line1\nline2' },
        { v: '=SUM(A1:A2)' },
        { v: '+1+1' },
        { v: '-1' },
        { v: '@cmd' },
        { v: null },
      ]
    );
    expect(csv).toBe(
      [
        '\uFEFFValue',
        '"a,b"',
        '"say ""hi"""',
        '"line1\nline2"',
        "'=SUM(A1:A2)",
        "'+1+1",
        "'-1",
        "'@cmd",
        '',
      ].join('\r\n')
    );
  });
});
