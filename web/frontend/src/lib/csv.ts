export interface CsvColumn<T = Record<string, unknown>> {
  title: string;
  key: keyof T & string;
}

/**
 * Escapes a single CSV cell per RFC 4180 and neutralizes spreadsheet formula
 * injection when a text value starts with =, +, -, @, tab, or CR.
 */
function escapeCsvCell(value: unknown): string {
  let str = value == null ? '' : String(value);
  if (str.length > 0 && /^[=+\-@\t\r]/.test(str)) {
    str = `'${str}`;
  }
  if (/[",\r\n]/.test(str)) {
    return `"${str.replace(/"/g, '""')}"`;
  }
  return str;
}

export function buildCsv<T extends Record<string, unknown>>(headers: CsvColumn<T>[], rows: T[]): string {
  const head = headers.map(h => escapeCsvCell(h.title)).join(',');
  const body = rows.map(row => headers.map(h => escapeCsvCell(row[h.key])).join(','));
  return '\uFEFF' + [head, ...body].join('\r\n');
}

export function downloadCsv(filename: string, content: string): void {
  const blob = new Blob([content], { type: 'text/csv;charset=utf-8;' });
  const url = URL.createObjectURL(blob);
  const link = document.createElement('a');
  link.href = url;
  link.download = filename.endsWith('.csv') ? filename : `${filename}.csv`;
  document.body.appendChild(link);
  link.click();
  document.body.removeChild(link);
  URL.revokeObjectURL(url);
}
