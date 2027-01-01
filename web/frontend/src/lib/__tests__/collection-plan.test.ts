import { describe, expect, it } from 'vitest';
import type { CollectionPlanPreviewItem, ColumnMapping } from '@/types';
import {
  autoCompleteRowMappings,
  sortPlanItemsBySeverity,
  validatePlanRow,
} from '@/lib/collection-plan';

const makeItem = (overrides: Partial<CollectionPlanPreviewItem> = {}): CollectionPlanPreviewItem => ({
  sourceTable: 'orders',
  sourceSchema: 'public',
  targetTable: 'ods_orders',
  targetSchema: 'ods',
  schemaMode: 'MANAGED',
  status: 'READY',
  canCommit: true,
  targetExists: false,
  findings: [],
  mappings: [],
  ...overrides,
} as CollectionPlanPreviewItem);

const makeCol = (sourceColumn: string, targetColumn: string, sourceActive = true): ColumnMapping => ({
  sourceColumn,
  targetColumn,
  sourceActive,
} as ColumnMapping);

describe('validatePlanRow', () => {
  it('flags blocked plans, empty targets, and case-insensitive duplicates', () => {
    const item = makeItem({
      status: 'ERROR',
      canCommit: false,
      findings: [{ severity: 'ERROR', code: 'NO_PK', message: 'missing primary key' }] as CollectionPlanPreviewItem['findings'],
    });
    const mappings = [
      makeCol('id', 'ID'),
      makeCol('user_id', 'id'),
      makeCol('amount', ' '),
      makeCol('dropped', '', false),
    ];

    const res = validatePlanRow(item, mappings);
    expect(res.valid).toBe(false);
    expect(res.issues.map(i => i.code)).toEqual(['PLAN_BLOCKED', 'EMPTY_TARGET', 'DUPLICATE_TARGET']);
  });

  it('checks missing target columns only for existing EXTERNAL tables', () => {
    const item = makeItem({
      schemaMode: 'EXTERNAL',
      targetExists: true,
      targetTableMeta: {
        name: 'ods_orders',
        columns: [{ name: 'id', rawType: 'bigint', canonicalType: 'int64', nullable: true }],
      },
    });
    const res = validatePlanRow(item, [makeCol('id', 'ID'), makeCol('name', 'name')]);
    expect(res.valid).toBe(false);
    expect(res.issues).toHaveLength(1);
    expect(res.issues[0].code).toBe('MISSING_TARGET');
  });
});

describe('autoCompleteRowMappings', () => {
  it('copies source column names for MANAGED mode while preserving existing targets', () => {
    const res = autoCompleteRowMappings(makeItem(), [makeCol('id', 'order_id'), makeCol('amount', '')]);
    expect(res.map(m => m.targetColumn)).toEqual(['order_id', 'amount']);
  });

  it('matches target column casing in EXTERNAL mode without reusing occupied columns', () => {
    const item = makeItem({
      schemaMode: 'EXTERNAL',
      targetTableMeta: {
        name: 'ods_orders',
        columns: [
          { name: 'ORDER_ID', rawType: 'bigint', canonicalType: 'int64', nullable: true },
          { name: 'AMOUNT', rawType: 'decimal', canonicalType: 'decimal', nullable: true },
        ],
      },
    });
    const res = autoCompleteRowMappings(item, [
      makeCol('alt_id', 'order_id'),
      makeCol('order_id', ''),
      makeCol('amount', ''),
      makeCol('extra', ''),
    ]);
    expect(res.map(m => m.targetColumn)).toEqual(['order_id', '', 'AMOUNT', '']);
  });
});

describe('sortPlanItemsBySeverity', () => {
  it('orders ERROR before WARNING before READY and tie-breaks by table name', () => {
    const items = [
      makeItem({ sourceTable: 'z_ready', status: 'READY' }),
      makeItem({ sourceTable: 'b_warn', status: 'WARNING' }),
      makeItem({ sourceTable: 'a_err', status: 'ERROR' }),
      makeItem({ sourceTable: 'a_warn', status: 'WARNING' }),
    ];
    expect(sortPlanItemsBySeverity(items).map(i => i.sourceTable)).toEqual([
      'a_err',
      'a_warn',
      'b_warn',
      'z_ready',
    ]);
  });
});
