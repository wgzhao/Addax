import { describe, expect, it } from 'vitest';
import type { DataSource } from '@/types';
import {
  buildTargetOptionsPayload,
  createInitialBatchConfig,
  defaultFilterForSource,
  inheritHdfsDefaults,
  isCaseInsensitiveTarget,
  isDatePartitionType,
  isUnsupportedConstantColumnSource,
  normalizePartitionBindings,
  renderTargetTableName,
  resolveTargetKind,
  splitCommaIdentifiers,
} from '@/lib/target-options';

const mkDs = (overrides: Partial<DataSource> = {}): DataSource => ({
  id: 'ds-1',
  name: 'ds',
  plugin: 'mysqlreader',
  kind: 'reader',
  config: {},
  enabled: true,
  ...overrides,
} as DataSource);

describe('target kind and source defaults', () => {
  it('resolves HDFS, DORIS and RDBMS target kinds', () => {
    expect(resolveTargetKind(mkDs({ plugin: 'hdfswriter', kind: 'writer' }))).toBe('HDFS');
    expect(resolveTargetKind(mkDs({ targetFamily: 'hdfs', plugin: 'custom', kind: 'writer' }))).toBe('HDFS');
    expect(resolveTargetKind(mkDs({ plugin: 'doriswriter', kind: 'writer' }))).toBe('DORIS');
    expect(resolveTargetKind(mkDs({ plugin: 'starrockswriter', kind: 'writer' }))).toBe('DORIS');
    expect(resolveTargetKind(mkDs({ plugin: 'postgresqlwriter', kind: 'writer' }))).toBe('RDBMS');
    expect(isCaseInsensitiveTarget(mkDs({ plugin: 'hdfswriter', kind: 'writer' }))).toBe(true);
    expect(isCaseInsensitiveTarget(mkDs({ plugin: 'mysqlwriter', kind: 'writer' }))).toBe(false);
  });

  it('picks default filters and flags ES constant-column limitation', () => {
    expect(defaultFilterForSource(mkDs({ plugin: 'esreader' }))).toBe('{"match_all":{}}');
    expect(defaultFilterForSource(mkDs({ plugin: 'mongodbreader' }))).toBe('{}');
    expect(defaultFilterForSource(mkDs({ plugin: 'mysqlreader' }))).toBe('1=1');
    expect(isUnsupportedConstantColumnSource(mkDs({ plugin: 'elasticsearchreader' }))).toBe(true);
    expect(isUnsupportedConstantColumnSource(mkDs({ plugin: 'mysqlreader' }))).toBe(false);
  });

  it('inherits valid HDFS format and compression defaults', () => {
    expect(inheritHdfsDefaults(mkDs({ config: { fileType: 'parquet', compress: 'zstd' } }))).toEqual({
      storageFormat: 'PARQUET',
      compressFormat: 'ZSTD',
    });
    expect(inheritHdfsDefaults(mkDs({ config: { fileType: 'invalid', compress: 'bzip2' } }))).toEqual({
      storageFormat: 'ORC',
      compressFormat: 'LZ4',
    });
  });
});

describe('table templates, target options and partitions', () => {
  it('renders target table templates and splits identifiers', () => {
    expect(renderTargetTableName('ods_${db}_${table}', 'orders', 'sales')).toBe('ods_sales_orders');
    expect(renderTargetTableName('   ', 'orders', 'sales')).toBe('orders');
    expect(splitCommaIdentifiers('id, name，dt  code')).toEqual(['id', 'name', 'dt', 'code']);
  });

  it('builds structured target options payloads per target kind', () => {
    const hdfsCfg = createInitialBatchConfig(mkDs(), mkDs({ plugin: 'hdfswriter', kind: 'writer' }));
    expect(buildTargetOptionsPayload('HDFS', hdfsCfg, false)).toEqual({
      hdfs: { storageFormat: 'ORC', compressFormat: 'LZ4', partitionCreationMode: 'PLATFORM' },
    });

    const dorisCfg = createInitialBatchConfig(mkDs(), mkDs({ plugin: 'doriswriter', kind: 'writer' }));
    dorisCfg.rdbms.businessDateColumn = 'biz_dt';
    dorisCfg.doris.keyColumnsText = 'id, dt';
    dorisCfg.doris.replicationNum = '3';
    dorisCfg.doris.partitionMode = 'DYNAMIC';
    dorisCfg.doris.partitionColumn = 'dt';
    const payload = buildTargetOptionsPayload('DORIS', dorisCfg, false);
    expect(payload.rdbms).toEqual({ businessDateColumn: 'biz_dt', createPrimaryKey: true });
    expect(payload.doris).toMatchObject({
      keyColumns: ['id', 'dt'],
      replicationNum: 3,
      partitionMode: 'DYNAMIC',
      partitionColumn: 'dt',
      partitionPrefix: 'p',
    });

    const disabledBiz = buildTargetOptionsPayload('DORIS', dorisCfg, true);
    expect(disabledBiz.rdbms).toEqual({ createPrimaryKey: true });
  });

  it('normalizes partition bindings only for HDFS targets', () => {
    const parts = [
      { ordinalNo: 9, partitionName: ' logdate ', partitionType: '', valueType: 'BIZ_DATE', constantValue: 'x', dateFormat: '' },
      { ordinalNo: 10, partitionName: 'env', partitionType: 'string', valueType: 'CONSTANT', constantValue: ' prod ', dateFormat: 'yyyyMMdd' },
      { ordinalNo: 11, partitionName: '   ', partitionType: 'string', valueType: 'CONSTANT', constantValue: 'drop' },
    ];
    expect(isDatePartitionType('BIZ_DATE')).toBe(true);
    expect(isDatePartitionType('CONSTANT')).toBe(false);
    expect(normalizePartitionBindings('RDBMS', parts)).toEqual([]);
    expect(normalizePartitionBindings('HDFS', parts)).toEqual([
      { ordinalNo: 1, partitionName: 'logdate', partitionType: 'string', valueType: 'BIZ_DATE', constantValue: '', dateFormat: 'yyyyMMdd' },
      { ordinalNo: 2, partitionName: 'env', partitionType: 'string', valueType: 'CONSTANT', constantValue: 'prod', dateFormat: '' },
    ]);
  });
});
