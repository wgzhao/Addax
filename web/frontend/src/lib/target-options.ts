import type { DataSource, PartitionBinding } from '@/types';

export type TargetKind = 'HDFS' | 'DORIS' | 'RDBMS';

export interface HdfsOptionsState {
  storageFormat: string;
  compressFormat: string;
  partitionCreationMode: 'PLATFORM' | 'EXTERNAL';
}

export interface RdbmsOptionsState {
  businessDateColumn: string;
  createPrimaryKey: boolean;
}

export interface DorisOptionsState {
  keyModel: 'AUTO' | 'UNIQUE' | 'DUPLICATE';
  keyColumnsText: string;
  distributionType: 'HASH' | 'RANDOM';
  distributionColumnsText: string;
  buckets: string;
  replicationNum: string;
  partitionMode: 'NONE' | 'DYNAMIC';
  partitionColumn: string;
  partitionStart: number;
  partitionEnd: number;
  partitionPrefix: string;
}

export interface BatchConfigState {
  schemaMode: 'MANAGED' | 'EXTERNAL';
  tableNameTemplate: string;
  writeMode: string;
  scheduleCron: string;
  filter: string;
  hdfs: HdfsOptionsState;
  rdbms: RdbmsOptionsState;
  doris: DorisOptionsState;
  partitions: PartitionBinding[];
}

export const HDFS_STORAGE_FORMATS = ['ORC', 'PARQUET', 'TEXT'] as const;

export const HDFS_COMPRESS_FORMATS: Record<string, string[]> = {
  ORC: ['LZ4', 'SNAPPY', 'ZLIB', 'ZSTD', 'NONE'],
  PARQUET: ['LZ4', 'SNAPPY', 'GZIP', 'ZSTD', 'NONE'],
  TEXT: ['NONE', 'GZIP', 'BZIP2', 'LZ4'],
};

export const PARTITION_VALUE_TYPES = [
  { value: 'BIZ_DATE', label: '业务日期 (BIZ_DATE)', isDate: true },
  { value: 'NATURAL_DATE', label: '自然日 (NATURAL_DATE)', isDate: true },
  { value: 'WORK_DATE', label: '工作日 (WORK_DATE)', isDate: true },
  { value: 'TRADE_DATE', label: '交易日 (TRADE_DATE)', isDate: true },
  { value: 'CONSTANT', label: '常量值 (CONSTANT)', isDate: false },
] as const;

export function isDatePartitionType(valueType: string): boolean {
  return valueType !== 'CONSTANT';
}

export function resolveTargetKind(target?: DataSource | null): TargetKind {
  if (!target) return 'RDBMS';
  const family = (target.targetFamily || '').toUpperCase();
  const plugin = (target.plugin || '').toLowerCase();
  if (family === 'HDFS' || plugin.includes('hdfs') || plugin.includes('hive')) {
    return 'HDFS';
  }
  if (plugin.includes('doris') || plugin.includes('starrocks')) {
    return 'DORIS';
  }
  return 'RDBMS';
}

export function isCaseInsensitiveTarget(target?: DataSource | null): boolean {
  return resolveTargetKind(target) === 'HDFS';
}

export function isUnsupportedConstantColumnSource(source?: DataSource | null): boolean {
  const p = (source?.plugin || '').toLowerCase().trim();
  return p === 'esreader' || p === 'elasticsearchreader' || p.startsWith('elasticsearch');
}

export function defaultFilterForSource(source?: DataSource | null): string {
  const p = (source?.plugin || '').toLowerCase().trim();
  if (p === 'esreader' || p === 'elasticsearchreader' || p.startsWith('elasticsearch')) {
    return '{"match_all":{}}';
  }
  if (p.includes('mongo')) {
    return '{}';
  }
  return '1=1';
}

export function inheritHdfsDefaults(target?: DataSource | null): {
  storageFormat: string;
  compressFormat: string;
} {
  const cfg = target?.config || {};
  const rawFormat = String(cfg.fileType || cfg.storageFormat || 'ORC').toUpperCase();
  const storageFormat = HDFS_STORAGE_FORMATS.includes(rawFormat as (typeof HDFS_STORAGE_FORMATS)[number])
    ? rawFormat
    : 'ORC';
  const rawCompress = String(cfg.compress || cfg.compressFormat || '').toUpperCase();
  const allowed = HDFS_COMPRESS_FORMATS[storageFormat] || ['LZ4', 'SNAPPY', 'NONE'];
  const compressFormat = allowed.includes(rawCompress) ? rawCompress : allowed[0];
  return { storageFormat, compressFormat };
}

export function createInitialBatchConfig(
  source?: DataSource | null,
  target?: DataSource | null
): BatchConfigState {
  const hdfsDefaults = inheritHdfsDefaults(target);
  const kind = resolveTargetKind(target);
  return {
    schemaMode: 'MANAGED',
    tableNameTemplate: '${table}',
    writeMode: 'overwrite',
    scheduleCron: '',
    filter: defaultFilterForSource(source),
    hdfs: {
      storageFormat: hdfsDefaults.storageFormat,
      compressFormat: hdfsDefaults.compressFormat,
      partitionCreationMode: 'PLATFORM',
    },
    rdbms: {
      businessDateColumn: '',
      createPrimaryKey: true,
    },
    doris: {
      keyModel: 'AUTO',
      keyColumnsText: '',
      distributionType: 'HASH',
      distributionColumnsText: '',
      buckets: 'AUTO',
      replicationNum: '',
      partitionMode: 'NONE',
      partitionColumn: '',
      partitionStart: -7,
      partitionEnd: 3,
      partitionPrefix: 'p',
    },
    partitions:
      kind === 'HDFS'
        ? [
            {
              ordinalNo: 1,
              partitionName: 'logdate',
              partitionType: 'string',
              valueType: 'BIZ_DATE',
              dateFormat: 'yyyyMMdd',
            },
          ]
        : [],
  };
}

export function renderTargetTableName(
  template: string,
  sourceTable: string,
  sourceSchema: string
): string {
  const tpl = template.trim() || '${table}';
  return tpl
    .replace(/\$\{table\}/gi, sourceTable)
    .replace(/\$\{db\}/gi, sourceSchema || '')
    .trim();
}

export function splitCommaIdentifiers(raw: string): string[] {
  return raw
    .split(/[,，\s]+/)
    .map(s => s.trim())
    .filter(Boolean);
}

export function buildTargetOptionsPayload(
  targetKind: TargetKind,
  config: BatchConfigState,
  disableBusinessDate: boolean
): Record<string, any> {
  if (targetKind === 'HDFS') {
    return {
      hdfs: {
        storageFormat: config.hdfs.storageFormat,
        compressFormat: config.hdfs.compressFormat,
        partitionCreationMode: config.hdfs.partitionCreationMode,
      },
    };
  }

  const out: Record<string, any> = {};
  const bizCol = disableBusinessDate ? '' : config.rdbms.businessDateColumn.trim();
  out.rdbms = {
    ...(bizCol ? { businessDateColumn: bizCol } : {}),
    createPrimaryKey: config.rdbms.createPrimaryKey,
  };

  if (targetKind === 'DORIS') {
    const doris: Record<string, any> = {
      keyModel: config.doris.keyModel,
      distributionType: config.doris.distributionType,
      buckets: config.doris.buckets.trim() || 'AUTO',
      partitionMode: config.doris.partitionMode,
    };
    const keyCols = splitCommaIdentifiers(config.doris.keyColumnsText);
    if (keyCols.length > 0) doris.keyColumns = keyCols;
    const distCols = splitCommaIdentifiers(config.doris.distributionColumnsText);
    if (distCols.length > 0) doris.distributionColumns = distCols;
    const rep = config.doris.replicationNum.trim();
    if (rep !== '' && !Number.isNaN(Number(rep))) {
      doris.replicationNum = Number(rep);
    }
    if (config.doris.partitionMode === 'DYNAMIC') {
      doris.partitionColumn = config.doris.partitionColumn.trim();
      doris.partitionStart = Number(config.doris.partitionStart);
      doris.partitionEnd = Number(config.doris.partitionEnd);
      doris.partitionPrefix = config.doris.partitionPrefix.trim() || 'p';
    }
    out.doris = doris;
  }

  return out;
}

export function normalizePartitionBindings(
  targetKind: TargetKind,
  partitions: PartitionBinding[]
): PartitionBinding[] {
  if (targetKind !== 'HDFS') return [];
  return partitions
    .map((p, idx) => ({
      ordinalNo: idx + 1,
      partitionName: p.partitionName.trim(),
      partitionType: (p.partitionType || 'string').trim() || 'string',
      valueType: p.valueType,
      constantValue: p.valueType === 'CONSTANT' ? (p.constantValue || '').trim() : '',
      dateFormat: p.valueType === 'CONSTANT' ? '' : (p.dateFormat || 'yyyyMMdd').trim() || 'yyyyMMdd',
    }))
    .filter(p => p.partitionName !== '');
}
