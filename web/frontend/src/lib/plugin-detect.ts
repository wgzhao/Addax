import type { PluginDescriptor } from '@/types';

export type ConnectionType = 'JDBC' | 'DORIS' | 'MONGODB' | 'ELASTICSEARCH' | 'HDFS' | 'CUSTOM';

export interface DetectedPlugin {
  dialect: string;
  plugin: string;
  supported: boolean;
  note?: string;
}

interface JdbcRule {
  dialect: string;
  match: (lowerUrl: string) => boolean;
  reader: string;
  writer: string;
}

const JDBC_RULES: JdbcRule[] = [
  { dialect: 'OceanBase', match: u => u.startsWith('jdbc:oceanbase:'), reader: 'oceanbasereader', writer: 'oceanbasewriter' },
  { dialect: 'PostgreSQL', match: u => u.startsWith('jdbc:postgresql:') || u.startsWith('jdbc:pgsql:'), reader: 'postgresqlreader', writer: 'postgresqlwriter' },
  { dialect: 'Greenplum', match: u => u.startsWith('jdbc:pivotal:greenplum:') || u.startsWith('jdbc:greenplum:'), reader: 'greenplumreader', writer: 'greenplumwriter' },
  { dialect: 'ClickHouse', match: u => u.startsWith('jdbc:clickhouse:') || u.startsWith('jdbc:ch:'), reader: 'clickhousereader', writer: 'clickhousewriter' },
  { dialect: 'MySQL', match: u => u.startsWith('jdbc:mysql:') || u.startsWith('jdbc:mariadb:'), reader: 'mysqlreader', writer: 'mysqlwriter' },
  { dialect: 'Oracle', match: u => u.startsWith('jdbc:oracle:'), reader: 'oraclereader', writer: 'oraclewriter' },
  { dialect: 'SQL Server', match: u => u.startsWith('jdbc:sqlserver:') || u.startsWith('jdbc:microsoft:sqlserver:'), reader: 'sqlserverreader', writer: 'sqlserverwriter' },
  { dialect: 'SQLite', match: u => u.startsWith('jdbc:sqlite:'), reader: 'sqlitereader', writer: 'sqlitewriter' },
  { dialect: 'DM (达梦)', match: u => u.startsWith('jdbc:dm:'), reader: 'dmreader', writer: 'dmwriter' },
  { dialect: 'KingbaseES', match: u => u.startsWith('jdbc:kingbase'), reader: 'kingbasereader', writer: 'kingbasewriter' },
  { dialect: 'DB2', match: u => u.startsWith('jdbc:db2:'), reader: 'db2reader', writer: 'db2writer' },
  { dialect: 'Sybase', match: u => u.startsWith('jdbc:sybase:'), reader: 'sybasereader', writer: 'sybasewriter' },
  { dialect: 'SAP HANA', match: u => u.startsWith('jdbc:sap:'), reader: 'hanareader', writer: 'hanawriter' },
  { dialect: 'StarRocks', match: u => u.startsWith('jdbc:starrocks:'), reader: 'starrocksreader', writer: 'starrockswriter' },
  { dialect: 'Doris', match: u => u.startsWith('jdbc:doris:'), reader: 'dorisreader', writer: 'doriswriter' },
  { dialect: 'Hive', match: u => u.startsWith('jdbc:hive2:') || u.startsWith('jdbc:hive:'), reader: 'hdfsreader', writer: 'hdfswriter' },
  { dialect: 'Trino/Presto', match: u => u.startsWith('jdbc:trino:') || u.startsWith('jdbc:presto:'), reader: 'jdbcbridgereader', writer: 'jdbcbridgewriter' },
];

export function detectJdbcPlugin(
  url: string,
  kind: 'reader' | 'writer',
  plugins: PluginDescriptor[],
  explicitType?: ConnectionType
): DetectedPlugin | null {
  const trimmed = (url || '').trim();
  if (!trimmed) return null;
  const lower = trimmed.toLowerCase();
  const hasPlugin = (name: string) =>
    plugins.length === 0 || plugins.some(p => p.name === name && p.kind === kind);

  // Doris/StarRocks share jdbc:mysql://; honor explicit target type.
  if (explicitType === 'DORIS') {
    const plugin = kind === 'writer' ? 'doriswriter' : 'dorisreader';
    const fallback = kind === 'writer' ? 'mysqlwriter' : 'mysqlreader';
    if (hasPlugin(plugin)) {
      return { dialect: 'Doris / StarRocks', plugin, supported: true };
    }
    return {
      dialect: 'Doris / StarRocks',
      plugin: hasPlugin(fallback) ? fallback : plugin,
      supported: hasPlugin(fallback),
      note: `当前后端未内置 ${plugin}，将使用 ${fallback}`,
    };
  }

  for (const rule of JDBC_RULES) {
    if (rule.match(lower)) {
      const candidate = kind === 'writer' ? rule.writer : rule.reader;
      if (hasPlugin(candidate)) {
        return { dialect: rule.dialect, plugin: candidate, supported: true };
      }
      const bridge = kind === 'writer' ? 'jdbcbridgewriter' : 'jdbcbridgereader';
      if (hasPlugin(bridge)) {
        return {
          dialect: rule.dialect,
          plugin: bridge,
          supported: true,
          note: `${rule.dialect} 将通过 JDBC Bridge (${bridge}) 接入`,
        };
      }
      return { dialect: rule.dialect, plugin: candidate, supported: false, note: `未注册插件 ${candidate}` };
    }
  }

  if (lower.startsWith('jdbc:')) {
    const bridge = kind === 'writer' ? 'jdbcbridgewriter' : 'jdbcbridgereader';
    if (hasPlugin(bridge)) {
      return {
        dialect: '通用 JDBC',
        plugin: bridge,
        supported: true,
        note: '未匹配专用方言，将通过 JDBC Bridge 接入',
      };
    }
    return { dialect: '未知 JDBC', plugin: bridge, supported: false };
  }

  return { dialect: '无效地址', plugin: '', supported: false, note: 'JDBC URL 应以 jdbc: 开头' };
}

export function inferConnectionTypeFromPlugin(
  pluginName: string,
  kind: 'reader' | 'writer',
  config?: Record<string, any>
): ConnectionType {
  const p = (pluginName || '').toLowerCase();
  if (p.includes('mongo')) return 'MONGODB';
  if (p.includes('elasticsearch') || p === 'esreader' || p === 'eswriter') return 'ELASTICSEARCH';
  if (p.includes('hdfs') || p.includes('hive')) return 'HDFS';
  if (kind === 'writer' && (p.includes('doris') || p.includes('starrocks'))) return 'DORIS';
  if (
    /jdbc|rdbms|mysql|postgres|oracle|sqlserver|clickhouse|sqlite|greenplum|dm|kingbase|db2|sybase|oceanbase|hana/.test(p) ||
    (config && (Array.isArray(config.connection) || typeof config.jdbcUrl === 'string'))
  ) {
    return 'JDBC';
  }
  return p ? 'CUSTOM' : 'JDBC';
}

export function extractJdbcUrl(config?: Record<string, any> | null): string {
  if (!config) return '';
  if (Array.isArray(config.connection) && config.connection.length > 0) {
    const c0 = config.connection[0];
    if (c0) {
      if (Array.isArray(c0.jdbcUrl) && c0.jdbcUrl.length > 0) return String(c0.jdbcUrl[0] || '');
      if (typeof c0.jdbcUrl === 'string') return c0.jdbcUrl;
    }
  }
  if (Array.isArray(config.jdbcUrl) && config.jdbcUrl.length > 0) return String(config.jdbcUrl[0] || '');
  if (typeof config.jdbcUrl === 'string') return config.jdbcUrl;
  return '';
}

export function extractMongoAddresses(config?: Record<string, any> | null): string {
  if (!config) return '';
  if (Array.isArray(config.address)) return config.address.join(',');
  if (typeof config.address === 'string') return config.address;
  if (Array.isArray(config.connection) && config.connection[0]?.address) {
    const addr = config.connection[0].address;
    return Array.isArray(addr) ? addr.join(',') : String(addr);
  }
  return '';
}

export function extractEsEndpoints(config?: Record<string, any> | null): string {
  if (!config) return '';
  if (Array.isArray(config.endpoints)) return config.endpoints.filter(Boolean).join(',');
  if (typeof config.endpoints === 'string' && config.endpoints.trim()) return config.endpoints.trim();
  if (typeof config.endpoint === 'string' && config.endpoint.trim()) return config.endpoint.trim();
  if (typeof config.url === 'string' && config.url.trim()) return config.url.trim();
  return '';
}

export function endpointSummary(config?: Record<string, any> | null, fallback?: string): string {
  const c = config || {};
  const jdbcUrl = extractJdbcUrl(c);
  if (jdbcUrl) return jdbcUrl;
  const mongoAddr = extractMongoAddresses(c);
  if (mongoAddr) return c.database ? `${mongoAddr}/${c.database}` : mongoAddr;
  if (c.defaultFS) {
    const p = c.path || c.hdfsPrefix || '';
    return p ? `${c.defaultFS}${p}` : String(c.defaultFS);
  }
  const esEp = extractEsEndpoints(c);
  if (esEp) return esEp;
  if (c.path || c.hdfsPrefix) return String(c.path || c.hdfsPrefix);
  return fallback || '-';
}
