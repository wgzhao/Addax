import { describe, expect, it } from 'vitest';
import type { PluginDescriptor } from '@/types';
import {
  detectJdbcPlugin,
  endpointSummary,
  extractEsEndpoints,
  extractJdbcUrl,
  extractMongoAddresses,
  inferConnectionTypeFromPlugin,
} from '@/lib/plugin-detect';

const mkPlugin = (name: string, kind: 'reader' | 'writer'): PluginDescriptor => ({
  name,
  kind,
  family: 'jdbc',
});

describe('detectJdbcPlugin', () => {
  it('returns null for empty or whitespace URLs', () => {
    expect(detectJdbcPlugin('', 'reader', [])).toBeNull();
    expect(detectJdbcPlugin('   ', 'writer', [])).toBeNull();
  });

  it('detects specific dialects case-insensitively when plugin list is empty', () => {
    expect(detectJdbcPlugin('JDBC:PostgreSQL://db:5432/app', 'reader', [])).toEqual({
      dialect: 'PostgreSQL',
      plugin: 'postgresqlreader',
      supported: true,
    });
    expect(detectJdbcPlugin('jdbc:mariadb://db:3306/app', 'writer', [])).toEqual({
      dialect: 'MySQL',
      plugin: 'mysqlwriter',
      supported: true,
    });
    expect(detectJdbcPlugin('jdbc:hive2://hs2:10000/default', 'writer', [])).toEqual({
      dialect: 'Hive',
      plugin: 'hdfswriter',
      supported: true,
    });
  });

  it('honors explicit DORIS type over shared mysql jdbc prefix', () => {
    const plugins = [mkPlugin('doriswriter', 'writer'), mkPlugin('mysqlwriter', 'writer')];
    expect(detectJdbcPlugin('jdbc:mysql://fe:9030/db', 'writer', plugins, 'DORIS')).toEqual({
      dialect: 'Doris / StarRocks',
      plugin: 'doriswriter',
      supported: true,
    });

    const onlyMysql = [mkPlugin('mysqlwriter', 'writer')];
    const res = detectJdbcPlugin('jdbc:mysql://fe:9030/db', 'writer', onlyMysql, 'DORIS');
    expect(res?.plugin).toBe('mysqlwriter');
    expect(res?.supported).toBe(true);
    expect(res?.note).toContain('doriswriter');
  });

  it('falls back to jdbc bridge when dialect plugin is unavailable', () => {
    const bridgeOnly = [mkPlugin('jdbcbridgereader', 'reader')];
    const res = detectJdbcPlugin('jdbc:oracle:thin:@host:1521:orcl', 'reader', bridgeOnly);
    expect(res?.plugin).toBe('jdbcbridgereader');
    expect(res?.supported).toBe(true);
    expect(res?.note).toContain('JDBC Bridge');

    const unknown = detectJdbcPlugin('jdbc:customdb://host/db', 'reader', bridgeOnly);
    expect(unknown?.dialect).toBe('通用 JDBC');
    expect(unknown?.plugin).toBe('jdbcbridgereader');
  });

  it('marks non-jdbc URLs as invalid', () => {
    const res = detectJdbcPlugin('http://localhost:8080', 'reader', []);
    expect(res?.supported).toBe(false);
    expect(res?.dialect).toBe('无效地址');
  });
});

describe('inferConnectionTypeFromPlugin', () => {
  it('classifies mongo, es, hdfs, doris writer, jdbc and custom plugins', () => {
    expect(inferConnectionTypeFromPlugin('mongodbreader', 'reader')).toBe('MONGODB');
    expect(inferConnectionTypeFromPlugin('esreader', 'reader')).toBe('ELASTICSEARCH');
    expect(inferConnectionTypeFromPlugin('hdfswriter', 'writer')).toBe('HDFS');
    expect(inferConnectionTypeFromPlugin('doriswriter', 'writer')).toBe('DORIS');
    expect(inferConnectionTypeFromPlugin('dorisreader', 'reader')).toBe('CUSTOM');
    expect(inferConnectionTypeFromPlugin('postgresqlreader', 'reader')).toBe('JDBC');
    expect(inferConnectionTypeFromPlugin('customreader', 'reader', { jdbcUrl: 'jdbc:x://y' })).toBe('JDBC');
    expect(inferConnectionTypeFromPlugin('customreader', 'reader')).toBe('CUSTOM');
    expect(inferConnectionTypeFromPlugin('', 'reader')).toBe('JDBC');
  });
});

describe('endpoint extractors and summary', () => {
  it('extracts jdbc url from connection array or top-level field', () => {
    expect(extractJdbcUrl({ connection: [{ jdbcUrl: ['jdbc:mysql://a/b'] }] })).toBe('jdbc:mysql://a/b');
    expect(extractJdbcUrl({ connection: [{ jdbcUrl: 'jdbc:postgresql://a/b' }] })).toBe('jdbc:postgresql://a/b');
    expect(extractJdbcUrl({ jdbcUrl: ['jdbc:sqlite:test.db'] })).toBe('jdbc:sqlite:test.db');
    expect(extractJdbcUrl(null)).toBe('');
  });

  it('extracts mongo and elasticsearch endpoints', () => {
    expect(extractMongoAddresses({ address: ['h1:27017', 'h2:27017'] })).toBe('h1:27017,h2:27017');
    expect(extractMongoAddresses({ connection: [{ address: 'h1:27017' }] })).toBe('h1:27017');
    expect(extractEsEndpoints({ endpoints: ['http://es1:9200', '', 'http://es2:9200'] })).toBe(
      'http://es1:9200,http://es2:9200'
    );
    expect(extractEsEndpoints({ url: 'http://es:9200' })).toBe('http://es:9200');
  });

  it('builds endpoint summary with priority order and fallback', () => {
    expect(endpointSummary({ jdbcUrl: 'jdbc:mysql://db/t', defaultFS: 'hdfs://nn' })).toBe('jdbc:mysql://db/t');
    expect(endpointSummary({ address: ['m:27017'], database: 'biz' })).toBe('m:27017/biz');
    expect(endpointSummary({ defaultFS: 'hdfs://nn:8020', path: '/ods' })).toBe('hdfs://nn:8020/ods');
    expect(endpointSummary({ endpoint: 'http://es:9200' })).toBe('http://es:9200');
    expect(endpointSummary({}, 'fallback-id')).toBe('fallback-id');
    expect(endpointSummary(null)).toBe('-');
  });
});
