import { useEffect, useMemo, useState } from 'react';
import { AlertTriangle, Eye, EyeOff, Loader2, PlugZap, Plus, X } from 'lucide-react';
import { toast } from 'sonner';
import { Alert } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogBody,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { NativeSelect } from '@/components/ui/native-select';
import { Switch } from '@/components/ui/switch';
import { Textarea } from '@/components/ui/textarea';
import { analyzeWorkerLabels, labelsToList, parseLabelsList, prettyJSON } from '@/lib/format';
import {
  detectJdbcPlugin,
  extractEsEndpoints,
  extractJdbcUrl,
  extractMongoAddresses,
  inferConnectionTypeFromPlugin,
  type ConnectionType,
} from '@/lib/plugin-detect';
import { dataSourceService, systemService } from '@/services';
import type { DataSource, DataSourcePayload, PluginDescriptor, WorkerInfo } from '@/types';

interface DataSourceDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  kind: 'reader' | 'writer';
  item: DataSource | null;
  plugins: PluginDescriptor[];
  onSaved: () => void;
}

export function DataSourceDialog({
  open,
  onOpenChange,
  kind,
  item,
  plugins,
  onSaved,
}: DataSourceDialogProps) {
  const kindLabel = kind === 'writer' ? '目标端' : '采集源';
  const isEditing = Boolean(item?.id);

  const [saving, setSaving] = useState(false);
  const [testing, setTesting] = useState(false);
  const [showPassword, setShowPassword] = useState(false);
  const [showRawJson, setShowRawJson] = useState(false);
  const [jsonError, setJsonError] = useState('');
  const [testResult, setTestResult] = useState<{ ok: boolean; message: string } | null>(null);
  const [workers, setWorkers] = useState<WorkerInfo[]>([]);
  const [workersLoading, setWorkersLoading] = useState(false);
  const [workersError, setWorkersError] = useState(false);
  const [customLabelInput, setCustomLabelInput] = useState('');

  const [name, setName] = useState('');
  const [scheduleCron, setScheduleCron] = useState('');
  const [calendar, setCalendar] = useState('');
  const [maxConcurrency, setMaxConcurrency] = useState(0);
  const [enabled, setEnabled] = useState(true);
  const [isDefault, setIsDefault] = useState(false);
  const [description, setDescription] = useState('');

  const [connectionType, setConnectionType] = useState<ConnectionType>('JDBC');
  const [customPlugin, setCustomPlugin] = useState('');
  const [extraOptionsText, setExtraOptionsText] = useState('');
  const [rawJsonText, setRawJsonText] = useState('{}');
  const [selectedLabels, setSelectedLabels] = useState<string[]>([]);

  // Structured connection state
  const [jdbcUrl, setJdbcUrl] = useState('');
  const [dorisLoadUrl, setDorisLoadUrl] = useState('');
  const [username, setUsername] = useState('');
  const [password, setPassword] = useState('');
  const [fetchSize, setFetchSize] = useState(1024);

  const [mongoAddress, setMongoAddress] = useState('');
  const [mongoDb, setMongoDb] = useState('');
  const [mongoAuthDb, setMongoAuthDb] = useState('admin');

  const [esEndpoint, setEsEndpoint] = useState('');

  const [hdfsDefaultFS, setHdfsDefaultFS] = useState('');
  const [hdfsHiveUrl, setHdfsHiveUrl] = useState('');
  const [hdfsPath, setHdfsPath] = useState('');
  const [hdfsFileType, setHdfsFileType] = useState('orc');
  const [hdfsCompress, setHdfsCompress] = useState('lz4');
  const [hdfsDelimiter, setHdfsDelimiter] = useState('\\t');
  const [hdfsSitePath, setHdfsSitePath] = useState('');
  const [haveKerberos, setHaveKerberos] = useState(false);
  const [krbPrincipal, setKrbPrincipal] = useState('');
  const [krbKeytab, setKrbKeytab] = useState('');
  const [krbConf, setKrbConf] = useState('');

  const populateStructured = (cfg: Record<string, any>, type: ConnectionType) => {
    setExtraOptionsText('');
    if (type === 'JDBC' || type === 'DORIS') {
      setJdbcUrl(extractJdbcUrl(cfg));
      setDorisLoadUrl(
        Array.isArray(cfg.loadUrl) ? cfg.loadUrl.filter(Boolean).join(',') : String(cfg.loadUrl || '')
      );
      setUsername(String(cfg.username || ''));
      setPassword(String(cfg.password || ''));
      setFetchSize(Number(cfg.fetchSize) || 1024);
      const { connection, jdbcUrl: _u, loadUrl: _l, username: _n, password: _p, fetchSize: _f, ...rest } = cfg;
      setExtraOptionsText(Object.keys(rest).length ? prettyJSON(rest) : '');
    } else if (type === 'MONGODB') {
      setMongoAddress(extractMongoAddresses(cfg));
      setMongoDb(String(cfg.database || cfg.connection?.[0]?.database || ''));
      setMongoAuthDb(String(cfg.authDb || cfg.connection?.[0]?.authDb || 'admin'));
      setUsername(String(cfg.username || ''));
      setPassword(String(cfg.password || ''));
      const { address, database, authDb, username: _n, password: _p, connection, ...rest } = cfg;
      setExtraOptionsText(Object.keys(rest).length ? prettyJSON(rest) : '');
    } else if (type === 'ELASTICSEARCH') {
      setEsEndpoint(extractEsEndpoints(cfg));
      setUsername(String(cfg.username || ''));
      setPassword(String(cfg.password || ''));
      const { endpoint, endpoints: _eps, username: _n, password: _p, ...rest } = cfg;
      setExtraOptionsText(Object.keys(rest).length ? prettyJSON(rest) : '');
    } else if (type === 'HDFS') {
      setHdfsDefaultFS(String(cfg.defaultFS || ''));
      setHdfsHiveUrl(String(cfg.url || cfg.jdbcUrl || cfg.hiveUrl || ''));
      setHdfsPath(String(cfg.path || cfg.hdfsPrefix || ''));
      setUsername(String(cfg.username || cfg.hadoopUser || ''));
      setPassword(String(cfg.password || ''));
      setHdfsFileType(String(cfg.fileType || cfg.storageFormat || 'orc'));
      setHdfsCompress(String(cfg.compress || cfg.compressFormat || 'lz4'));
      setHdfsDelimiter(String(cfg.fieldDelimiter || '\\t'));
      setHdfsSitePath(String(cfg.hdfsSitePath || ''));
      setHaveKerberos(Boolean(cfg.haveKerberos ?? cfg.enableKerberos));
      setKrbPrincipal(String(cfg.kerberosPrincipal || ''));
      setKrbKeytab(String(cfg.kerberosKeytabFilePath || ''));
      setKrbConf(String(cfg.kerberosKrb5ConfPath || ''));
      const {
        defaultFS, url: _hu, jdbcUrl: _hju, hiveUrl: _hvu,
        path, hdfsPrefix: _hp, username: _n, hadoopUser, password: _p,
        fileType, storageFormat: _sf, compress, compressFormat: _cf, fieldDelimiter,
        hdfsSitePath: _s, haveKerberos: _hk, enableKerberos: _ek,
        kerberosPrincipal, kerberosKeytabFilePath, kerberosKrb5ConfPath,
        ...rest
      } = cfg;
      setExtraOptionsText(Object.keys(rest).length ? prettyJSON(rest) : '');
    }
  };

  useEffect(() => {
    if (!open) return;
    setTestResult(null);
    setJsonError('');
    setShowPassword(false);
    setShowRawJson(false);

    if (item) {
      setName(item.name || '');
      setScheduleCron(item.scheduleCron || '');
      setCalendar(item.calendar || '');
      setMaxConcurrency(item.maxConcurrency || 0);
      setEnabled(item.enabled !== false);
      setIsDefault(Boolean(item.isDefault));
      setDescription(item.description || '');
      setSelectedLabels(labelsToList(item.workerLabels));
      const inferred = inferConnectionTypeFromPlugin(item.plugin, kind, item.config);
      setConnectionType(inferred);
      setCustomPlugin(item.plugin || '');
      setRawJsonText(prettyJSON(item.config || {}));
      if (inferred !== 'CUSTOM') populateStructured(item.config || {}, inferred);
    } else {
      setName('');
      setScheduleCron('');
      setCalendar('');
      setMaxConcurrency(0);
      setEnabled(true);
      setIsDefault(false);
      setDescription('');
      setSelectedLabels([]);
      setConnectionType('JDBC');
      setCustomPlugin('');
      setJdbcUrl('');
      setDorisLoadUrl('');
      setUsername('');
      setPassword('');
      setFetchSize(1024);
      setMongoAddress('');
      setMongoDb('');
      setMongoAuthDb('admin');
      setEsEndpoint('');
      setHdfsDefaultFS('');
      setHdfsHiveUrl('');
      setHdfsPath('');
      setHdfsFileType('orc');
      setHdfsCompress('lz4');
      setHdfsDelimiter('\\t');
      setHdfsSitePath('');
      setHaveKerberos(false);
      setKrbPrincipal('');
      setKrbKeytab('');
      setKrbConf('');
      setExtraOptionsText('');
      setRawJsonText('{}');
    }

    setCustomLabelInput('');
    let cancelled = false;
    setWorkersLoading(true);
    setWorkersError(false);
    systemService
      .workers()
      .then(list => {
        if (!cancelled) setWorkers(list);
      })
      .catch(() => {
        if (!cancelled) {
          setWorkers([]);
          setWorkersError(true);
        }
      })
      .finally(() => {
        if (!cancelled) setWorkersLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [open, item, kind]);

  const pluginOptions = useMemo(
    () => plugins.filter(p => p.kind === kind),
    [plugins, kind]
  );

  const detected = useMemo(() => {
    if (connectionType === 'JDBC' || connectionType === 'DORIS') {
      return detectJdbcPlugin(jdbcUrl, kind, plugins, connectionType);
    }
    if (connectionType === 'MONGODB') {
      return { dialect: 'MongoDB', plugin: kind === 'writer' ? 'mongodbwriter' : 'mongodbreader', supported: true };
    }
    if (connectionType === 'ELASTICSEARCH') {
      return { dialect: 'Elasticsearch', plugin: kind === 'writer' ? 'elasticsearchwriter' : 'elasticsearchreader', supported: true };
    }
    if (connectionType === 'HDFS') {
      return { dialect: 'HDFS / Hive', plugin: kind === 'writer' ? 'hdfswriter' : 'hdfsreader', supported: true };
    }
    return null;
  }, [connectionType, jdbcUrl, kind, plugins]);

  const effectivePlugin = connectionType === 'CUSTOM' ? customPlugin.trim() : detected?.plugin || '';

  const { availableLabels, missingLabels, matchedWorkers } = useMemo(
    () => analyzeWorkerLabels(workers, selectedLabels),
    [workers, selectedLabels]
  );

  const toggleLabel = (lbl: string) => {
    setSelectedLabels(prev => (prev.includes(lbl) ? prev.filter(x => x !== lbl) : [...prev, lbl]));
  };

  const addCustomLabel = () => {
    const trimmed = customLabelInput.trim();
    if (!trimmed) return;
    const eq = trimmed.indexOf('=');
    if (eq <= 0 || !trimmed.slice(0, eq).trim()) {
      toast.warning('标签格式应为 key=value，例如 zone=finance');
      return;
    }
    const normalized = `${trimmed.slice(0, eq).trim()}=${trimmed.slice(eq + 1).trim()}`;
    setSelectedLabels(prev => (prev.includes(normalized) ? prev : [...prev, normalized]));
    setCustomLabelInput('');
  };

  const buildStructuredConfig = (): Record<string, any> | null => {
    let extra: Record<string, any> = {};
    if (extraOptionsText.trim()) {
      try {
        const parsed = JSON.parse(extraOptionsText);
        if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
          toast.error('高级选项必须是 JSON 对象');
          return null;
        }
        extra = parsed;
      } catch (err) {
        toast.error(`高级选项 JSON 解析失败: ${err instanceof Error ? err.message : err}`);
        return null;
      }
    }

    if (connectionType === 'JDBC' || connectionType === 'DORIS') {
      const url = jdbcUrl.trim();
      const cfg: Record<string, any> = {
        ...extra,
        connection:
          Array.isArray(extra.connection) && extra.connection.length
            ? [{ ...extra.connection[0], jdbcUrl: [url] }]
            : [{ jdbcUrl: [url] }],
      };
      if (username.trim()) cfg.username = username.trim();
      if (password) cfg.password = password;
      if (connectionType === 'DORIS' && dorisLoadUrl.trim()) {
        cfg.loadUrl = dorisLoadUrl.split(',').map(s => s.trim()).filter(Boolean);
      }
      if (kind === 'reader' && fetchSize > 0) cfg.fetchSize = Number(fetchSize);
      return cfg;
    }

    if (connectionType === 'MONGODB') {
      const cfg: Record<string, any> = {
        ...extra,
        address: mongoAddress.split(',').map(s => s.trim()).filter(Boolean),
        database: mongoDb.trim(),
      };
      if (mongoAuthDb.trim()) cfg.authDb = mongoAuthDb.trim();
      if (username.trim()) cfg.username = username.trim();
      if (password) cfg.password = password;
      return cfg;
    }

    if (connectionType === 'ELASTICSEARCH') {
      const eps = esEndpoint.split(',').map(s => s.trim()).filter(Boolean);
      const cfg: Record<string, any> = {
        ...extra,
        endpoints: eps,
        endpoint: eps[0] || '',
      };
      if (username.trim()) cfg.username = username.trim();
      if (password) cfg.password = password;
      return cfg;
    }

    if (connectionType === 'HDFS') {
      const orig = item?.config || {};
      const legacyHdfs =
        'storageFormat' in orig || 'compressFormat' in orig || 'enableKerberos' in orig || 'hdfsPrefix' in orig;
      const cfg: Record<string, any> = { ...extra, defaultFS: hdfsDefaultFS.trim() };
      if (hdfsHiveUrl.trim()) {
        cfg['jdbcUrl' in orig && !('url' in orig) ? 'jdbcUrl' : 'url'] = hdfsHiveUrl.trim();
      }
      if (hdfsPath.trim()) {
        cfg[legacyHdfs && !('path' in orig) ? 'hdfsPrefix' : 'path'] = hdfsPath.trim();
      }
      if (username.trim()) cfg.username = username.trim();
      if (password) cfg.password = password;
      if (kind === 'writer') {
        cfg[legacyHdfs && !('fileType' in orig) ? 'storageFormat' : 'fileType'] = hdfsFileType;
        if (hdfsCompress !== 'none') {
          cfg[legacyHdfs && !('compress' in orig) ? 'compressFormat' : 'compress'] = hdfsCompress;
        }
        if (hdfsDelimiter) cfg.fieldDelimiter = hdfsDelimiter;
      }
      if (hdfsSitePath.trim()) cfg.hdfsSitePath = hdfsSitePath.trim();
      if (legacyHdfs && !('haveKerberos' in orig)) {
        cfg.enableKerberos = haveKerberos;
      } else if (haveKerberos) {
        cfg.haveKerberos = true;
      }
      if (haveKerberos) {
        if (krbPrincipal.trim()) cfg.kerberosPrincipal = krbPrincipal.trim();
        if (krbKeytab.trim()) cfg.kerberosKeytabFilePath = krbKeytab.trim();
        if (krbConf.trim()) cfg.kerberosKrb5ConfPath = krbConf.trim();
      }
      return cfg;
    }

    return extra;
  };

  const resolveConfig = (): Record<string, any> | null => {
    setJsonError('');
    if (showRawJson || connectionType === 'CUSTOM') {
      try {
        const parsed = JSON.parse(rawJsonText || '{}');
        if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
          setJsonError('config 必须是 JSON 对象');
          return null;
        }
        return parsed;
      } catch (err) {
        setJsonError(`JSON 解析失败: ${err instanceof Error ? err.message : err}`);
        return null;
      }
    }
    return buildStructuredConfig();
  };

  const toggleRawJson = () => {
    setJsonError('');
    if (!showRawJson) {
      const cfg = buildStructuredConfig();
      if (!cfg) return;
      setRawJsonText(prettyJSON(cfg));
      setShowRawJson(true);
    } else {
      try {
        const parsed = JSON.parse(rawJsonText || '{}');
        if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
          setJsonError('config 必须是 JSON 对象');
          return;
        }
        populateStructured(parsed, connectionType);
        setShowRawJson(false);
      } catch (err) {
        setJsonError(`JSON 解析失败: ${err instanceof Error ? err.message : err}`);
      }
    }
  };

  const handleTest = async () => {
    const cfg = resolveConfig();
    if (!cfg || !effectivePlugin) return;
    setTesting(true);
    setTestResult(null);
    try {
      await dataSourceService.testConnection({
        plugin: effectivePlugin,
        param: cfg,
        workerLabels: parseLabelsList(selectedLabels),
      });
      setTestResult({ ok: true, message: '连通性测试通过' });
    } catch (err) {
      setTestResult({ ok: false, message: `连通性测试失败: ${err instanceof Error ? err.message : err}` });
    } finally {
      setTesting(false);
    }
  };

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!name.trim()) {
      toast.warning('请输入名称');
      return;
    }
    if (!effectivePlugin) {
      toast.warning('未能推断插件类型，请检查连接地址或选择「其他 / 自定义插件」');
      return;
    }
    const cfg = resolveConfig();
    if (!cfg) return;

    const payload: DataSourcePayload = {
      name: name.trim(),
      plugin: effectivePlugin,
      kind,
      config: cfg,
      workerLabels: parseLabelsList(selectedLabels),
      description: description.trim() || undefined,
      enabled,
      isDefault: kind === 'writer' ? isDefault : false,
      targetFamily: kind === 'writer' ? (connectionType === 'HDFS' ? 'HDFS' : 'RDBMS') : undefined,
      scheduleCron: scheduleCron.trim() || undefined,
      calendar: calendar || undefined,
      maxConcurrency: Number(maxConcurrency) || 0,
    };

    setSaving(true);
    try {
      const saved = isEditing && item
        ? await dataSourceService.update(item.id, payload)
        : await dataSourceService.create(payload);
      toast.success(`${kindLabel}「${saved.name}」已保存 (${saved.plugin})`);
      onSaved();
      onOpenChange(false);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : `保存${kindLabel}失败`);
    } finally {
      setSaving(false);
    }
  };

  return (
    <Dialog open={open} onOpenChange={val => !saving && onOpenChange(val)}>
      <DialogContent className="max-w-3xl">
        <DialogHeader>
          <DialogTitle>{isEditing ? `编辑${kindLabel}` : `新增${kindLabel}`}</DialogTitle>
        </DialogHeader>

        <form onSubmit={e => void handleSubmit(e)} className="flex min-h-0 flex-1 flex-col">
          <DialogBody className="space-y-5">
            {/* Basic */}
            <section className="space-y-3">
              <h4 className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">基本信息</h4>
              <div className="grid grid-cols-1 gap-3 sm:grid-cols-12">
                <div className="space-y-1.5 sm:col-span-5">
                  <Label>名称 *</Label>
                  <Input
                    value={name}
                    onChange={e => setName(e.target.value)}
                    placeholder={kind === 'writer' ? '例如：ODS 数仓目标' : '例如：订单库 MySQL'}
                  />
                </div>
                <div className="space-y-1.5 sm:col-span-3">
                  <Label>默认调度</Label>
                  <Input
                    value={scheduleCron}
                    onChange={e => setScheduleCron(e.target.value)}
                    placeholder="02:30 或 Cron"
                  />
                </div>
                <div className="space-y-1.5 sm:col-span-2">
                  <Label>默认日历</Label>
                  <NativeSelect value={calendar} onChange={e => setCalendar(e.target.value)}>
                    <option value="">自然日</option>
                    <option value="WORK_DAY">工作日</option>
                    <option value="TRADE_DAY">交易日</option>
                  </NativeSelect>
                </div>
                <div className="flex items-end gap-2 pb-1.5 sm:col-span-2">
                  <Switch checked={enabled} onCheckedChange={setEnabled} id="ds-enabled" />
                  <Label htmlFor="ds-enabled">启用</Label>
                </div>
                <div className="space-y-1.5 sm:col-span-4">
                  <Label>最大并发数（0 不限）</Label>
                  <Input
                    type="number"
                    min={0}
                    value={maxConcurrency}
                    onChange={e => setMaxConcurrency(Number(e.target.value) || 0)}
                  />
                </div>
                <div className="space-y-1.5 sm:col-span-8">
                  <Label>备注说明</Label>
                  <Input value={description} onChange={e => setDescription(e.target.value)} />
                </div>
                {kind === 'writer' && (
                  <div className="flex items-center gap-2 sm:col-span-12">
                    <Switch checked={isDefault} onCheckedChange={setIsDefault} id="ds-is-default" />
                    <Label htmlFor="ds-is-default">设为默认目标端</Label>
                    <span className="text-xs text-muted-foreground">
                      （新增采集表时将默认选中此目标端，同一时间仅支持一个默认目标端）
                    </span>
                  </div>
                )}
              </div>
            </section>

            <div className="border-t border-border" />

            {/* Connection */}
            <section className="space-y-3">
              <div className="flex items-center justify-between gap-2">
                <h4 className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">连接信息</h4>
                {connectionType !== 'CUSTOM' && (
                  <Button type="button" variant="ghost" size="sm" onClick={toggleRawJson}>
                    {showRawJson ? '切换结构化表单' : '查看/编辑原始 JSON'}
                  </Button>
                )}
              </div>

              <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                <div className="space-y-1.5">
                  <Label>连接类型 *</Label>
                  <NativeSelect
                    value={connectionType}
                    onChange={e => {
                      const next = e.target.value as ConnectionType;
                      setConnectionType(next);
                      setTestResult(null);
                      setJsonError('');
                      if (next === 'CUSTOM' && !customPlugin && pluginOptions[0]) {
                        setCustomPlugin(pluginOptions[0].name);
                      }
                    }}
                  >
                    <option value="JDBC">关系型数据库 (JDBC)</option>
                    {kind === 'writer' && <option value="DORIS">Doris / StarRocks (JDBC)</option>}
                    <option value="HDFS">HDFS / Hive</option>
                    <option value="MONGODB">MongoDB</option>
                    {kind === 'reader' && <option value="ELASTICSEARCH">Elasticsearch</option>}
                    <option value="CUSTOM">其他 / 自定义插件</option>
                  </NativeSelect>
                </div>

                {connectionType === 'CUSTOM' ? (
                  <div className="space-y-1.5">
                    <Label>自定义插件 *</Label>
                    <NativeSelect value={customPlugin} onChange={e => setCustomPlugin(e.target.value)}>
                      <option value="">请选择插件</option>
                      {pluginOptions.map(p => (
                        <option key={p.name} value={p.name}>
                          {p.name} ({p.family})
                        </option>
                      ))}
                    </NativeSelect>
                  </div>
                ) : effectivePlugin ? (
                  <div className="flex flex-col justify-end gap-1 pb-1.5">
                    <span className="text-xs text-muted-foreground">匹配插件</span>
                    <Badge
                      variant={detected?.supported === false ? 'warning' : 'success'}
                      className="w-fit font-mono"
                    >
                      {detected?.dialect ? `${detected.dialect} · ` : ''}
                      {effectivePlugin}
                    </Badge>
                  </div>
                ) : null}
              </div>

              {detected?.note && (
                <Alert variant={detected.supported ? 'info' : 'warning'}>{detected.note}</Alert>
              )}

              {showRawJson || connectionType === 'CUSTOM' ? (
                <div className="space-y-1.5">
                  <Label>插件 config (JSON)</Label>
                  <Textarea
                    rows={8}
                    className="font-mono text-xs"
                    value={rawJsonText}
                    onChange={e => setRawJsonText(e.target.value)}
                  />
                  {jsonError && <p className="text-xs text-destructive">{jsonError}</p>}
                </div>
              ) : connectionType === 'JDBC' || connectionType === 'DORIS' ? (
                <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                  <div className="space-y-1.5 sm:col-span-2">
                    <Label>JDBC 连接地址 *</Label>
                    <Input
                      className="font-mono text-xs"
                      value={jdbcUrl}
                      onChange={e => setJdbcUrl(e.target.value)}
                      placeholder={
                        connectionType === 'DORIS'
                          ? 'jdbc:mysql://fe-host:9030/db'
                          : kind === 'writer'
                            ? 'jdbc:postgresql://host:5432/db'
                            : 'jdbc:mysql://host:3306/db'
                      }
                    />
                  </div>
                  <div className="space-y-1.5">
                    <Label>用户名</Label>
                    <Input
                      value={username}
                      onChange={e => setUsername(e.target.value)}
                      placeholder="SQLite 可留空"
                      autoComplete="off"
                    />
                  </div>
                  <div className="space-y-1.5">
                    <Label>密码</Label>
                    <div className="relative">
                      <Input
                        type={showPassword ? 'text' : 'password'}
                        value={password}
                        onChange={e => setPassword(e.target.value)}
                        autoComplete="new-password"
                        className="pr-9"
                      />
                      <button
                        type="button"
                        aria-label={showPassword ? '隐藏密码' : '显示密码'}
                        className="absolute right-2.5 top-1/2 -translate-y-1/2 cursor-pointer text-muted-foreground hover:text-foreground"
                        onClick={() => setShowPassword(v => !v)}
                      >
                        {showPassword ? <EyeOff className="size-4" /> : <Eye className="size-4" />}
                      </button>
                    </div>
                  </div>
                  {connectionType === 'DORIS' && (
                    <div className="space-y-1.5 sm:col-span-2">
                      <Label>FE HTTP Load 地址 (loadUrl)</Label>
                      <Input
                        className="font-mono text-xs"
                        value={dorisLoadUrl}
                        onChange={e => setDorisLoadUrl(e.target.value)}
                        placeholder="fe1:8030,fe2:8030"
                      />
                    </div>
                  )}
                  {kind === 'reader' && (
                    <div className="space-y-1.5">
                      <Label>fetchSize（可选）</Label>
                      <Input
                        type="number"
                        min={0}
                        value={fetchSize}
                        onChange={e => setFetchSize(Number(e.target.value) || 0)}
                      />
                    </div>
                  )}
                  <div className={`space-y-1.5 ${kind === 'reader' ? '' : 'sm:col-span-2'}`}>
                    <Label>高级选项 JSON（可选）</Label>
                    <Textarea
                      rows={2}
                      className="font-mono text-xs"
                      value={extraOptionsText}
                      onChange={e => setExtraOptionsText(e.target.value)}
                      placeholder='{"session": ["SET time_zone = \"+00:00\""]}'
                    />
                  </div>
                </div>
              ) : connectionType === 'MONGODB' ? (
                <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                  <div className="space-y-1.5 sm:col-span-2">
                    <Label>MongoDB 地址 *</Label>
                    <Input
                      className="font-mono text-xs"
                      value={mongoAddress}
                      onChange={e => setMongoAddress(e.target.value)}
                      placeholder="host1:27017,host2:27017"
                    />
                  </div>
                  <div className="space-y-1.5">
                    <Label>数据库 *</Label>
                    <Input value={mongoDb} onChange={e => setMongoDb(e.target.value)} placeholder="orders" />
                  </div>
                  <div className="space-y-1.5">
                    <Label>认证库 authDb</Label>
                    <Input value={mongoAuthDb} onChange={e => setMongoAuthDb(e.target.value)} placeholder="admin" />
                  </div>
                  <div className="space-y-1.5">
                    <Label>用户名</Label>
                    <Input value={username} onChange={e => setUsername(e.target.value)} />
                  </div>
                  <div className="space-y-1.5">
                    <Label>密码</Label>
                    <Input type="password" value={password} onChange={e => setPassword(e.target.value)} />
                  </div>
                </div>
              ) : connectionType === 'ELASTICSEARCH' ? (
                <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                  <div className="space-y-1.5 sm:col-span-2">
                    <Label>Elasticsearch 地址 *</Label>
                    <Input
                      className="font-mono text-xs"
                      value={esEndpoint}
                      onChange={e => setEsEndpoint(e.target.value)}
                      placeholder="http://es1:9200"
                    />
                  </div>
                  <div className="space-y-1.5">
                    <Label>用户名</Label>
                    <Input value={username} onChange={e => setUsername(e.target.value)} />
                  </div>
                  <div className="space-y-1.5">
                    <Label>密码</Label>
                    <Input type="password" value={password} onChange={e => setPassword(e.target.value)} />
                  </div>
                </div>
              ) : (
                <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                  <div className="space-y-1.5">
                    <Label>defaultFS *</Label>
                    <Input
                      className="font-mono text-xs"
                      value={hdfsDefaultFS}
                      onChange={e => setHdfsDefaultFS(e.target.value)}
                      placeholder="hdfs://nameservice1 或 file:///"
                    />
                  </div>
                  <div className="space-y-1.5">
                    <Label>基础路径</Label>
                    <Input
                      className="font-mono text-xs"
                      value={hdfsPath}
                      onChange={e => setHdfsPath(e.target.value)}
                      placeholder="/user/hive/warehouse"
                    />
                  </div>
                  {kind === 'writer' && (
                    <div className="space-y-1.5 sm:col-span-2">
                      <Label>HiveServer2 JDBC URL（平台建表 / 查表元数据）</Label>
                      <Input
                        className="font-mono text-xs"
                        value={hdfsHiveUrl}
                        onChange={e => setHdfsHiveUrl(e.target.value)}
                        placeholder="jdbc:hive2://hive-host:10000/default"
                      />
                    </div>
                  )}
                  <div className="space-y-1.5">
                    <Label>Hadoop / Hive 用户名</Label>
                    <Input value={username} onChange={e => setUsername(e.target.value)} placeholder="hdfs / hive" />
                  </div>
                  {kind === 'writer' && (
                    <div className="space-y-1.5">
                      <Label>Hive 密码（可选）</Label>
                      <div className="relative">
                        <Input
                          type={showPassword ? 'text' : 'password'}
                          value={password}
                          onChange={e => setPassword(e.target.value)}
                          autoComplete="new-password"
                          className="pr-9"
                        />
                        <button
                          type="button"
                          aria-label={showPassword ? '隐藏密码' : '显示密码'}
                          className="absolute right-2.5 top-1/2 -translate-y-1/2 cursor-pointer text-muted-foreground hover:text-foreground"
                          onClick={() => setShowPassword(v => !v)}
                        >
                          {showPassword ? <EyeOff className="size-4" /> : <Eye className="size-4" />}
                        </button>
                      </div>
                    </div>
                  )}
                  {kind === 'writer' && (
                    <>
                      <div className="space-y-1.5">
                        <Label>文件格式</Label>
                        <NativeSelect value={hdfsFileType} onChange={e => setHdfsFileType(e.target.value)}>
                          <option value="orc">orc</option>
                          <option value="parquet">parquet</option>
                          <option value="text">text</option>
                        </NativeSelect>
                      </div>
                      <div className="space-y-1.5">
                        <Label>压缩方式</Label>
                        <NativeSelect value={hdfsCompress} onChange={e => setHdfsCompress(e.target.value)}>
                          <option value="snappy">snappy</option>
                          <option value="lz4">lz4</option>
                          <option value="gzip">gzip</option>
                          <option value="zlib">zlib</option>
                          <option value="none">none</option>
                        </NativeSelect>
                      </div>
                    </>
                  )}
                  <div className="space-y-1.5">
                    <Label>hdfs-site.xml 路径（HA 可选）</Label>
                    <Input className="font-mono text-xs" value={hdfsSitePath} onChange={e => setHdfsSitePath(e.target.value)} />
                  </div>
                  <div className="flex items-end gap-2 pb-1.5">
                    <Switch checked={haveKerberos} onCheckedChange={setHaveKerberos} id="ds-krb" />
                    <Label htmlFor="ds-krb">启用 Kerberos 认证</Label>
                  </div>
                  {haveKerberos && (
                    <>
                      <div className="space-y-1.5">
                        <Label>Principal</Label>
                        <Input className="font-mono text-xs" value={krbPrincipal} onChange={e => setKrbPrincipal(e.target.value)} />
                      </div>
                      <div className="space-y-1.5">
                        <Label>Keytab 路径</Label>
                        <Input className="font-mono text-xs" value={krbKeytab} onChange={e => setKrbKeytab(e.target.value)} />
                      </div>
                      <div className="space-y-1.5 sm:col-span-2">
                        <Label>krb5.conf 路径</Label>
                        <Input className="font-mono text-xs" value={krbConf} onChange={e => setKrbConf(e.target.value)} />
                      </div>
                    </>
                  )}
                </div>
              )}
            </section>

            <div className="border-t border-border" />

            {/* Worker Labels */}
            <section className="space-y-2.5">
              <div className="flex items-center justify-between gap-2">
                <h4 className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">
                  Worker 调度路由（可选）
                </h4>
                {selectedLabels.length > 0 && (
                  <Button
                    type="button"
                    variant="ghost"
                    size="sm"
                    className="h-auto px-2 py-0.5 text-xs text-muted-foreground hover:text-foreground"
                    onClick={() => setSelectedLabels([])}
                  >
                    清空标签
                  </Button>
                )}
              </div>

              <div className="flex flex-wrap gap-1.5">
                {availableLabels.map(lbl => {
                  const active = selectedLabels.includes(lbl);
                  return (
                    <button
                      key={lbl}
                      type="button"
                      onClick={() => toggleLabel(lbl)}
                      className={`cursor-pointer rounded-md border px-2 py-1 font-mono text-xs transition-colors ${
                        active
                          ? 'border-primary bg-primary/12 text-primary'
                          : 'border-border bg-card text-muted-foreground hover:bg-accent hover:text-foreground'
                      }`}
                    >
                      {lbl}
                    </button>
                  );
                })}
                {missingLabels.map(lbl => (
                  <button
                    key={lbl}
                    type="button"
                    onClick={() => toggleLabel(lbl)}
                    title={
                      workersLoading || workersError
                        ? '点击移除该标签'
                        : '当前没有在线 Worker 声明此标签，点击移除'
                    }
                    className={`inline-flex cursor-pointer items-center gap-1 rounded-md border px-2 py-1 font-mono text-xs transition-colors ${
                      workersLoading || workersError
                        ? 'border-primary bg-primary/12 text-primary hover:bg-primary/20'
                        : 'border-warning bg-warning/10 text-warning hover:bg-warning/20'
                    }`}
                  >
                    {!workersLoading && !workersError && <AlertTriangle className="size-3 shrink-0" />}
                    <span>{lbl}</span>
                    <X className="size-3 shrink-0" />
                  </button>
                ))}
                {availableLabels.length === 0 && missingLabels.length === 0 && (
                  <span className="text-xs text-muted-foreground">
                    {workersLoading
                      ? '正在加载在线 Worker 标签…'
                      : workersError
                        ? 'Worker 标签加载失败'
                        : '当前在线 Worker 未声明标签'}
                  </span>
                )}
              </div>

              <div className="flex items-center gap-2">
                <Input
                  className="h-8 max-w-xs font-mono text-xs"
                  value={customLabelInput}
                  onChange={e => setCustomLabelInput(e.target.value)}
                  onKeyDown={e => {
                    if (e.key === 'Enter') {
                      e.preventDefault();
                      addCustomLabel();
                    }
                  }}
                  placeholder="手动添加标签，如 zone=finance"
                />
                <Button type="button" variant="outline" size="sm" onClick={addCustomLabel}>
                  <Plus />
                  添加
                </Button>
              </div>

              <p
                className={`text-xs ${
                  workersLoading || workersError || selectedLabels.length === 0 || matchedWorkers.length > 0
                    ? 'text-muted-foreground'
                    : 'text-warning'
                }`}
              >
                {workersLoading
                  ? '正在检查在线 Worker 匹配情况…'
                  : workersError
                    ? '无法获取在线 Worker 列表，已保存的标签仍可点击移除'
                    : workers.length === 0
                      ? selectedLabels.length > 0
                        ? `当前无在线 Worker；已选标签 ${selectedLabels.join('、')} 可点击移除或清空`
                        : '当前无在线 Worker'
                      : selectedLabels.length === 0
                        ? `未限制标签：可匹配全部 ${workers.length} 个在线 Worker（${workers.map(w => w.workerId).join(', ')}）`
                        : matchedWorkers.length > 0
                          ? `匹配 ${matchedWorkers.length} 个在线 Worker：${matchedWorkers.map(w => w.workerId).join(', ')}`
                          : missingLabels.length > 0
                            ? `警告：以下已选标签无在线 Worker 匹配：${missingLabels.join('、')}；请点击移除失效标签或恢复对应 Worker 标签`
                            : '警告：没有单个在线 Worker 同时满足全部所选标签'}
              </p>
            </section>

            {testResult && (
              <Alert variant={testResult.ok ? 'success' : 'destructive'}>{testResult.message}</Alert>
            )}
          </DialogBody>

          <DialogFooter className="justify-between">
            <Button
              type="button"
              variant="secondary"
              disabled={!effectivePlugin || testing || saving}
              onClick={() => void handleTest()}
            >
              {testing ? <Loader2 className="animate-spin" /> : <PlugZap />}
              测试连通性
            </Button>
            <div className="flex items-center gap-2">
              <Button type="button" variant="outline" disabled={saving} onClick={() => onOpenChange(false)}>
                取消
              </Button>
              <Button type="submit" disabled={saving || !effectivePlugin}>
                {saving ? '保存中…' : '保存'}
              </Button>
            </div>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
