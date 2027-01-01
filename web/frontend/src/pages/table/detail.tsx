import { useEffect, useState } from 'react';
import { Link, useNavigate, useParams } from 'react-router-dom';
import { ArrowLeft, BookOpen, Database, FileJson, Play, Plus, RefreshCw, ShieldCheck, Trash2 } from 'lucide-react';
import { toast } from 'sonner';
import { ConfirmDialog } from '@/components/common/confirm-dialog';
import { ExecutionJobDialog } from '@/components/common/execution-job-dialog';
import { PageHeader } from '@/components/common/page-header';
import { CollectionStatusBadge, StatusBadge } from '@/components/common/status-badge';
import { VariableHelpDialog } from '@/components/common/variable-help-dialog';
import { TargetOptionsEditor } from '@/components/table/target-options-editor';
import { Alert } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardFooter, CardHeader, CardTitle } from '@/components/ui/card';
import { Checkbox } from '@/components/ui/checkbox';
import { Dialog, DialogBody, DialogContent, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { NativeSelect } from '@/components/ui/native-select';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { Textarea } from '@/components/ui/textarea';
import { useAuth } from '@/hooks/use-auth';
import {
  formatBytes,
  formatDuration,
  formatNumber,
  formatTimestamp,
  labelsToList,
  parseLabelsList,
  prettyJSON,
  resolveBizDate,
  shortDigest,
} from '@/lib/format';
import { collectionService, dataSourceService, dayCutService } from '@/services';
import { isUnsupportedConstantColumnSource, resolveTargetKind } from '@/lib/target-options';
import type { Collection, ColumnMapping, DataSource, DDLPlan, Execution, PartitionBinding, TargetContractReport } from '@/types';

export function TableDetailPage() {
  const { id = '' } = useParams();
  const navigate = useNavigate();
  const { canOperateSource } = useAuth();

  const [loading, setLoading] = useState(true);
  const [error, setError] = useState('');
  const [col, setCol] = useState<Collection | null>(null);
  const [sourceDs, setSourceDs] = useState<DataSource | null>(null);
  const [targetDs, setTargetDs] = useState<DataSource | null>(null);
  const [mappings, setMappings] = useState<ColumnMapping[]>([]);
  const [partitions, setPartitions] = useState<PartitionBinding[]>([]);
  const [executions, setExecutions] = useState<Execution[]>([]);
  const [contract, setContract] = useState<TargetContractReport | null>(null);
  const [ddlPlan, setDdlPlan] = useState<DDLPlan | null>(null);
  const [previewText, setPreviewText] = useState('');
  const [previewBizDate, setPreviewBizDate] = useState('');

  const [savingBasic, setSavingBasic] = useState(false);
  const [savingMappings, setSavingMappings] = useState(false);
  const [savingPartitions, setSavingPartitions] = useState(false);
  const [refreshing, setRefreshing] = useState(false);
  const [checking, setChecking] = useState(false);
  const [previewingDDL, setPreviewingDDL] = useState(false);
  const [applyingDDL, setApplyingDDL] = useState(false);
  const [applyOpen, setApplyOpen] = useState(false);
  const [loadingPreview, setLoadingPreview] = useState(false);
  const [runOpen, setRunOpen] = useState(false);
  const [runBizDate, setRunBizDate] = useState('');
  const [running, setRunning] = useState(false);
  const [varHelpOpen, setVarHelpOpen] = useState(false);
  const [snapshotExecId, setSnapshotExecId] = useState('');

  // Basic form state
  const [name, setName] = useState('');
  const [targetTable, setTargetTable] = useState('');
  const [writeMode, setWriteMode] = useState('overwrite');
  const [schemaMode, setSchemaMode] = useState<'MANAGED' | 'EXTERNAL'>('MANAGED');
  const [parallelism, setParallelism] = useState(1);
  const [timeoutSec, setTimeoutSec] = useState(0);
  const [splitPk, setSplitPk] = useState('');
  const [filter, setFilter] = useState('');
  const [scheduleCron, setScheduleCron] = useState('');
  const [calendar, setCalendar] = useState('');
  const [description, setDescription] = useState('');
  const [workerLabelsText, setWorkerLabelsText] = useState('');
  const [targetOptionsText, setTargetOptionsText] = useState('{}');
  const [readerOverridesText, setReaderOverridesText] = useState('{}');
  const [writerOverridesText, setWriterOverridesText] = useState('{}');

  const syncBasic = (c: Collection) => {
    setName(c.name || '');
    setTargetTable(c.targetTable || '');
    setWriteMode(c.writeMode || 'overwrite');
    setSchemaMode(c.schemaMode === 'EXTERNAL' ? 'EXTERNAL' : 'MANAGED');
    setParallelism(c.parallelism || 1);
    setTimeoutSec(c.timeoutSec || 0);
    setSplitPk(c.splitPk || '');
    setFilter(c.filter || '');
    setScheduleCron(c.scheduleCron || '');
    setCalendar(c.calendar || '');
    setDescription(c.description || '');
    setWorkerLabelsText(labelsToList(c.workerLabels).join(', '));
    setTargetOptionsText(prettyJSON(c.targetOptions || {}));
    setReaderOverridesText(prettyJSON(c.readerOverrides || {}));
    setWriterOverridesText(prettyJSON(c.writerOverrides || {}));
  };

  const loadAll = async () => {
    if (!id) return;
    setLoading(true);
    setError('');
    try {
      const [detail, maps, parts, execs, dcStatus, src] = await Promise.all([
        collectionService.get(id),
        collectionService.listMappings(id),
        collectionService.listPartitions(id),
        collectionService.executions(id, 50),
        dayCutService.status().catch(() => null),
        dataSourceService.listAll().catch(() => []),
      ]);
      setCol(detail);
      syncBasic(detail);
      setMappings(maps);
      setPartitions(parts);
      setExecutions(execs);
      const sourceObj = src.find(d => d.id === detail.sourceId) || null;
      const targetObj = src.find(d => d.id === detail.targetId) || null;
      setSourceDs(sourceObj);
      setTargetDs(targetObj);
      const sourceCal = sourceObj?.calendar;
      const defaultDate = resolveBizDate(dcStatus, detail.calendar || sourceCal);
      if (defaultDate) {
        setPreviewBizDate(prev => prev || defaultDate);
        setRunBizDate(prev => prev || defaultDate);
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : '加载采集表详情失败');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    void loadAll();
  }, [id]);

  const canOperate = Boolean(col && canOperateSource(col.sourceId));

  const parseJsonObj = (label: string, text: string): Record<string, any> | null => {
    const t = text.trim();
    if (!t) return {};
    try {
      const parsed = JSON.parse(t);
      if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
        toast.error(`${label} 必须是 JSON 对象`);
        return null;
      }
      return parsed;
    } catch (err) {
      toast.error(`${label} JSON 无效: ${err instanceof Error ? err.message : err}`);
      return null;
    }
  };

  const saveBasic = async () => {
    if (!col) return;
    const targetOptions = parseJsonObj('targetOptions', targetOptionsText);
    if (!targetOptions) return;
    const readerOverrides = parseJsonObj('readerOverrides', readerOverridesText);
    if (!readerOverrides) return;
    const writerOverrides = parseJsonObj('writerOverrides', writerOverridesText);
    if (!writerOverrides) return;

    setSavingBasic(true);
    try {
      const updated = await collectionService.update(col.id, {
        name: name.trim(),
        targetTable: targetTable.trim(),
        writeMode,
        schemaMode,
        parallelism: Number(parallelism) || 1,
        timeoutSec: Number(timeoutSec) || 0,
        splitPk: splitPk.trim(),
        filter: filter.trim(),
        scheduleCron: scheduleCron.trim(),
        calendar,
        description: description.trim(),
        workerLabels: parseLabelsList(workerLabelsText.split(',').map(s => s.trim()).filter(Boolean)),
        targetOptions,
        readerOverrides,
        writerOverrides,
      });
      setCol(updated);
      syncBasic(updated);
      toast.success('基本配置已保存');
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '保存失败');
    } finally {
      setSavingBasic(false);
    }
  };

  const refreshSchema = async () => {
    if (!col) return;
    setRefreshing(true);
    try {
      const res = await collectionService.refreshSchema(col.id);
      setMappings(res.mappings || []);
      toast.success(`Schema 已刷新，检测到 ${res.changes?.length || 0} 处变更`);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '刷新失败');
    } finally {
      setRefreshing(false);
    }
  };

  const saveMappings = async () => {
    if (!col) return;
    setSavingMappings(true);
    try {
      const saved = await collectionService.saveMappings(
        col.id,
        mappings.map((m, i) => ({ ...m, ordinalNo: i + 1 }))
      );
      setMappings(saved);
      toast.success('字段映射已保存');
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '保存映射失败');
    } finally {
      setSavingMappings(false);
    }
  };

  const savePartitions = async () => {
    if (!col) return;
    setSavingPartitions(true);
    try {
      const saved = await collectionService.savePartitions(
        col.id,
        partitions.map((p, i) => ({ ...p, ordinalNo: i + 1 }))
      );
      setPartitions(saved);
      toast.success('分区绑定已保存');
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '保存分区失败');
    } finally {
      setSavingPartitions(false);
    }
  };

  const checkContract = async () => {
    if (!col) return;
    setChecking(true);
    try {
      const rep = await collectionService.checkContract(col.id);
      setContract(rep);
      toast[rep.status === 'ERROR' ? 'error' : 'info'](`契约校验完成：${rep.status}`);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '校验失败');
    } finally {
      setChecking(false);
    }
  };

  const previewDDL = async () => {
    if (!col) return;
    setPreviewingDDL(true);
    try {
      const res = await collectionService.previewSchemaPlan(col.id);
      setContract(res.contract);
      setDdlPlan(res.ddlPlan);
      if (res.mappings?.length) setMappings(res.mappings);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '预览 DDL 失败');
    } finally {
      setPreviewingDDL(false);
    }
  };

  const applyDDL = async () => {
    if (!col) return;
    setApplyingDDL(true);
    try {
      const res = await collectionService.applySchemaPlan(col.id);
      setDdlPlan(res.ddlPlan);
      setContract(res.contract);
      setApplyOpen(false);
      toast.success(`DDL 已应用，契约状态：${res.contract.status}`);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '应用 DDL 失败');
    } finally {
      setApplyingDDL(false);
    }
  };

  const loadJobPreview = async () => {
    if (!col) return;
    setLoadingPreview(true);
    try {
      const res = await collectionService.previewJob(col.id, previewBizDate || undefined);
      setPreviewText(prettyJSON(res.jobConfig));
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '生成预览失败');
    } finally {
      setLoadingPreview(false);
    }
  };

  const handleRun = async () => {
    if (!col) return;
    setRunning(true);
    try {
      const ex = await collectionService.run(col.id, runBizDate || undefined);
      setRunOpen(false);
      toast.success(`已提交执行 ${ex.id}`);
      navigate(`/logs?executionId=${encodeURIComponent(ex.id)}`);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '提交执行失败');
    } finally {
      setRunning(false);
    }
  };

  const routeLabel = col
    ? `${col.sourceName || col.sourceId}:${col.sourceSchema ? `${col.sourceSchema}.` : ''}${col.sourceTable} → ${col.targetName || col.targetId || '-'}:${col.targetSchema ? `${col.targetSchema}.` : ''}${col.targetTable}`
    : '';

  return (
    <div className="space-y-4">
      <PageHeader
        title={col ? col.name : '采集表详情'}
        subtitle={col ? `${col.id} · ${routeLabel}` : ''}
        actions={
          <>
            <Button variant="outline" size="sm" asChild>
              <Link to="/table"><ArrowLeft />返回列表</Link>
            </Button>
            <Button variant="outline" size="sm" onClick={() => void loadAll()} disabled={loading}>
              <RefreshCw className={loading ? 'animate-spin' : ''} />
              刷新
            </Button>
            {col && canOperate && !col.retiredAt && (
              <Button size="sm" onClick={() => { setRunBizDate(previewBizDate); setRunOpen(true); }}>
                <Play />
                手动运行
              </Button>
            )}
          </>
        }
      />

      {error && <Alert variant="destructive">{error}</Alert>}

      {col && (
        <>
          <Card>
            <CardContent className="flex flex-wrap items-center gap-2 py-3 text-xs">
              <CollectionStatusBadge collection={col} />
              <Badge className="font-mono">{col.schemaMode || 'MANAGED'}</Badge>
              <Badge variant="outline" className="font-mono">{col.writeMode || 'overwrite'}</Badge>
              {col.targetFamily && <Badge variant="info">{col.targetFamily}</Badge>}
              {col.lastStatus && <StatusBadge status={col.lastStatus} />}
              {!canOperate && <span className="ml-auto text-muted-foreground">只读模式（无该采集源 OPERATE 权限）</span>}
            </CardContent>
          </Card>

          <Tabs defaultValue="basic">
            <TabsList>
              <TabsTrigger value="basic">基本配置</TabsTrigger>
              <TabsTrigger value="mappings">字段映射 ({mappings.length})</TabsTrigger>
              <TabsTrigger value="partitions">分区绑定 ({partitions.length})</TabsTrigger>
              <TabsTrigger value="contract">契约与 DDL</TabsTrigger>
              <TabsTrigger value="preview">Job 预览</TabsTrigger>
              <TabsTrigger value="executions">执行历史 ({executions.length})</TabsTrigger>
            </TabsList>

            <TabsContent value="basic">
              <Card>
                <CardContent className="grid grid-cols-1 gap-3 sm:grid-cols-12">
                  <div className="space-y-1.5 sm:col-span-6"><Label>展示名称</Label><Input value={name} disabled={!canOperate} onChange={e => setName(e.target.value)} /></div>
                  <div className="space-y-1.5 sm:col-span-6"><Label>目标表名</Label><Input className="font-mono" value={targetTable} disabled={!canOperate} onChange={e => setTargetTable(e.target.value)} /></div>
                  <div className="space-y-1.5 sm:col-span-3">
                    <Label>写模式</Label>
                    <NativeSelect value={writeMode} disabled={!canOperate} onChange={e => setWriteMode(e.target.value)}>
                      <option value="overwrite">overwrite</option>
                      <option value="append">append</option>
                      <option value="nonConflict">nonConflict</option>
                    </NativeSelect>
                  </div>
                  <div className="space-y-1.5 sm:col-span-3">
                    <Label>Schema 管理</Label>
                    <NativeSelect value={schemaMode} disabled={!canOperate} onChange={e => setSchemaMode(e.target.value as 'MANAGED' | 'EXTERNAL')}>
                      <option value="MANAGED">MANAGED</option>
                      <option value="EXTERNAL">EXTERNAL</option>
                    </NativeSelect>
                  </div>
                  <div className="space-y-1.5 sm:col-span-3"><Label>并发度</Label><Input type="number" min={1} value={parallelism} disabled={!canOperate} onChange={e => setParallelism(Number(e.target.value) || 1)} /></div>
                  <div className="space-y-1.5 sm:col-span-3"><Label>超时（秒）</Label><Input type="number" min={0} value={timeoutSec} disabled={!canOperate} onChange={e => setTimeoutSec(Number(e.target.value) || 0)} /></div>
                  <div className="space-y-1.5 sm:col-span-4"><Label>分片键 (splitPk)</Label><Input className="font-mono" value={splitPk} disabled={!canOperate} onChange={e => setSplitPk(e.target.value)} /></div>
                  <div className="space-y-1.5 sm:col-span-4"><Label>调度覆盖</Label><Input value={scheduleCron} disabled={!canOperate} onChange={e => setScheduleCron(e.target.value)} placeholder="HH:mm 或 Cron" /></div>
                  <div className="space-y-1.5 sm:col-span-4">
                    <Label>日历覆盖</Label>
                    <NativeSelect value={calendar} disabled={!canOperate} onChange={e => setCalendar(e.target.value)}>
                      <option value="">继承源端</option>
                      <option value="WORK_DAY">工作日</option>
                      <option value="TRADE_DAY">交易日</option>
                    </NativeSelect>
                  </div>
                  <div className="space-y-1.5 sm:col-span-8">
                    <div className="flex items-center justify-between gap-2">
                      <Label>过滤条件 (WHERE)</Label>
                      <Button
                        type="button"
                        variant="ghost"
                        size="sm"
                        className="h-auto px-1.5 py-0.5 text-xs text-muted-foreground hover:text-foreground"
                        onClick={() => setVarHelpOpen(true)}
                      >
                        <BookOpen className="size-3.5" />
                        变量与过滤帮助
                      </Button>
                    </div>
                    <Input className="font-mono" value={filter} disabled={!canOperate} onChange={e => setFilter(e.target.value)} placeholder="例如: status = 1 或 __max__id" />
                  </div>
                  <div className="space-y-1.5 sm:col-span-4"><Label>Worker 标签覆盖</Label><Input className="font-mono" value={workerLabelsText} disabled={!canOperate} onChange={e => setWorkerLabelsText(e.target.value)} placeholder="k=v, k2=v2" /></div>
                  <div className="space-y-1.5 sm:col-span-12"><Label>备注说明</Label><Input value={description} disabled={!canOperate} onChange={e => setDescription(e.target.value)} /></div>
                  <div className="sm:col-span-12">
                    <TargetOptionsEditor
                      targetKind={resolveTargetKind(targetDs)}
                      valueText={targetOptionsText}
                      onChangeText={setTargetOptionsText}
                      disabled={!canOperate}
                      disableBusinessDate={isUnsupportedConstantColumnSource(sourceDs)}
                    />
                  </div>
                  <div className="space-y-1.5 sm:col-span-6"><Label>readerOverrides (JSON)</Label><Textarea rows={4} className="font-mono text-xs" value={readerOverridesText} disabled={!canOperate} onChange={e => setReaderOverridesText(e.target.value)} /></div>
                  <div className="space-y-1.5 sm:col-span-6"><Label>writerOverrides (JSON)</Label><Textarea rows={4} className="font-mono text-xs" value={writerOverridesText} disabled={!canOperate} onChange={e => setWriterOverridesText(e.target.value)} /></div>
                </CardContent>
                {canOperate && (
                  <CardFooter className="justify-end">
                    <Button disabled={savingBasic} onClick={() => void saveBasic()}>
                      {savingBasic ? '保存中…' : '保存基本配置'}
                    </Button>
                  </CardFooter>
                )}
              </Card>
            </TabsContent>

            <TabsContent value="mappings">
              <Card>
                <CardHeader className="flex-row flex-wrap items-center justify-between gap-2 border-b border-border py-3">
                  <CardTitle className="text-sm">字段映射（1:1 有序映射）</CardTitle>
                  {canOperate && (
                    <div className="flex flex-wrap gap-2">
                      <Button variant="secondary" size="sm" disabled={refreshing} onClick={() => void refreshSchema()}>
                        <RefreshCw className={refreshing ? 'animate-spin' : ''} />从源端刷新 Schema
                      </Button>
                      <Button variant="outline" size="sm" onClick={() => setMappings(m => [...m, { ordinalNo: m.length + 1, sourceColumn: '', targetColumn: '', sourceType: '', targetType: '', nullable: true, primaryKey: false, sourceActive: true }])}>
                        <Plus />新增行
                      </Button>
                      <Button size="sm" disabled={savingMappings} onClick={() => void saveMappings()}>保存映射</Button>
                    </div>
                  )}
                </CardHeader>
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead className="w-12">#</TableHead>
                      <TableHead>源字段</TableHead>
                      <TableHead>目标字段</TableHead>
                      <TableHead>源类型</TableHead>
                      <TableHead>目标类型</TableHead>
                      <TableHead className="w-16">可空</TableHead>
                      <TableHead className="w-16">主键</TableHead>
                      {canOperate && <TableHead className="w-14" />}
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {mappings.length === 0 ? (
                      <TableRow><TableCell colSpan={canOperate ? 8 : 7} className="h-24 text-center text-muted-foreground">暂无字段映射，可点击「从源端刷新 Schema」自动拉取。</TableCell></TableRow>
                    ) : mappings.map((row, idx) => (
                      <TableRow key={idx}>
                        <TableCell className="font-mono text-xs">{idx + 1}</TableCell>
                        <TableCell><Input className="h-8 font-mono text-xs" value={row.sourceColumn} disabled={!canOperate} onChange={e => setMappings(ms => ms.map((x, i) => i === idx ? { ...x, sourceColumn: e.target.value } : x))} /></TableCell>
                        <TableCell><Input className="h-8 font-mono text-xs" value={row.targetColumn} disabled={!canOperate} onChange={e => setMappings(ms => ms.map((x, i) => i === idx ? { ...x, targetColumn: e.target.value } : x))} /></TableCell>
                        <TableCell><Input className="h-8 font-mono text-xs" value={row.sourceType || ''} disabled={!canOperate} onChange={e => setMappings(ms => ms.map((x, i) => i === idx ? { ...x, sourceType: e.target.value } : x))} /></TableCell>
                        <TableCell><Input className="h-8 font-mono text-xs" value={row.targetType || ''} disabled={!canOperate} onChange={e => setMappings(ms => ms.map((x, i) => i === idx ? { ...x, targetType: e.target.value } : x))} /></TableCell>
                        <TableCell><Checkbox checked={row.nullable} disabled={!canOperate} onCheckedChange={v => setMappings(ms => ms.map((x, i) => i === idx ? { ...x, nullable: Boolean(v) } : x))} /></TableCell>
                        <TableCell><Checkbox checked={Boolean(row.primaryKey)} disabled={!canOperate} onCheckedChange={v => setMappings(ms => ms.map((x, i) => i === idx ? { ...x, primaryKey: Boolean(v) } : x))} /></TableCell>
                        {canOperate && (
                          <TableCell>
                            <Button variant="ghost" size="icon" onClick={() => setMappings(ms => ms.filter((_, i) => i !== idx))}>
                              <Trash2 className="text-destructive" />
                            </Button>
                          </TableCell>
                        )}
                      </TableRow>
                    ))}
                  </TableBody>
                </Table>
              </Card>
            </TabsContent>

            <TabsContent value="partitions">
              <Card>
                <CardHeader className="flex-row flex-wrap items-center justify-between gap-2 border-b border-border py-3">
                  <CardTitle className="text-sm">分区绑定</CardTitle>
                  {canOperate && (
                    <div className="flex gap-2">
                      <Button variant="outline" size="sm" onClick={() => setPartitions(ps => [...ps, { ordinalNo: ps.length + 1, partitionName: 'dt', partitionType: 'string', valueType: 'BIZ_DATE', dateFormat: 'yyyyMMdd' }])}>
                        <Plus />新增分区
                      </Button>
                      <Button size="sm" disabled={savingPartitions} onClick={() => void savePartitions()}>保存绑定</Button>
                    </div>
                  )}
                </CardHeader>
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead className="w-12">#</TableHead>
                      <TableHead>分区列名</TableHead>
                      <TableHead>列类型</TableHead>
                      <TableHead>取值类型</TableHead>
                      <TableHead>日期格式 / 常量值</TableHead>
                      {canOperate && <TableHead className="w-14" />}
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {partitions.length === 0 ? (
                      <TableRow><TableCell colSpan={canOperate ? 6 : 5} className="h-24 text-center text-muted-foreground">暂无分区绑定</TableCell></TableRow>
                    ) : partitions.map((row, idx) => (
                      <TableRow key={idx}>
                        <TableCell className="font-mono text-xs">{idx + 1}</TableCell>
                        <TableCell><Input className="h-8 font-mono text-xs" value={row.partitionName} disabled={!canOperate} onChange={e => setPartitions(ps => ps.map((x, i) => i === idx ? { ...x, partitionName: e.target.value } : x))} /></TableCell>
                        <TableCell><Input className="h-8 font-mono text-xs" value={row.partitionType || 'string'} disabled={!canOperate} onChange={e => setPartitions(ps => ps.map((x, i) => i === idx ? { ...x, partitionType: e.target.value } : x))} /></TableCell>
                        <TableCell className="min-w-[170px]">
                          <NativeSelect className="h-8 text-xs" value={row.valueType} disabled={!canOperate} onChange={e => setPartitions(ps => ps.map((x, i) => i === idx ? { ...x, valueType: e.target.value } : x))}>
                            <option value="BIZ_DATE">业务日期 (BIZ_DATE)</option>
                            <option value="NATURAL_DATE">自然日 (NATURAL_DATE)</option>
                            <option value="WORK_DATE">工作日 (WORK_DATE)</option>
                            <option value="TRADE_DATE">交易日 (TRADE_DATE)</option>
                            <option value="CONSTANT">常量 (CONSTANT)</option>
                          </NativeSelect>
                        </TableCell>
                        <TableCell>
                          {row.valueType === 'CONSTANT' ? (
                            <Input className="h-8 font-mono text-xs" value={row.constantValue || ''} placeholder="常量值" disabled={!canOperate} onChange={e => setPartitions(ps => ps.map((x, i) => i === idx ? { ...x, constantValue: e.target.value } : x))} />
                          ) : (
                            <Input className="h-8 font-mono text-xs" value={row.dateFormat || 'yyyyMMdd'} disabled={!canOperate} onChange={e => setPartitions(ps => ps.map((x, i) => i === idx ? { ...x, dateFormat: e.target.value } : x))} />
                          )}
                        </TableCell>
                        {canOperate && (
                          <TableCell>
                            <Button variant="ghost" size="icon" onClick={() => setPartitions(ps => ps.filter((_, i) => i !== idx))}>
                              <Trash2 className="text-destructive" />
                            </Button>
                          </TableCell>
                        )}
                      </TableRow>
                    ))}
                  </TableBody>
                </Table>
              </Card>
            </TabsContent>

            <TabsContent value="contract">
              <Card>
                <CardHeader className="flex-row flex-wrap items-center justify-between gap-2 border-b border-border py-3">
                  <CardTitle className="text-sm">目标契约校验与 DDL 演进</CardTitle>
                  <div className="flex flex-wrap gap-2">
                    <Button variant="secondary" size="sm" disabled={checking} onClick={() => void checkContract()}>
                      <ShieldCheck />校验契约
                    </Button>
                    <Button variant="outline" size="sm" disabled={previewingDDL} onClick={() => void previewDDL()}>
                      <Database />预览 DDL 计划
                    </Button>
                    {canOperate && (
                      <Button
                        size="sm"
                        variant="destructive"
                        disabled={col.schemaMode === 'EXTERNAL' || !ddlPlan || ddlPlan.statements.length === 0 || applyingDDL}
                        onClick={() => setApplyOpen(true)}
                      >
                        应用 DDL
                      </Button>
                    )}
                  </div>
                </CardHeader>
                <CardContent className="space-y-4">
                  {col.schemaMode === 'EXTERNAL' && (
                    <Alert variant="warning">当前表为 EXTERNAL 外部托管模式，仅做契约校验，禁止执行 DDL。</Alert>
                  )}

                  {contract && (
                    <div className="space-y-2">
                      <div className="flex flex-wrap items-center gap-2 text-xs">
                        <StatusBadge status={contract.status} />
                        <span className="text-muted-foreground">
                          目标表存在：{contract.targetExists ? '是' : '否'} · 方言：{contract.dialect || '-'}
                        </span>
                      </div>
                      {contract.findings?.length > 0 ? (
                        <Table>
                          <TableHeader>
                            <TableRow>
                              <TableHead>级别</TableHead>
                              <TableHead>代码</TableHead>
                              <TableHead>字段</TableHead>
                              <TableHead>预期 / 实际</TableHead>
                              <TableHead>说明</TableHead>
                            </TableRow>
                          </TableHeader>
                          <TableBody>
                            {contract.findings.map((f, i) => (
                              <TableRow key={i}>
                                <TableCell><Badge variant={f.severity === 'ERROR' ? 'destructive' : 'warning'}>{f.severity}</Badge></TableCell>
                                <TableCell className="font-mono text-xs">{f.code}</TableCell>
                                <TableCell className="font-mono text-xs">{f.column || '-'}</TableCell>
                                <TableCell className="font-mono text-xs">{f.expected || '-'} / {f.actual || '-'}</TableCell>
                                <TableCell className="text-xs">{f.message}</TableCell>
                              </TableRow>
                            ))}
                          </TableBody>
                        </Table>
                      ) : (
                        <p className="text-sm text-success">未发现契约冲突或差异。</p>
                      )}
                    </div>
                  )}

                  {ddlPlan && (
                    <div className="space-y-2">
                      <div className="flex items-center gap-2">
                        <Badge className="font-mono">{ddlPlan.action}</Badge>
                        <span className="text-sm">{ddlPlan.summary}</span>
                      </div>
                      {ddlPlan.statements?.length > 0 ? (
                        <pre className="max-h-96 overflow-auto rounded-md border border-border bg-muted p-3 font-mono text-xs">
                          {ddlPlan.statements.join(';\n\n')};
                        </pre>
                      ) : (
                        <p className="text-xs text-muted-foreground">当前无需执行 DDL 语句。</p>
                      )}
                    </div>
                  )}

                  {!contract && !ddlPlan && (
                    <p className="py-6 text-center text-sm text-muted-foreground">点击「校验契约」或「预览 DDL 计划」检查目标端结构。</p>
                  )}
                </CardContent>
              </Card>
            </TabsContent>

            <TabsContent value="preview">
              <Card>
                <CardHeader className="flex-row flex-wrap items-center justify-between gap-2 border-b border-border py-3">
                  <CardTitle className="text-sm">渲染后 Job JSON 预览</CardTitle>
                  <div className="flex items-center gap-2">
                    <Input type="date" className="w-40" value={previewBizDate} onChange={e => setPreviewBizDate(e.target.value)} />
                    <Button size="sm" disabled={loadingPreview} onClick={() => void loadJobPreview()}>生成预览</Button>
                  </div>
                </CardHeader>
                <CardContent>
                  {previewText ? (
                    <pre className="max-h-[480px] overflow-auto rounded-md border border-border bg-muted p-3 font-mono text-xs">{previewText}</pre>
                  ) : (
                    <p className="py-6 text-center text-sm text-muted-foreground">点击「生成预览」查看最终作业配置。</p>
                  )}
                </CardContent>
              </Card>
            </TabsContent>

            <TabsContent value="executions">
              <Card>
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>执行 ID</TableHead>
                      <TableHead>触发</TableHead>
                      <TableHead>业务日期</TableHead>
                      <TableHead>状态</TableHead>
                      <TableHead>行数 / 字节</TableHead>
                      <TableHead>耗时</TableHead>
                      <TableHead>创建时间</TableHead>
                      <TableHead>作业摘要</TableHead>
                      <TableHead>任务 JSON</TableHead>
                      <TableHead className="text-right">日志</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {executions.length === 0 ? (
                      <TableRow><TableCell colSpan={10} className="h-24 text-center text-muted-foreground">暂无执行记录</TableCell></TableRow>
                    ) : executions.map(ex => (
                      <TableRow key={ex.id}>
                        <TableCell className="font-mono text-xs">{ex.id}</TableCell>
                        <TableCell><Badge variant="outline" className="font-mono">{ex.triggerType || 'manual'}</Badge></TableCell>
                        <TableCell className="font-mono text-xs">{ex.bizDate || '-'}</TableCell>
                        <TableCell><StatusBadge status={ex.status} /></TableCell>
                        <TableCell className="font-mono text-xs">{formatNumber(ex.totalRows)} / {formatBytes(ex.totalBytes)}</TableCell>
                        <TableCell className="font-mono text-xs">{formatDuration(ex.startedAt, ex.finishedAt)}</TableCell>
                        <TableCell className="text-xs text-muted-foreground">{formatTimestamp(ex.createdAt)}</TableCell>
                        <TableCell className="font-mono text-xs text-muted-foreground" title={ex.jobDigest || ''}>
                          {shortDigest(ex.jobDigest)}
                        </TableCell>
                        <TableCell>
                          {ex.hasJobSnapshot && canOperate ? (
                            <Button
                              variant="outline"
                              size="sm"
                              className="h-7 gap-1 px-2 text-xs"
                              onClick={() => setSnapshotExecId(ex.id)}
                            >
                              <FileJson className="h-3.5 w-3.5" />查看
                            </Button>
                          ) : (
                            <span
                              className="text-xs text-muted-foreground"
                              title={ex.hasJobSnapshot ? '需要该采集源的操作权限' : '已按保留策略清理或生成阶段失败'}
                            >
                              -
                            </span>
                          )}
                        </TableCell>
                        <TableCell className="text-right">
                          <Button variant="link" size="sm" asChild>
                            <Link to={`/logs?executionId=${encodeURIComponent(ex.id)}`}>查看</Link>
                          </Button>
                        </TableCell>
                      </TableRow>
                    ))}
                  </TableBody>
                </Table>
              </Card>
            </TabsContent>
          </Tabs>
        </>
      )}

      <Dialog open={runOpen} onOpenChange={setRunOpen}>
        <DialogContent className="max-w-md">
          <DialogHeader><DialogTitle>手动运行</DialogTitle></DialogHeader>
          <DialogBody className="space-y-1.5">
            <Label>业务日期（YYYY-MM-DD）</Label>
            <Input type="date" value={runBizDate} onChange={e => setRunBizDate(e.target.value)} />
          </DialogBody>
          <DialogFooter>
            <Button variant="outline" onClick={() => setRunOpen(false)}>取消</Button>
            <Button disabled={running} onClick={() => void handleRun()}>{running ? '提交中…' : '立即执行'}</Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <ConfirmDialog
        open={applyOpen}
        onOpenChange={setApplyOpen}
        title="确认应用 DDL"
        description={`将对目标端「${col?.targetName || col?.targetId}」执行 ${ddlPlan?.statements.length || 0} 条 DDL 语句，确认继续？`}
        confirmText="执行 DDL"
        destructive
        loading={applyingDDL}
        onConfirm={applyDDL}
      />

      <VariableHelpDialog open={varHelpOpen} onOpenChange={setVarHelpOpen} />

      <ExecutionJobDialog
        open={Boolean(snapshotExecId)}
        onOpenChange={open => { if (!open) setSnapshotExecId(''); }}
        executionId={snapshotExecId}
        collectionId={id}
      />
    </div>
  );
}
