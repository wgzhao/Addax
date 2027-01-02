import { useEffect, useState, type ReactNode } from 'react';
import { BookOpen, Pencil, Plus, RefreshCw, Save, Trash2, X } from 'lucide-react';
import { toast } from 'sonner';
import { InfoHint } from '@/components/common/info-hint';
import { CollectionStatusBadge } from '@/components/common/status-badge';
import { VariableHelpDialog } from '@/components/common/variable-help-dialog';
import { TargetOptionsEditor } from '@/components/table/target-options-editor';
import { Alert } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { NativeSelect } from '@/components/ui/native-select';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { Textarea } from '@/components/ui/textarea';
import { formatTimestamp, labelsToList, parseLabelsList, prettyJSON } from '@/lib/format';
import { isUnsupportedConstantColumnSource, resolveTargetKind } from '@/lib/target-options';
import { collectionService } from '@/services';
import type { Collection, DataSource, PartitionBinding } from '@/types';

interface BasicInfoTabProps {
  collection: Collection;
  sourceDs: DataSource | null;
  targetDs: DataSource | null;
  canOperate: boolean;
  onUpdated: (c: Collection) => void;
}

const WRITE_MODE_LABELS: Record<string, string> = {
  overwrite: '覆盖写入',
  append: '追加写入',
  nonConflict: '无冲突追加',
};

const CALENDAR_LABELS: Record<string, string> = {
  WORK_DAY: '工作日',
  TRADE_DAY: '交易日',
};

function OverviewItem({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="min-w-0 space-y-1">
      <div className="text-[11px] uppercase tracking-wide text-muted-foreground">{label}</div>
      <div className="break-words text-sm font-medium">{children}</div>
    </div>
  );
}

export function BasicInfoTab({ collection: col, sourceDs, targetDs, canOperate, onUpdated }: BasicInfoTabProps) {
  const [editing, setEditing] = useState(false);
  const [saving, setSaving] = useState(false);
  const [varHelpOpen, setVarHelpOpen] = useState(false);

  const [partitions, setPartitions] = useState<PartitionBinding[]>([]);
  const [loadingPartitions, setLoadingPartitions] = useState(false);
  const [savingPartitions, setSavingPartitions] = useState(false);

  const [name, setName] = useState('');
  const [targetTable, setTargetTable] = useState('');
  const [writeMode, setWriteMode] = useState('overwrite');
  const [schemaMode, setSchemaMode] = useState<'MANAGED' | 'EXTERNAL'>('MANAGED');
  const [parallelismText, setParallelismText] = useState('');
  const [timeoutSecText, setTimeoutSecText] = useState('');
  const [splitPk, setSplitPk] = useState('');
  const [filter, setFilter] = useState('');
  const [scheduleCron, setScheduleCron] = useState('');
  const [calendar, setCalendar] = useState('');
  const [description, setDescription] = useState('');
  const [workerLabelsText, setWorkerLabelsText] = useState('');
  const [targetOptionsText, setTargetOptionsText] = useState('{}');
  const [readerOverridesText, setReaderOverridesText] = useState('{}');
  const [writerOverridesText, setWriterOverridesText] = useState('{}');

  const syncForm = (c: Collection) => {
    setName(c.name || '');
    setTargetTable(c.targetTable || '');
    setWriteMode(c.writeMode || 'overwrite');
    setSchemaMode(c.schemaMode === 'EXTERNAL' ? 'EXTERNAL' : 'MANAGED');
    setParallelismText(c.parallelism && c.parallelism > 0 ? String(c.parallelism) : '');
    setTimeoutSecText(c.timeoutSec && c.timeoutSec > 0 ? String(c.timeoutSec) : '');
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

  useEffect(() => {
    if (!editing) syncForm(col);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [col.id, col.updatedAt]);

  useEffect(() => {
    let cancelled = false;
    setLoadingPartitions(true);
    collectionService
      .listPartitions(col.id)
      .then(items => {
        if (!cancelled) setPartitions(items);
      })
      .catch(() => {
        if (!cancelled) setPartitions([]);
      })
      .finally(() => {
        if (!cancelled) setLoadingPartitions(false);
      });
    return () => {
      cancelled = true;
    };
  }, [col.id]);

  const sourceIdentity = `${col.sourceSchema ? `${col.sourceSchema}.` : ''}${col.sourceTable}`;
  const targetIdentity = `${col.targetSchema ? `${col.targetSchema}.` : ''}${col.targetTable}`;
  const scheduleLabel = col.scheduleCron || '继承采集源调度';
  const canEdit = canOperate && !col.retiredAt;

  const parseJsonObj = (label: string, text: string): Record<string, unknown> | null => {
    const t = text.trim();
    if (!t) return {};
    try {
      const parsed = JSON.parse(t);
      if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
        toast.error(`${label} 必须是 JSON 对象`);
        return null;
      }
      return parsed as Record<string, unknown>;
    } catch (err) {
      toast.error(`${label} JSON 无效: ${err instanceof Error ? err.message : err}`);
      return null;
    }
  };

  const saveBasic = async () => {
    const targetOptions = parseJsonObj('targetOptions', targetOptionsText);
    if (!targetOptions) return;
    const readerOverrides = parseJsonObj('readerOverrides', readerOverridesText);
    if (!readerOverrides) return;
    const writerOverrides = parseJsonObj('writerOverrides', writerOverridesText);
    if (!writerOverrides) return;

    setSaving(true);
    try {
      const updated = await collectionService.update(col.id, {
        name: name.trim(),
        targetTable: targetTable.trim(),
        writeMode,
        schemaMode,
        parallelism: Number(parallelismText) > 0 ? Number(parallelismText) : 0,
        timeoutSec: Number(timeoutSecText) > 0 ? Number(timeoutSecText) : 0,
        splitPk: splitPk.trim(),
        filter: filter.trim(),
        scheduleCron: scheduleCron.trim(),
        calendar,
        description: description.trim(),
        workerLabels: parseLabelsList(
          workerLabelsText
            .split(',')
            .map(s => s.trim())
            .filter(Boolean)
        ),
        targetOptions,
        readerOverrides,
        writerOverrides,
      });
      setEditing(false);
      toast.success('基本配置已保存');
      onUpdated(updated);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '保存失败');
    } finally {
      setSaving(false);
    }
  };

  const cancelEdit = () => {
    syncForm(col);
    setEditing(false);
  };

  const savePartitions = async () => {
    setSavingPartitions(true);
    try {
      const saved = await collectionService.savePartitions(
        col.id,
        partitions.map((p, i) => ({ ...p, ordinalNo: i + 1 }))
      );
      setPartitions(saved);
      toast.success('分区绑定已保存');
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '保存分区绑定失败');
    } finally {
      setSavingPartitions(false);
    }
  };

  const reloadPartitions = async () => {
    setLoadingPartitions(true);
    try {
      setPartitions(await collectionService.listPartitions(col.id));
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '加载分区绑定失败');
    } finally {
      setLoadingPartitions(false);
    }
  };

  return (
    <div className="space-y-4">
      <Card>
        <CardContent className="flex flex-wrap items-start justify-between gap-4 py-4">
          <div className="min-w-0 space-y-2">
            <div className="text-xs font-medium text-primary">源表 → 目标表</div>
            <div className="flex flex-wrap items-center gap-2">
              <span className="font-mono text-base font-semibold">{sourceIdentity}</span>
              <CollectionStatusBadge collection={col} />
              {col.lastStatus && <Badge variant="outline" className="font-mono">最近执行：{col.lastStatus}</Badge>}
            </div>
            <div className="text-sm text-muted-foreground">
              目标映射：<span className="font-mono">{targetIdentity}</span>
            </div>
          </div>
          <div className="flex shrink-0 items-center gap-2">
            {editing ? (
              <>
                <Button variant="outline" size="sm" onClick={cancelEdit} disabled={saving}>
                  <X />取消
                </Button>
                <Button size="sm" onClick={() => void saveBasic()} disabled={saving || !canEdit}>
                  <Save />{saving ? '保存中…' : '保存配置'}
                </Button>
              </>
            ) : (
              canEdit && (
                <Button size="sm" onClick={() => { syncForm(col); setEditing(true); }}>
                  <Pencil />编辑配置
                </Button>
              )
            )}
          </div>
        </CardContent>
      </Card>

      {!editing && (
        <div className="grid grid-cols-2 gap-3 sm:grid-cols-3 lg:grid-cols-5">
          {[
            { label: '源系统', value: col.sourceName || col.sourceId || '-' },
            { label: '目标端', value: col.targetName ? `${col.targetName}${col.targetPlugin ? ` (${col.targetPlugin})` : ''}` : col.targetId || '未选择' },
            { label: '调度时间', value: scheduleLabel },
            { label: '最近运行', value: formatTimestamp(col.lastFinishedAt || col.lastRunAt) },
            { label: '创建时间', value: formatTimestamp(col.createdAt) },
          ].map(item => (
            <Card key={item.label}>
              <CardContent className="space-y-1 py-3">
                <div className="text-[11px] text-muted-foreground">{item.label}</div>
                <div className="truncate text-sm font-medium" title={item.value}>{item.value}</div>
              </CardContent>
            </Card>
          ))}
        </div>
      )}

      {editing ? (
        <>
          <Card>
            <CardHeader className="border-b border-border py-3">
              <CardTitle className="text-sm">基础信息</CardTitle>
            </CardHeader>
            <CardContent className="grid grid-cols-1 gap-3 pt-4 sm:grid-cols-12">
              <div className="space-y-1.5 sm:col-span-4">
                <Label>展示名称</Label>
                <Input value={name} disabled={!canEdit} onChange={e => setName(e.target.value)} />
              </div>
              <div className="space-y-1.5 sm:col-span-4">
                <Label>目标表名</Label>
                <Input className="font-mono" value={targetTable} disabled={!canEdit} onChange={e => setTargetTable(e.target.value)} />
              </div>
              <div className="space-y-1.5 sm:col-span-4">
                <Label>源表 / 目标源</Label>
                <Input className="font-mono" value={`${sourceIdentity} → ${targetIdentity}`} readOnly disabled />
              </div>
              <div className="space-y-1.5 sm:col-span-12">
                <Label>备注说明</Label>
                <Textarea rows={2} value={description} disabled={!canEdit} onChange={e => setDescription(e.target.value)} placeholder="可选备注" />
              </div>
            </CardContent>
          </Card>

          <Card>
            <CardHeader className="border-b border-border py-3">
              <CardTitle className="text-sm">目标与调度</CardTitle>
            </CardHeader>
            <CardContent className="grid grid-cols-1 gap-3 pt-4 sm:grid-cols-12">
              <div className="space-y-1.5 sm:col-span-3">
                <Label>写入模式</Label>
                <NativeSelect value={writeMode} disabled={!canEdit} onChange={e => setWriteMode(e.target.value)}>
                  <option value="overwrite">覆盖 (overwrite)</option>
                  <option value="append">追加 (append)</option>
                  <option value="nonConflict">无冲突追加 (nonConflict)</option>
                </NativeSelect>
              </div>
              <div className="space-y-1.5 sm:col-span-3">
                <Label>目标表结构管理</Label>
                <NativeSelect value={schemaMode} disabled={!canEdit} onChange={e => setSchemaMode(e.target.value as 'MANAGED' | 'EXTERNAL')}>
                  <option value="MANAGED">平台创建并维护</option>
                  <option value="EXTERNAL">外部管理，仅校验</option>
                </NativeSelect>
              </div>
              <div className="space-y-1.5 sm:col-span-3">
                <Label>调度覆盖（Cron / HH:mm）</Label>
                <Input value={scheduleCron} disabled={!canEdit} onChange={e => setScheduleCron(e.target.value)} placeholder="留空继承采集源" />
              </div>
              <div className="space-y-1.5 sm:col-span-3">
                <Label>日历覆盖</Label>
                <NativeSelect value={calendar} disabled={!canEdit} onChange={e => setCalendar(e.target.value)}>
                  <option value="">继承源端</option>
                  <option value="WORK_DAY">工作日</option>
                  <option value="TRADE_DAY">交易日</option>
                </NativeSelect>
              </div>
              <div className="space-y-1.5 sm:col-span-3">
                <Label>并发度（parallelism）</Label>
                <Input type="number" min={1} value={parallelismText} disabled={!canEdit} onChange={e => setParallelismText(e.target.value)} placeholder="默认使用 core.json（内置 5）" />
              </div>
              <div className="space-y-1.5 sm:col-span-3">
                <div className="flex items-center gap-1.5">
                  <Label>最大允许运行时长（秒）</Label>
                  <InfoHint>
                    <p>留空使用默认 2000 秒；运行超过该时长将被强制终止。</p>
                  </InfoHint>
                </div>
                <Input type="number" min={1} value={timeoutSecText} disabled={!canEdit} onChange={e => setTimeoutSecText(e.target.value)} placeholder="默认 2000 秒" />
              </div>
              <div className="space-y-1.5 sm:col-span-3">
                <Label>分片键 (splitPk)</Label>
                <Input className="font-mono" value={splitPk} disabled={!canEdit} onChange={e => setSplitPk(e.target.value)} placeholder="为空则自动获取" />
              </div>
              <div className="space-y-1.5 sm:col-span-12">
                <div className="flex items-center justify-between gap-2">
                  <Label>过滤条件</Label>
                  <Button type="button" variant="ghost" size="sm" className="h-auto px-1.5 py-0.5 text-xs text-muted-foreground hover:text-foreground" onClick={() => setVarHelpOpen(true)}>
                    <BookOpen className="size-3.5" />
                    变量与过滤帮助
                  </Button>
                </div>
                <Input className="font-mono" value={filter} disabled={!canEdit} onChange={e => setFilter(e.target.value)} placeholder="例如: status = 1 或 __max__id" />
              </div>
              <div className="space-y-1.5 sm:col-span-4">
                <Label>Worker 标签覆盖</Label>
                <Input className="font-mono" value={workerLabelsText} disabled={!canEdit} onChange={e => setWorkerLabelsText(e.target.value)} placeholder="k=v, k2=v2" />
              </div>
              <div className="sm:col-span-12">
                <TargetOptionsEditor
                  targetKind={resolveTargetKind(targetDs)}
                  valueText={targetOptionsText}
                  onChangeText={setTargetOptionsText}
                  disabled={!canEdit}
                  disableBusinessDate={isUnsupportedConstantColumnSource(sourceDs)}
                />
              </div>
              <div className="space-y-1.5 sm:col-span-6">
                <Label>readerOverrides (JSON)</Label>
                <Textarea rows={4} className="font-mono text-xs" value={readerOverridesText} disabled={!canEdit} onChange={e => setReaderOverridesText(e.target.value)} />
              </div>
              <div className="space-y-1.5 sm:col-span-6">
                <Label>writerOverrides (JSON)</Label>
                <Textarea rows={4} className="font-mono text-xs" value={writerOverridesText} disabled={!canEdit} onChange={e => setWriterOverridesText(e.target.value)} />
              </div>
            </CardContent>
          </Card>
        </>
      ) : (
        <>
          <Card>
            <CardHeader className="border-b border-border py-3">
              <CardTitle className="text-sm">执行配置</CardTitle>
            </CardHeader>
            <CardContent className="grid grid-cols-2 gap-4 pt-4 sm:grid-cols-3 lg:grid-cols-4">
              <OverviewItem label="当前状态"><CollectionStatusBadge collection={col} /></OverviewItem>
              <OverviewItem label="目标端">{col.targetName || col.targetId || '-'}</OverviewItem>
              <OverviewItem label="写入模式">{WRITE_MODE_LABELS[col.writeMode || 'overwrite'] || col.writeMode || '-'}</OverviewItem>
              <OverviewItem label="结构管理">{col.schemaMode || 'MANAGED'}</OverviewItem>
              <OverviewItem label="调度时间">{scheduleLabel}</OverviewItem>
              <OverviewItem label="日历">{col.calendar ? CALENDAR_LABELS[col.calendar] || col.calendar : '继承源端'}</OverviewItem>
              <OverviewItem label="并发度">{col.parallelism && col.parallelism > 0 ? col.parallelism : '默认（core.json）'}</OverviewItem>
              <OverviewItem label="最大允许运行时长">{col.timeoutSec && col.timeoutSec > 0 ? `${col.timeoutSec} 秒` : '默认 2000 秒'}</OverviewItem>
              <OverviewItem label="剩余重试次数">{col.retryCount ?? '-'} / {col.maxRetries ?? '-'}</OverviewItem>
              <OverviewItem label="最近业务日期">{col.lastBizDate || '-'}</OverviewItem>
              <OverviewItem label="最近运行状态">{col.lastStatus || '-'}</OverviewItem>
              <OverviewItem label="最近运行耗时">{col.lastDurationSec != null ? `${col.lastDurationSec}s` : '-'}</OverviewItem>
            </CardContent>
          </Card>

          <Card>
            <CardHeader className="border-b border-border py-3">
              <CardTitle className="text-sm">抽取与存储</CardTitle>
            </CardHeader>
            <CardContent className="space-y-4 pt-4">
              <div className="space-y-1">
                <div className="text-[11px] uppercase tracking-wide text-muted-foreground">过滤规则</div>
                {col.filter ? (
                  <code className="block rounded-md border border-border bg-muted px-3 py-2 font-mono text-xs break-all whitespace-pre-wrap">{col.filter}</code>
                ) : (
                  <span className="text-sm text-muted-foreground">未设置，按源表全量读取</span>
                )}
              </div>
              <div className="grid grid-cols-2 gap-4 sm:grid-cols-4">
                <OverviewItem label="目标表">{targetIdentity}</OverviewItem>
                <OverviewItem label="分片字段"><span className="font-mono">{col.splitPk || '自动获取'}</span></OverviewItem>
                <OverviewItem label="Worker 标签">
                  <span className="font-mono text-xs">{labelsToList(col.workerLabels).join(', ') || '不限'}</span>
                </OverviewItem>
                <OverviewItem label="采集源">{col.sourceName || col.sourceId || '-'}</OverviewItem>
              </div>
            </CardContent>
          </Card>

          <Card>
            <CardHeader className="border-b border-border py-3">
              <CardTitle className="text-sm">高级配置</CardTitle>
            </CardHeader>
            <CardContent className="space-y-4 pt-4">
              <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
                <div className="space-y-1.5">
                  <div className="text-xs font-medium text-muted-foreground">读取插件覆盖 (readerOverrides)</div>
                  <pre className="max-h-48 overflow-auto rounded-md border border-border bg-muted p-3 font-mono text-xs">{prettyJSON(col.readerOverrides || {})}</pre>
                </div>
                <div className="space-y-1.5">
                  <div className="text-xs font-medium text-muted-foreground">写入插件覆盖 (writerOverrides)</div>
                  <pre className="max-h-48 overflow-auto rounded-md border border-border bg-muted p-3 font-mono text-xs">{prettyJSON(col.writerOverrides || {})}</pre>
                </div>
              </div>
              <div className="space-y-1">
                <div className="text-[11px] uppercase tracking-wide text-muted-foreground">备注</div>
                <p className="text-sm whitespace-pre-wrap">{col.description || <span className="text-muted-foreground">暂无备注</span>}</p>
              </div>
            </CardContent>
          </Card>
        </>
      )}

      <Card>
        <CardHeader className="flex-row flex-wrap items-center justify-between gap-2 border-b border-border py-3">
          <div>
            <CardTitle className="text-sm">分区绑定</CardTitle>
            {col.targetFamily && !['hdfs', 'hive'].includes(col.targetFamily) && (
              <p className="mt-1 text-xs text-muted-foreground">当前目标类型为 {col.targetFamily}，分区绑定仅对 HDFS/Hive 类目标生效。</p>
            )}
          </div>
          <div className="flex flex-wrap gap-2">
            <Button variant="ghost" size="sm" onClick={() => void reloadPartitions()} disabled={loadingPartitions}>
              <RefreshCw className={loadingPartitions ? 'animate-spin' : ''} />刷新
            </Button>
            {canOperate && (
              <>
                <Button
                  variant="outline"
                  size="sm"
                  onClick={() =>
                    setPartitions(ps => [
                      ...ps,
                      { ordinalNo: ps.length + 1, partitionName: 'dt', partitionType: 'string', valueType: 'BIZ_DATE', dateFormat: 'yyyyMMdd' },
                    ])
                  }
                >
                  <Plus />新增分区
                </Button>
                <Button size="sm" onClick={() => void savePartitions()} disabled={savingPartitions}>
                  <Save />{savingPartitions ? '保存中…' : '保存绑定'}
                </Button>
              </>
            )}
          </div>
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
              <TableRow>
                <TableCell colSpan={canOperate ? 6 : 5} className="h-20 text-center text-muted-foreground">
                  {loadingPartitions ? '正在加载分区绑定…' : '暂无分区绑定'}
                </TableCell>
              </TableRow>
            ) : (
              partitions.map((row, idx) => (
                <TableRow key={idx}>
                  <TableCell className="font-mono text-xs">{idx + 1}</TableCell>
                  <TableCell>
                    <Input
                      className="h-8 font-mono text-xs"
                      value={row.partitionName}
                      disabled={!canOperate}
                      onChange={e => setPartitions(ps => ps.map((x, i) => (i === idx ? { ...x, partitionName: e.target.value } : x)))}
                    />
                  </TableCell>
                  <TableCell>
                    <Input
                      className="h-8 font-mono text-xs"
                      value={row.partitionType || 'string'}
                      disabled={!canOperate}
                      onChange={e => setPartitions(ps => ps.map((x, i) => (i === idx ? { ...x, partitionType: e.target.value } : x)))}
                    />
                  </TableCell>
                  <TableCell className="min-w-[170px]">
                    <NativeSelect
                      className="h-8 text-xs"
                      value={row.valueType}
                      disabled={!canOperate}
                      onChange={e => setPartitions(ps => ps.map((x, i) => (i === idx ? { ...x, valueType: e.target.value } : x)))}
                    >
                      <option value="BIZ_DATE">业务日期 (BIZ_DATE)</option>
                      <option value="NATURAL_DATE">自然日 (NATURAL_DATE)</option>
                      <option value="WORK_DATE">工作日 (WORK_DATE)</option>
                      <option value="TRADE_DATE">交易日 (TRADE_DATE)</option>
                      <option value="CONSTANT">常量 (CONSTANT)</option>
                    </NativeSelect>
                  </TableCell>
                  <TableCell>
                    {row.valueType === 'CONSTANT' ? (
                      <Input
                        className="h-8 font-mono text-xs"
                        value={row.constantValue || ''}
                        placeholder="常量值"
                        disabled={!canOperate}
                        onChange={e => setPartitions(ps => ps.map((x, i) => (i === idx ? { ...x, constantValue: e.target.value } : x)))}
                      />
                    ) : (
                      <Input
                        className="h-8 font-mono text-xs"
                        value={row.dateFormat || 'yyyyMMdd'}
                        disabled={!canOperate}
                        onChange={e => setPartitions(ps => ps.map((x, i) => (i === idx ? { ...x, dateFormat: e.target.value } : x)))}
                      />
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
              ))
            )}
          </TableBody>
        </Table>
      </Card>

      {!canOperate && <Alert>当前账号无该采集源的 OPERATE 权限，配置仅可查看。</Alert>}

      <VariableHelpDialog open={varHelpOpen} onOpenChange={setVarHelpOpen} />
    </div>
  );
}
