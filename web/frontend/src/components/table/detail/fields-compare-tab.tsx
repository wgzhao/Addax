import { useEffect, useMemo, useState } from 'react';
import { Database, Pencil, Plus, RefreshCw, Save, ShieldCheck, Trash2, X } from 'lucide-react';
import { toast } from 'sonner';
import { ConfirmDialog } from '@/components/common/confirm-dialog';
import { StatusBadge } from '@/components/common/status-badge';
import { Alert } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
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
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { collectionService } from '@/services';
import type { Collection, ColumnMapping, DataSource, DDLPlan, TargetContractReport } from '@/types';

interface FieldsCompareTabProps {
  collection: Collection;
  sourceDs: DataSource | null;
  canOperate: boolean;
}

const mappingSignature = (list: ColumnMapping[]) =>
  JSON.stringify(
    list.map(m => ({
      ordinalNo: m.ordinalNo,
      sourceColumn: m.sourceColumn,
      targetColumn: m.targetColumn,
      nullable: m.nullable,
      primaryKey: Boolean(m.primaryKey),
    }))
  );

export function FieldsCompareTab({ collection, sourceDs, canOperate }: FieldsCompareTabProps) {
  const [mappings, setMappings] = useState<ColumnMapping[]>([]);
  const [baseline, setBaseline] = useState('');
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState('');
  const [editing, setEditing] = useState(false);
  const [saving, setSaving] = useState(false);
  const [refreshing, setRefreshing] = useState(false);
  const [checking, setChecking] = useState(false);
  const [previewingDDL, setPreviewingDDL] = useState(false);
  const [applyingDDL, setApplyingDDL] = useState(false);
  const [applyOpen, setApplyOpen] = useState(false);
  const [contract, setContract] = useState<TargetContractReport | null>(null);
  const [ddlPlan, setDdlPlan] = useState<DDLPlan | null>(null);
  const [manualOpen, setManualOpen] = useState(false);
  const [manualSaving, setManualSaving] = useState(false);
  const [manualForm, setManualForm] = useState({ sourceName: '', sourceType: 'string', targetName: '', comment: '' });

  const isManaged = (collection.schemaMode || 'MANAGED') !== 'EXTERNAL';
  const plugin = (sourceDs?.plugin || '').toLowerCase();
  const supportsManualFields = plugin.includes('mongo') || plugin.includes('elastic');
  const isEsSource = plugin.includes('elastic');
  const manualTypes = isEsSource
    ? ['string', 'int', 'bigint', 'double', 'decimal', 'boolean', 'text']
    : ['string', 'int', 'bigint', 'double', 'decimal', 'boolean', 'timestamp', 'text', 'binary'];

  const checkContract = async (silent = false) => {
    setChecking(true);
    try {
      const report = await collectionService.checkContract(collection.id);
      setContract(report);
      if (!silent) {
        if (report.status === 'ERROR') toast.error('目标表结构不兼容，采集将被阻断');
        else if (report.status === 'WARNING') toast.warning('目标表契约存在告警');
        else toast.success('目标表契约通过');
      }
    } catch (err) {
      toast.error(`目标表检查失败：${err instanceof Error ? err.message : String(err)}`);
    } finally {
      setChecking(false);
    }
  };

  const load = async () => {
    setLoading(true);
    setError('');
    try {
      const list = await collectionService.listMappings(collection.id);
      setMappings(list);
      setBaseline(mappingSignature(list));
      setEditing(false);
      if (!isManaged) await checkContract(true);
    } catch (err) {
      setError(err instanceof Error ? err.message : '加载字段映射失败');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    setContract(null);
    setDdlPlan(null);
    void load();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [collection.id]);

  const dirty = editing && mappingSignature(mappings) !== baseline;

  const beginEdit = () => {
    setBaseline(mappingSignature(mappings));
    setEditing(true);
  };

  const cancelEdit = async () => {
    try {
      const list = await collectionService.listMappings(collection.id);
      setMappings(list);
    } catch {
      // keep current rows if reload fails
    }
    setEditing(false);
  };

  const refreshSchema = async () => {
    setRefreshing(true);
    try {
      const res = await collectionService.refreshSchema(collection.id);
      setMappings(res.mappings || []);
      setBaseline(mappingSignature(res.mappings || []));
      setEditing(false);
      toast.success(`Schema 已刷新，检测到 ${res.changes?.length || 0} 处变更`);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '刷新 Schema 失败');
    } finally {
      setRefreshing(false);
    }
  };

  const saveMappings = async () => {
    if (!dirty) return;
    if (mappings.some(m => !m.sourceColumn.trim() || !m.targetColumn.trim())) {
      toast.warning('所有源字段都必须指定目标字段');
      return;
    }
    setSaving(true);
    try {
      const saved = await collectionService.saveMappings(
        collection.id,
        mappings.map((m, i) => ({ ...m, ordinalNo: i + 1 }))
      );
      setMappings(saved);
      setBaseline(mappingSignature(saved));
      setEditing(false);
      toast.success('字段映射已保存');
      if (!isManaged) await checkContract(true);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '保存字段映射失败');
    } finally {
      setSaving(false);
    }
  };

  const previewDDL = async () => {
    setPreviewingDDL(true);
    try {
      const preview = await collectionService.previewSchemaPlan(collection.id);
      setContract(preview.contract);
      setDdlPlan(preview.ddlPlan);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '预览 DDL 失败');
    } finally {
      setPreviewingDDL(false);
    }
  };

  const applyDDL = async () => {
    setApplyingDDL(true);
    try {
      const res = await collectionService.applySchemaPlan(collection.id);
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

  const addManualColumn = async () => {
    const sourceName = manualForm.sourceName.trim();
    if (!sourceName) {
      toast.warning('请填写源字段名');
      return;
    }
    setManualSaving(true);
    try {
      const saved = await collectionService.addColumn(collection.id, {
        sourceName,
        sourceType: manualForm.sourceType,
        targetName: manualForm.targetName.trim() || undefined,
        comment: manualForm.comment.trim() || undefined,
      });
      setMappings(saved);
      setBaseline(mappingSignature(saved));
      setManualOpen(false);
      setManualForm({ sourceName: '', sourceType: 'string', targetName: '', comment: '' });
      toast.success('源字段已添加，请更新字段映射后重新运行');
      if (!isManaged) await checkContract(true);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '添加源字段失败');
    } finally {
      setManualSaving(false);
    }
  };

  const targetColumns = useMemo(() => contract?.targetTable?.columns || [], [contract]);
  const targetColumnNames = useMemo(() => targetColumns.map(c => c.name), [targetColumns]);

  const targetTypeOf = (m: ColumnMapping) => {
    const hit = targetColumns.find(c => c.name.toLowerCase() === (m.targetColumn || '').trim().toLowerCase());
    return hit ? hit.rawType || hit.canonicalType : m.targetType || '';
  };

  const rowStatus = (m: ColumnMapping): { label: string; variant: 'success' | 'warning' | 'destructive' } => {
    if (!m.sourceActive) return { label: '源字段已删除', variant: 'warning' };
    if (contract && m.targetColumn && !targetColumns.some(c => c.name.toLowerCase() === m.targetColumn.trim().toLowerCase())) {
      return { label: '目标字段缺失', variant: 'destructive' };
    }
    return { label: '映射有效', variant: 'success' };
  };

  const contractLabel = contract
    ? contract.status === 'ERROR'
      ? '目标契约不兼容'
      : contract.status === 'WARNING'
        ? '目标契约有告警'
        : '目标契约通过'
    : '';

  return (
    <div className="space-y-3">
      <Card>
        <CardHeader className="flex-row flex-wrap items-start justify-between gap-3 border-b border-border py-3">
          <div className="space-y-1">
            <div className="flex flex-wrap items-center gap-2">
              <CardTitle className="text-sm">字段映射与目标契约</CardTitle>
              <Badge>{mappings.length} 个映射</Badge>
              {contract && (
                <Badge variant={contract.status === 'ERROR' ? 'destructive' : contract.status === 'WARNING' ? 'warning' : 'success'}>
                  {contractLabel}
                </Badge>
              )}
              <Badge variant={editing ? 'warning' : 'outline'}>{editing ? '编辑中' : '只读'}</Badge>
            </div>
            <p className="text-xs text-muted-foreground">
              源字段通过显式映射写入目标字段。外部管理的目标表只校验结构，不执行表或字段 DDL。
            </p>
          </div>
          <div className="flex flex-wrap items-center gap-2">
            {canOperate && (
              <>
                {supportsManualFields && (
                  <Button variant="secondary" size="sm" onClick={() => setManualOpen(true)}>
                    <Plus />添加源字段
                  </Button>
                )}
                <Button variant="secondary" size="sm" onClick={() => void refreshSchema()} disabled={refreshing || editing}>
                  <RefreshCw className={refreshing ? 'animate-spin' : ''} />从源端刷新 Schema
                </Button>
                <Button variant="secondary" size="sm" onClick={() => void checkContract()} disabled={checking}>
                  <ShieldCheck />{checking ? '检查中…' : '检查目标表'}
                </Button>
                {editing ? (
                  <>
                    <Button variant="outline" size="sm" onClick={() => void cancelEdit()} disabled={saving}>
                      <X />取消
                    </Button>
                    <Button size="sm" onClick={() => void saveMappings()} disabled={!dirty || saving}>
                      <Save />{saving ? '保存中…' : '保存映射'}
                    </Button>
                  </>
                ) : (
                  <Button size="sm" onClick={beginEdit}>
                    <Pencil />编辑映射
                  </Button>
                )}
              </>
            )}
          </div>
        </CardHeader>
        <CardContent className="space-y-3 pt-4">
          {contract && contract.findings?.length > 0 && (
            <Alert variant={contract.status === 'ERROR' ? 'destructive' : 'warning'}>
              <div className="space-y-1">
                {contract.findings.map((f, i) => (
                  <div key={`${f.code}-${f.column || '-'}-${i}`} className="text-xs">
                    [{f.severity}] {f.code} {f.column ? `(${f.column})` : ''}：{f.message}
                  </div>
                ))}
              </div>
            </Alert>
          )}
          {error && <Alert variant="destructive">{error}</Alert>}
          {loading ? (
            <div className="py-12 text-center text-sm text-muted-foreground">正在加载字段映射…</div>
          ) : mappings.length === 0 ? (
            <div className="py-12 text-center text-sm text-muted-foreground">
              暂无字段映射，可点击「从源端刷新 Schema」拉取源表字段。
            </div>
          ) : (
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead className="w-14">顺序</TableHead>
                  <TableHead>源字段</TableHead>
                  <TableHead>目标字段</TableHead>
                  <TableHead>源类型</TableHead>
                  <TableHead>实际目标类型</TableHead>
                  <TableHead className="w-28">状态</TableHead>
                  {editing && <TableHead className="w-12" />}
                </TableRow>
              </TableHeader>
              <TableBody>
                {mappings.map((m, idx) => {
                  const st = rowStatus(m);
                  return (
                    <TableRow key={`${m.sourceColumn}-${idx}`}>
                      <TableCell className="font-mono text-xs text-muted-foreground">#{idx + 1}</TableCell>
                      <TableCell>
                        {editing ? (
                          <Input
                            className="h-8 font-mono text-xs"
                            value={m.sourceColumn}
                            onChange={e =>
                              setMappings(ms => ms.map((x, i) => (i === idx ? { ...x, sourceColumn: e.target.value } : x)))
                            }
                          />
                        ) : (
                          <div className="space-y-0.5">
                            <div className="font-medium">{m.sourceColumn}</div>
                            {m.comment && <div className="text-xs text-muted-foreground">{m.comment}</div>}
                            {!m.sourceActive && <Badge variant="warning">源字段已删除，写入 NULL</Badge>}
                          </div>
                        )}
                      </TableCell>
                      <TableCell className="min-w-[180px]">
                        {editing ? (
                          <>
                            <Input
                              className="h-8 font-mono text-xs"
                              list={`target-cols-${collection.id}`}
                              value={m.targetColumn}
                              onChange={e =>
                                setMappings(ms => ms.map((x, i) => (i === idx ? { ...x, targetColumn: e.target.value } : x)))
                              }
                            />
                            <datalist id={`target-cols-${collection.id}`}>
                              {targetColumnNames.map(n => (
                                <option key={n} value={n} />
                              ))}
                            </datalist>
                          </>
                        ) : (
                          <span className="font-mono text-xs font-medium">{m.targetColumn || '-'}</span>
                        )}
                      </TableCell>
                      <TableCell>
                        <Badge variant="outline" className="font-mono text-[11px]">{m.sourceType || '-'}</Badge>
                      </TableCell>
                      <TableCell>
                        <Badge variant="outline" className="font-mono text-[11px]">{targetTypeOf(m) || '-'}</Badge>
                      </TableCell>
                      <TableCell>
                        <Badge variant={st.variant}>{st.label}</Badge>
                      </TableCell>
                      {editing && (
                        <TableCell>
                          <Button
                            variant="ghost"
                            size="icon"
                            title="移除映射"
                            onClick={() => setMappings(ms => ms.filter((_, i) => i !== idx))}
                          >
                            <Trash2 className="text-destructive" />
                          </Button>
                        </TableCell>
                      )}
                    </TableRow>
                  );
                })}
              </TableBody>
            </Table>
          )}
          {editing && (
            <div className="flex flex-wrap items-center gap-2 pt-1">
              <Button
                variant="outline"
                size="sm"
                onClick={() =>
                  setMappings(ms => [
                    ...ms,
                    {
                      ordinalNo: ms.length + 1,
                      sourceColumn: '',
                      targetColumn: '',
                      sourceType: '',
                      targetType: '',
                      nullable: true,
                      primaryKey: false,
                      sourceActive: true,
                    },
                  ])
                }
              >
                <Plus />新增映射行
              </Button>
              <span className="text-xs text-muted-foreground">源字段来自 Schema 刷新或手动添加；目标字段可参考已检查的目标列。</span>
            </div>
          )}
        </CardContent>
      </Card>

      <Card>
        <CardHeader className="flex-row flex-wrap items-center justify-between gap-2 border-b border-border py-3">
          <div className="flex items-center gap-2">
            <CardTitle className="text-sm">契约状态与 DDL 演进</CardTitle>
            {contract && <StatusBadge status={contract.status} />}
            {contract && (
              <span className="text-xs text-muted-foreground">
                目标表存在：{contract.targetExists ? '是' : '否'} · 方言：{contract.dialect || '-'}
              </span>
            )}
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <Button variant="outline" size="sm" onClick={() => void previewDDL()} disabled={previewingDDL}>
              <Database />{previewingDDL ? '生成中…' : '预览 DDL 计划'}
            </Button>
            {canOperate && (
              <Button
                variant="destructive"
                size="sm"
                disabled={!isManaged || !ddlPlan || ddlPlan.statements.length === 0 || applyingDDL}
                onClick={() => setApplyOpen(true)}
              >
                应用 DDL
              </Button>
            )}
          </div>
        </CardHeader>
        <CardContent className="space-y-3 pt-4">
          {!isManaged && <Alert variant="warning">当前表为 EXTERNAL 外部托管模式，仅做契约校验，禁止执行 DDL。</Alert>}
          {ddlPlan ? (
            <div className="space-y-2">
              <div className="flex items-center gap-2">
                <Badge className="font-mono">{ddlPlan.action}</Badge>
                <span className="text-sm">{ddlPlan.summary}</span>
              </div>
              {ddlPlan.statements.length > 0 ? (
                <pre className="max-h-80 overflow-auto rounded-md border border-border bg-muted p-3 font-mono text-xs">
                  {ddlPlan.statements.join(';\n\n')};
                </pre>
              ) : (
                <p className="text-xs text-muted-foreground">当前无需执行 DDL 语句。</p>
              )}
            </div>
          ) : (
            <p className="py-4 text-center text-sm text-muted-foreground">
              点击「检查目标表」校验契约，或点击「预览 DDL 计划」查看表结构演进语句。
            </p>
          )}
        </CardContent>
      </Card>

      <Dialog open={manualOpen} onOpenChange={setManualOpen}>
        <DialogContent className="max-w-md">
          <DialogHeader>
            <DialogTitle>添加源字段</DialogTitle>
          </DialogHeader>
          <DialogBody className="space-y-3">
            <div className="space-y-1.5">
              <Label>源字段路径</Label>
              <Input
                className="font-mono"
                value={manualForm.sourceName}
                onChange={e => setManualForm(f => ({ ...f, sourceName: e.target.value }))}
                placeholder="例如 contactInformation 或 nested.extra"
              />
            </div>
            <div className="space-y-1.5">
              <Label>类型</Label>
              <NativeSelect
                value={manualForm.sourceType}
                onChange={e => setManualForm(f => ({ ...f, sourceType: e.target.value }))}
              >
                {manualTypes.map(t => (
                  <option key={t} value={t}>{t}</option>
                ))}
              </NativeSelect>
            </div>
            <div className="space-y-1.5">
              <Label>目标字段（可选）</Label>
              <Input
                className="font-mono"
                value={manualForm.targetName}
                onChange={e => setManualForm(f => ({ ...f, targetName: e.target.value }))}
                placeholder="默认与源字段同名"
              />
            </div>
            <div className="space-y-1.5">
              <Label>备注（可选）</Label>
              <Input
                value={manualForm.comment}
                onChange={e => setManualForm(f => ({ ...f, comment: e.target.value }))}
              />
            </div>
          </DialogBody>
          <DialogFooter>
            <Button variant="outline" disabled={manualSaving} onClick={() => setManualOpen(false)}>取消</Button>
            <Button onClick={() => void addManualColumn()} disabled={manualSaving}>
              {manualSaving ? '添加中…' : '添加'}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <ConfirmDialog
        open={applyOpen}
        onOpenChange={setApplyOpen}
        title="确认应用 DDL"
        description={`将对目标端「${collection.targetName || collection.targetId}」执行 ${ddlPlan?.statements.length || 0} 条 DDL 语句，确认继续？`}
        confirmText="执行 DDL"
        destructive
        loading={applyingDDL}
        onConfirm={applyDDL}
      />
    </div>
  );
}
