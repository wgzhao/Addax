import { useEffect, useMemo, useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { useQuery } from '@tanstack/react-query';
import { AlertCircle, ArrowLeft, CheckCircle2, Loader2, Search } from 'lucide-react';
import { toast } from 'sonner';
import { PageHeader } from '@/components/common/page-header';
import { Alert } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Checkbox } from '@/components/ui/checkbox';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { NativeSelect } from '@/components/ui/native-select';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { useAuth } from '@/hooks/use-auth';
import { collectionService, dataSourceService } from '@/services';
import type { CollectableTableView } from '@/types';

export function BatchAddPage() {
  const { canOperateSource } = useAuth();
  const [searchParams] = useSearchParams();

  const { data: sources = [] } = useQuery({ queryKey: ['datasources'], queryFn: dataSourceService.listAll });

  const [sourceId, setSourceId] = useState(searchParams.get('sourceId') || '');
  const [sourceSchema, setSourceSchema] = useState('');
  const [schemas, setSchemas] = useState<string[]>([]);
  const [targetId, setTargetId] = useState('');
  const [targetSchema, setTargetSchema] = useState('');

  const [writeMode, setWriteMode] = useState('overwrite');
  const [schemaMode, setSchemaMode] = useState<'MANAGED' | 'EXTERNAL'>('MANAGED');
  const [parallelism, setParallelism] = useState(1);
  const [targetPrefix, setTargetPrefix] = useState('');
  const [scheduleCron, setScheduleCron] = useState('');

  const [probing, setProbing] = useState(false);
  const [tables, setTables] = useState<CollectableTableView[]>([]);
  const [selected, setSelected] = useState<string[]>([]);
  const [filterText, setFilterText] = useState('');
  const [submitting, setSubmitting] = useState(false);
  const [results, setResults] = useState<Array<{ table: string; ok: boolean; msg: string; id?: string }>>([]);

  useEffect(() => {
    setSchemas([]);
    setSourceSchema('');
    setTables([]);
    setSelected([]);
    if (!sourceId) return;
    dataSourceService
      .listSchemas({ datasourceId: sourceId })
      .then(list => {
        setSchemas(list);
        if (list.length === 1) setSourceSchema(list[0]);
      })
      .catch(() => {});
  }, [sourceId]);

  const canOperate = canOperateSource(sourceId);

  const filteredTables = useMemo(() => {
    const q = filterText.trim().toLowerCase();
    if (!q) return tables;
    return tables.filter(t => t.name.toLowerCase().includes(q) || (t.comment || '').toLowerCase().includes(q));
  }, [tables, filterText]);

  const availableNames = useMemo(
    () => filteredTables.filter(t => t.state === 'AVAILABLE').map(t => t.name),
    [filteredTables]
  );

  const probe = async () => {
    if (!sourceId) return;
    setProbing(true);
    setSelected([]);
    setResults([]);
    try {
      const list = await dataSourceService.collectableTables(sourceId, {
        schema: sourceSchema || undefined,
        targetId: targetId || undefined,
        targetSchema: targetSchema || undefined,
      });
      setTables(list);
      const avail = list.filter(t => t.state === 'AVAILABLE').length;
      toast.info(`探测到 ${list.length} 张表（可添加 ${avail} 张）`);
    } catch (err) {
      toast.error(`探测失败: ${err instanceof Error ? err.message : err}`);
    } finally {
      setProbing(false);
    }
  };

  const toggleAll = (checked: boolean) => {
    setSelected(checked ? availableNames : []);
  };

  const toggleOne = (name: string) => {
    setSelected(prev => (prev.includes(name) ? prev.filter(n => n !== name) : [...prev, name]));
  };

  const submitBatch = async () => {
    if (!selected.length || !canOperate) return;
    setSubmitting(true);
    const out: Array<{ table: string; ok: boolean; msg: string; id?: string }> = [];
    for (const tbl of selected) {
      try {
        const col = await collectionService.create({
          sourceId,
          sourceSchema,
          sourceTable: tbl,
          targetId,
          targetSchema,
          targetTable: `${targetPrefix}${tbl}`,
          writeMode,
          schemaMode,
          parallelism: Number(parallelism) || 1,
          scheduleCron: scheduleCron.trim() || undefined,
        });
        out.push({ table: tbl, ok: true, msg: `创建成功 (${col.id})`, id: col.id });
      } catch (err) {
        out.push({ table: tbl, ok: false, msg: err instanceof Error ? err.message : '创建失败' });
      }
    }
    setResults(out);
    setSelected([]);
    setSubmitting(false);
    const okCount = out.filter(x => x.ok).length;
    const failCount = out.length - okCount;
    toast[failCount ? 'warning' : 'success'](`批量创建完成：成功 ${okCount}，失败 ${failCount}`);
    await probe();
  };

  return (
    <div className="space-y-4">
      <PageHeader
        title="批量添加采集表"
        subtitle="选择采集源与目标端，探测源端可采集表并批量创建采集路由。"
        actions={
          <Button variant="outline" size="sm" asChild>
            <Link to="/table"><ArrowLeft />返回列表</Link>
          </Button>
        }
      />

      <Card>
        <CardContent className="space-y-4 py-4">
          <div className="grid grid-cols-1 gap-3 sm:grid-cols-12">
            <div className="space-y-1.5 sm:col-span-3">
              <Label>采集源 *</Label>
              <NativeSelect value={sourceId} onChange={e => setSourceId(e.target.value)}>
                <option value="">请选择采集源</option>
                {sources.filter(d => d.kind !== 'writer').map(d => (
                  <option key={d.id} value={d.id}>{d.name} ({d.plugin})</option>
                ))}
              </NativeSelect>
            </div>
            <div className="space-y-1.5 sm:col-span-2">
              <Label>源 Schema</Label>
              <Input list="schema-list" value={sourceSchema} onChange={e => setSourceSchema(e.target.value)} placeholder="可选" />
              <datalist id="schema-list">
                {schemas.map(s => <option key={s} value={s} />)}
              </datalist>
            </div>
            <div className="space-y-1.5 sm:col-span-3">
              <Label>目标端（可选）</Label>
              <NativeSelect value={targetId} onChange={e => setTargetId(e.target.value)}>
                <option value="">暂不绑定</option>
                {sources.filter(d => d.kind === 'writer').map(d => (
                  <option key={d.id} value={d.id}>{d.name} ({d.plugin})</option>
                ))}
              </NativeSelect>
            </div>
            <div className="space-y-1.5 sm:col-span-2">
              <Label>目标 Schema</Label>
              <Input value={targetSchema} onChange={e => setTargetSchema(e.target.value)} placeholder="可选" />
            </div>
            <div className="flex items-end sm:col-span-2">
              <Button className="w-full" variant="secondary" disabled={!sourceId || probing} onClick={() => void probe()}>
                {probing ? <Loader2 className="animate-spin" /> : <Search />}
                探测表
              </Button>
            </div>
          </div>

          <div className="grid grid-cols-2 gap-3 sm:grid-cols-5">
            <div className="space-y-1.5">
              <Label>写模式</Label>
              <NativeSelect value={writeMode} onChange={e => setWriteMode(e.target.value)}>
                <option value="overwrite">overwrite</option>
                <option value="append">append</option>
                <option value="nonConflict">nonConflict</option>
              </NativeSelect>
            </div>
            <div className="space-y-1.5">
              <Label>Schema 管理</Label>
              <NativeSelect value={schemaMode} onChange={e => setSchemaMode(e.target.value as 'MANAGED' | 'EXTERNAL')}>
                <option value="MANAGED">MANAGED</option>
                <option value="EXTERNAL">EXTERNAL</option>
              </NativeSelect>
            </div>
            <div className="space-y-1.5">
              <Label>并发度</Label>
              <Input type="number" min={1} value={parallelism} onChange={e => setParallelism(Number(e.target.value) || 1)} />
            </div>
            <div className="space-y-1.5">
              <Label>目标表前缀</Label>
              <Input value={targetPrefix} onChange={e => setTargetPrefix(e.target.value)} placeholder="如 ods_" />
            </div>
            <div className="space-y-1.5">
              <Label>覆盖调度</Label>
              <Input value={scheduleCron} onChange={e => setScheduleCron(e.target.value)} placeholder="如 02:30" />
            </div>
          </div>
        </CardContent>
      </Card>

      <Card>
        <CardHeader className="flex-row flex-wrap items-center justify-between gap-2 border-b border-border py-3">
          <CardTitle className="text-sm">
            勾选可采集表（已选 {selected.length} / 可选 {availableNames.length}）
          </CardTitle>
          <div className="flex items-center gap-2">
            <Input className="w-56" placeholder="筛选表名 / 注释" value={filterText} onChange={e => setFilterText(e.target.value)} />
            <Button size="sm" disabled={selected.length === 0 || !canOperate || submitting} onClick={() => void submitBatch()}>
              {submitting ? '创建中…' : `创建采集表 (${selected.length})`}
            </Button>
          </div>
        </CardHeader>

        {sourceId && !canOperate && (
          <div className="px-5 pt-3">
            <Alert variant="warning">当前账号没有该采集源的 OPERATE 权限，仅可查看。</Alert>
          </div>
        )}

        <Table>
          <TableHeader>
            <TableRow>
              <TableHead className="w-10">
                <Checkbox
                  checked={availableNames.length > 0 && selected.length === availableNames.length}
                  onCheckedChange={v => toggleAll(Boolean(v))}
                />
              </TableHead>
              <TableHead>源表名</TableHead>
              <TableHead>预计目标表</TableHead>
              <TableHead>类型</TableHead>
              <TableHead>注释</TableHead>
              <TableHead>状态</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {filteredTables.length === 0 ? (
              <TableRow>
                <TableCell colSpan={6} className="h-24 text-center text-muted-foreground">
                  请选择采集源并点击「探测表」
                </TableCell>
              </TableRow>
            ) : (
              filteredTables.map(t => (
                <TableRow key={t.name}>
                  <TableCell>
                    <Checkbox
                      disabled={t.state !== 'AVAILABLE'}
                      checked={selected.includes(t.name)}
                      onCheckedChange={() => toggleOne(t.name)}
                    />
                  </TableCell>
                  <TableCell className="font-mono font-medium">{t.name}</TableCell>
                  <TableCell className="font-mono text-xs text-muted-foreground">{targetPrefix}{t.name}</TableCell>
                  <TableCell className="text-xs">{t.type || '-'}</TableCell>
                  <TableCell className="text-xs text-muted-foreground">{t.comment || '-'}</TableCell>
                  <TableCell>
                    {t.state === 'AVAILABLE' ? (
                      <Badge variant="success">可添加</Badge>
                    ) : t.state === 'COLLECTED' ? (
                      <Badge variant="info">已纳管{t.paused ? '（停采）' : ''}</Badge>
                    ) : (
                      <Badge variant="warning">已退役</Badge>
                    )}
                  </TableCell>
                </TableRow>
              ))
            )}
          </TableBody>
        </Table>
      </Card>

      {results.length > 0 && (
        <Card>
          <CardHeader className="border-b border-border py-3">
            <CardTitle className="text-sm">创建结果</CardTitle>
          </CardHeader>
          <CardContent className="space-y-2 py-3">
            {results.map(r => (
              <div key={r.table} className="flex items-center justify-between gap-2 text-sm">
                <div className="flex items-center gap-2">
                  {r.ok ? <CheckCircle2 className="size-4 text-success" /> : <AlertCircle className="size-4 text-destructive" />}
                  <span className="font-mono">{r.table}</span>
                  <span className="text-xs text-muted-foreground">{r.msg}</span>
                </div>
                {r.id && (
                  <Button variant="link" size="sm" asChild>
                    <Link to={`/table/detail/${encodeURIComponent(r.id)}`}>配置详情</Link>
                  </Button>
                )}
              </div>
            ))}
          </CardContent>
        </Card>
      )}
    </div>
  );
}
