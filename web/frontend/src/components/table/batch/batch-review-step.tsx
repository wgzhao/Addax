import { useEffect, useMemo, useState } from 'react';
import {
  AlertCircle,
  AlertTriangle,
  CheckCircle2,
  Code2,
  Eye,
  FilterX,
  Loader2,
  RefreshCw,
  Wand2,
  X,
} from 'lucide-react';
import { Alert } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Checkbox } from '@/components/ui/checkbox';
import { Input } from '@/components/ui/input';
import { NativeSelect } from '@/components/ui/native-select';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import {
  autoCompleteRowMappings,
  sortPlanItemsBySeverity,
  validatePlanRow,
} from '@/lib/collection-plan';
import type { CollectionPlanPreviewItem, ColumnMapping } from '@/types';

interface BatchReviewStepProps {
  items: CollectionPlanPreviewItem[];
  loading: boolean;
  includedTables: string[];
  mappingsByTable: Record<string, ColumnMapping[]>;
  onIncludedChange: (next: string[]) => void;
  onMappingsChange: (table: string, next: ColumnMapping[]) => void;
  onBatchMappingsChange: (next: Record<string, ColumnMapping[]>) => void;
  onRePreview: () => void;
}

type SeverityFilter = 'ALL' | 'READY' | 'WARNING' | 'ERROR';

export function BatchReviewStep({
  items,
  loading,
  includedTables,
  mappingsByTable,
  onIncludedChange,
  onMappingsChange,
  onBatchMappingsChange,
  onRePreview,
}: BatchReviewStepProps) {
  const [filter, setFilter] = useState<SeverityFilter>('ALL');
  const [activeTable, setActiveTable] = useState<string | null>(null);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') setActiveTable(null);
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, []);

  const sortedItems = useMemo(() => sortPlanItemsBySeverity(items), [items]);
  const includedSet = useMemo(() => new Set(includedTables), [includedTables]);

  const validations = useMemo(() => {
    const map = new Map<string, ReturnType<typeof validatePlanRow>>();
    for (const item of items) {
      const m = mappingsByTable[item.sourceTable] || item.mappings || [];
      map.set(item.sourceTable, validatePlanRow(item, m));
    }
    return map;
  }, [items, mappingsByTable]);

  const counts = useMemo(() => {
    let ready = 0;
    let warning = 0;
    let error = 0;
    for (const item of items) {
      const v = validations.get(item.sourceTable);
      if (item.status === 'ERROR' || (v && !v.valid)) {
        error++;
      } else if (item.status === 'WARNING') {
        warning++;
      } else {
        ready++;
      }
    }
    return { ready, warning, error };
  }, [items, validations]);

  const visibleItems = useMemo(() => {
    if (filter === 'ALL') return sortedItems;
    return sortedItems.filter(item => {
      const v = validations.get(item.sourceTable);
      const effectiveStatus =
        item.status === 'ERROR' || (v && !v.valid) ? 'ERROR' : item.status;
      return effectiveStatus === filter;
    });
  }, [sortedItems, filter, validations]);

  const activeItem = useMemo(
    () => items.find(i => i.sourceTable === activeTable) || null,
    [items, activeTable]
  );

  const toggleInclude = (sourceTable: string) => {
    if (includedSet.has(sourceTable)) {
      onIncludedChange(includedTables.filter(t => t !== sourceTable));
    } else {
      onIncludedChange([...includedTables, sourceTable]);
    }
  };

  const handleExcludeInvalid = () => {
    const validTables = includedTables.filter(t => validations.get(t)?.valid);
    onIncludedChange(validTables);
  };

  const handleAutoCompleteAll = () => {
    const next: Record<string, ColumnMapping[]> = { ...mappingsByTable };
    for (const item of items) {
      const current = next[item.sourceTable] || item.mappings || [];
      next[item.sourceTable] = autoCompleteRowMappings(item, current);
    }
    onBatchMappingsChange(next);
  };

  const activeMappings = activeItem
    ? mappingsByTable[activeItem.sourceTable] || activeItem.mappings || []
    : [];
  const activeValidation = activeItem ? validations.get(activeItem.sourceTable) : undefined;

  const updateActiveMapping = (idx: number, targetColumn: string) => {
    if (!activeItem) return;
    const next = activeMappings.map((m, i) => (i === idx ? { ...m, targetColumn } : m));
    onMappingsChange(activeItem.sourceTable, next);
  };

  const invalidIncludedCount = includedTables.filter(t => !validations.get(t)?.valid).length;

  return (
    <div className="space-y-4">
      {/* Clickable summary cards */}
      <div className="grid grid-cols-1 gap-3 sm:grid-cols-3">
        <button
          type="button"
          onClick={() => setFilter(f => (f === 'READY' ? 'ALL' : 'READY'))}
          className={`flex items-center justify-between rounded-lg border p-3.5 text-left transition-colors ${
            filter === 'READY'
              ? 'border-success bg-success/10'
              : 'border-border bg-card hover:border-foreground/30'
          }`}
        >
          <div>
            <div className="text-xs text-muted-foreground">校验通过</div>
            <div className="mt-1 text-2xl font-semibold text-success">{counts.ready}</div>
          </div>
          <CheckCircle2 className="size-7 text-success/80" />
        </button>

        <button
          type="button"
          onClick={() => setFilter(f => (f === 'WARNING' ? 'ALL' : 'WARNING'))}
          className={`flex items-center justify-between rounded-lg border p-3.5 text-left transition-colors ${
            filter === 'WARNING'
              ? 'border-warning bg-warning/10'
              : 'border-border bg-card hover:border-foreground/30'
          }`}
        >
          <div>
            <div className="text-xs text-muted-foreground">需要留意</div>
            <div className="mt-1 text-2xl font-semibold text-warning">{counts.warning}</div>
          </div>
          <AlertTriangle className="size-7 text-warning/80" />
        </button>

        <button
          type="button"
          onClick={() => setFilter(f => (f === 'ERROR' ? 'ALL' : 'ERROR'))}
          className={`flex items-center justify-between rounded-lg border p-3.5 text-left transition-colors ${
            filter === 'ERROR'
              ? 'border-destructive bg-destructive/10'
              : 'border-border bg-card hover:border-foreground/30'
          }`}
        >
          <div>
            <div className="text-xs text-muted-foreground">阻断项</div>
            <div className="mt-1 text-2xl font-semibold text-destructive">{counts.error}</div>
          </div>
          <AlertCircle className="size-7 text-destructive/80" />
        </button>
      </div>

      {invalidIncludedCount > 0 && (
        <Alert variant="destructive" className="flex flex-wrap items-center justify-between gap-2">
          <span>
            已勾选纳入创建的表中有 <strong>{invalidIncludedCount}</strong> 张存在阻断或映射问题，需修正或排除后才能提交创建。
          </span>
          <Button variant="outline" size="sm" onClick={handleExcludeInvalid}>
            <FilterX className="mr-1 size-3.5" />
            一键排除无效项
          </Button>
        </Alert>
      )}

      <Card>
        <CardHeader className="flex-row flex-wrap items-center justify-between gap-2 border-b border-border py-3">
          <div className="flex items-center gap-2">
            <CardTitle className="text-sm">
              逐表预检清单（已纳入创建 {includedTables.length} / {items.length}）
            </CardTitle>
            {filter !== 'ALL' && (
              <Button
                variant="ghost"
                size="sm"
                className="h-6 px-2 text-xs"
                onClick={() => setFilter('ALL')}
              >
                清除筛选 ({filter})
              </Button>
            )}
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <Button variant="outline" size="sm" onClick={handleAutoCompleteAll}>
              <Wand2 className="mr-1 size-3.5" />
              补全缺失映射
            </Button>
            <Button variant="outline" size="sm" onClick={handleExcludeInvalid}>
              <FilterX className="mr-1 size-3.5" />
              排除无效项
            </Button>
            <Button variant="outline" size="sm" disabled={loading} onClick={onRePreview}>
              {loading ? (
                <Loader2 className="mr-1 size-3.5 animate-spin" />
              ) : (
                <RefreshCw className="mr-1 size-3.5" />
              )}
              重新预检
            </Button>
          </div>
        </CardHeader>

        <Table>
          <TableHeader>
            <TableRow>
              <TableHead className="w-10">纳入</TableHead>
              <TableHead>源表 → 目标表</TableHead>
              <TableHead className="w-28">状态</TableHead>
              <TableHead className="w-32">动作 / 映射</TableHead>
              <TableHead>校验摘要</TableHead>
              <TableHead className="w-24 text-right">详情</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {loading ? (
              <TableRow>
                <TableCell colSpan={6} className="h-32 text-center text-muted-foreground">
                  <span className="inline-flex items-center gap-2">
                    <Loader2 className="size-4 animate-spin" />
                    正在探测源表与目标表结构并执行契约预检…
                  </span>
                </TableCell>
              </TableRow>
            ) : visibleItems.length === 0 ? (
              <TableRow>
                <TableCell colSpan={6} className="h-24 text-center text-muted-foreground">
                  当前筛选条件下无记录
                </TableCell>
              </TableRow>
            ) : (
              visibleItems.map(item => {
                const v = validations.get(item.sourceTable);
                const isErr = item.status === 'ERROR' || (v && !v.valid);
                const isWarn = !isErr && item.status === 'WARNING';
                const rowMappings = mappingsByTable[item.sourceTable] || item.mappings || [];
                const summaryMsg =
                  v?.issues[0]?.message ||
                  item.findings[0]?.message ||
                  item.ddlPlan?.summary ||
                  '校验通过，可安全创建';

                return (
                  <TableRow
                    key={item.sourceTable}
                    className="cursor-pointer"
                    onClick={() => setActiveTable(item.sourceTable)}
                  >
                    <TableCell onClick={e => e.stopPropagation()}>
                      <Checkbox
                        checked={includedSet.has(item.sourceTable)}
                        onCheckedChange={() => toggleInclude(item.sourceTable)}
                      />
                    </TableCell>
                    <TableCell>
                      <div className="font-mono text-xs font-medium">{item.sourceTable}</div>
                      <div className="font-mono text-xs text-muted-foreground">
                        → {item.targetTable}
                      </div>
                    </TableCell>
                    <TableCell>
                      {isErr ? (
                        <Badge variant="destructive">阻断</Badge>
                      ) : isWarn ? (
                        <Badge variant="warning">告警</Badge>
                      ) : (
                        <Badge variant="success">通过</Badge>
                      )}
                    </TableCell>
                    <TableCell className="text-xs text-muted-foreground">
                      <div>{item.ddlPlan?.action || item.schemaMode}</div>
                      <div>{rowMappings.length} 列映射</div>
                    </TableCell>
                    <TableCell className="max-w-md truncate text-xs text-muted-foreground">
                      {summaryMsg}
                    </TableCell>
                    <TableCell className="text-right">
                      <Button
                        type="button"
                        variant="ghost"
                        size="sm"
                        onClick={e => {
                          e.stopPropagation();
                          setActiveTable(item.sourceTable);
                        }}
                      >
                        <Eye className="mr-1 size-3.5" />
                        审核
                      </Button>
                    </TableCell>
                  </TableRow>
                );
              })
            )}
          </TableBody>
        </Table>
      </Card>

      {/* Right slide-over drawer for per-table findings, mapping edits & readonly DDL */}
      {activeItem && (
        <div
          className="fixed inset-0 z-50 flex justify-end bg-black/40"
          onClick={() => setActiveTable(null)}
        >
          <div
            className="flex h-full w-full max-w-2xl flex-col bg-background shadow-2xl"
            onClick={e => e.stopPropagation()}
          >
            <div className="flex items-center justify-between border-b border-border px-5 py-4">
              <div>
                <div className="flex items-center gap-2">
                  <h3 className="font-mono text-sm font-semibold">
                    {activeItem.sourceTable} → {activeItem.targetTable}
                  </h3>
                  <Badge variant="outline">{activeItem.schemaMode}</Badge>
                  {activeItem.targetExists ? (
                    <Badge variant="info">目标表已存在</Badge>
                  ) : (
                    <Badge variant="outline">新目标表</Badge>
                  )}
                </div>
                {activeItem.targetSchemaFingerprint && (
                  <p className="mt-0.5 font-mono text-[11px] text-muted-foreground">
                    Fingerprint: {activeItem.targetSchemaFingerprint}
                  </p>
                )}
              </div>
              <Button variant="ghost" size="sm" onClick={() => setActiveTable(null)}>
                <X className="size-4" />
              </Button>
            </div>

            <div className="flex-1 space-y-5 overflow-y-auto p-5">
              {/* Row-level validation & findings */}
              {(activeValidation?.issues.length || 0) > 0 && (
                <Alert variant="destructive">
                  <div className="text-xs font-medium">本地映射/阻断检查：</div>
                  <ul className="mt-1 list-disc space-y-0.5 pl-4 text-xs">
                    {activeValidation?.issues.map((iss, idx) => (
                      <li key={idx}>
                        [{iss.code}] {iss.message}
                      </li>
                    ))}
                  </ul>
                </Alert>
              )}

              <div className="space-y-2">
                <h4 className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">
                  预检 Findings ({activeItem.findings.length})
                </h4>
                {activeItem.findings.length === 0 ? (
                  <div className="rounded-md border border-border bg-muted/30 px-3 py-2 text-xs text-muted-foreground">
                    无告警或阻断项。
                  </div>
                ) : (
                  <div className="space-y-1.5">
                    {activeItem.findings.map((f, idx) => (
                      <div
                        key={idx}
                        className="flex items-start gap-2 rounded-md border border-border px-3 py-2 text-xs"
                      >
                        <Badge
                          variant={f.severity === 'ERROR' ? 'destructive' : 'warning'}
                          className="mt-0.5 shrink-0"
                        >
                          {f.severity}
                        </Badge>
                        <div className="min-w-0 flex-1 space-y-0.5">
                          <div className="font-mono font-medium">
                            {f.code}
                            {f.column ? ` · ${f.column}` : ''}
                          </div>
                          <div className="text-muted-foreground">{f.message}</div>
                        </div>
                      </div>
                    ))}
                  </div>
                )}
              </div>

              {/* Editable 1-to-1 Column Mappings */}
              <div className="space-y-2">
                <div className="flex items-center justify-between">
                  <h4 className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">
                    字段映射（{activeMappings.length} 列）
                  </h4>
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    onClick={() =>
                      onMappingsChange(
                        activeItem.sourceTable,
                        autoCompleteRowMappings(activeItem, activeMappings)
                      )
                    }
                  >
                    <Wand2 className="mr-1 size-3" />
                    自动补全
                  </Button>
                </div>

                {activeMappings.length === 0 ? (
                  <div className="rounded-md border border-border bg-muted/30 px-3 py-2 text-xs text-muted-foreground">
                    未能获取源表列元数据。
                  </div>
                ) : (
                  <div className="rounded-md border border-border">
                    <Table>
                      <TableHeader>
                        <TableRow>
                          <TableHead className="w-10">#</TableHead>
                          <TableHead>源字段</TableHead>
                          <TableHead>目标字段</TableHead>
                          <TableHead className="w-28">目标类型</TableHead>
                        </TableRow>
                      </TableHeader>
                      <TableBody>
                        {activeMappings.map((m, idx) => {
                          const externalCols = activeItem.targetTableMeta?.columns || [];
                          return (
                            <TableRow key={m.sourceColumn}>
                              <TableCell className="font-mono text-xs text-muted-foreground">
                                {idx + 1}
                              </TableCell>
                              <TableCell>
                                <div className="font-mono text-xs font-medium">{m.sourceColumn}</div>
                                <div className="font-mono text-[11px] text-muted-foreground">
                                  {m.sourceType || m.canonicalType || '-'}
                                  {m.primaryKey ? ' · PK' : ''}
                                </div>
                              </TableCell>
                              <TableCell>
                                {activeItem.schemaMode === 'EXTERNAL' && externalCols.length > 0 ? (
                                  <NativeSelect
                                    className="h-8 font-mono text-xs"
                                    value={m.targetColumn}
                                    onChange={e => updateActiveMapping(idx, e.target.value)}
                                  >
                                    <option value="">-- 选择目标列 --</option>
                                    {externalCols.map(tc => (
                                      <option key={tc.name} value={tc.name}>
                                        {tc.name} ({tc.rawType})
                                      </option>
                                    ))}
                                  </NativeSelect>
                                ) : (
                                  <Input
                                    className="h-8 font-mono text-xs"
                                    value={m.targetColumn}
                                    onChange={e => updateActiveMapping(idx, e.target.value)}
                                  />
                                )}
                              </TableCell>
                              <TableCell className="font-mono text-xs text-muted-foreground">
                                {m.targetType || '-'}
                              </TableCell>
                            </TableRow>
                          );
                        })}
                      </TableBody>
                    </Table>
                  </div>
                )}
              </div>

              {/* Read-only DDL preview */}
              {activeItem.ddlPlan && activeItem.ddlPlan.statements.length > 0 && (
                <Card>
                  <CardHeader className="border-b border-border py-2.5">
                    <CardTitle className="flex items-center gap-1.5 text-xs">
                      <Code2 className="size-3.5" />
                      只读目标 DDL 预览（{activeItem.ddlPlan.action}）
                    </CardTitle>
                  </CardHeader>
                  <CardContent className="p-0">
                    <pre className="max-h-64 overflow-auto bg-muted/40 p-3 font-mono text-xs leading-relaxed">
                      {activeItem.ddlPlan.statements.join(';\n\n')};
                    </pre>
                  </CardContent>
                </Card>
              )}
            </div>

            <div className="flex items-center justify-end border-t border-border px-5 py-3">
              <Button size="sm" onClick={() => setActiveTable(null)}>
                完成审核
              </Button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
