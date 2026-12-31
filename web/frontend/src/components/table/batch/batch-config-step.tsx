import { useMemo } from 'react';
import { AlertTriangle, Plus, Trash2 } from 'lucide-react';
import { Alert } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { NativeSelect } from '@/components/ui/native-select';
import { Switch } from '@/components/ui/switch';
import {
  HDFS_COMPRESS_FORMATS,
  HDFS_STORAGE_FORMATS,
  PARTITION_VALUE_TYPES,
  isDatePartitionType,
  renderTargetTableName,
  type BatchConfigState,
  type TargetKind,
} from '@/lib/target-options';
import type { PartitionBinding } from '@/types';

interface BatchConfigStepProps {
  sourceSchema: string;
  targetSchema: string;
  targetKind: TargetKind;
  caseInsensitiveTarget: boolean;
  disableBusinessDate: boolean;
  sourcePlugin: string;
  selectedTables: string[];
  config: BatchConfigState;
  onChange: (next: BatchConfigState) => void;
}

export interface ConfigValidationSummary {
  valid: boolean;
  errors: string[];
  previewRows: Array<{
    sourceTable: string;
    targetTable: string;
    empty: boolean;
    duplicate: boolean;
  }>;
}

export function validateBatchConfig(
  config: BatchConfigState,
  selectedTables: string[],
  sourceSchema: string,
  targetKind: TargetKind,
  caseInsensitiveTarget: boolean
): ConfigValidationSummary {
  const errors: string[] = [];
  const counts = new Map<string, number>();

  const rendered = selectedTables.map(src => {
    const targetTable = renderTargetTableName(config.tableNameTemplate, src, sourceSchema);
    const key = caseInsensitiveTarget ? targetTable.toLowerCase() : targetTable;
    if (key) {
      counts.set(key, (counts.get(key) || 0) + 1);
    }
    return { sourceTable: src, targetTable, key };
  });

  const previewRows = rendered.map(r => ({
    sourceTable: r.sourceTable,
    targetTable: r.targetTable,
    empty: r.targetTable === '',
    duplicate: r.key !== '' && (counts.get(r.key) || 0) > 1,
  }));

  if (previewRows.some(r => r.empty)) {
    errors.push('目标表名模板生成了空表名，请检查模板配置。');
  }
  const dupNames = Array.from(
    new Set(previewRows.filter(r => r.duplicate).map(r => r.targetTable))
  );
  if (dupNames.length > 0) {
    errors.push(
      `目标表名在当前批次内重名：${dupNames.slice(0, 3).join(', ')}${dupNames.length > 3 ? '…' : ''}，请调整模板（通常需包含 \${table}）。`
    );
  }

  if (targetKind === 'HDFS') {
    let dateCount = 0;
    const partNames = new Set<string>();
    for (const p of config.partitions) {
      const name = p.partitionName.trim();
      if (!name) {
        errors.push('HDFS 分区键名称不能为空。');
        continue;
      }
      const key = name.toLowerCase();
      if (partNames.has(key)) {
        errors.push(`HDFS 分区键名称重复：${name}。`);
      }
      partNames.add(key);
      if (isDatePartitionType(p.valueType)) {
        dateCount++;
      } else if (!p.constantValue || !p.constantValue.trim()) {
        errors.push(`常量分区 ${name} 必须填写固定值。`);
      }
    }
    if (dateCount > 1) {
      errors.push('HDFS 分区绑定最多允许配置 1 个日期型分区键（其余须为 CONSTANT）。');
    }
  }

  if (targetKind === 'DORIS' && config.schemaMode === 'MANAGED') {
    if (config.doris.distributionType === 'RANDOM' && config.doris.keyModel !== 'DUPLICATE') {
      errors.push('Doris RANDOM 分桶仅支持 DUPLICATE 模型。');
    }
    if (config.doris.partitionMode === 'DYNAMIC' && !config.doris.partitionColumn.trim()) {
      errors.push('Doris 开启动态分区时必须填写分区列（DATE/DATETIME 类型）。');
    }
  }

  return {
    valid: errors.length === 0,
    errors,
    previewRows,
  };
}

export function BatchConfigStep({
  sourceSchema,
  targetSchema,
  targetKind,
  caseInsensitiveTarget,
  disableBusinessDate,
  sourcePlugin,
  selectedTables,
  config,
  onChange,
}: BatchConfigStepProps) {
  const validation = useMemo(
    () =>
      validateBatchConfig(
        config,
        selectedTables,
        sourceSchema,
        targetKind,
        caseInsensitiveTarget
      ),
    [config, selectedTables, sourceSchema, targetKind, caseInsensitiveTarget]
  );

  const compressOptions =
    HDFS_COMPRESS_FORMATS[config.hdfs.storageFormat] || ['SNAPPY', 'NONE'];

  const updatePartition = (idx: number, patch: Partial<PartitionBinding>) => {
    const next = config.partitions.map((p, i) => (i === idx ? { ...p, ...patch } : p));
    onChange({ ...config, partitions: next });
  };

  const addPartition = () => {
    const hasDate = config.partitions.some(p => isDatePartitionType(p.valueType));
    onChange({
      ...config,
      partitions: [
        ...config.partitions,
        {
          ordinalNo: config.partitions.length + 1,
          partitionName: hasDate ? 'src_sys' : 'logdate',
          partitionType: 'string',
          valueType: hasDate ? 'CONSTANT' : 'BIZ_DATE',
          constantValue: hasDate ? '' : undefined,
          dateFormat: hasDate ? '' : 'yyyyMMdd',
        },
      ],
    });
  };

  const removePartition = (idx: number) => {
    onChange({
      ...config,
      partitions: config.partitions
        .filter((_, i) => i !== idx)
        .map((p, i) => ({ ...p, ordinalNo: i + 1 })),
    });
  };

  return (
    <div className="space-y-4">
      {validation.errors.length > 0 && (
        <Alert variant="destructive">
          <ul className="list-disc space-y-1 pl-4 text-xs">
            {validation.errors.map((e, i) => (
              <li key={i}>{e}</li>
            ))}
          </ul>
        </Alert>
      )}

      {/* Row 1: Schema Mode + Table Name Template + Live Preview */}
      <div className="grid grid-cols-1 gap-4 lg:grid-cols-12">
        <Card className="lg:col-span-7">
          <CardHeader className="border-b border-border py-3">
            <CardTitle className="text-sm">表结构管理模式与目标表命名</CardTitle>
            <CardDescription className="text-xs">
              支持占位符 <code className="rounded bg-muted px-1">{'${table}'}</code>（源表名）与{' '}
              <code className="rounded bg-muted px-1">{'${db}'}</code>（源库名）
            </CardDescription>
          </CardHeader>
          <CardContent className="space-y-4 py-4">
            <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
              <button
                type="button"
                onClick={() => onChange({ ...config, schemaMode: 'MANAGED' })}
                className={`rounded-lg border p-3 text-left transition-colors ${
                  config.schemaMode === 'MANAGED'
                    ? 'border-primary bg-primary/5'
                    : 'border-border hover:border-foreground/30'
                }`}
              >
                <div className="flex items-center justify-between">
                  <span className="text-sm font-medium">平台托管（MANAGED）</span>
                  <Badge variant={config.schemaMode === 'MANAGED' ? 'default' : 'outline'}>推荐</Badge>
                </div>
                <p className="mt-1 text-xs text-muted-foreground">
                  由平台生成并同步执行建表/加列 DDL，自动维护目标表结构。
                </p>
              </button>

              <button
                type="button"
                onClick={() => onChange({ ...config, schemaMode: 'EXTERNAL' })}
                className={`rounded-lg border p-3 text-left transition-colors ${
                  config.schemaMode === 'EXTERNAL'
                    ? 'border-primary bg-primary/5'
                    : 'border-border hover:border-foreground/30'
                }`}
              >
                <div className="flex items-center justify-between">
                  <span className="text-sm font-medium">外部管理（EXTERNAL）</span>
                  <Badge variant="outline">仅校验</Badge>
                </div>
                <p className="mt-1 text-xs text-muted-foreground">
                  目标表已由外部 DBA/DDL 创建，平台永不执行 DDL，仅严格校验契约与字段映射。
                </p>
              </button>
            </div>

            <div className="space-y-1.5">
              <Label>目标表名模板 *</Label>
              <Input
                className="font-mono"
                value={config.tableNameTemplate}
                onChange={e => onChange({ ...config, tableNameTemplate: e.target.value })}
                placeholder="例如 ods_${table} 或 ${db}_${table}"
              />
              <div className="flex flex-wrap gap-1.5 pt-1">
                {['${table}', 'ods_${table}', '${db}_${table}'].map(tpl => (
                  <button
                    key={tpl}
                    type="button"
                    onClick={() => onChange({ ...config, tableNameTemplate: tpl })}
                    className="rounded border border-border px-2 py-0.5 font-mono text-xs text-muted-foreground hover:border-foreground/30 hover:text-foreground"
                  >
                    {tpl}
                  </button>
                ))}
              </div>
            </div>
          </CardContent>
        </Card>

        {/* Live Target Table Preview */}
        <Card className="lg:col-span-5">
          <CardHeader className="border-b border-border py-3">
            <div className="flex items-center justify-between">
              <CardTitle className="text-sm">目标表名实时预览</CardTitle>
              <span className="text-xs text-muted-foreground">
                显示前 {Math.min(8, validation.previewRows.length)} / {validation.previewRows.length} 张
              </span>
            </div>
          </CardHeader>
          <CardContent className="space-y-1.5 py-3">
            {validation.previewRows.slice(0, 8).map(row => (
              <div
                key={row.sourceTable}
                className={`flex items-center justify-between gap-2 rounded-md px-2.5 py-1.5 font-mono text-xs ${
                  row.empty || row.duplicate
                    ? 'border border-destructive/40 bg-destructive/10 text-destructive'
                    : 'bg-muted/40'
                }`}
              >
                <span className="truncate text-muted-foreground">{row.sourceTable}</span>
                <span className="shrink-0 text-muted-foreground">→</span>
                <span className="truncate font-medium">
                  {targetSchema ? `${targetSchema}.` : ''}
                  {row.targetTable || '(空)'}
                </span>
                {(row.empty || row.duplicate) && (
                  <AlertTriangle className="size-3.5 shrink-0 text-destructive" />
                )}
              </div>
            ))}
            {validation.previewRows.length > 8 && (
              <p className="pt-1 text-center text-xs text-muted-foreground">
                其余 {validation.previewRows.length - 8} 张表将按相同规则生成
              </p>
            )}
          </CardContent>
        </Card>
      </div>

      {/* Row 2: Target-family-specific options */}
      {targetKind === 'HDFS' && (
        <Card>
          <CardHeader className="border-b border-border py-3">
            <CardTitle className="text-sm">HDFS / Hive 目标选项与分区绑定</CardTitle>
          </CardHeader>
          <CardContent className="space-y-4 py-4">
            <div className="grid grid-cols-1 gap-3 sm:grid-cols-3">
              <div className="space-y-1.5">
                <Label>存储格式</Label>
                <NativeSelect
                  value={config.hdfs.storageFormat}
                  onChange={e => {
                    const fmt = e.target.value;
                    const nextComp = (HDFS_COMPRESS_FORMATS[fmt] || ['NONE'])[0];
                    onChange({
                      ...config,
                      hdfs: { ...config.hdfs, storageFormat: fmt, compressFormat: nextComp },
                    });
                  }}
                >
                  {HDFS_STORAGE_FORMATS.map(fmt => (
                    <option key={fmt} value={fmt}>{fmt}</option>
                  ))}
                </NativeSelect>
              </div>
              <div className="space-y-1.5">
                <Label>压缩算法</Label>
                <NativeSelect
                  value={config.hdfs.compressFormat}
                  onChange={e =>
                    onChange({
                      ...config,
                      hdfs: { ...config.hdfs, compressFormat: e.target.value },
                    })
                  }
                >
                  {compressOptions.map(c => (
                    <option key={c} value={c}>{c}</option>
                  ))}
                </NativeSelect>
              </div>
              <div className="space-y-1.5">
                <Label>分区目录创建策略</Label>
                <NativeSelect
                  value={config.hdfs.partitionCreationMode}
                  onChange={e =>
                    onChange({
                      ...config,
                      hdfs: {
                        ...config.hdfs,
                        partitionCreationMode: e.target.value as 'PLATFORM' | 'EXTERNAL',
                      },
                    })
                  }
                >
                  <option value="PLATFORM">平台自动创建 (PLATFORM)</option>
                  <option value="EXTERNAL">外部预先创建 (EXTERNAL)</option>
                </NativeSelect>
              </div>
            </div>

            <div className="space-y-2 border-t border-border pt-3">
              <div className="flex items-center justify-between">
                <div>
                  <Label>分区键绑定</Label>
                  <p className="text-xs text-muted-foreground">
                    最多 1 个日期型分区键，可叠加多个常量分区键
                  </p>
                </div>
                <Button type="button" variant="outline" size="sm" onClick={addPartition}>
                  <Plus className="mr-1 size-3.5" />
                  添加分区键
                </Button>
              </div>

              {config.partitions.length === 0 ? (
                <p className="rounded-md bg-muted/40 px-3 py-2 text-xs text-muted-foreground">
                  未配置分区键（将作为非分区表写入）。
                </p>
              ) : (
                <div className="space-y-2">
                  {config.partitions.map((p, idx) => (
                    <div
                      key={idx}
                      className="grid grid-cols-1 gap-2 rounded-md border border-border p-2.5 sm:grid-cols-12"
                    >
                      <div className="sm:col-span-3">
                        <Input
                          className="font-mono text-xs"
                          placeholder="分区列名，如 logdate"
                          value={p.partitionName}
                          onChange={e => updatePartition(idx, { partitionName: e.target.value })}
                        />
                      </div>
                      <div className="sm:col-span-4">
                        <NativeSelect
                          value={p.valueType}
                          onChange={e => {
                            const vt = e.target.value;
                            updatePartition(idx, {
                              valueType: vt,
                              dateFormat: isDatePartitionType(vt) ? p.dateFormat || 'yyyyMMdd' : '',
                              constantValue: isDatePartitionType(vt) ? '' : p.constantValue || '',
                            });
                          }}
                        >
                          {PARTITION_VALUE_TYPES.map(t => (
                            <option key={t.value} value={t.value}>{t.label}</option>
                          ))}
                        </NativeSelect>
                      </div>
                      <div className="sm:col-span-4">
                        {isDatePartitionType(p.valueType) ? (
                          <Input
                            className="font-mono text-xs"
                            placeholder="日期格式，如 yyyyMMdd"
                            value={p.dateFormat || ''}
                            onChange={e => updatePartition(idx, { dateFormat: e.target.value })}
                          />
                        ) : (
                          <Input
                            className="font-mono text-xs"
                            placeholder="常量值，如 core"
                            value={p.constantValue || ''}
                            onChange={e => updatePartition(idx, { constantValue: e.target.value })}
                          />
                        )}
                      </div>
                      <div className="flex items-center justify-end sm:col-span-1">
                        <Button
                          type="button"
                          variant="ghost"
                          size="sm"
                          onClick={() => removePartition(idx)}
                        >
                          <Trash2 className="size-3.5 text-muted-foreground" />
                        </Button>
                      </div>
                    </div>
                  ))}
                </div>
              )}
            </div>
          </CardContent>
        </Card>
      )}

      {targetKind !== 'HDFS' && (
        <Card>
          <CardHeader className="border-b border-border py-3">
            <CardTitle className="text-sm">
              {targetKind === 'DORIS' ? 'RDBMS / Doris 目标选项' : 'RDBMS 目标选项'}
            </CardTitle>
          </CardHeader>
          <CardContent className="space-y-4 py-4">
            {disableBusinessDate ? (
              <Alert variant="info">
                源端插件 <code className="font-mono">{sourcePlugin}</code> 不支持注入常量业务日期列，已自动禁用平台业务日期列配置。
              </Alert>
            ) : (
              <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
                <div className="space-y-1.5">
                  <Label>业务日期列（可选）</Label>
                  <Input
                    className="font-mono"
                    value={config.rdbms.businessDateColumn}
                    onChange={e =>
                      onChange({
                        ...config,
                        rdbms: { ...config.rdbms, businessDateColumn: e.target.value },
                      })
                    }
                    placeholder="如 logdate（写入 yyyyMMdd）"
                  />
                  <p className="text-xs text-muted-foreground">
                    留空则不注入；配置后 MANAGED 模式自动建 VARCHAR(8) 列，EXTERNAL 模式校验目标表存在字符型同名列。
                  </p>
                </div>

                {targetKind === 'RDBMS' && config.schemaMode === 'MANAGED' && (
                  <div className="flex items-center justify-between rounded-md border border-border px-3 py-2.5">
                    <div>
                      <Label>建表时保留源端主键</Label>
                      <p className="text-xs text-muted-foreground">
                        按源表主键自动生成 PRIMARY KEY 约束
                      </p>
                    </div>
                    <Switch
                      checked={config.rdbms.createPrimaryKey}
                      onCheckedChange={checked =>
                        onChange({
                          ...config,
                          rdbms: { ...config.rdbms, createPrimaryKey: checked },
                        })
                      }
                    />
                  </div>
                )}
              </div>
            )}

            {targetKind === 'DORIS' && config.schemaMode === 'MANAGED' && (
              <div className="space-y-4 border-t border-border pt-4">
                <div className="grid grid-cols-1 gap-3 sm:grid-cols-4">
                  <div className="space-y-1.5">
                    <Label>表模型 (Key Model)</Label>
                    <NativeSelect
                      value={config.doris.keyModel}
                      onChange={e => {
                        const km = e.target.value as 'AUTO' | 'UNIQUE' | 'DUPLICATE';
                        onChange({
                          ...config,
                          doris: {
                            ...config.doris,
                            keyModel: km,
                            distributionType:
                              km !== 'DUPLICATE' && config.doris.distributionType === 'RANDOM'
                                ? 'HASH'
                                : config.doris.distributionType,
                          },
                        });
                      }}
                    >
                      <option value="AUTO">AUTO（有主键→UNIQUE，否则 DUPLICATE）</option>
                      <option value="UNIQUE">UNIQUE</option>
                      <option value="DUPLICATE">DUPLICATE</option>
                    </NativeSelect>
                  </div>
                  <div className="space-y-1.5">
                    <Label>分桶方式</Label>
                    <NativeSelect
                      value={config.doris.distributionType}
                      onChange={e =>
                        onChange({
                          ...config,
                          doris: {
                            ...config.doris,
                            distributionType: e.target.value as 'HASH' | 'RANDOM',
                          },
                        })
                      }
                    >
                      <option value="HASH">HASH</option>
                      <option value="RANDOM" disabled={config.doris.keyModel !== 'DUPLICATE'}>
                        RANDOM（仅 DUPLICATE）
                      </option>
                    </NativeSelect>
                  </div>
                  <div className="space-y-1.5">
                    <Label>分桶数 (Buckets)</Label>
                    <Input
                      className="font-mono"
                      value={config.doris.buckets}
                      onChange={e =>
                        onChange({
                          ...config,
                          doris: { ...config.doris, buckets: e.target.value },
                        })
                      }
                      placeholder="AUTO 或正整数"
                    />
                  </div>
                  <div className="space-y-1.5">
                    <Label>副本数（可选）</Label>
                    <Input
                      type="number"
                      min={1}
                      value={config.doris.replicationNum}
                      onChange={e =>
                        onChange({
                          ...config,
                          doris: { ...config.doris, replicationNum: e.target.value },
                        })
                      }
                      placeholder="默认由集群决定"
                    />
                  </div>
                </div>

                <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                  <div className="space-y-1.5">
                    <Label>Key 列（可选，逗号分隔）</Label>
                    <Input
                      className="font-mono"
                      value={config.doris.keyColumnsText}
                      onChange={e =>
                        onChange({
                          ...config,
                          doris: { ...config.doris, keyColumnsText: e.target.value },
                        })
                      }
                      placeholder="留空则默认取源表主键"
                    />
                  </div>
                  <div className="space-y-1.5">
                    <Label>HASH 分桶列（可选，逗号分隔）</Label>
                    <Input
                      className="font-mono"
                      disabled={config.doris.distributionType === 'RANDOM'}
                      value={config.doris.distributionColumnsText}
                      onChange={e =>
                        onChange({
                          ...config,
                          doris: { ...config.doris, distributionColumnsText: e.target.value },
                        })
                      }
                      placeholder="留空则默认与 Key 列一致"
                    />
                  </div>
                </div>

                <div className="grid grid-cols-1 gap-3 sm:grid-cols-5">
                  <div className="space-y-1.5">
                    <Label>分区模式</Label>
                    <NativeSelect
                      value={config.doris.partitionMode}
                      onChange={e => {
                        const pm = e.target.value as 'NONE' | 'DYNAMIC';
                        onChange({
                          ...config,
                          doris: {
                            ...config.doris,
                            partitionMode: pm,
                            buckets:
                              pm === 'DYNAMIC' && config.doris.buckets.toUpperCase() === 'AUTO'
                                ? '10'
                                : config.doris.buckets,
                          },
                        });
                      }}
                    >
                      <option value="NONE">不分区 (NONE)</option>
                      <option value="DYNAMIC">动态按天分区 (DYNAMIC)</option>
                    </NativeSelect>
                  </div>
                  {config.doris.partitionMode === 'DYNAMIC' && (
                    <>
                      <div className="space-y-1.5">
                        <Label>分区列 (DATE/DATETIME) *</Label>
                        <Input
                          className="font-mono"
                          value={config.doris.partitionColumn}
                          onChange={e =>
                            onChange({
                              ...config,
                              doris: { ...config.doris, partitionColumn: e.target.value },
                            })
                          }
                          placeholder="如 biz_dt"
                        />
                      </div>
                      <div className="space-y-1.5">
                        <Label>Start（天）</Label>
                        <Input
                          type="number"
                          value={config.doris.partitionStart}
                          onChange={e =>
                            onChange({
                              ...config,
                              doris: { ...config.doris, partitionStart: Number(e.target.value) },
                            })
                          }
                        />
                      </div>
                      <div className="space-y-1.5">
                        <Label>End（天）</Label>
                        <Input
                          type="number"
                          value={config.doris.partitionEnd}
                          onChange={e =>
                            onChange({
                              ...config,
                              doris: { ...config.doris, partitionEnd: Number(e.target.value) },
                            })
                          }
                        />
                      </div>
                      <div className="space-y-1.5">
                        <Label>分区前缀</Label>
                        <Input
                          className="font-mono"
                          value={config.doris.partitionPrefix}
                          onChange={e =>
                            onChange({
                              ...config,
                              doris: { ...config.doris, partitionPrefix: e.target.value },
                            })
                          }
                        />
                      </div>
                    </>
                  )}
                </div>
              </div>
            )}
          </CardContent>
        </Card>
      )}

      {/* Row 3: Collection & Schedule options */}
      <Card>
        <CardHeader className="border-b border-border py-3">
          <CardTitle className="text-sm">采集与调度参数</CardTitle>
        </CardHeader>
        <CardContent className="grid grid-cols-1 gap-3 py-4 sm:grid-cols-4">
          <div className="space-y-1.5">
            <Label>写入模式</Label>
            <NativeSelect
              value={config.writeMode}
              onChange={e => onChange({ ...config, writeMode: e.target.value })}
            >
              <option value="overwrite">overwrite（覆盖）</option>
              <option value="append">append（追加）</option>
              <option value="nonConflict">nonConflict（防冲突）</option>
            </NativeSelect>
          </div>
          <div className="space-y-1.5">
            <Label>并发通道数</Label>
            <Input
              type="number"
              min={1}
              value={config.parallelism}
              onChange={e => onChange({ ...config, parallelism: Math.max(1, Number(e.target.value) || 1) })}
            />
          </div>
          <div className="space-y-1.5">
            <Label>覆盖调度时间（可选）</Label>
            <Input
              className="font-mono"
              value={config.scheduleCron}
              onChange={e => onChange({ ...config, scheduleCron: e.target.value })}
              placeholder="如 02:30 或 cron"
            />
          </div>
          <div className="space-y-1.5">
            <Label>过滤条件 (Filter)</Label>
            <Input
              className="font-mono"
              value={config.filter}
              onChange={e => onChange({ ...config, filter: e.target.value })}
              placeholder="1=1"
            />
          </div>
        </CardContent>
      </Card>
    </div>
  );
}
