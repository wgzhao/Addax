import { Loader2, RefreshCw, Sparkles } from 'lucide-react';
import { InfoHint } from '@/components/common/info-hint';
import { Alert } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { NativeSelect } from '@/components/ui/native-select';
import { sortByName } from '@/lib/sort';
import { inheritHdfsDefaults, resolveTargetKind } from '@/lib/target-options';
import type { DataSource } from '@/types';

interface BatchSourceStepProps {
  readerSources: DataSource[];
  writerTargets: DataSource[];
  sourceId: string;
  sourceSchema: string;
  sourceSchemas: string[];
  loadingSourceSchemas: boolean;
  targetId: string;
  targetSchema: string;
  recentTargetSchemas: string[];
  targetSchemas: string[];
  loadingTargetSchemas: boolean;
  onSourceChange: (id: string) => void;
  onSourceSchemaChange: (schema: string) => void;
  onRefreshSourceSchemas: () => void;
  onTargetChange: (id: string) => void;
  onTargetSchemaChange: (schema: string) => void;
  onRefreshTargetSchemas: () => void;
}

export function BatchSourceStep({
  readerSources,
  writerTargets,
  sourceId,
  sourceSchema,
  sourceSchemas,
  loadingSourceSchemas,
  targetId,
  targetSchema,
  recentTargetSchemas,
  targetSchemas,
  loadingTargetSchemas,
  onSourceChange,
  onSourceSchemaChange,
  onRefreshSourceSchemas,
  onTargetChange,
  onTargetSchemaChange,
  onRefreshTargetSchemas,
}: BatchSourceStepProps) {
  const sortedReaders = sortByName(readerSources);
  const sortedWriters = sortByName(writerTargets);
  const selectedSource = sortedReaders.find(d => d.id === sourceId) || null;
  const selectedTarget = sortedWriters.find(d => d.id === targetId) || null;
  const targetKind = resolveTargetKind(selectedTarget);
  const hdfsDefaults = selectedTarget && targetKind === 'HDFS' ? inheritHdfsDefaults(selectedTarget) : null;

  const combinedTargetSchemas = Array.from(
    new Set([...recentTargetSchemas, ...targetSchemas].filter(Boolean))
  );

  return (
    <div className="space-y-4">
      <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
        {/* Source Side */}
        <Card>
          <CardHeader className="border-b border-border py-3.5">
            <div className="flex items-center justify-between gap-2">
              <CardTitle className="flex items-center gap-1.5 text-sm">
                1. 采集源（Source）
                <InfoHint>
                  <p>仅展示已启用且当前账号拥有 OPERATE 权限的采集源。</p>
                </InfoHint>
              </CardTitle>
              {selectedSource && <Badge variant="info">{selectedSource.plugin}</Badge>}
            </div>
          </CardHeader>
          <CardContent className="space-y-4 py-4">
            {readerSources.length === 0 && (
              <Alert variant="warning">
                暂无可用的已启用采集源（或当前账号没有 OPERATE 权限）。
              </Alert>
            )}
            <div className="space-y-1.5">
              <Label>采集源 *</Label>
              <NativeSelect value={sourceId} onChange={e => onSourceChange(e.target.value)}>
                <option value="">请选择采集源</option>
                {sortedReaders.map(ds => (
                  <option key={ds.id} value={ds.id}>
                    {ds.name} ({ds.plugin})
                  </option>
                ))}
              </NativeSelect>
            </div>

            <div className="space-y-1.5">
              <div className="flex items-center justify-between">
                <Label>源端库 / Schema *</Label>
                {sourceId && (
                  <Button
                    type="button"
                    variant="ghost"
                    size="sm"
                    className="h-6 px-2 text-xs"
                    disabled={loadingSourceSchemas}
                    onClick={onRefreshSourceSchemas}
                  >
                    {loadingSourceSchemas ? (
                      <Loader2 className="mr-1 size-3 animate-spin" />
                    ) : (
                      <RefreshCw className="mr-1 size-3" />
                    )}
                    刷新库列表
                  </Button>
                )}
              </div>
              <Input
                list="batch-source-schemas"
                value={sourceSchema}
                onChange={e => onSourceSchemaChange(e.target.value)}
                placeholder={loadingSourceSchemas ? '正在探测源库…' : '选择或输入源端库名 / Schema'}
                disabled={!sourceId}
              />
              <datalist id="batch-source-schemas">
                {sourceSchemas.map(s => (
                  <option key={s} value={s} />
                ))}
              </datalist>
              {sourceSchemas.length > 0 && (
                <div className="flex flex-wrap gap-1.5 pt-1">
                  {sourceSchemas.slice(0, 8).map(s => (
                    <button
                      key={s}
                      type="button"
                      onClick={() => onSourceSchemaChange(s)}
                      className={`rounded-md border px-2 py-0.5 font-mono text-xs transition-colors ${
                        sourceSchema === s
                          ? 'border-primary bg-primary/10 text-primary'
                          : 'border-border text-muted-foreground hover:border-foreground/30 hover:text-foreground'
                      }`}
                    >
                      {s}
                    </button>
                  ))}
                </div>
              )}
            </div>
          </CardContent>
        </Card>

        {/* Target Side */}
        <Card>
          <CardHeader className="border-b border-border py-3.5">
            <div className="flex items-center justify-between gap-2">
              <CardTitle className="flex items-center gap-1.5 text-sm">
                2. 目标端（Target）
                <InfoHint>
                  <p>确定目标写入端与目标库，用于后续去重、契约检查与建表。</p>
                </InfoHint>
              </CardTitle>
              {selectedTarget && (
                <div className="flex items-center gap-1.5">
                  {selectedTarget.isDefault && <Badge variant="success">默认</Badge>}
                  <Badge variant="outline">{targetKind}</Badge>
                  <Badge variant="info">{selectedTarget.plugin}</Badge>
                </div>
              )}
            </div>
          </CardHeader>
          <CardContent className="space-y-4 py-4">
            {writerTargets.length === 0 && (
              <Alert variant="warning">暂无已启用的目标端数据源，请先在数据源管理中配置。</Alert>
            )}
            <div className="space-y-1.5">
              <Label>目标端 *</Label>
              <NativeSelect value={targetId} onChange={e => onTargetChange(e.target.value)}>
                <option value="">请选择目标端</option>
                {sortedWriters.map(ds => (
                  <option key={ds.id} value={ds.id}>
                    {ds.name}{ds.isDefault ? ' [默认]' : ''} ({ds.plugin} · {resolveTargetKind(ds)})
                  </option>
                ))}
              </NativeSelect>
            </div>

            <div className="space-y-1.5">
              <div className="flex items-center justify-between">
                <Label>目标库 / Schema *</Label>
                {targetId && (
                  <Button
                    type="button"
                    variant="ghost"
                    size="sm"
                    className="h-6 px-2 text-xs"
                    disabled={loadingTargetSchemas}
                    onClick={onRefreshTargetSchemas}
                  >
                    {loadingTargetSchemas ? (
                      <Loader2 className="mr-1 size-3 animate-spin" />
                    ) : (
                      <RefreshCw className="mr-1 size-3" />
                    )}
                    探测目标库
                  </Button>
                )}
              </div>
              <Input
                list="batch-target-schemas"
                value={targetSchema}
                onChange={e => onTargetSchemaChange(e.target.value)}
                placeholder="输入或选择目标库名（如 ods）"
                disabled={!targetId}
              />
              <datalist id="batch-target-schemas">
                {combinedTargetSchemas.map(s => (
                  <option key={s} value={s} />
                ))}
              </datalist>

              {recentTargetSchemas.length > 0 && (
                <div className="flex flex-wrap items-center gap-1.5 pt-1">
                  <span className="inline-flex items-center gap-1 text-xs text-muted-foreground">
                    <Sparkles className="size-3" />
                    最近使用:
                  </span>
                  {recentTargetSchemas.slice(0, 6).map(s => (
                    <button
                      key={s}
                      type="button"
                      onClick={() => onTargetSchemaChange(s)}
                      className={`rounded-md border px-2 py-0.5 font-mono text-xs transition-colors ${
                        targetSchema === s
                          ? 'border-primary bg-primary/10 text-primary'
                          : 'border-border text-muted-foreground hover:border-foreground/30 hover:text-foreground'
                      }`}
                    >
                      {s}
                    </button>
                  ))}
                </div>
              )}

              {hdfsDefaults && (
                <div className="rounded-md bg-muted/50 px-3 py-2 text-xs text-muted-foreground">
                  已从目标端继承默认 HDFS 存储配置：格式{' '}
                  <span className="font-mono font-medium text-foreground">{hdfsDefaults.storageFormat}</span>，压缩{' '}
                  <span className="font-mono font-medium text-foreground">{hdfsDefaults.compressFormat}</span>
                  （可在第 3 步调整）。
                </div>
              )}
            </div>
          </CardContent>
        </Card>
      </div>
    </div>
  );
}
