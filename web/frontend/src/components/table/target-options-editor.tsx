import { useMemo, useState } from 'react';
import { Code2, SlidersHorizontal } from 'lucide-react';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { NativeSelect } from '@/components/ui/native-select';
import { Textarea } from '@/components/ui/textarea';
import {
  HDFS_COMPRESS_FORMATS,
  HDFS_STORAGE_FORMATS,
  splitCommaIdentifiers,
  type TargetKind,
} from '@/lib/target-options';

interface TargetOptionsEditorProps {
  targetKind: TargetKind;
  valueText: string;
  onChangeText: (next: string) => void;
  disabled?: boolean;
  disableBusinessDate?: boolean;
}

function safeParseObject(raw: string): Record<string, any> | null {
  const trimmed = raw.trim();
  if (!trimmed) return {};
  try {
    const parsed = JSON.parse(trimmed);
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
      return null;
    }
    return parsed as Record<string, any>;
  } catch {
    return null;
  }
}

function cloneObj(v: unknown): Record<string, any> {
  if (!v || typeof v !== 'object' || Array.isArray(v)) return {};
  return { ...(v as Record<string, any>) };
}

export function TargetOptionsEditor({
  targetKind,
  valueText,
  onChangeText,
  disabled = false,
  disableBusinessDate = false,
}: TargetOptionsEditorProps) {
  const [rawMode, setRawMode] = useState(false);

  const parsed = useMemo(() => safeParseObject(valueText), [valueText]);
  const invalidJson = parsed === null;
  const obj = parsed || {};

  const updateSection = (section: 'hdfs' | 'rdbms' | 'doris', patch: Record<string, any>) => {
    const base = safeParseObject(valueText) || {};
    const prev = cloneObj(base[section]);
    const nextSection: Record<string, any> = { ...prev, ...patch };
    for (const [k, v] of Object.entries(nextSection)) {
      if (v === undefined) delete nextSection[k];
    }
    const next = { ...base, [section]: nextSection };
    onChangeText(JSON.stringify(next, null, 2));
  };

  const hdfs = cloneObj(obj.hdfs);
  const rdbms = cloneObj(obj.rdbms);
  const doris = cloneObj(obj.doris);

  const storageFormat = String(hdfs.storageFormat || 'ORC').toUpperCase();
  const compressChoices = HDFS_COMPRESS_FORMATS[storageFormat] || ['LZ4', 'SNAPPY', 'NONE'];
  const compressFormat = String(hdfs.compressFormat || compressChoices[0]).toUpperCase();
  const partitionCreationMode = String(hdfs.partitionCreationMode || 'PLATFORM').toUpperCase();

  const businessDateColumn = String(rdbms.businessDateColumn || '');
  const createPrimaryKey = rdbms.createPrimaryKey !== false;

  const keyModel = String(doris.keyModel || 'AUTO').toUpperCase();
  const keyColumnsText = Array.isArray(doris.keyColumns) ? doris.keyColumns.join(', ') : '';
  const distributionType = String(doris.distributionType || 'HASH').toUpperCase();
  const distributionColumnsText = Array.isArray(doris.distributionColumns)
    ? doris.distributionColumns.join(', ')
    : '';
  const buckets = doris.buckets !== undefined && doris.buckets !== null ? String(doris.buckets) : 'AUTO';
  const replicationNum =
    doris.replicationNum !== undefined && doris.replicationNum !== null ? String(doris.replicationNum) : '';
  const partitionMode = String(doris.partitionMode || 'NONE').toUpperCase();
  const partitionColumn = String(doris.partitionColumn || '');
  const partitionStart = doris.partitionStart !== undefined ? Number(doris.partitionStart) : -7;
  const partitionEnd = doris.partitionEnd !== undefined ? Number(doris.partitionEnd) : 3;
  const partitionPrefix = String(doris.partitionPrefix || 'p');

  const showRaw = rawMode || invalidJson;

  return (
    <div className="space-y-2.5 rounded-lg border border-border bg-muted/20 p-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex items-center gap-2">
          <Label className="text-xs font-semibold">目标端高级参数 (targetOptions)</Label>
          <Badge variant="outline" className="font-mono text-[10px]">
            {targetKind}
          </Badge>
        </div>
        <Button
          type="button"
          variant="ghost"
          size="sm"
          className="h-7 px-2 text-xs text-muted-foreground hover:text-foreground"
          onClick={() => {
            if (rawMode && invalidJson) return;
            setRawMode(prev => !prev);
          }}
          disabled={rawMode && invalidJson}
        >
          {showRaw ? (
            <>
              <SlidersHorizontal className="size-3.5" />
              结构化表单
            </>
          ) : (
            <>
              <Code2 className="size-3.5" />
              原始 JSON
            </>
          )}
        </Button>
      </div>

      {showRaw ? (
        <div className="space-y-1">
          <Textarea
            rows={5}
            className="font-mono text-xs"
            value={valueText}
            disabled={disabled}
            onChange={e => onChangeText(e.target.value)}
          />
          {invalidJson && (
            <p className="text-[11px] text-destructive">
              当前 JSON 格式无效，请修正后再切回结构化表单。
            </p>
          )}
        </div>
      ) : targetKind === 'HDFS' ? (
        <div className="grid grid-cols-1 gap-3 sm:grid-cols-3">
          <div className="space-y-1">
            <Label className="text-xs">存储格式</Label>
            <NativeSelect
              value={storageFormat}
              disabled={disabled}
              onChange={e => {
                const fmt = e.target.value;
                const allowed = HDFS_COMPRESS_FORMATS[fmt] || ['NONE'];
                updateSection('hdfs', {
                  storageFormat: fmt,
                  compressFormat: allowed.includes(compressFormat) ? compressFormat : allowed[0],
                });
              }}
            >
              {HDFS_STORAGE_FORMATS.map(fmt => (
                <option key={fmt} value={fmt}>
                  {fmt}
                </option>
              ))}
            </NativeSelect>
          </div>
          <div className="space-y-1">
            <Label className="text-xs">压缩算法</Label>
            <NativeSelect
              value={compressFormat}
              disabled={disabled}
              onChange={e => updateSection('hdfs', { compressFormat: e.target.value })}
            >
              {compressChoices.map(c => (
                <option key={c} value={c}>
                  {c}
                </option>
              ))}
            </NativeSelect>
          </div>
          <div className="space-y-1">
            <Label className="text-xs">分区创建方式</Label>
            <NativeSelect
              value={partitionCreationMode}
              disabled={disabled}
              onChange={e => updateSection('hdfs', { partitionCreationMode: e.target.value })}
            >
              <option value="PLATFORM">PLATFORM（平台托管建分区）</option>
              <option value="EXTERNAL">EXTERNAL（外部自管）</option>
            </NativeSelect>
          </div>
        </div>
      ) : (
        <div className="space-y-3">
          <div className="grid grid-cols-1 gap-3 sm:grid-cols-12">
            <div className="space-y-1 sm:col-span-6">
              <Label className="text-xs">业务日期快照列 (businessDateColumn)</Label>
              <Input
                className="h-8 font-mono text-xs"
                value={businessDateColumn}
                disabled={disabled || disableBusinessDate}
                placeholder={disableBusinessDate ? '当前源不支持常量快照列' : '留空不注入，例如 biz_dt'}
                onChange={e => {
                  const v = e.target.value.trim();
                  updateSection('rdbms', { businessDateColumn: v || undefined });
                }}
              />
            </div>
            <div className="flex items-end pb-1.5 sm:col-span-6">
              <label className="inline-flex cursor-pointer items-center gap-2 text-xs">
                <Checkbox
                  checked={createPrimaryKey}
                  disabled={disabled}
                  onCheckedChange={checked => updateSection('rdbms', { createPrimaryKey: Boolean(checked) })}
                />
                托管建表时创建主键 (createPrimaryKey)
              </label>
            </div>
          </div>

          {targetKind === 'DORIS' && (
            <div className="space-y-3 border-t border-border/70 pt-3">
              <div className="grid grid-cols-1 gap-3 sm:grid-cols-4">
                <div className="space-y-1">
                  <Label className="text-xs">数据模型 (keyModel)</Label>
                  <NativeSelect
                    value={keyModel}
                    disabled={disabled}
                    onChange={e => {
                      const km = e.target.value;
                      updateSection('doris', {
                        keyModel: km,
                        distributionType:
                          km !== 'DUPLICATE' && distributionType === 'RANDOM' ? 'HASH' : distributionType,
                      });
                    }}
                  >
                    <option value="AUTO">AUTO（按主键推断）</option>
                    <option value="UNIQUE">UNIQUE</option>
                    <option value="DUPLICATE">DUPLICATE</option>
                  </NativeSelect>
                </div>
                <div className="space-y-1">
                  <Label className="text-xs">分桶方式</Label>
                  <NativeSelect
                    value={distributionType}
                    disabled={disabled}
                    onChange={e => updateSection('doris', { distributionType: e.target.value })}
                  >
                    <option value="HASH">HASH</option>
                    <option value="RANDOM" disabled={keyModel !== 'DUPLICATE'}>
                      RANDOM（仅 DUPLICATE）
                    </option>
                  </NativeSelect>
                </div>
                <div className="space-y-1">
                  <Label className="text-xs">分桶数 (buckets)</Label>
                  <Input
                    className="h-8 font-mono text-xs"
                    value={buckets}
                    disabled={disabled}
                    placeholder="AUTO 或正整数"
                    onChange={e => updateSection('doris', { buckets: e.target.value.trim() || 'AUTO' })}
                  />
                </div>
                <div className="space-y-1">
                  <Label className="text-xs">副本数 (replicationNum)</Label>
                  <Input
                    className="h-8 font-mono text-xs"
                    type="number"
                    min={1}
                    value={replicationNum}
                    disabled={disabled}
                    placeholder="留空用集群默认"
                    onChange={e => {
                      const raw = e.target.value.trim();
                      updateSection('doris', {
                        replicationNum: raw === '' ? undefined : Number(raw),
                      });
                    }}
                  />
                </div>
              </div>

              <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                <div className="space-y-1">
                  <Label className="text-xs">键列 (keyColumns，逗号分隔)</Label>
                  <Input
                    className="h-8 font-mono text-xs"
                    value={keyColumnsText}
                    disabled={disabled}
                    placeholder="例如: id, dt"
                    onChange={e => {
                      const cols = splitCommaIdentifiers(e.target.value);
                      updateSection('doris', { keyColumns: cols.length > 0 ? cols : undefined });
                    }}
                  />
                </div>
                <div className="space-y-1">
                  <Label className="text-xs">分桶列 (distributionColumns，逗号分隔)</Label>
                  <Input
                    className="h-8 font-mono text-xs"
                    value={distributionColumnsText}
                    disabled={disabled}
                    placeholder="留空默认跟随键列"
                    onChange={e => {
                      const cols = splitCommaIdentifiers(e.target.value);
                      updateSection('doris', { distributionColumns: cols.length > 0 ? cols : undefined });
                    }}
                  />
                </div>
              </div>

              <div className="grid grid-cols-1 gap-3 sm:grid-cols-5">
                <div className="space-y-1">
                  <Label className="text-xs">分区模式</Label>
                  <NativeSelect
                    value={partitionMode}
                    disabled={disabled}
                    onChange={e => updateSection('doris', { partitionMode: e.target.value })}
                  >
                    <option value="NONE">NONE（不分区）</option>
                    <option value="DYNAMIC">DYNAMIC（动态分区）</option>
                  </NativeSelect>
                </div>
                {partitionMode === 'DYNAMIC' && (
                  <>
                    <div className="space-y-1">
                      <Label className="text-xs">分区列</Label>
                      <Input
                        className="h-8 font-mono text-xs"
                        value={partitionColumn}
                        disabled={disabled}
                        placeholder="如 dt"
                        onChange={e => updateSection('doris', { partitionColumn: e.target.value.trim() || undefined })}
                      />
                    </div>
                    <div className="space-y-1">
                      <Label className="text-xs">起始偏移 (start)</Label>
                      <Input
                        className="h-8 font-mono text-xs"
                        type="number"
                        value={partitionStart}
                        disabled={disabled}
                        onChange={e => updateSection('doris', { partitionStart: Number(e.target.value) })}
                      />
                    </div>
                    <div className="space-y-1">
                      <Label className="text-xs">结束偏移 (end)</Label>
                      <Input
                        className="h-8 font-mono text-xs"
                        type="number"
                        value={partitionEnd}
                        disabled={disabled}
                        onChange={e => updateSection('doris', { partitionEnd: Number(e.target.value) })}
                      />
                    </div>
                    <div className="space-y-1">
                      <Label className="text-xs">分区前缀</Label>
                      <Input
                        className="h-8 font-mono text-xs"
                        value={partitionPrefix}
                        disabled={disabled}
                        placeholder="p"
                        onChange={e => updateSection('doris', { partitionPrefix: e.target.value.trim() || 'p' })}
                      />
                    </div>
                  </>
                )}
              </div>
            </div>
          )}
        </div>
      )}
    </div>
  );
}
