import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { useNavigate, useSearchParams } from 'react-router-dom';
import { useQuery } from '@tanstack/react-query';
import {
  ArrowLeft,
  ArrowRight,
  Check,
  Database,
  Loader2,
  Rocket,
  ShieldCheck,
} from 'lucide-react';
import { toast } from 'sonner';
import { PageHeader } from '@/components/common/page-header';
import { BatchConfigStep, validateBatchConfig } from '@/components/table/batch/batch-config-step';
import { BatchDoneStep } from '@/components/table/batch/batch-done-step';
import { BatchReviewStep } from '@/components/table/batch/batch-review-step';
import { BatchSourceStep } from '@/components/table/batch/batch-source-step';
import { BatchTableStep } from '@/components/table/batch/batch-table-step';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { useAuth } from '@/hooks/use-auth';
import { validatePlanRow } from '@/lib/collection-plan';
import {
  buildTargetOptionsPayload,
  createInitialBatchConfig,
  defaultFilterForSource,
  inheritHdfsDefaults,
  isCaseInsensitiveTarget,
  isUnsupportedConstantColumnSource,
  normalizePartitionBindings,
  renderTargetTableName,
  resolveTargetKind,
  type BatchConfigState,
} from '@/lib/target-options';
import { collectionService, dataSourceService } from '@/services';
import type {
  CollectableTableView,
  CollectionPlanCommitItem,
  CollectionPlanPreviewItem,
  CollectionPlanRequest,
  ColumnMapping,
} from '@/types';

const STEPS = [
  { id: 1, title: '选择采集路由' },
  { id: 2, title: '选择采集表' },
  { id: 3, title: '配置目标策略' },
  { id: 4, title: '预览与校验' },
  { id: 5, title: '创建结果' },
] as const;

export function BatchAddPage() {
  const navigate = useNavigate();
  const { canOperateSource } = useAuth();
  const [searchParams] = useSearchParams();

  const { data: allSources = [] } = useQuery({
    queryKey: ['datasources'],
    queryFn: dataSourceService.listAll,
  });

  // Step 1 filtered datasources: enabled + OPERATE for readers, enabled for writers.
  const readerSources = useMemo(
    () =>
      allSources.filter(
        d => d.kind !== 'writer' && d.enabled !== false && canOperateSource(d.id)
      ),
    [allSources, canOperateSource]
  );
  const writerTargets = useMemo(
    () => allSources.filter(d => d.kind === 'writer' && d.enabled !== false),
    [allSources]
  );

  // Wizard step (1..5)
  const [step, setStep] = useState<number>(1);

  // Step 1: 4-tuple route
  const [sourceId, setSourceId] = useState<string>(searchParams.get('sourceId') || '');
  const [sourceSchema, setSourceSchema] = useState<string>('');
  const [sourceSchemas, setSourceSchemas] = useState<string[]>([]);
  const [loadingSourceSchemas, setLoadingSourceSchemas] = useState(false);

  const [targetId, setTargetId] = useState<string>(searchParams.get('targetId') || '');
  const [targetSchema, setTargetSchema] = useState<string>('');
  const [targetSchemas, setTargetSchemas] = useState<string[]>([]);
  const [recentTargetSchemas, setRecentTargetSchemas] = useState<string[]>([]);
  const [loadingTargetSchemas, setLoadingTargetSchemas] = useState(false);
  const targetManualRef = useRef(Boolean(searchParams.get('targetId')));
  const targetSchemaManualRef = useRef(false);

  const selectedSource = useMemo(
    () => readerSources.find(d => d.id === sourceId) || null,
    [readerSources, sourceId]
  );
  const selectedTarget = useMemo(
    () => writerTargets.find(d => d.id === targetId) || null,
    [writerTargets, targetId]
  );
  const targetKind = useMemo(() => resolveTargetKind(selectedTarget), [selectedTarget]);
  const caseInsensitive = useMemo(() => isCaseInsensitiveTarget(selectedTarget), [selectedTarget]);
  const disableBusinessDate = useMemo(
    () => isUnsupportedConstantColumnSource(selectedSource),
    [selectedSource]
  );

  // Step 2: probed tables & selected table names
  const [probingTables, setProbingTables] = useState(false);
  const [probedRouteKey, setProbedRouteKey] = useState('');
  const [tables, setTables] = useState<CollectableTableView[]>([]);
  const [selectedTables, setSelectedTables] = useState<string[]>([]);

  // Step 3: target strategy & options
  const [config, setConfig] = useState<BatchConfigState>(() =>
    createInitialBatchConfig(null, null)
  );

  // Step 4: preview items, included subset, per-table editable mappings
  const [previewLoading, setPreviewLoading] = useState(false);
  const [previewItems, setPreviewItems] = useState<CollectionPlanPreviewItem[]>([]);
  const [includedTables, setIncludedTables] = useState<string[]>([]);
  const [mappingsByTable, setMappingsByTable] = useState<Record<string, ColumnMapping[]>>({});

  // Step 5: commit results (supports merging across retry-failed runs)
  const [committing, setCommitting] = useState(false);
  const [commitResults, setCommitResults] = useState<CollectionPlanCommitItem[]>([]);

  const currentRouteKey = `${sourceId}::${sourceSchema.trim()}::${targetId}::${targetSchema.trim()}`;

  const resetDownstream = useCallback(() => {
    setProbedRouteKey('');
    setTables([]);
    setSelectedTables([]);
    setPreviewItems([]);
    setIncludedTables([]);
    setMappingsByTable({});
    setCommitResults([]);
  }, []);

  // Load source schemas when sourceId changes.
  const fetchSourceSchemas = useCallback(async (id: string) => {
    if (!id) return;
    setLoadingSourceSchemas(true);
    try {
      const list = await dataSourceService.listSchemas({ datasourceId: id });
      setSourceSchemas(list);
      if (list.length === 1) {
        setSourceSchema(prev => prev || list[0]);
      }
    } catch {
      setSourceSchemas([]);
    } finally {
      setLoadingSourceSchemas(false);
    }
  }, []);

  const fetchTargetSchemas = useCallback(async (id: string) => {
    if (!id) return;
    setLoadingTargetSchemas(true);
    try {
      const list = await dataSourceService.listSchemas({ datasourceId: id });
      setTargetSchemas(list);
    } catch {
      setTargetSchemas([]);
    } finally {
      setLoadingTargetSchemas(false);
    }
  }, []);

  useEffect(() => {
    setSourceSchemas([]);
    setSourceSchema('');
    resetDownstream();
    if (!sourceId) return;
    void fetchSourceSchemas(sourceId);
  }, [sourceId, fetchSourceSchemas, resetDownstream]);

  // Update default filter when selectedSource changes.
  useEffect(() => {
    if (!selectedSource) return;
    setConfig(prev => ({
      ...prev,
      filter: defaultFilterForSource(selectedSource),
      rdbms: isUnsupportedConstantColumnSource(selectedSource)
        ? { ...prev.rdbms, businessDateColumn: '' }
        : prev.rdbms,
    }));
  }, [selectedSource]);

  // Auto-select the configured default writer target on initial load.
  useEffect(() => {
    if (targetManualRef.current || targetId || writerTargets.length === 0) return;
    const defaultTarget = writerTargets.find(d => d.isDefault);
    if (defaultTarget) {
      setTargetId(defaultTarget.id);
    }
  }, [writerTargets, targetId]);

  // Inherit HDFS defaults & reset partitions when selectedTarget changes.
  useEffect(() => {
    if (!selectedTarget) return;
    const kind = resolveTargetKind(selectedTarget);
    const hdfs = inheritHdfsDefaults(selectedTarget);
    setConfig(prev => ({
      ...prev,
      hdfs: {
        ...prev.hdfs,
        storageFormat: hdfs.storageFormat,
        compressFormat: hdfs.compressFormat,
      },
      partitions:
        kind === 'HDFS'
          ? prev.partitions.length > 0
            ? prev.partitions
            : [
                {
                  ordinalNo: 1,
                  partitionName: 'logdate',
                  partitionType: 'string',
                  valueType: 'BIZ_DATE',
                  dateFormat: 'yyyyMMdd',
                },
              ]
          : [],
    }));
  }, [selectedTarget]);

  // Fetch recent target schemas whenever (sourceId, targetId) changes.
  useEffect(() => {
    setRecentTargetSchemas([]);
    if (!sourceId || !targetId) return;
    dataSourceService
      .recentTargetSchemas(sourceId, targetId, 10)
      .then(list => {
        setRecentTargetSchemas(list);
        if (!targetSchemaManualRef.current && list.length > 0) {
          setTargetSchema(prev => prev || list[0]);
        }
      })
      .catch(() => {});
  }, [sourceId, targetId]);

  // Browser leave protection when wizard has in-progress work before Step 5.
  const hasProgress = step > 1 && step < 5 && (selectedTables.length > 0 || previewItems.length > 0);
  useEffect(() => {
    if (!hasProgress) return;
    const handler = (e: BeforeUnloadEvent) => {
      e.preventDefault();
      e.returnValue = '';
    };
    window.addEventListener('beforeunload', handler);
    return () => window.removeEventListener('beforeunload', handler);
  }, [hasProgress]);

  const handleLeave = () => {
    if (hasProgress && !window.confirm('当前向导尚未提交创建，确定离开并放弃已配置内容吗？')) {
      return;
    }
    navigate('/table');
  };

  // Probe collectable tables for Step 2.
  const probeTables = useCallback(async () => {
    if (!sourceId || !targetId) return;
    setProbingTables(true);
    try {
      const list = await dataSourceService.collectableTables(sourceId, {
        schema: sourceSchema.trim() || undefined,
        targetId,
        targetSchema: targetSchema.trim() || undefined,
      });
      setTables(list);
      setProbedRouteKey(currentRouteKey);
      const availSet = new Set(list.filter(t => t.state === 'AVAILABLE').map(t => t.name));
      setSelectedTables(prev => prev.filter(n => availSet.has(n)));
    } catch (err) {
      toast.error(`探测可采集表失败: ${err instanceof Error ? err.message : err}`);
    } finally {
      setProbingTables(false);
    }
  }, [sourceId, sourceSchema, targetId, targetSchema, currentRouteKey]);

  // Build plan request payload for Preview or Commit.
  const buildPlanRequest = useCallback(
    (tableNames: string[], isCommit: boolean): CollectionPlanRequest => {
      const targetOptions = buildTargetOptionsPayload(targetKind, config, disableBusinessDate);
      const partitions = normalizePartitionBindings(targetKind, config.partitions);
      const previewBySource = new Map(previewItems.map(i => [i.sourceTable, i]));

      return {
        sourceId,
        sourceSchema: sourceSchema.trim(),
        targetId,
        targetSchema: targetSchema.trim(),
        writeMode: config.writeMode,
        schemaMode: config.schemaMode,
        scheduleCron: config.scheduleCron.trim() || undefined,
        targetOptions,
        partitions: partitions.length > 0 ? partitions : undefined,
        items: tableNames.map(srcTable => {
          const prevItem = previewBySource.get(srcTable);
          const targetTable =
            prevItem?.targetTable ||
            renderTargetTableName(config.tableNameTemplate, srcTable, sourceSchema.trim());
          const editedMappings = mappingsByTable[srcTable] || prevItem?.mappings;
          return {
            sourceTable: srcTable,
            targetTable,
            filter: config.filter.trim() || undefined,
            ...(isCommit && editedMappings && editedMappings.length > 0
              ? { columnMappings: editedMappings }
              : {}),
            ...(isCommit && prevItem?.targetSchemaFingerprint
              ? { targetSchemaFingerprint: prevItem.targetSchemaFingerprint }
              : {}),
          };
        }),
      };
    },
    [
      targetKind,
      config,
      disableBusinessDate,
      previewItems,
      sourceId,
      sourceSchema,
      targetId,
      targetSchema,
      mappingsByTable,
    ]
  );

  // Run Step 4 preview.
  const runPreview = useCallback(
    async (tableNames: string[], preserveSelection = false) => {
      if (tableNames.length === 0) return;
      setPreviewLoading(true);
      try {
        const resp = await collectionService.previewPlans(buildPlanRequest(tableNames, false));
        setPreviewItems(resp.items || []);

        const nextMappings: Record<string, ColumnMapping[]> = {};
        const autoIncluded: string[] = [];
        for (const item of resp.items || []) {
          nextMappings[item.sourceTable] = item.mappings || [];
          if (item.canCommit && item.status !== 'ERROR') {
            autoIncluded.push(item.sourceTable);
          }
        }
        setMappingsByTable(nextMappings);
        if (!preserveSelection) {
          setIncludedTables(autoIncluded);
        }
        if (resp.errorCount > 0) {
          toast.warning(`预检完成：通过 ${resp.readyCount}，告警 ${resp.warningCount}，阻断 ${resp.errorCount}`);
        } else {
          toast.success(`预检完成：${resp.total} 张表均可提交`);
        }
      } catch (err) {
        toast.error(`预检失败: ${err instanceof Error ? err.message : err}`);
      } finally {
        setPreviewLoading(false);
      }
    },
    [buildPlanRequest]
  );

  // Run Step 5 commit.
  const runCommit = async () => {
    if (includedTables.length === 0) return;
    setCommitting(true);
    try {
      const resp = await collectionService.commitPlans(buildPlanRequest(includedTables, true));
      const newItems = resp.items || [];
      // Merge with previously CREATED items when retrying failed items.
      setCommitResults(prev => {
        const merged = new Map<string, CollectionPlanCommitItem>();
        for (const old of prev) {
          if (old.status === 'CREATED') {
            merged.set(old.sourceTable, old);
          }
        }
        for (const cur of newItems) {
          merged.set(cur.sourceTable, cur);
        }
        return Array.from(merged.values());
      });
      setStep(5);
      if (resp.failedCount > 0) {
        toast.warning(`创建完成：成功 ${resp.createdCount} 张，失败 ${resp.failedCount} 张`);
      } else {
        toast.success(`成功创建 ${resp.createdCount} 张采集表`);
      }
    } catch (err) {
      toast.error(`提交创建失败: ${err instanceof Error ? err.message : err}`);
    } finally {
      setCommitting(false);
    }
  };

  // Validation gates for each step's Next button.
  const step1Valid = Boolean(
    sourceId && sourceSchema.trim() && targetId && targetSchema.trim()
  );
  const step2Valid = selectedTables.length > 0;
  const step3Validation = useMemo(
    () =>
      validateBatchConfig(
        config,
        selectedTables,
        sourceSchema.trim(),
        targetKind,
        caseInsensitive
      ),
    [config, selectedTables, sourceSchema, targetKind, caseInsensitive]
  );

  const step4BlockingReason = useMemo(() => {
    if (previewLoading) return '正在执行预检…';
    if (includedTables.length === 0) return '请至少勾选 1 张有效表纳入创建';
    const bySource = new Map(previewItems.map(i => [i.sourceTable, i]));
    for (const tbl of includedTables) {
      const item = bySource.get(tbl);
      if (!item) continue;
      const v = validatePlanRow(item, mappingsByTable[tbl] || item.mappings || []);
      if (!v.valid) {
        return `${tbl}: ${v.issues[0]?.message || '存在阻断项'}`;
      }
    }
    return '';
  }, [previewLoading, includedTables, previewItems, mappingsByTable]);

  const handleNext = async () => {
    if (step === 1) {
      if (!step1Valid) return;
      setStep(2);
      if (probedRouteKey !== currentRouteKey) {
        await probeTables();
      }
      return;
    }
    if (step === 2) {
      if (!step2Valid) return;
      setStep(3);
      return;
    }
    if (step === 3) {
      if (!step3Validation.valid) return;
      setStep(4);
      await runPreview(selectedTables, false);
      return;
    }
    if (step === 4) {
      if (step4BlockingReason) return;
      await runCommit();
    }
  };

  const handleRetryFailed = async () => {
    const failedTables = commitResults
      .filter(r => r.status === 'FAILED')
      .map(r => r.sourceTable);
    if (failedTables.length === 0) return;
    setSelectedTables(failedTables);
    setIncludedTables(failedTables);
    setStep(4);
    await runPreview(failedTables, true);
  };

  const handleStartOver = () => {
    resetDownstream();
    setStep(2);
    void probeTables();
  };

  return (
    <div className="space-y-4 pb-20">
      <PageHeader
        title="批量新增采集表"
        subtitle="通过 5 步向导完成路由确认、源表选择、目标策略配置、建表/契约预检与同步初始化。"
        actions={
          <Button variant="outline" size="sm" onClick={handleLeave}>
            <ArrowLeft />
            返回列表
          </Button>
        }
      />

      {/* 5-step Stepper */}
      <div className="rounded-lg border border-border bg-card px-4 py-3">
        <ol className="grid grid-cols-2 gap-2 sm:grid-cols-5">
          {STEPS.map(s => {
            const done = step > s.id;
            const current = step === s.id;
            return (
              <li
                key={s.id}
                className={`flex items-center gap-2 rounded-md px-2.5 py-1.5 text-xs font-medium ${
                  current
                    ? 'bg-primary/10 text-primary'
                    : done
                      ? 'text-foreground'
                      : 'text-muted-foreground'
                }`}
              >
                <span
                  className={`flex size-5 shrink-0 items-center justify-center rounded-full text-[11px] font-semibold ${
                    done
                      ? 'bg-success text-success-foreground'
                      : current
                        ? 'bg-primary text-primary-foreground'
                        : 'border border-border bg-muted'
                  }`}
                >
                  {done ? <Check className="size-3" /> : s.id}
                </span>
                <span className="truncate">{s.title}</span>
              </li>
            );
          })}
        </ol>

        {/* Top context chips */}
        {step > 1 && selectedSource && selectedTarget && (
          <div className="mt-3 flex flex-wrap items-center gap-2 border-t border-border pt-2.5 text-xs">
            <Badge variant="outline" className="gap-1 font-mono">
              <Database className="size-3" />
              {selectedSource.name}.{sourceSchema}
            </Badge>
            <span className="text-muted-foreground">→</span>
            <Badge variant="outline" className="gap-1 font-mono">
              {selectedTarget.name}.{targetSchema} ({targetKind})
            </Badge>
            {selectedTables.length > 0 && (
              <Badge variant="info">已选 {selectedTables.length} 张表</Badge>
            )}
            {step >= 3 && (
              <Badge variant="outline" className="gap-1">
                <ShieldCheck className="size-3" />
                {config.schemaMode}
              </Badge>
            )}
          </div>
        )}
      </div>

      {/* Step Content */}
      {step === 1 && (
        <BatchSourceStep
          readerSources={readerSources}
          writerTargets={writerTargets}
          sourceId={sourceId}
          sourceSchema={sourceSchema}
          sourceSchemas={sourceSchemas}
          loadingSourceSchemas={loadingSourceSchemas}
          targetId={targetId}
          targetSchema={targetSchema}
          recentTargetSchemas={recentTargetSchemas}
          targetSchemas={targetSchemas}
          loadingTargetSchemas={loadingTargetSchemas}
          onSourceChange={id => {
            setSourceId(id);
            targetSchemaManualRef.current = false;
          }}
          onSourceSchemaChange={val => {
            setSourceSchema(val);
            resetDownstream();
          }}
          onRefreshSourceSchemas={() => void fetchSourceSchemas(sourceId)}
          onTargetChange={id => {
            targetManualRef.current = true;
            setTargetId(id);
            setTargetSchemas([]);
            targetSchemaManualRef.current = false;
            setTargetSchema('');
            resetDownstream();
          }}
          onTargetSchemaChange={val => {
            targetSchemaManualRef.current = true;
            setTargetSchema(val);
            resetDownstream();
          }}
          onRefreshTargetSchemas={() => void fetchTargetSchemas(targetId)}
        />
      )}

      {step === 2 && (
        <BatchTableStep
          tables={tables}
          loading={probingTables}
          selectedTables={selectedTables}
          onSelectedChange={setSelectedTables}
          onRefresh={() => void probeTables()}
        />
      )}

      {step === 3 && (
        <BatchConfigStep
          sourceSchema={sourceSchema.trim()}
          targetSchema={targetSchema.trim()}
          targetKind={targetKind}
          caseInsensitiveTarget={caseInsensitive}
          disableBusinessDate={disableBusinessDate}
          sourcePlugin={selectedSource?.plugin || ''}
          selectedTables={selectedTables}
          config={config}
          onChange={setConfig}
        />
      )}

      {step === 4 && (
        <BatchReviewStep
          items={previewItems}
          loading={previewLoading}
          includedTables={includedTables}
          mappingsByTable={mappingsByTable}
          onIncludedChange={setIncludedTables}
          onMappingsChange={(tbl, next) =>
            setMappingsByTable(prev => ({ ...prev, [tbl]: next }))
          }
          onBatchMappingsChange={setMappingsByTable}
          onRePreview={() => void runPreview(selectedTables, false)}
        />
      )}

      {step === 5 && (
        <BatchDoneStep
          results={commitResults}
          onRetryFailed={() => void handleRetryFailed()}
          onStartOver={handleStartOver}
        />
      )}

      {/* Sticky bottom action bar (Steps 1..4) */}
      {step < 5 && (
        <div className="sticky bottom-0 z-20 flex flex-wrap items-center justify-between gap-3 rounded-lg border border-border bg-background/95 px-4 py-3 shadow-md backdrop-blur">
          <div className="flex items-center gap-2">
            {step > 1 ? (
              <Button
                variant="outline"
                size="sm"
                disabled={previewLoading || committing}
                onClick={() => setStep(s => Math.max(1, s - 1))}
              >
                <ArrowLeft className="mr-1 size-3.5" />
                上一步
              </Button>
            ) : (
              <Button variant="ghost" size="sm" onClick={handleLeave}>
                取消
              </Button>
            )}
          </div>

          <div className="flex flex-wrap items-center gap-3">
            {step === 4 && step4BlockingReason && (
              <span className="max-w-md truncate text-xs text-destructive">
                {step4BlockingReason}
              </span>
            )}
            <Button
              size="sm"
              disabled={
                (step === 1 && !step1Valid) ||
                (step === 2 && (!step2Valid || probingTables)) ||
                (step === 3 && !step3Validation.valid) ||
                (step === 4 && (Boolean(step4BlockingReason) || committing))
              }
              onClick={() => void handleNext()}
            >
              {committing ? (
                <>
                  <Loader2 className="mr-1.5 size-3.5 animate-spin" />
                  正在创建并初始化…
                </>
              ) : step === 4 ? (
                <>
                  <Rocket className="mr-1.5 size-3.5" />
                  确认创建 {includedTables.length} 张表
                </>
              ) : step === 3 ? (
                <>
                  下一步：执行预检
                  <ArrowRight className="ml-1.5 size-3.5" />
                </>
              ) : (
                <>
                  下一步
                  <ArrowRight className="ml-1.5 size-3.5" />
                </>
              )}
            </Button>
          </div>
        </div>
      )}
    </div>
  );
}
