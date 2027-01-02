import { useEffect, useState } from 'react';
import { Link, useNavigate, useParams, useSearchParams } from 'react-router-dom';
import { ArrowLeft, CalendarSync, FileJson, Play, RefreshCw } from 'lucide-react';
import { toast } from 'sonner';
import { ExecutionJobDialog } from '@/components/common/execution-job-dialog';
import { PageHeader } from '@/components/common/page-header';
import { StatusBadge } from '@/components/common/status-badge';
import { BasicInfoTab } from '@/components/table/detail/basic-info-tab';
import { FailuresTab } from '@/components/table/detail/failures-tab';
import { FieldsCompareTab } from '@/components/table/detail/fields-compare-tab';
import { JobConfigTab } from '@/components/table/detail/job-config-tab';
import { LogsTab } from '@/components/table/detail/logs-tab';
import { ResultTab } from '@/components/table/detail/result-tab';
import { FillbackDialog } from '@/components/table/list/fillback-dialog';
import { ManualRunDialog } from '@/components/table/manual-run-dialog';
import { Alert } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent } from '@/components/ui/card';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { useAuth } from '@/hooks/use-auth';
import {
  formatBytes,
  formatDuration,
  formatNumber,
  formatTimestamp,
  resolveBizDate,
  shortDigest,
} from '@/lib/format';
import { collectionService, dataSourceService, dayCutService } from '@/services';
import type { Collection, DataSource, DayCutStatus, Execution } from '@/types';

const TABS = ['info', 'logs', 'job', 'fields', 'result', 'failures', 'executions'] as const;
type DetailTab = (typeof TABS)[number];
const OPERATE_TABS: DetailTab[] = ['logs', 'job'];

export function TableDetailPage() {
  const { id = '' } = useParams();
  const navigate = useNavigate();
  const { canOperateSource } = useAuth();
  const [searchParams, setSearchParams] = useSearchParams();

  const [loading, setLoading] = useState(true);
  const [error, setError] = useState('');
  const [col, setCol] = useState<Collection | null>(null);
  const [sourceDs, setSourceDs] = useState<DataSource | null>(null);
  const [targetDs, setTargetDs] = useState<DataSource | null>(null);
  const [executions, setExecutions] = useState<Execution[]>([]);

  const [dayCutStatus, setDayCutStatus] = useState<DayCutStatus | null>(null);
  const [runOpen, setRunOpen] = useState(false);
  const [fillbackOpen, setFillbackOpen] = useState(false);
  const [running, setRunning] = useState(false);
  const [snapshotExecId, setSnapshotExecId] = useState('');

  const loadAll = async () => {
    if (!id) return;
    setLoading(true);
    setError('');
    try {
      const [detail, execs, dcStatus, sources] = await Promise.all([
        collectionService.get(id),
        collectionService.executions(id, 50).catch(() => []),
        dayCutService.status().catch(() => null),
        dataSourceService.listAll().catch(() => []),
      ]);
      setCol(detail);
      setExecutions(execs);
      setDayCutStatus(dcStatus);
      const sourceObj = sources.find(d => d.id === detail.sourceId) || null;
      const targetObj = sources.find(d => d.id === detail.targetId) || null;
      setSourceDs(sourceObj);
      setTargetDs(targetObj);
    } catch (err) {
      setError(err instanceof Error ? err.message : '加载采集表详情失败');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    void loadAll();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [id]);

  const canOperate = Boolean(col && canOperateSource(col.sourceId));

  const requestedTab = (searchParams.get('tab') || 'info') as DetailTab;
  const isAllowedTab = (tab: DetailTab) =>
    TABS.includes(tab) && (!OPERATE_TABS.includes(tab) || (!loading && canOperate));
  const currentTab: DetailTab = isAllowedTab(requestedTab) ? requestedTab : 'info';

  const setTab = (next: DetailTab) => {
    if (!isAllowedTab(next)) return;
    const params = new URLSearchParams(searchParams);
    params.set('tab', next);
    setSearchParams(params, { replace: true });
  };

  const handleRun = async () => {
    if (!col) return;
    setRunning(true);
    try {
      const ex = await collectionService.run(col.id);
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
              <Link to="/table">
                <ArrowLeft />
                返回列表
              </Link>
            </Button>
            <Button variant="outline" size="sm" onClick={() => void loadAll()} disabled={loading}>
              <RefreshCw className={loading ? 'animate-spin' : ''} />
              刷新
            </Button>
            {col && canOperate && !col.retiredAt && (
              <>
                <Button variant="secondary" size="sm" onClick={() => setFillbackOpen(true)}>
                  <CalendarSync />
                  补采数据
                </Button>
                <Button size="sm" onClick={() => setRunOpen(true)}>
                  <Play />
                  手动运行
                </Button>
              </>
            )}
          </>
        }
      />

      {error && <Alert variant="destructive">{error}</Alert>}

      {!loading && !col && !error && <Alert>未找到该采集表，或当前账号无访问权限。</Alert>}

      {col && (
        <>
          {col.retiredAt ? (
            <Alert variant="info">
              该采集表已退役，日常调度与编辑已关闭，当前页面保留退役前配置；历史统计、失败记录与日志仍可查询。
            </Alert>
          ) : !col.sourceEnabled ? (
            <Alert variant="warning">采集源已停用：该采集表仍可查看，但不会参与自动调度。</Alert>
          ) : col.paused ? (
            <Alert variant="warning">该采集表已停采：采集定义仍可编辑，但不会参与自动调度。</Alert>
          ) : null}

          <Tabs value={currentTab} onValueChange={v => setTab(v as DetailTab)}>
            <TabsList className="h-auto flex-wrap">
              <TabsTrigger value="info">基本详情</TabsTrigger>
              {canOperate && <TabsTrigger value="logs">采集日志</TabsTrigger>}
              {canOperate && <TabsTrigger value="job">采集任务配置</TabsTrigger>}
              <TabsTrigger value="fields">字段比较</TabsTrigger>
              <TabsTrigger value="result">采集结果</TabsTrigger>
              <TabsTrigger value="failures">失败记录</TabsTrigger>
              <TabsTrigger value="executions">执行历史 ({executions.length})</TabsTrigger>
            </TabsList>

            <TabsContent value="info" className="mt-3">
              <BasicInfoTab
                collection={col}
                sourceDs={sourceDs}
                targetDs={targetDs}
                canOperate={canOperate}
                onUpdated={updated => setCol(updated)}
              />
            </TabsContent>

            {canOperate && (
              <TabsContent value="logs" className="mt-3">
                <LogsTab collectionId={col.id} />
              </TabsContent>
            )}

            {canOperate && (
              <TabsContent value="job" className="mt-3">
                <JobConfigTab collectionId={col.id} retiredAt={col.retiredAt} />
              </TabsContent>
            )}

            <TabsContent value="fields" className="mt-3">
              <FieldsCompareTab collection={col} sourceDs={sourceDs} canOperate={canOperate} />
            </TabsContent>

            <TabsContent value="result" className="mt-3">
              <ResultTab collectionId={col.id} />
            </TabsContent>

            <TabsContent value="failures" className="mt-3">
              <FailuresTab collectionId={col.id} />
            </TabsContent>

            <TabsContent value="executions" className="mt-3">
              <Card>
                <CardContent className="pt-4">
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
                        <TableRow>
                          <TableCell colSpan={10} className="h-24 text-center text-muted-foreground">
                            暂无执行记录
                          </TableCell>
                        </TableRow>
                      ) : (
                        executions.map(ex => (
                          <TableRow key={ex.id}>
                            <TableCell className="font-mono text-xs">{ex.id}</TableCell>
                            <TableCell>
                              <Badge variant="outline" className="font-mono">{ex.triggerType || 'manual'}</Badge>
                            </TableCell>
                            <TableCell className="font-mono text-xs">{ex.bizDate || '-'}</TableCell>
                            <TableCell>
                              <StatusBadge status={ex.status} />
                            </TableCell>
                            <TableCell className="font-mono text-xs">
                              {formatNumber(ex.totalRows)} / {formatBytes(ex.totalBytes)}
                            </TableCell>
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
                        ))
                      )}
                    </TableBody>
                  </Table>
                </CardContent>
              </Card>
            </TabsContent>
          </Tabs>
        </>
      )}

      {col && (
        <>
          <ManualRunDialog
            open={runOpen}
            onOpenChange={setRunOpen}
            targets={[col]}
            dayCutStatus={dayCutStatus}
            getSourceCalendar={() => sourceDs?.calendar}
            running={running}
            onConfirm={() => void handleRun()}
            onSwitchToFillback={() => {
              setRunOpen(false);
              setFillbackOpen(true);
            }}
          />

          <FillbackDialog
            open={fillbackOpen}
            onOpenChange={setFillbackOpen}
            collectionIds={[col.id]}
            defaultDate={resolveBizDate(dayCutStatus, col.calendar || sourceDs?.calendar)}
            onSubmitted={() => {
              void collectionService.executions(col.id, 50).then(setExecutions).catch(() => {});
            }}
          />
        </>
      )}

      <ExecutionJobDialog
        open={Boolean(snapshotExecId)}
        onOpenChange={open => {
          if (!open) setSnapshotExecId('');
        }}
        executionId={snapshotExecId}
        collectionId={id}
      />
    </div>
  );
}
