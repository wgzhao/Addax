import { Link } from 'react-router-dom';
import { AlertCircle, CheckCircle2, ExternalLink, PlusCircle, RotateCcw } from 'lucide-react';
import { Alert } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardHeader, CardTitle } from '@/components/ui/card';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import type { CollectionPlanCommitItem } from '@/types';

interface BatchDoneStepProps {
  results: CollectionPlanCommitItem[];
  onRetryFailed: () => void;
  onStartOver: () => void;
}

export function BatchDoneStep({
  results,
  onRetryFailed,
  onStartOver,
}: BatchDoneStepProps) {
  const createdCount = results.filter(r => r.status === 'CREATED').length;
  const failedItems = results.filter(r => r.status === 'FAILED');
  const failedCount = failedItems.length;

  return (
    <div className="space-y-4">
      {failedCount > 0 && (
        <Alert variant="destructive">
          <div className="space-y-1">
            <div className="font-medium">
              共 {failedCount} 张表创建或建表失败，请查看下方明细并排查目标端配置或服务端日志。
            </div>
            {failedItems[0]?.error && (
              <div className="font-mono text-xs break-all">
                {failedItems[0].sourceTable}: {failedItems[0].error}
              </div>
            )}
          </div>
        </Alert>
      )}
      <div className="grid grid-cols-1 gap-3 sm:grid-cols-3">
        <div className="rounded-lg border border-border bg-card p-4">
          <div className="text-xs text-muted-foreground">提交总数</div>
          <div className="mt-1 text-2xl font-semibold">{results.length}</div>
        </div>
        <div className="rounded-lg border border-success/40 bg-success/5 p-4">
          <div className="text-xs text-muted-foreground">创建成功</div>
          <div className="mt-1 text-2xl font-semibold text-success">{createdCount}</div>
        </div>
        <div className="rounded-lg border border-destructive/40 bg-destructive/5 p-4">
          <div className="text-xs text-muted-foreground">创建失败</div>
          <div className="mt-1 text-2xl font-semibold text-destructive">{failedCount}</div>
        </div>
      </div>

      <Card>
        <CardHeader className="flex-row flex-wrap items-center justify-between gap-2 border-b border-border py-3">
          <CardTitle className="text-sm">创建结果明细</CardTitle>
          <div className="flex flex-wrap items-center gap-2">
            {failedCount > 0 && (
              <Button variant="secondary" size="sm" onClick={onRetryFailed}>
                <RotateCcw className="mr-1 size-3.5" />
                仅重试失败项 ({failedCount})
              </Button>
            )}
            <Button variant="outline" size="sm" onClick={onStartOver}>
              <PlusCircle className="mr-1 size-3.5" />
              继续新增
            </Button>
            <Button size="sm" asChild>
              <Link to="/table">返回采集表列表</Link>
            </Button>
          </div>
        </CardHeader>

        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>源表 → 目标表</TableHead>
              <TableHead className="w-28">结果</TableHead>
              <TableHead className="w-36">表状态 / DDL</TableHead>
              <TableHead>说明</TableHead>
              <TableHead className="w-28 text-right">操作</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {results.map(r => (
              <TableRow key={r.sourceTable}>
                <TableCell>
                  <div className="font-mono text-xs font-medium">{r.sourceTable}</div>
                  <div className="font-mono text-xs text-muted-foreground">→ {r.targetTable}</div>
                </TableCell>
                <TableCell>
                  {r.status === 'CREATED' ? (
                    <Badge variant="success" className="gap-1">
                      <CheckCircle2 className="size-3" />
                      成功
                    </Badge>
                  ) : (
                    <Badge variant="destructive" className="gap-1">
                      <AlertCircle className="size-3" />
                      失败
                    </Badge>
                  )}
                </TableCell>
                <TableCell className="text-xs text-muted-foreground">
                  <div className="flex flex-wrap gap-1">
                    {r.collectionStatus && <Badge variant="outline">{r.collectionStatus}</Badge>}
                    {r.ddlExecuted && <Badge variant="info">已执行 DDL</Badge>}
                  </div>
                </TableCell>
                <TableCell
                  className={`max-w-md text-xs break-all ${
                    r.status === 'FAILED' ? 'font-mono text-destructive' : 'text-muted-foreground'
                  }`}
                >
                  {r.status === 'CREATED'
                    ? `已初始化采集定义与字段映射${r.ddlExecuted ? '，目标表 DDL 执行成功' : ''}`
                    : r.error || '创建失败'}
                </TableCell>
                <TableCell className="text-right">
                  {r.collectionId ? (
                    <Button variant="link" size="sm" asChild>
                      <Link to={`/table/detail/${encodeURIComponent(r.collectionId)}`}>
                        详情
                        <ExternalLink className="ml-1 size-3" />
                      </Link>
                    </Button>
                  ) : (
                    <span className="text-xs text-muted-foreground">-</span>
                  )}
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </Card>
    </div>
  );
}
