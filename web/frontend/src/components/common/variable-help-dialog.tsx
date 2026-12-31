import { useMemo, useState } from 'react';
import { Copy, Search } from 'lucide-react';
import { toast } from 'sonner';
import { Alert } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Dialog, DialogBody, DialogContent, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';

interface VariableHelpDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
}

interface VarItem {
  token: string;
  group: 'biz' | 'nature' | 'work' | 'trade' | 'curr';
  label: string;
  format: string;
  example: string;
}

const DATE_SUFFIXES = [
  { suffix: 'date_short', label: '日期（紧凑）', format: 'yyyyMMdd', example: '20261230' },
  { suffix: 'date_dash', label: '日期（短横线）', format: 'yyyy-MM-dd', example: '2026-12-30' },
  { suffix: 'year', label: '年份', format: 'yyyy', example: '2026' },
  { suffix: 'month', label: '月份（补零）', format: 'MM', example: '12' },
  { suffix: 'short_month', label: '月份（不补零）', format: 'M', example: '12' },
  { suffix: 'day', label: '日（补零）', format: 'dd', example: '30' },
  { suffix: 'short_day', label: '日（不补零）', format: 'd', example: '30' },
  { suffix: 'ym', label: '年月（补零）', format: 'yyyyMM', example: '202612' },
  { suffix: 'short_ym', label: '年月（不补零）', format: 'yyyyM', example: '202612' },
  { suffix: 'datetime_short', label: '日期时间（紧凑）', format: 'yyyyMMddHHmmss', example: '20261230140530' },
  { suffix: 'datetime_dash', label: '日期时间（短横线）', format: 'yyyy-MM-dd HH:mm:ss', example: '2026-12-30 14:05:30' },
  { suffix: 'datetime_0_short', label: '当天零点（紧凑）', format: 'yyyyMMdd000000', example: '20261230000000' },
  { suffix: 'datetime_0_dash', label: '当天零点（短横线）', format: 'yyyy-MM-dd 00:00:00', example: '2026-12-30 00:00:00' },
];

const GROUP_LABELS: Record<VarItem['group'], string> = {
  biz: '业务日期 (biz_*)',
  nature: '自然日 (nature_*)',
  work: '工作日 (work_*)',
  trade: '交易日 (trade_*)',
  curr: '生成时刻 (curr_*)',
};

const ALL_VARS: VarItem[] = [
  ...(['biz', 'nature', 'work', 'trade'] as const).flatMap(group =>
    DATE_SUFFIXES.map(s => ({
      token: `\${${group}_${s.suffix}}`,
      group,
      label: s.label,
      format: s.format,
      example: s.example,
    }))
  ),
  { token: '${curr_date_short}', group: 'curr', label: '生成时刻日期（紧凑）', format: 'yyyyMMdd', example: '20261231' },
  { token: '${curr_date_dash}', group: 'curr', label: '生成时刻日期（短横线）', format: 'yyyy-MM-dd', example: '2026-12-31' },
  { token: '${curr_datetime_short}', group: 'curr', label: '生成时刻日期时间（紧凑）', format: 'yyyyMMddHHmmss', example: '20261231090530' },
  { token: '${curr_datetime_dash}', group: 'curr', label: '生成时刻日期时间（短横线）', format: 'yyyy-MM-dd HH:mm:ss', example: '2026-12-31 09:05:30' },
  { token: '${curr_datetime_0_short}', group: 'curr', label: '生成时刻零点（紧凑）', format: 'yyyyMMdd000000', example: '20261231000000' },
  { token: '${curr_datetime_0_dash}', group: 'curr', label: '生成时刻零点（短横线）', format: 'yyyy-MM-dd 00:00:00', example: '2026-12-31 00:00:00' },
];

const INCREMENTAL_EXAMPLES = [
  {
    engine: 'RDBMS',
    input: '__max__id',
    output: 'id > 123456',
    note: '适用于单调递增主键或编号字段',
  },
  {
    engine: 'MongoDB',
    input: '__max__seq',
    output: '{"seq":{"$gt":{"$numberLong":"123456"}}}',
    note: '自动保留 BSON 数值/日期类型',
  },
  {
    engine: 'Elasticsearch',
    input: '__max__seq',
    output: '{"range":{"seq":{"gt":123456}}}',
    note: '建议使用数值、keyword 或日期字段',
  },
];

export function VariableHelpDialog({ open, onOpenChange }: VariableHelpDialogProps) {
  const [keyword, setKeyword] = useState('');
  const [group, setGroup] = useState<string>('all');

  const filtered = useMemo(() => {
    const q = keyword.trim().toLowerCase();
    return ALL_VARS.filter(v => {
      if (group !== 'all' && v.group !== group) return false;
      if (!q) return true;
      return (
        v.token.toLowerCase().includes(q) ||
        v.label.toLowerCase().includes(q) ||
        v.format.toLowerCase().includes(q)
      );
    });
  }, [keyword, group]);

  const copyText = async (text: string) => {
    try {
      await navigator.clipboard.writeText(text);
      toast.success(`已复制 ${text}`);
    } catch {
      toast.error('复制失败，请手动复制');
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-3xl">
        <DialogHeader>
          <DialogTitle>动态变量与增量过滤帮助</DialogTitle>
        </DialogHeader>
        <DialogBody className="space-y-3">
          <Tabs defaultValue="incremental">
            <TabsList>
              <TabsTrigger value="incremental">增量过滤 (__max__)</TabsTrigger>
              <TabsTrigger value="variables">日期变量目录</TabsTrigger>
            </TabsList>

            <TabsContent value="incremental" className="space-y-3">
              <Alert variant="info">
                <code className="font-mono">__max__&lt;field&gt;</code> 会从目标端上一业务日分区/快照读取该字段最大值，并自动转换为对应引擎的大于条件；首次采集或无法读取最大值时会回退为默认全量条件（<code className="font-mono">1=1</code> / <code className="font-mono">{'{}'}</code> / <code className="font-mono">{'{"match_all":{}}'}</code>）并记录 WARN 日志。
              </Alert>

              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead className="w-28">数据源</TableHead>
                    <TableHead className="w-36">配置写法</TableHead>
                    <TableHead>渲染结果示例</TableHead>
                    <TableHead className="w-16 text-right">复制</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {INCREMENTAL_EXAMPLES.map(ex => (
                    <TableRow key={ex.engine}>
                      <TableCell>
                        <Badge variant="outline">{ex.engine}</Badge>
                      </TableCell>
                      <TableCell className="font-mono text-xs">{ex.input}</TableCell>
                      <TableCell>
                        <div className="font-mono text-xs">{ex.output}</div>
                        <div className="text-xs text-muted-foreground">{ex.note}</div>
                      </TableCell>
                      <TableCell className="text-right">
                        <Button variant="ghost" size="icon" aria-label={`复制 ${ex.input}`} onClick={() => void copyText(ex.input)}>
                          <Copy className="h-3.5 w-3.5" />
                        </Button>
                      </TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>

              <div className="space-y-1.5 rounded-md border border-border bg-muted/40 p-3 text-xs text-muted-foreground">
                <p className="font-medium text-foreground">使用规则</p>
                <ul className="list-disc space-y-1 pl-4">
                  <li>必须是<strong>完整</strong>的过滤条件，不能写成 <code className="font-mono">dt='${'{biz_date_dash}'}' AND __max__id</code>。</li>
                  <li>不需要手写比较符号，<code className="font-mono">__max__id</code> 会自动转为 <code className="font-mono">id &gt; max</code>。</li>
                  <li>仅提供下界、没有上界，适合连续每日采集；历史补数建议使用带日期条件的过滤（如 <code className="font-mono">dt='${'{biz_date_dash}'}'</code>）。</li>
                </ul>
              </div>
            </TabsContent>

            <TabsContent value="variables" className="space-y-3">
              <div className="flex flex-wrap items-center gap-2">
                <div className="relative flex-1 min-w-[200px]">
                  <Search className="pointer-events-none absolute left-2.5 top-2.5 h-4 w-4 text-muted-foreground" />
                  <Input
                    className="pl-8"
                    placeholder="搜索变量名、含义或格式…"
                    value={keyword}
                    onChange={e => setKeyword(e.target.value)}
                  />
                </div>
                <div className="flex flex-wrap gap-1">
                  <Button variant={group === 'all' ? 'default' : 'outline'} size="sm" onClick={() => setGroup('all')}>全部</Button>
                  {(['biz', 'nature', 'work', 'trade', 'curr'] as const).map(g => (
                    <Button key={g} variant={group === g ? 'default' : 'outline'} size="sm" onClick={() => setGroup(g)}>
                      {g}_*
                    </Button>
                  ))}
                </div>
              </div>

              <div className="max-h-[340px] overflow-auto rounded-md border border-border">
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>变量</TableHead>
                      <TableHead>分组</TableHead>
                      <TableHead>含义</TableHead>
                      <TableHead>示例</TableHead>
                      <TableHead className="w-14 text-right">复制</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {filtered.map(v => (
                      <TableRow key={v.token}>
                        <TableCell className="font-mono text-xs">{v.token}</TableCell>
                        <TableCell className="text-xs text-muted-foreground">{GROUP_LABELS[v.group]}</TableCell>
                        <TableCell className="text-xs">
                          <div>{v.label}</div>
                          <div className="font-mono text-[11px] text-muted-foreground">{v.format}</div>
                        </TableCell>
                        <TableCell className="font-mono text-xs text-muted-foreground">{v.example}</TableCell>
                        <TableCell className="text-right">
                          <Button variant="ghost" size="icon" aria-label={`复制 ${v.token}`} onClick={() => void copyText(v.token)}>
                            <Copy className="h-3.5 w-3.5" />
                          </Button>
                        </TableCell>
                      </TableRow>
                    ))}
                    {filtered.length === 0 && (
                      <TableRow>
                        <TableCell colSpan={5} className="h-20 text-center text-xs text-muted-foreground">
                          无匹配变量
                        </TableCell>
                      </TableRow>
                    )}
                  </TableBody>
                </Table>
              </div>
            </TabsContent>
          </Tabs>
        </DialogBody>
        <DialogFooter>
          <Button variant="outline" onClick={() => onOpenChange(false)}>关闭</Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
