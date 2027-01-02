import { useEffect, useMemo, useState } from 'react';
import { useSearchParams } from 'react-router-dom';
import { keepPreviousData, useQuery, useQueryClient } from '@tanstack/react-query';
import type { ColumnDef, PaginationState } from '@tanstack/react-table';
import {
  CheckCircle2,
  Edit3,
  Plus,
  RefreshCw,
  RotateCcw,
  Send,
  Trash2,
} from 'lucide-react';
import { toast } from 'sonner';
import { CollectionPicker } from '@/components/common/collection-picker';
import { ConfirmDialog } from '@/components/common/confirm-dialog';
import { DataTable } from '@/components/common/data-table';
import { PageHeader } from '@/components/common/page-header';
import { StatusBadge } from '@/components/common/status-badge';
import { Alert } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent } from '@/components/ui/card';
import { Checkbox } from '@/components/ui/checkbox';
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
import { Switch } from '@/components/ui/switch';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { Textarea } from '@/components/ui/textarea';
import { useAuth } from '@/hooks/use-auth';
import { formatTimestamp } from '@/lib/format';
import { sortByName } from '@/lib/sort';
import { alertService, dataSourceService } from '@/services';
import type { AlertChannel, AlertChannelType, AlertDelivery, AlertEvent, AlertRule, AlertSilence } from '@/types';

const CHANNEL_LABELS: Record<AlertChannelType, string> = {
  WECOM: '企业微信',
  DINGTALK: '钉钉',
  FEISHU: '飞书',
  SMTP: '邮件 SMTP',
  WEBHOOK: 'Webhook',
};

const EVENT_TYPES = [
  { value: '*', label: '全部事件 (*)' },
  { value: 'COLLECTION_FAILED', label: '采集失败' },
  { value: 'COLLECTION_RECOVERED', label: '采集恢复' },
  { value: 'DAILY_SUMMARY', label: '每日汇总' },
  { value: 'SECURITY', label: '安全告警' },
  { value: 'SYSTEM', label: '系统告警' },
];

const ALERT_TABS = new Set(['channels', 'rules', 'silences', 'events', 'deliveries']);

export function AlertConfigPage() {
  const { isAdmin } = useAuth();
  const [searchParams, setSearchParams] = useSearchParams();
  const paramTab = searchParams.get('tab');
  const [tab, setTab] = useState(() => (paramTab && ALERT_TABS.has(paramTab) ? paramTab : 'channels'));

  useEffect(() => {
    if (paramTab && ALERT_TABS.has(paramTab)) {
      setTab(paramTab);
    }
  }, [paramTab]);

  const handleTabChange = (nextTab: string) => {
    setTab(nextTab);
    const next = new URLSearchParams(searchParams);
    if (nextTab === 'channels') {
      next.delete('tab');
    } else {
      next.set('tab', nextTab);
    }
    setSearchParams(next, { replace: true });
  };

  return (
    <div className="space-y-4">
      <PageHeader
        title="告警配置"
      />

      {!isAdmin && (
        <Alert variant="warning">当前账号为只读权限，仅管理员可修改告警配置或执行测试/重试。</Alert>
      )}

      <Tabs value={tab} onValueChange={handleTabChange}>
        <TabsList>
          <TabsTrigger value="channels">通知通道</TabsTrigger>
          <TabsTrigger value="rules">路由规则</TabsTrigger>
          <TabsTrigger value="silences">静默窗口</TabsTrigger>
          <TabsTrigger value="events">告警事件</TabsTrigger>
          <TabsTrigger value="deliveries">投递记录</TabsTrigger>
        </TabsList>

        <TabsContent value="channels">
          <ChannelsTab isAdmin={isAdmin} />
        </TabsContent>
        <TabsContent value="rules">
          <RulesTab isAdmin={isAdmin} />
        </TabsContent>
        <TabsContent value="silences">
          <SilencesTab isAdmin={isAdmin} />
        </TabsContent>
        <TabsContent value="events">
          <EventsTab isAdmin={isAdmin} />
        </TabsContent>
        <TabsContent value="deliveries">
          <DeliveriesTab isAdmin={isAdmin} />
        </TabsContent>
      </Tabs>
    </div>
  );
}

// --- Tab 1: Alert Channels ---

interface ChannelFormState {
  id?: string;
  name: string;
  channelType: AlertChannelType;
  description: string;
  webhookUrl: string;
  secret: string;
  headersText: string;
  smtpHost: string;
  smtpPort: string;
  smtpUsername: string;
  smtpPassword: string;
  smtpFrom: string;
  smtpTo: string;
  smtpUseTls: boolean;
}

function emptyChannelForm(): ChannelFormState {
  return {
    name: '',
    channelType: 'WECOM',
    description: '',
    webhookUrl: '',
    secret: '',
    headersText: '{}',
    smtpHost: '',
    smtpPort: '587',
    smtpUsername: '',
    smtpPassword: '',
    smtpFrom: '',
    smtpTo: '',
    smtpUseTls: false,
  };
}

function channelToForm(ch: AlertChannel): ChannelFormState {
  const cfg = ch.config || {};
  return {
    id: ch.id,
    name: ch.name,
    channelType: ch.channelType,
    description: ch.description || '',
    webhookUrl: cfg.webhookUrl || cfg.url || '',
    secret: cfg.secret || '',
    headersText: cfg.headers ? JSON.stringify(cfg.headers, null, 2) : '{}',
    smtpHost: cfg.host || '',
    smtpPort: String(cfg.port || 587),
    smtpUsername: cfg.username || '',
    smtpPassword: cfg.password || '',
    smtpFrom: cfg.from || '',
    smtpTo: Array.isArray(cfg.to) ? cfg.to.join(', ') : '',
    smtpUseTls: Boolean(cfg.useTls),
  };
}

function ChannelsTab({ isAdmin }: { isAdmin: boolean }) {
  const qc = useQueryClient();
  const { data: channels = [], isFetching, refetch } = useQuery({
    queryKey: ['alert-channels'],
    queryFn: alertService.listChannels,
  });

  const [form, setForm] = useState<ChannelFormState | null>(null);
  const [saving, setSaving] = useState(false);
  const [testingId, setTestingId] = useState('');
  const [deleting, setDeleting] = useState<AlertChannel | null>(null);

  const invalidate = () => void qc.invalidateQueries({ queryKey: ['alert-channels'] });

  const handleSave = async () => {
    if (!form || !form.name.trim()) {
      toast.error('请填写通道名称');
      return;
    }
    let config: Record<string, any> = {};
    if (form.channelType === 'SMTP') {
      const to = form.smtpTo.split(/[,\n;]+/).map(s => s.trim()).filter(Boolean);
      if (!form.smtpHost.trim() || to.length === 0) {
        toast.error('请填写 SMTP 主机与收件人');
        return;
      }
      config = {
        host: form.smtpHost.trim(),
        port: Number(form.smtpPort) || 587,
        username: form.smtpUsername.trim(),
        password: form.smtpPassword,
        from: form.smtpFrom.trim(),
        to,
        useTls: form.smtpUseTls,
      };
    } else {
      if (!form.webhookUrl.trim()) {
        toast.error('请填写 Webhook URL');
        return;
      }
      config = {
        webhookUrl: form.webhookUrl.trim(),
        ...(form.channelType !== 'WECOM' && form.secret ? { secret: form.secret } : {}),
      };
      if (form.channelType === 'WEBHOOK') {
        try {
          const parsed = form.headersText.trim() ? JSON.parse(form.headersText) : {};
          if (typeof parsed !== 'object' || Array.isArray(parsed)) throw new Error();
          config.headers = parsed;
        } catch {
          toast.error('请求头必须是合法 JSON 对象');
          return;
        }
      }
    }

    setSaving(true);
    try {
      if (form.id) {
        await alertService.updateChannel(form.id, {
          name: form.name.trim(),
          channelType: form.channelType,
          description: form.description.trim(),
          config,
        });
        toast.success('通道已更新，请重新测试发送后再启用');
      } else {
        await alertService.createChannel({
          name: form.name.trim(),
          channelType: form.channelType,
          description: form.description.trim(),
          config,
        });
        toast.success('通道已创建，请先测试发送通过后再启用');
      }
      setForm(null);
      invalidate();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '保存通道失败');
    } finally {
      setSaving(false);
    }
  };

  const handleTest = async (ch: AlertChannel) => {
    setTestingId(ch.id);
    try {
      const res = await alertService.testChannel(ch.id);
      if (res.ok) toast.success(`测试发送成功：${ch.name}`);
      else toast.error(res.error || '测试发送失败');
      invalidate();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '测试发送失败');
      invalidate();
    } finally {
      setTestingId('');
    }
  };

  const handleToggle = async (ch: AlertChannel, enable: boolean) => {
    try {
      if (enable) await alertService.enableChannel(ch.id);
      else await alertService.disableChannel(ch.id);
      toast.success(enable ? '通道已启用' : '通道已停用');
      invalidate();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '切换状态失败');
    }
  };

  return (
    <div className="space-y-4">
      <div className="flex items-center justify-end gap-2">
        <Button variant="outline" size="sm" onClick={() => void refetch()} disabled={isFetching}>
          <RefreshCw className={isFetching ? 'animate-spin' : ''} />
          刷新
        </Button>
        {isAdmin && (
          <Button size="sm" onClick={() => setForm(emptyChannelForm())}>
            <Plus />
            新增通道
          </Button>
        )}
      </div>

      <Card>
        <CardContent className="p-0">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>名称</TableHead>
                <TableHead>类型</TableHead>
                <TableHead>测试状态</TableHead>
                <TableHead>启用</TableHead>
                <TableHead>最近测试</TableHead>
                {isAdmin && <TableHead className="text-right">操作</TableHead>}
              </TableRow>
            </TableHeader>
            <TableBody>
              {channels.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={isAdmin ? 6 : 5} className="py-8 text-center text-sm text-muted-foreground">
                    暂无告警通道。
                  </TableCell>
                </TableRow>
              ) : (
                channels.map(ch => (
                  <TableRow key={ch.id}>
                    <TableCell>
                      <div className="font-medium text-xs">{ch.name}</div>
                      {ch.description && <div className="text-xs text-muted-foreground">{ch.description}</div>}
                    </TableCell>
                    <TableCell>
                      <Badge variant="outline">{CHANNEL_LABELS[ch.channelType] || ch.channelType}</Badge>
                    </TableCell>
                    <TableCell>
                      {ch.testPassed ? (
                        <Badge variant="success">已通过</Badge>
                      ) : (
                        <Badge variant="warning" title={ch.lastTestError || ''}>待测试</Badge>
                      )}
                      {ch.lastTestError && !ch.testPassed && (
                        <div className="mt-0.5 max-w-xs truncate text-[11px] text-destructive" title={ch.lastTestError}>
                          {ch.lastTestError}
                        </div>
                      )}
                    </TableCell>
                    <TableCell>
                      <Switch
                        checked={ch.enabled}
                        disabled={!isAdmin || (!ch.enabled && !ch.testPassed)}
                        onCheckedChange={v => void handleToggle(ch, v)}
                        title={!ch.testPassed ? '需先通过测试发送才能启用' : ''}
                      />
                    </TableCell>
                    <TableCell className="text-xs text-muted-foreground tabular-nums">
                      {ch.lastTestedAt ? formatTimestamp(ch.lastTestedAt) : '-'}
                    </TableCell>
                    {isAdmin && (
                      <TableCell className="text-right">
                        <div className="inline-flex items-center gap-1">
                          <Button
                            variant="outline"
                            size="sm"
                            disabled={testingId === ch.id}
                            onClick={() => void handleTest(ch)}
                          >
                            <Send className={testingId === ch.id ? 'animate-pulse' : ''} />
                            测试
                          </Button>
                          <Button variant="ghost" size="icon" title="编辑" onClick={() => setForm(channelToForm(ch))}>
                            <Edit3 />
                          </Button>
                          <Button variant="ghost" size="icon" title="删除" onClick={() => setDeleting(ch)}>
                            <Trash2 className="text-destructive" />
                          </Button>
                        </div>
                      </TableCell>
                    )}
                  </TableRow>
                ))
              )}
            </TableBody>
          </Table>
        </CardContent>
      </Card>

      <Dialog open={Boolean(form)} onOpenChange={open => { if (!open) setForm(null); }}>
        <DialogContent className="max-w-xl">
          <DialogHeader>
            <DialogTitle>{form?.id ? '编辑告警通道' : '新增告警通道'}</DialogTitle>
          </DialogHeader>
          {form && (
            <DialogBody className="space-y-3">
              <div className="grid gap-3 sm:grid-cols-2">
                <div className="space-y-1.5">
                  <Label>名称 *</Label>
                  <Input value={form.name} onChange={e => setForm({ ...form, name: e.target.value })} />
                </div>
                <div className="space-y-1.5">
                  <Label>类型 *</Label>
                  <NativeSelect
                    value={form.channelType}
                    onChange={e => setForm({ ...form, channelType: e.target.value as AlertChannelType })}
                  >
                    {(Object.keys(CHANNEL_LABELS) as AlertChannelType[]).map(t => (
                      <option key={t} value={t}>{CHANNEL_LABELS[t]}</option>
                    ))}
                  </NativeSelect>
                </div>
              </div>

              {form.channelType === 'SMTP' ? (
                <div className="grid gap-3 sm:grid-cols-2">
                  <div className="space-y-1.5">
                    <Label>SMTP 主机 *</Label>
                    <Input value={form.smtpHost} onChange={e => setForm({ ...form, smtpHost: e.target.value })} />
                  </div>
                  <div className="space-y-1.5">
                    <Label>端口</Label>
                    <Input value={form.smtpPort} onChange={e => setForm({ ...form, smtpPort: e.target.value })} />
                  </div>
                  <div className="space-y-1.5">
                    <Label>用户名</Label>
                    <Input value={form.smtpUsername} onChange={e => setForm({ ...form, smtpUsername: e.target.value })} />
                  </div>
                  <div className="space-y-1.5">
                    <Label>密码 / 授权码</Label>
                    <Input
                      type="password"
                      placeholder={form.id ? '保留 ****** 则不修改' : ''}
                      value={form.smtpPassword}
                      onChange={e => setForm({ ...form, smtpPassword: e.target.value })}
                    />
                  </div>
                  <div className="space-y-1.5 sm:col-span-2">
                    <Label>发件人</Label>
                    <Input value={form.smtpFrom} onChange={e => setForm({ ...form, smtpFrom: e.target.value })} />
                  </div>
                  <div className="space-y-1.5 sm:col-span-2">
                    <Label>收件人（逗号或换行分隔）*</Label>
                    <Textarea rows={2} value={form.smtpTo} onChange={e => setForm({ ...form, smtpTo: e.target.value })} />
                  </div>
                  <label className="flex cursor-pointer items-center gap-2 text-sm sm:col-span-2">
                    <Checkbox checked={form.smtpUseTls} onCheckedChange={v => setForm({ ...form, smtpUseTls: Boolean(v) })} />
                    <span>启用 TLS</span>
                  </label>
                </div>
              ) : (
                <div className="space-y-3">
                  <div className="space-y-1.5">
                    <Label>Webhook URL *</Label>
                    <Input value={form.webhookUrl} onChange={e => setForm({ ...form, webhookUrl: e.target.value })} />
                  </div>
                  {form.channelType !== 'WECOM' && (
                    <div className="space-y-1.5">
                      <Label>加签密钥（可选）</Label>
                      <Input
                        type="password"
                        placeholder={form.id ? '保留 ****** 则不修改' : ''}
                        value={form.secret}
                        onChange={e => setForm({ ...form, secret: e.target.value })}
                      />
                    </div>
                  )}
                  {form.channelType === 'WEBHOOK' && (
                    <div className="space-y-1.5">
                      <Label>自定义请求头（JSON）</Label>
                      <Textarea
                        rows={3}
                        className="font-mono text-xs"
                        value={form.headersText}
                        onChange={e => setForm({ ...form, headersText: e.target.value })}
                      />
                    </div>
                  )}
                </div>
              )}

              <div className="space-y-1.5">
                <Label>备注</Label>
                <Input value={form.description} onChange={e => setForm({ ...form, description: e.target.value })} />
              </div>
            </DialogBody>
          )}
          <DialogFooter>
            <Button variant="outline" onClick={() => setForm(null)}>取消</Button>
            <Button disabled={saving} onClick={() => void handleSave()}>保存</Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <ConfirmDialog
        open={Boolean(deleting)}
        onOpenChange={open => { if (!open) setDeleting(null); }}
        title="删除告警通道"
        description={`确定删除通道「${deleting?.name}」吗？`}
        confirmText="确认删除"
        destructive
        onConfirm={async () => {
          if (!deleting) return;
          try {
            await alertService.deleteChannel(deleting.id);
            toast.success('通道已删除');
            setDeleting(null);
            invalidate();
          } catch (err) {
            toast.error(err instanceof Error ? err.message : '删除失败');
          }
        }}
      />
    </div>
  );
}

// --- Tab 2: Alert Rules ---

function RulesTab({ isAdmin }: { isAdmin: boolean }) {
  const qc = useQueryClient();
  const { data: rules = [], isFetching, refetch } = useQuery({ queryKey: ['alert-rules'], queryFn: alertService.listRules });
  const { data: channels = [] } = useQuery({ queryKey: ['alert-channels'], queryFn: alertService.listChannels });
  const { data: sources = [] } = useQuery({ queryKey: ['datasources'], queryFn: dataSourceService.listAll });

  const [editing, setEditing] = useState<Partial<AlertRule> | null>(null);
  const [deleting, setDeleting] = useState<AlertRule | null>(null);
  const [saving, setSaving] = useState(false);

  const channelMap = useMemo(() => new Map(channels.map(c => [c.id, c.name])), [channels]);
  const sortedReaderSources = useMemo(
    () => sortByName(sources.filter(s => s.kind !== 'writer')),
    [sources]
  );

  const handleSave = async () => {
    if (!editing?.name?.trim()) {
      toast.error('请填写规则名称');
      return;
    }
    setSaving(true);
    try {
      if (editing.id) {
        await alertService.updateRule(editing.id, editing);
        toast.success('规则已更新');
      } else {
        await alertService.createRule(editing);
        toast.success('规则已创建');
      }
      setEditing(null);
      void qc.invalidateQueries({ queryKey: ['alert-rules'] });
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '保存规则失败');
    } finally {
      setSaving(false);
    }
  };

  return (
    <div className="space-y-4">
      <div className="flex items-center justify-end gap-2">
        <Button variant="outline" size="sm" onClick={() => void refetch()} disabled={isFetching}>
          <RefreshCw className={isFetching ? 'animate-spin' : ''} />
          刷新
        </Button>
        {isAdmin && (
          <Button
            size="sm"
            onClick={() =>
              setEditing({ name: '', eventType: '*', scopeType: 'GLOBAL', scopeId: '', channelIds: [], enabled: true })
            }
          >
            <Plus />
            新增规则
          </Button>
        )}
      </div>

      <Card>
        <CardContent className="p-0">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>名称</TableHead>
                <TableHead>事件类型</TableHead>
                <TableHead>范围</TableHead>
                <TableHead>目标通道</TableHead>
                <TableHead>启用</TableHead>
                {isAdmin && <TableHead className="text-right">操作</TableHead>}
              </TableRow>
            </TableHeader>
            <TableBody>
              {rules.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={isAdmin ? 6 : 5} className="py-8 text-center text-sm text-muted-foreground">
                    暂无路由规则（未匹配规则时默认发送到所有启用通道）。
                  </TableCell>
                </TableRow>
              ) : (
                rules.map(r => (
                  <TableRow key={r.id}>
                    <TableCell className="text-xs font-medium">{r.name}</TableCell>
                    <TableCell><Badge variant="outline" className="font-mono">{r.eventType}</Badge></TableCell>
                    <TableCell className="text-xs">{r.scopeType}{r.scopeId ? `: ${r.scopeId}` : ''}</TableCell>
                    <TableCell className="flex flex-wrap gap-1">
                      {(r.channelIds || []).map(cid => (
                        <Badge key={cid} variant="secondary">{channelMap.get(cid) || cid}</Badge>
                      ))}
                    </TableCell>
                    <TableCell>
                      <Badge variant={r.enabled ? 'success' : 'secondary'}>{r.enabled ? '启用' : '停用'}</Badge>
                    </TableCell>
                    {isAdmin && (
                      <TableCell className="text-right">
                        <Button variant="ghost" size="icon" onClick={() => setEditing({ ...r })}><Edit3 /></Button>
                        <Button variant="ghost" size="icon" onClick={() => setDeleting(r)}><Trash2 className="text-destructive" /></Button>
                      </TableCell>
                    )}
                  </TableRow>
                ))
              )}
            </TableBody>
          </Table>
        </CardContent>
      </Card>

      <Dialog open={Boolean(editing)} onOpenChange={open => { if (!open) setEditing(null); }}>
        <DialogContent className="max-w-lg">
          <DialogHeader>
            <DialogTitle>{editing?.id ? '编辑规则' : '新增规则'}</DialogTitle>
          </DialogHeader>
          {editing && (
            <DialogBody className="space-y-3">
              <div className="space-y-1.5">
                <Label>名称 *</Label>
                <Input value={editing.name || ''} onChange={e => setEditing({ ...editing, name: e.target.value })} />
              </div>
              <div className="grid gap-3 sm:grid-cols-2">
                <div className="space-y-1.5">
                  <Label>事件类型</Label>
                  <NativeSelect value={editing.eventType || '*'} onChange={e => setEditing({ ...editing, eventType: e.target.value })}>
                    {EVENT_TYPES.map(ev => <option key={ev.value} value={ev.value}>{ev.label}</option>)}
                  </NativeSelect>
                </div>
                <div className="space-y-1.5">
                  <Label>范围</Label>
                  <NativeSelect value={editing.scopeType || 'GLOBAL'} onChange={e => setEditing({ ...editing, scopeType: e.target.value, scopeId: '' })}>
                    <option value="GLOBAL">全局</option>
                    <option value="SOURCE">指定采集源</option>
                    <option value="COLLECTION">指定采集表</option>
                  </NativeSelect>
                </div>
              </div>
              {editing.scopeType === 'SOURCE' && (
                <div className="space-y-1.5">
                  <Label>采集源</Label>
                  <NativeSelect value={editing.scopeId || ''} onChange={e => setEditing({ ...editing, scopeId: e.target.value })}>
                    <option value="">请选择…</option>
                    {sortedReaderSources.map(s => <option key={s.id} value={s.id}>{s.name}</option>)}
                  </NativeSelect>
                </div>
              )}
              {editing.scopeType === 'COLLECTION' && (
                <div className="space-y-1.5">
                  <Label>采集表</Label>
                  <CollectionPicker
                    value={editing.scopeId || ''}
                    onChange={next => setEditing({ ...editing, scopeId: next })}
                    placeholder="搜索并选择采集表…"
                    allLabel="不限采集表"
                    allowClear
                  />
                </div>
              )}
              <div className="space-y-1.5">
                <Label>目标通道</Label>
                <div className="space-y-1.5 rounded-md border border-border p-2.5">
                  {channels.length === 0 ? (
                    <span className="text-xs text-muted-foreground">请先创建通知通道</span>
                  ) : (
                    channels.map(ch => {
                      const checked = (editing.channelIds || []).includes(ch.id);
                      return (
                        <label key={ch.id} className="flex cursor-pointer items-center gap-2 text-xs">
                          <Checkbox
                            checked={checked}
                            onCheckedChange={v => {
                              const prev = editing.channelIds || [];
                              setEditing({
                                ...editing,
                                channelIds: v ? [...prev, ch.id] : prev.filter(id => id !== ch.id),
                              });
                            }}
                          />
                          <span>{ch.name}</span>
                          <Badge variant="outline" className="text-[10px]">{CHANNEL_LABELS[ch.channelType]}</Badge>
                        </label>
                      );
                    })
                  )}
                </div>
              </div>
              <label className="flex cursor-pointer items-center gap-2 text-sm">
                <Checkbox checked={Boolean(editing.enabled)} onCheckedChange={v => setEditing({ ...editing, enabled: Boolean(v) })} />
                <span>启用规则</span>
              </label>
            </DialogBody>
          )}
          <DialogFooter>
            <Button variant="outline" onClick={() => setEditing(null)}>取消</Button>
            <Button disabled={saving} onClick={() => void handleSave()}>保存</Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <ConfirmDialog
        open={Boolean(deleting)}
        onOpenChange={open => { if (!open) setDeleting(null); }}
        title="删除路由规则"
        description={`确定删除规则「${deleting?.name}」吗？`}
        confirmText="确认删除"
        destructive
        onConfirm={async () => {
          if (!deleting) return;
          await alertService.deleteRule(deleting.id);
          toast.success('规则已删除');
          setDeleting(null);
          void qc.invalidateQueries({ queryKey: ['alert-rules'] });
        }}
      />
    </div>
  );
}

// --- Tab 3: Alert Silences ---

function toLocalDatetimeInput(ms: number): string {
  const d = new Date(ms);
  const pad = (n: number) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}T${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

function SilencesTab({ isAdmin }: { isAdmin: boolean }) {
  const qc = useQueryClient();
  const { data: silences = [], isFetching, refetch } = useQuery({
    queryKey: ['alert-silences'],
    queryFn: () => alertService.listSilences(false),
  });
  const { data: sources = [] } = useQuery({
    queryKey: ['datasources'],
    queryFn: dataSourceService.listAll,
  });
  const sortedReaderSources = useMemo(
    () => sortByName(sources.filter(s => s.kind !== 'writer')),
    [sources]
  );
  const [open, setOpen] = useState(false);
  const [name, setName] = useState('');
  const [eventType, setEventType] = useState('*');
  const [scopeType, setScopeType] = useState('GLOBAL');
  const [scopeId, setScopeId] = useState('');
  const [startsAt, setStartsAt] = useState(() => toLocalDatetimeInput(Date.now()));
  const [endsAt, setEndsAt] = useState(() => toLocalDatetimeInput(Date.now() + 3600_000));
  const [reason, setReason] = useState('');
  const [deleting, setDeleting] = useState<AlertSilence | null>(null);

  const handleCreate = async () => {
    const s = new Date(startsAt).getTime();
    const e = new Date(endsAt).getTime();
    if (!name.trim() || Number.isNaN(s) || Number.isNaN(e) || e <= s) {
      toast.error('请填写名称和有效的起止时间');
      return;
    }
    try {
      await alertService.createSilence({ name: name.trim(), eventType, scopeType, scopeId: scopeId.trim() || undefined, startsAt: s, endsAt: e, reason: reason.trim() });
      toast.success('静默窗口已创建');
      setOpen(false);
      setName('');
      setReason('');
      void qc.invalidateQueries({ queryKey: ['alert-silences'] });
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '创建失败');
    }
  };

  return (
    <div className="space-y-4">
      <div className="flex items-center justify-end gap-2">
        <Button variant="outline" size="sm" onClick={() => void refetch()} disabled={isFetching}>
          <RefreshCw className={isFetching ? 'animate-spin' : ''} />
          刷新
        </Button>
        {isAdmin && (
          <Button size="sm" onClick={() => setOpen(true)}>
            <Plus />
            新增静默
          </Button>
        )}
      </div>

      <Card>
        <CardContent className="p-0">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>名称</TableHead>
                <TableHead>事件 / 范围</TableHead>
                <TableHead>时间窗口</TableHead>
                <TableHead>原因</TableHead>
                {isAdmin && <TableHead className="text-right">操作</TableHead>}
              </TableRow>
            </TableHeader>
            <TableBody>
              {silences.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={isAdmin ? 5 : 4} className="py-8 text-center text-sm text-muted-foreground">
                    暂无静默窗口。
                  </TableCell>
                </TableRow>
              ) : (
                silences.map(s => (
                  <TableRow key={s.id}>
                    <TableCell className="text-xs font-medium">{s.name}</TableCell>
                    <TableCell className="text-xs"><Badge variant="outline" className="font-mono">{s.eventType}</Badge> {s.scopeType}{s.scopeId ? `: ${s.scopeId}` : ''}</TableCell>
                    <TableCell className="font-mono text-xs tabular-nums">{formatTimestamp(s.startsAt)} ~ {formatTimestamp(s.endsAt)}</TableCell>
                    <TableCell className="text-xs text-muted-foreground">{s.reason || '-'}</TableCell>
                    {isAdmin && (
                      <TableCell className="text-right">
                        <Button variant="ghost" size="icon" onClick={() => setDeleting(s)}><Trash2 className="text-destructive" /></Button>
                      </TableCell>
                    )}
                  </TableRow>
                ))
              )}
            </TableBody>
          </Table>
        </CardContent>
      </Card>

      <Dialog open={open} onOpenChange={setOpen}>
        <DialogContent>
          <DialogHeader><DialogTitle>新增静默窗口</DialogTitle></DialogHeader>
          <DialogBody className="space-y-3">
            <div className="space-y-1.5">
              <Label>名称 *</Label>
              <Input value={name} onChange={e => setName(e.target.value)} />
            </div>
            <div className="grid gap-3 sm:grid-cols-2">
              <div className="space-y-1.5">
                <Label>事件类型</Label>
                <NativeSelect value={eventType} onChange={e => setEventType(e.target.value)}>
                  {EVENT_TYPES.map(ev => <option key={ev.value} value={ev.value}>{ev.label}</option>)}
                </NativeSelect>
              </div>
              <div className="space-y-1.5">
                <Label>范围</Label>
                <NativeSelect value={scopeType} onChange={e => { setScopeType(e.target.value); setScopeId(''); }}>
                  <option value="GLOBAL">全局</option>
                  <option value="SOURCE">指定采集源</option>
                  <option value="COLLECTION">指定采集表</option>
                </NativeSelect>
              </div>
            </div>
            {scopeType === 'SOURCE' && (
              <div className="space-y-1.5">
                <Label>采集源</Label>
                <NativeSelect value={scopeId} onChange={e => setScopeId(e.target.value)}>
                  <option value="">请选择…</option>
                  {sortedReaderSources.map(s => <option key={s.id} value={s.id}>{s.name}</option>)}
                </NativeSelect>
              </div>
            )}
            {scopeType === 'COLLECTION' && (
              <div className="space-y-1.5">
                <Label>采集表</Label>
                <CollectionPicker
                  value={scopeId}
                  onChange={setScopeId}
                  placeholder="搜索并选择采集表…"
                  allLabel="不限采集表"
                  allowClear
                />
              </div>
            )}
            <div className="grid gap-3 sm:grid-cols-2">
              <div className="space-y-1.5">
                <Label>开始时间 *</Label>
                <Input type="datetime-local" value={startsAt} onChange={e => setStartsAt(e.target.value)} />
              </div>
              <div className="space-y-1.5">
                <Label>结束时间 *</Label>
                <Input type="datetime-local" value={endsAt} onChange={e => setEndsAt(e.target.value)} />
              </div>
            </div>
            <div className="space-y-1.5">
              <Label>原因</Label>
              <Input value={reason} onChange={e => setReason(e.target.value)} />
            </div>
          </DialogBody>
          <DialogFooter>
            <Button variant="outline" onClick={() => setOpen(false)}>取消</Button>
            <Button onClick={() => void handleCreate()}>创建</Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <ConfirmDialog
        open={Boolean(deleting)}
        onOpenChange={open => { if (!open) setDeleting(null); }}
        title="删除静默窗口"
        description={`确定删除静默窗口「${deleting?.name}」吗？`}
        confirmText="确认删除"
        destructive
        onConfirm={async () => {
          if (!deleting) return;
          await alertService.deleteSilence(deleting.id);
          toast.success('已删除');
          setDeleting(null);
          void qc.invalidateQueries({ queryKey: ['alert-silences'] });
        }}
      />
    </div>
  );
}

// --- Tab 4: Alert Events ---

const ALERT_PAGE_SIZE_OPTIONS = [20, 50, 100];

function EventsTab({ isAdmin }: { isAdmin: boolean }) {
  const qc = useQueryClient();
  const [status, setStatus] = useState('');
  const [pagination, setPagination] = useState<PaginationState>({ pageIndex: 0, pageSize: 20 });
  const { data: pageData, isFetching, refetch } = useQuery({
    queryKey: ['alert-events', status, pagination.pageIndex, pagination.pageSize],
    queryFn: () =>
      alertService.listEventsPage({
        status: status || undefined,
        page: pagination.pageIndex,
        pageSize: pagination.pageSize,
      }),
    placeholderData: keepPreviousData,
  });

  const events = pageData?.events ?? [];
  const total = pageData?.total ?? 0;
  const totalPages = pageData?.totalPages ?? 0;

  useEffect(() => {
    if (!isFetching && pageData && totalPages > 0 && pagination.pageIndex >= totalPages) {
      setPagination(p => ({ ...p, pageIndex: totalPages - 1 }));
    }
  }, [isFetching, pageData, totalPages, pagination.pageIndex]);

  const handleResolve = async (id: string) => {
    try {
      await alertService.resolveEvent(id);
      toast.success('事件已标记恢复');
      void qc.invalidateQueries({ queryKey: ['alert-events'] });
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '操作失败');
    }
  };

  const columns = useMemo<ColumnDef<AlertEvent>[]>(() => {
    const base: ColumnDef<AlertEvent>[] = [
      {
        accessorKey: 'title',
        header: '标题',
        enableSorting: false,
        cell: ({ row }) => (
          <div className="max-w-md text-xs">
            <div className="font-medium">{row.original.title}</div>
            <div className="line-clamp-2 text-muted-foreground">{row.original.message}</div>
          </div>
        ),
      },
      {
        id: 'type',
        header: '类型 / 级别',
        enableSorting: false,
        cell: ({ row }) => (
          <div className="space-x-1">
            <Badge variant="outline" className="font-mono text-[10px]">{row.original.eventType}</Badge>
            <Badge
              variant={row.original.severity === 'CRITICAL' ? 'destructive' : row.original.severity === 'WARNING' ? 'warning' : 'info'}
              className="text-[10px]"
            >
              {row.original.severity}
            </Badge>
          </div>
        ),
      },
      {
        accessorKey: 'status',
        header: '状态',
        enableSorting: false,
        cell: ({ row }) => (
          <Badge variant={row.original.status === 'OPEN' ? 'destructive' : 'success'}>
            {row.original.status === 'OPEN' ? '未恢复' : '已恢复'}
          </Badge>
        ),
      },
      {
        accessorKey: 'occurrenceCount',
        header: '次数',
        enableSorting: false,
        cell: ({ row }) => <span className="font-mono text-xs tabular-nums">{row.original.occurrenceCount}</span>,
      },
      {
        accessorKey: 'lastSeenAt',
        header: '最近发生',
        enableSorting: false,
        cell: ({ row }) => (
          <span className="font-mono text-xs text-muted-foreground tabular-nums">
            {formatTimestamp(row.original.lastSeenAt)}
          </span>
        ),
      },
    ];
    if (isAdmin) {
      base.push({
        id: 'actions',
        header: () => <span className="block text-right">操作</span>,
        enableSorting: false,
        cell: ({ row }) => (
          <div className="text-right">
            {row.original.status === 'OPEN' && (
              <Button variant="outline" size="sm" onClick={() => void handleResolve(row.original.id)}>
                <CheckCircle2 />
                标记恢复
              </Button>
            )}
          </div>
        ),
      });
    }
    return base;
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [isAdmin]);

  return (
    <div className="space-y-4">
      <div className="flex items-center justify-between gap-2">
        <div className="w-36">
          <NativeSelect
            value={status}
            onChange={e => {
              setStatus(e.target.value);
              setPagination(p => (p.pageIndex === 0 ? p : { ...p, pageIndex: 0 }));
            }}
          >
            <option value="">全部状态</option>
            <option value="OPEN">未恢复 (OPEN)</option>
            <option value="RESOLVED">已恢复 (RESOLVED)</option>
          </NativeSelect>
        </div>
        <Button variant="outline" size="sm" onClick={() => void refetch()} disabled={isFetching}>
          <RefreshCw className={isFetching ? 'animate-spin' : ''} />
          刷新
        </Button>
      </div>

      <Card>
        <CardContent className="p-0">
          <DataTable
            columns={columns}
            data={events}
            loading={isFetching && !pageData}
            emptyText="暂无告警事件。"
            manualPagination
            pagination={pagination}
            onPaginationChange={setPagination}
            pageCount={totalPages}
            totalRows={total}
            pageSizeOptions={ALERT_PAGE_SIZE_OPTIONS}
            getRowId={ev => ev.id}
          />
        </CardContent>
      </Card>
    </div>
  );
}

// --- Tab 5: Alert Deliveries ---

function DeliveriesTab({ isAdmin }: { isAdmin: boolean }) {
  const qc = useQueryClient();
  const [status, setStatus] = useState('');
  const [pagination, setPagination] = useState<PaginationState>({ pageIndex: 0, pageSize: 20 });
  const { data: pageData, isFetching, refetch } = useQuery({
    queryKey: ['alert-deliveries', status, pagination.pageIndex, pagination.pageSize],
    queryFn: () =>
      alertService.listDeliveriesPage({
        status: status || undefined,
        page: pagination.pageIndex,
        pageSize: pagination.pageSize,
      }),
    placeholderData: keepPreviousData,
  });

  const deliveries = pageData?.deliveries ?? [];
  const total = pageData?.total ?? 0;
  const totalPages = pageData?.totalPages ?? 0;

  useEffect(() => {
    if (!isFetching && pageData && totalPages > 0 && pagination.pageIndex >= totalPages) {
      setPagination(p => ({ ...p, pageIndex: totalPages - 1 }));
    }
  }, [isFetching, pageData, totalPages, pagination.pageIndex]);

  const handleRetry = async (id: string) => {
    try {
      await alertService.retryDelivery(id);
      toast.success('投递已重试');
      void qc.invalidateQueries({ queryKey: ['alert-deliveries'] });
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '重试失败');
      void qc.invalidateQueries({ queryKey: ['alert-deliveries'] });
    }
  };

  const columns = useMemo<ColumnDef<AlertDelivery>[]>(() => {
    const base: ColumnDef<AlertDelivery>[] = [
      {
        id: 'channel',
        header: '通道',
        enableSorting: false,
        cell: ({ row }) => (
          <span className="text-xs">
            <span className="font-medium">{row.original.channelName}</span>
            <Badge variant="outline" className="ml-1.5 text-[10px]">{row.original.channelType}</Badge>
          </span>
        ),
      },
      {
        accessorKey: 'status',
        header: '状态',
        enableSorting: false,
        cell: ({ row }) => <StatusBadge status={row.original.status} />,
      },
      {
        id: 'attempts',
        header: '尝试次数',
        enableSorting: false,
        cell: ({ row }) => (
          <span className="font-mono text-xs tabular-nums">
            {row.original.attempts}/{row.original.maxAttempts}
          </span>
        ),
      },
      {
        id: 'result',
        header: '响应 / 错误',
        enableSorting: false,
        cell: ({ row }) => (
          <span
            className="block max-w-xs truncate text-xs text-muted-foreground"
            title={row.original.errorMessage || row.original.responseBody || ''}
          >
            {row.original.errorMessage || (row.original.responseCode ? `HTTP ${row.original.responseCode}` : '-')}
          </span>
        ),
      },
      {
        accessorKey: 'updatedAt',
        header: '更新时间',
        enableSorting: false,
        cell: ({ row }) => (
          <span className="font-mono text-xs text-muted-foreground tabular-nums">
            {formatTimestamp(row.original.updatedAt)}
          </span>
        ),
      },
    ];
    if (isAdmin) {
      base.push({
        id: 'actions',
        header: () => <span className="block text-right">操作</span>,
        enableSorting: false,
        cell: ({ row }) => (
          <div className="text-right">
            {row.original.status !== 'SENT' && (
              <Button variant="outline" size="sm" onClick={() => void handleRetry(row.original.id)}>
                <RotateCcw />
                重试
              </Button>
            )}
          </div>
        ),
      });
    }
    return base;
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [isAdmin]);

  return (
    <div className="space-y-4">
      <div className="flex items-center justify-between gap-2">
        <div className="w-36">
          <NativeSelect
            value={status}
            onChange={e => {
              setStatus(e.target.value);
              setPagination(p => (p.pageIndex === 0 ? p : { ...p, pageIndex: 0 }));
            }}
          >
            <option value="">全部状态</option>
            <option value="PENDING">待发送</option>
            <option value="SENT">已发送</option>
            <option value="FAILED">失败</option>
            <option value="SILENCED">已静默</option>
          </NativeSelect>
        </div>
        <Button variant="outline" size="sm" onClick={() => void refetch()} disabled={isFetching}>
          <RefreshCw className={isFetching ? 'animate-spin' : ''} />
          刷新
        </Button>
      </div>

      <Card>
        <CardContent className="p-0">
          <DataTable
            columns={columns}
            data={deliveries}
            loading={isFetching && !pageData}
            emptyText="暂无投递记录。"
            manualPagination
            pagination={pagination}
            onPaginationChange={setPagination}
            pageCount={totalPages}
            totalRows={total}
            pageSizeOptions={ALERT_PAGE_SIZE_OPTIONS}
            getRowId={d => d.id}
          />
        </CardContent>
      </Card>
    </div>
  );
}
