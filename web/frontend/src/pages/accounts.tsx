import { useMemo, useState } from 'react';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { Edit3, KeyRound, Plus, RefreshCw, Search, ShieldCheck, Trash2 } from 'lucide-react';
import { toast } from 'sonner';
import { ConfirmDialog } from '@/components/common/confirm-dialog';
import { PageHeader } from '@/components/common/page-header';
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
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { useAuth } from '@/hooks/use-auth';
import { formatTimestamp } from '@/lib/format';
import { sortByName } from '@/lib/sort';
import { dataSourceService, userService } from '@/services';
import type { ServerUser } from '@/types';

const ROLE_META: Record<string, { label: string; variant: 'default' | 'info' | 'secondary' }> = {
  admin: { label: '管理员', variant: 'default' },
  user: { label: '普通用户', variant: 'info' },
  guest: { label: '只读访客', variant: 'secondary' },
};

interface UserFormState {
  id?: string;
  username: string;
  password: string;
  role: 'admin' | 'user' | 'guest';
  displayName: string;
  email: string;
  remark: string;
  enabled: boolean;
}

export function AccountsPage() {
  const { isAdmin, authEnabled, user: currentUser } = useAuth();
  const qc = useQueryClient();

  const { data: users = [], isFetching, refetch } = useQuery({
    queryKey: ['users'],
    queryFn: userService.list,
    enabled: isAdmin,
  });
  const { data: datasources = [] } = useQuery({
    queryKey: ['datasources'],
    queryFn: dataSourceService.listAll,
  });

  const readerSources = useMemo(
    () => sortByName(datasources.filter(d => d.kind !== 'writer')),
    [datasources]
  );

  const [form, setForm] = useState<UserFormState | null>(null);
  const [resetTarget, setResetTarget] = useState<ServerUser | null>(null);
  const [resetPassword, setResetPassword] = useState('');
  const [resetMustChange, setResetMustChange] = useState(true);
  const [grantTarget, setGrantTarget] = useState<ServerUser | null>(null);
  const [grantSourceIds, setGrantSourceIds] = useState<string[]>([]);
  const [grantQuery, setGrantQuery] = useState('');
  const [deleting, setDeleting] = useState<ServerUser | null>(null);
  const [busy, setBusy] = useState(false);

  const filteredGrantSources = useMemo(() => {
    const q = grantQuery.trim().toLowerCase();
    if (!q) return readerSources;
    return readerSources.filter(
      s => s.name.toLowerCase().includes(q) || s.plugin.toLowerCase().includes(q) || s.id.toLowerCase().includes(q)
    );
  }, [readerSources, grantQuery]);

  if (!isAdmin) {
    return (
      <div className="space-y-4">
        <PageHeader title="账号与权限" />
        <Alert variant="warning">仅管理员可访问账号与权限管理。</Alert>
      </div>
    );
  }

  const handleSaveUser = async () => {
    if (!form) return;
    if (!form.id && (!form.username.trim() || !form.password)) {
      toast.error('请填写用户名和初始密码');
      return;
    }
    setBusy(true);
    try {
      if (form.id) {
        await userService.update(form.id, {
          role: form.role,
          displayName: form.displayName.trim(),
          email: form.email.trim(),
          remark: form.remark.trim(),
          enabled: form.enabled,
        });
        toast.success('账号已更新');
      } else {
        await userService.create({
          username: form.username.trim(),
          password: form.password,
          role: form.role,
          displayName: form.displayName.trim(),
          email: form.email.trim(),
          remark: form.remark.trim(),
          enabled: form.enabled,
        });
        toast.success('账号已创建');
      }
      setForm(null);
      void qc.invalidateQueries({ queryKey: ['users'] });
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '保存账号失败');
    } finally {
      setBusy(false);
    }
  };

  const handleResetPwd = async () => {
    if (!resetTarget || !resetPassword) {
      toast.error('请输入新密码');
      return;
    }
    setBusy(true);
    try {
      const res = await userService.resetPassword(
        resetTarget.id,
        resetPassword,
        resetMustChange ? true : undefined
      );
      const forced = Boolean(res.mustChangePassword);
      toast.success(`已重置 ${resetTarget.username} 的密码${forced ? '（下次登录须修改密码）' : ''}`);
      setResetTarget(null);
      setResetPassword('');
      setResetMustChange(true);
      void qc.invalidateQueries({ queryKey: ['users'] });
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '重置密码失败');
    } finally {
      setBusy(false);
    }
  };

  const openGrants = async (u: ServerUser) => {
    setGrantQuery('');
    setGrantTarget(u);
    try {
      const grants = await userService.listGrants(u.id);
      setGrantSourceIds(grants.map(g => g.sourceId));
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '加载授权失败');
      setGrantSourceIds([]);
    }
  };

  const handleSaveGrants = async () => {
    if (!grantTarget) return;
    setBusy(true);
    try {
      await userService.replaceGrants(grantTarget.id, grantSourceIds);
      toast.success(`已更新 ${grantTarget.username} 的采集源授权`);
      setGrantTarget(null);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '保存授权失败');
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="space-y-4">
      <PageHeader
        title="账号与权限"
        actions={
          <>
            <Button variant="outline" size="sm" onClick={() => void refetch()} disabled={isFetching}>
              <RefreshCw className={isFetching ? 'animate-spin' : ''} />
              刷新
            </Button>
            <Button
              size="sm"
              onClick={() =>
                setForm({
                  username: '',
                  password: '',
                  role: 'user',
                  displayName: '',
                  email: '',
                  remark: '',
                  enabled: true,
                })
              }
            >
              <Plus />
              新增账号
            </Button>
          </>
        }
      />

      {!authEnabled && (
        <Alert variant="warning">当前服务运行在免认证模式，开启认证后账号与授权规则才会生效。</Alert>
      )}

      <Card>
        <CardContent className="p-0">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>用户名</TableHead>
                <TableHead>姓名 / 邮箱</TableHead>
                <TableHead>角色</TableHead>
                <TableHead>状态</TableHead>
                <TableHead>最近登录</TableHead>
                <TableHead className="text-right">操作</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {users.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={6} className="py-8 text-center text-sm text-muted-foreground">
                    暂无账号。
                  </TableCell>
                </TableRow>
              ) : (
                users.map(u => {
                  const rm = ROLE_META[u.role] || { label: u.role, variant: 'secondary' as const };
                  const isSelf = currentUser?.id === u.id;
                  return (
                    <TableRow key={u.id}>
                      <TableCell className="font-mono text-xs font-medium">
                        {u.username}
                        {isSelf && <Badge variant="outline" className="ml-1.5 text-[10px]">当前</Badge>}
                      </TableCell>
                      <TableCell className="text-xs">
                        <div>{u.displayName || '-'}</div>
                        <div className="text-muted-foreground">{u.email || '-'}</div>
                      </TableCell>
                      <TableCell><Badge variant={rm.variant}>{rm.label}</Badge></TableCell>
                      <TableCell>
                        <div className="flex flex-wrap items-center gap-1">
                          <Badge variant={u.enabled ? 'success' : 'secondary'}>{u.enabled ? '启用' : '停用'}</Badge>
                          {u.mustChangePassword && <Badge variant="warning">待改密</Badge>}
                        </div>
                      </TableCell>
                      <TableCell className="font-mono text-xs text-muted-foreground tabular-nums">
                        {u.lastLoginAt ? formatTimestamp(u.lastLoginAt) : '-'}
                      </TableCell>
                      <TableCell className="text-right">
                        <div className="inline-flex items-center gap-1">
                          {u.role === 'user' && (
                            <Button variant="outline" size="sm" onClick={() => void openGrants(u)}>
                              <ShieldCheck />
                              授权
                            </Button>
                          )}
                          <Button
                            variant="ghost"
                            size="icon"
                            title="重置密码"
                            onClick={() => {
                              setResetPassword('');
                              setResetMustChange(true);
                              setResetTarget(u);
                            }}
                          >
                            <KeyRound />
                          </Button>
                          <Button
                            variant="ghost"
                            size="icon"
                            title="编辑"
                            onClick={() =>
                              setForm({
                                id: u.id,
                                username: u.username,
                                password: '',
                                role: (u.role as 'admin' | 'user' | 'guest') || 'user',
                                displayName: u.displayName || '',
                                email: u.email || '',
                                remark: u.remark || '',
                                enabled: u.enabled,
                              })
                            }
                          >
                            <Edit3 />
                          </Button>
                          {!isSelf && (
                            <Button variant="ghost" size="icon" title="删除" onClick={() => setDeleting(u)}>
                              <Trash2 className="text-destructive" />
                            </Button>
                          )}
                        </div>
                      </TableCell>
                    </TableRow>
                  );
                })
              )}
            </TableBody>
          </Table>
        </CardContent>
      </Card>

      {/* Create / Edit User */}
      <Dialog open={Boolean(form)} onOpenChange={open => { if (!open) setForm(null); }}>
        <DialogContent className="max-w-lg">
          <DialogHeader><DialogTitle>{form?.id ? `编辑账号：${form.username}` : '新增账号'}</DialogTitle></DialogHeader>
          {form && (
            <DialogBody className="space-y-3">
              <div className="grid gap-3 sm:grid-cols-2">
                <div className="space-y-1.5">
                  <Label>用户名 *</Label>
                  <Input
                    disabled={Boolean(form.id)}
                    value={form.username}
                    onChange={e => setForm({ ...form, username: e.target.value })}
                  />
                </div>
                <div className="space-y-1.5">
                  <Label>角色 *</Label>
                  <NativeSelect
                    value={form.role}
                    onChange={e => setForm({ ...form, role: e.target.value as 'admin' | 'user' | 'guest' })}
                  >
                    <option value="admin">管理员（admin）</option>
                    <option value="user">普通用户（user）</option>
                    <option value="guest">只读访客（guest）</option>
                  </NativeSelect>
                </div>
              </div>
              {!form.id && (
                <div className="space-y-1.5">
                  <Label>初始密码 *</Label>
                  <Input type="password" value={form.password} onChange={e => setForm({ ...form, password: e.target.value })} />
                </div>
              )}
              <div className="grid gap-3 sm:grid-cols-2">
                <div className="space-y-1.5">
                  <Label>姓名</Label>
                  <Input value={form.displayName} onChange={e => setForm({ ...form, displayName: e.target.value })} />
                </div>
                <div className="space-y-1.5">
                  <Label>邮箱</Label>
                  <Input value={form.email} onChange={e => setForm({ ...form, email: e.target.value })} />
                </div>
              </div>
              <div className="space-y-1.5">
                <Label>备注</Label>
                <Input value={form.remark} onChange={e => setForm({ ...form, remark: e.target.value })} />
              </div>
              <label className="flex cursor-pointer items-center gap-2 text-sm">
                <Checkbox checked={form.enabled} onCheckedChange={v => setForm({ ...form, enabled: Boolean(v) })} />
                <span>启用账号</span>
              </label>
            </DialogBody>
          )}
          <DialogFooter>
            <Button variant="outline" onClick={() => setForm(null)}>取消</Button>
            <Button disabled={busy} onClick={() => void handleSaveUser()}>保存</Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {/* Reset Password */}
      <Dialog open={Boolean(resetTarget)} onOpenChange={open => { if (!open) setResetTarget(null); }}>
        <DialogContent>
          <DialogHeader><DialogTitle>重置密码：{resetTarget?.username}</DialogTitle></DialogHeader>
          <DialogBody className="space-y-3">
            <div className="space-y-1.5">
              <Label>新密码 *</Label>
              <Input type="password" value={resetPassword} onChange={e => setResetPassword(e.target.value)} />
            </div>
            <label className="flex cursor-pointer items-center gap-2 text-sm">
              <Checkbox
                checked={resetMustChange}
                onCheckedChange={v => setResetMustChange(Boolean(v))}
              />
              <span>要求该用户下次登录时修改密码</span>
            </label>
          </DialogBody>
          <DialogFooter>
            <Button variant="outline" onClick={() => setResetTarget(null)}>取消</Button>
            <Button disabled={busy || !resetPassword} onClick={() => void handleResetPwd()}>确认重置</Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {/* Source OPERATE Grants */}
      <Dialog open={Boolean(grantTarget)} onOpenChange={open => { if (!open) setGrantTarget(null); }}>
        <DialogContent className="max-w-lg">
          <DialogHeader><DialogTitle>采集源授权：{grantTarget?.username}</DialogTitle></DialogHeader>
          <DialogBody className="space-y-2.5">
            <p className="text-xs text-muted-foreground">勾选该用户拥有 OPERATE 权限（编辑、执行、补数、日志）的采集源。</p>
            <div className="flex flex-wrap items-center gap-2">
              <div className="relative flex-1 min-w-[180px]">
                <Search className="pointer-events-none absolute left-2.5 top-2 size-3.5 text-muted-foreground" />
                <Input
                  className="h-8 pl-8 text-xs"
                  placeholder="搜索采集源名称 / 插件…"
                  value={grantQuery}
                  onChange={e => setGrantQuery(e.target.value)}
                />
              </div>
              <Button
                type="button"
                variant="outline"
                size="sm"
                className="h-8 text-xs"
                onClick={() => {
                  const merged = new Set(grantSourceIds);
                  filteredGrantSources.forEach(s => merged.add(s.id));
                  setGrantSourceIds(Array.from(merged));
                }}
              >
                全选当前
              </Button>
              <Button
                type="button"
                variant="ghost"
                size="sm"
                className="h-8 text-xs"
                onClick={() => setGrantSourceIds([])}
              >
                清空 ({grantSourceIds.length})
              </Button>
            </div>
            <div className="max-h-72 space-y-2 overflow-auto rounded-md border border-border p-3">
              {filteredGrantSources.length === 0 ? (
                <div className="text-xs text-muted-foreground">
                  {readerSources.length === 0 ? '暂无采集源' : '没有匹配的采集源'}
                </div>
              ) : (
                filteredGrantSources.map(s => {
                  const checked = grantSourceIds.includes(s.id);
                  return (
                    <label key={s.id} className="flex cursor-pointer items-center gap-2 text-xs">
                      <Checkbox
                        checked={checked}
                        onCheckedChange={v =>
                          setGrantSourceIds(prev => (v ? [...prev, s.id] : prev.filter(id => id !== s.id)))
                        }
                      />
                      <span className="font-medium">{s.name}</span>
                      <span className="font-mono text-muted-foreground">{s.plugin}</span>
                    </label>
                  );
                })
              )}
            </div>
          </DialogBody>
          <DialogFooter>
            <Button variant="outline" onClick={() => setGrantTarget(null)}>取消</Button>
            <Button disabled={busy} onClick={() => void handleSaveGrants()}>保存授权</Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <ConfirmDialog
        open={Boolean(deleting)}
        onOpenChange={open => { if (!open) setDeleting(null); }}
        title="删除账号"
        description={`确定删除账号「${deleting?.username}」吗？`}
        confirmText="确认删除"
        destructive
        onConfirm={async () => {
          if (!deleting) return;
          try {
            await userService.remove(deleting.id);
            toast.success('账号已删除');
            setDeleting(null);
            void qc.invalidateQueries({ queryKey: ['users'] });
          } catch (err) {
            toast.error(err instanceof Error ? err.message : '删除失败');
          }
        }}
      />
    </div>
  );
}
