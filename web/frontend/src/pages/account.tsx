import { useEffect, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { toast } from 'sonner';
import { PageHeader } from '@/components/common/page-header';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { Textarea } from '@/components/ui/textarea';
import { useAuth } from '@/hooks/use-auth';
import { useTheme, type ThemePreference } from '@/hooks/use-theme';
import { formatTimestamp, roleLabel } from '@/lib/format';
import { authService } from '@/services';

export function AccountPage() {
  const { user, operateSources, isAdmin, isGuest, applyProfile, completePasswordRotation, logout } = useAuth();
  const { preference, setPreference } = useTheme();
  const navigate = useNavigate();

  const [displayName, setDisplayName] = useState(user?.displayName || '');
  const [email, setEmail] = useState(user?.email || '');
  const [remark, setRemark] = useState(user?.remark || '');
  const [savingProfile, setSavingProfile] = useState(false);

  const [oldPassword, setOldPassword] = useState('');
  const [newPassword, setNewPassword] = useState('');
  const [confirmPassword, setConfirmPassword] = useState('');
  const [changingPwd, setChangingPwd] = useState(false);

  useEffect(() => {
    setDisplayName(user?.displayName || '');
    setEmail(user?.email || '');
    setRemark(user?.remark || '');
  }, [user]);

  const handleSaveProfile = async (e: React.FormEvent) => {
    e.preventDefault();
    setSavingProfile(true);
    try {
      const updated = await authService.updateProfile({
        displayName: displayName.trim(),
        email: email.trim(),
        remark: remark.trim(),
      });
      applyProfile(updated);
      toast.success('账号资料已保存');
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '保存失败');
    } finally {
      setSavingProfile(false);
    }
  };

  const handleChangePassword = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!oldPassword || !newPassword) {
      toast.warning('请填写当前密码和新密码');
      return;
    }
    if (newPassword.length < 6) {
      toast.warning('新密码至少需要 6 位');
      return;
    }
    if (newPassword !== confirmPassword) {
      toast.warning('两次输入的新密码不一致');
      return;
    }
    setChangingPwd(true);
    try {
      const res = await authService.changePassword(oldPassword, newPassword);
      setOldPassword('');
      setNewPassword('');
      setConfirmPassword('');
      if (res.token) {
        completePasswordRotation(res.token, res.user, Boolean(res.mustChangePassword));
        toast.success('密码修改成功，其他已登录会话已失效');
      } else {
        toast.success('密码修改成功，请重新登录');
        await logout();
        navigate('/login', { replace: true });
      }
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '修改密码失败');
    } finally {
      setChangingPwd(false);
    }
  };

  return (
    <div className="space-y-5">
      <PageHeader title="我的账号" subtitle="查看账号资料与源级授权，维护登录密码与界面外观。" />

      <div className="grid grid-cols-1 gap-5 lg:grid-cols-12">
        <div className="space-y-5 lg:col-span-7">
          <Card>
            <CardHeader className="flex-row items-center justify-between border-b border-border py-3.5">
              <div>
                <CardTitle className="text-sm">基本资料</CardTitle>
                <p className="mt-0.5 text-xs text-muted-foreground font-mono">
                  @{user?.username} · {user?.id}
                </p>
              </div>
              <Badge>{roleLabel(user?.role)}</Badge>
            </CardHeader>
            <CardContent>
              <form onSubmit={e => void handleSaveProfile(e)} className="space-y-4">
                <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                  <div className="space-y-1.5">
                    <Label>姓名</Label>
                    <Input value={displayName} onChange={e => setDisplayName(e.target.value)} />
                  </div>
                  <div className="space-y-1.5">
                    <Label>邮箱</Label>
                    <Input type="email" value={email} onChange={e => setEmail(e.target.value)} />
                  </div>
                </div>
                <div className="space-y-1.5">
                  <Label>备注</Label>
                  <Textarea rows={2} value={remark} onChange={e => setRemark(e.target.value)} />
                </div>
                <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-muted-foreground">
                  <span>上次登录：{formatTimestamp(user?.lastLoginAt)}</span>
                  <Button type="submit" size="sm" disabled={savingProfile}>
                    {savingProfile ? '保存中…' : '保存资料'}
                  </Button>
                </div>
              </form>
            </CardContent>
          </Card>

          <Card>
            <CardHeader className="border-b border-border py-3.5">
              <CardTitle className="text-sm">采集源授权</CardTitle>
            </CardHeader>
            <CardContent className="text-sm text-muted-foreground">
              {isAdmin ? (
                '管理员账号可操作全部采集源，无需单独授权。'
              ) : isGuest ? (
                '访客账号只读：可查看配置和元数据，无写权限。'
              ) : operateSources.length === 0 ? (
                '尚未分配任何采集源的 OPERATE 权限。'
              ) : (
                <div className="flex flex-wrap gap-2">
                  {operateSources.map(id => (
                    <Badge key={id} variant="outline" className="font-mono">
                      {id} · OPERATE
                    </Badge>
                  ))}
                </div>
              )}
            </CardContent>
          </Card>
        </div>

        <div className="space-y-5 lg:col-span-5">
          <Card>
            <CardHeader className="border-b border-border py-3.5">
              <CardTitle className="text-sm">修改密码</CardTitle>
            </CardHeader>
            <CardContent>
              <form onSubmit={e => void handleChangePassword(e)} className="space-y-3">
                <div className="space-y-1.5">
                  <Label>当前密码</Label>
                  <Input type="password" value={oldPassword} onChange={e => setOldPassword(e.target.value)} />
                </div>
                <div className="space-y-1.5">
                  <Label>新密码（至少 6 位）</Label>
                  <Input type="password" value={newPassword} onChange={e => setNewPassword(e.target.value)} />
                </div>
                <div className="space-y-1.5">
                  <Label>确认新密码</Label>
                  <Input type="password" value={confirmPassword} onChange={e => setConfirmPassword(e.target.value)} />
                </div>
                <Button type="submit" size="sm" disabled={changingPwd}>
                  {changingPwd ? '提交中…' : '更新密码'}
                </Button>
              </form>
            </CardContent>
          </Card>

          <Card>
            <CardHeader className="border-b border-border py-3.5">
              <CardTitle className="text-sm">外观偏好</CardTitle>
            </CardHeader>
            <CardContent className="flex flex-wrap gap-2">
              {([
                { value: 'light', label: '浅色' },
                { value: 'dark', label: '深色' },
                { value: 'system', label: '跟随系统' },
              ] as Array<{ value: ThemePreference; label: string }>).map(opt => (
                <Button
                  key={opt.value}
                  size="sm"
                  variant={preference === opt.value ? 'default' : 'outline'}
                  onClick={() => setPreference(opt.value)}
                >
                  {opt.label}
                </Button>
              ))}
            </CardContent>
          </Card>
        </div>
      </div>
    </div>
  );
}
