import { useState } from 'react';
import { useNavigate, useSearchParams } from 'react-router-dom';
import { Eye, EyeOff, Loader2, LogOut, ShieldAlert } from 'lucide-react';
import { toast } from 'sonner';
import { Alert } from '@/components/ui/alert';
import { Button } from '@/components/ui/button';
import { Card, CardContent } from '@/components/ui/card';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { useAuth } from '@/hooks/use-auth';
import { resolveSafeRedirect } from '@/lib/format';
import { authService } from '@/services';

export function ForceChangePasswordPage() {
  const { user, completePasswordRotation, logout } = useAuth();
  const navigate = useNavigate();
  const [searchParams] = useSearchParams();

  const [currentPassword, setCurrentPassword] = useState('');
  const [newPassword, setNewPassword] = useState('');
  const [confirmPassword, setConfirmPassword] = useState('');
  const [showCurrent, setShowCurrent] = useState(false);
  const [showNew, setShowNew] = useState(false);
  const [showConfirm, setShowConfirm] = useState(false);
  const [submitting, setSubmitting] = useState(false);

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (submitting) return;
    if (!currentPassword || !newPassword || !confirmPassword) {
      toast.warning('请填写完整的密码信息');
      return;
    }
    if (newPassword.length < 6) {
      toast.warning('新密码长度至少为 6 位');
      return;
    }
    if (newPassword === currentPassword) {
      toast.warning('新密码不能与当前密码相同');
      return;
    }
    if (newPassword !== confirmPassword) {
      toast.warning('两次输入的新密码不一致');
      return;
    }

    setSubmitting(true);
    try {
      const res = await authService.changePassword(currentPassword, newPassword);
      if (res.token) {
        completePasswordRotation(res.token, res.user, Boolean(res.mustChangePassword));
        toast.success('密码修改成功，正在进入系统');
        navigate(resolveSafeRedirect(searchParams.get('redirect')), { replace: true });
      } else {
        await logout();
        toast.success('密码修改成功，请使用新密码重新登录');
        navigate('/login', { replace: true });
      }
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '修改密码失败');
    } finally {
      setSubmitting(false);
    }
  };

  const handleLogout = async () => {
    await logout();
    navigate('/login', { replace: true });
  };

  return (
    <div className="flex min-h-screen items-center justify-center bg-background p-6">
      <Card className="w-full max-w-md">
        <CardContent className="space-y-5 p-7">
          <div className="flex items-center gap-2.5">
            <img src="/brand-mark.svg" alt="" className="size-9 rounded-lg" />
            <div className="leading-tight">
              <div className="text-base font-semibold">Addax Admin</div>
              <div className="text-xs text-muted-foreground">离线数据采集控制台</div>
            </div>
          </div>

          <div className="space-y-1.5">
            <div className="flex items-center gap-2 text-lg font-semibold">
              <ShieldAlert className="size-5 text-amber-500" />
              <h1>修改初始密码</h1>
            </div>
            <p className="text-sm leading-relaxed text-muted-foreground">
              当前账号 <strong className="font-mono text-foreground">{user?.username || '当前用户'}</strong>{' '}
              需要完成密码修改后才能继续访问系统。
            </p>
          </div>

          <Alert variant="warning">
            检测到当前账号仍在使用默认初始密码或被管理员要求重置密码。请先设置新的登录密码（至少 6
            位，且不能与当前密码或系统默认密码相同）。
          </Alert>

          <form onSubmit={e => void handleSubmit(e)} className="space-y-4">
            <div className="space-y-1.5">
              <Label htmlFor="force-current-password">当前密码</Label>
              <div className="relative">
                <Input
                  id="force-current-password"
                  type={showCurrent ? 'text' : 'password'}
                  autoComplete="current-password"
                  value={currentPassword}
                  onChange={e => setCurrentPassword(e.target.value)}
                  disabled={submitting}
                  className="pr-9"
                />
                <button
                  type="button"
                  aria-label={showCurrent ? '隐藏当前密码' : '显示当前密码'}
                  className="absolute right-2.5 top-1/2 -translate-y-1/2 cursor-pointer text-muted-foreground hover:text-foreground"
                  onClick={() => setShowCurrent(v => !v)}
                >
                  {showCurrent ? <EyeOff className="size-4" /> : <Eye className="size-4" />}
                </button>
              </div>
            </div>

            <div className="space-y-1.5">
              <Label htmlFor="force-new-password">新密码</Label>
              <div className="relative">
                <Input
                  id="force-new-password"
                  type={showNew ? 'text' : 'password'}
                  autoComplete="new-password"
                  value={newPassword}
                  onChange={e => setNewPassword(e.target.value)}
                  disabled={submitting}
                  className="pr-9"
                />
                <button
                  type="button"
                  aria-label={showNew ? '隐藏新密码' : '显示新密码'}
                  className="absolute right-2.5 top-1/2 -translate-y-1/2 cursor-pointer text-muted-foreground hover:text-foreground"
                  onClick={() => setShowNew(v => !v)}
                >
                  {showNew ? <EyeOff className="size-4" /> : <Eye className="size-4" />}
                </button>
              </div>
            </div>

            <div className="space-y-1.5">
              <Label htmlFor="force-confirm-password">确认新密码</Label>
              <div className="relative">
                <Input
                  id="force-confirm-password"
                  type={showConfirm ? 'text' : 'password'}
                  autoComplete="new-password"
                  value={confirmPassword}
                  onChange={e => setConfirmPassword(e.target.value)}
                  disabled={submitting}
                  className="pr-9"
                />
                <button
                  type="button"
                  aria-label={showConfirm ? '隐藏确认密码' : '显示确认密码'}
                  className="absolute right-2.5 top-1/2 -translate-y-1/2 cursor-pointer text-muted-foreground hover:text-foreground"
                  onClick={() => setShowConfirm(v => !v)}
                >
                  {showConfirm ? <EyeOff className="size-4" /> : <Eye className="size-4" />}
                </button>
              </div>
            </div>

            <Button type="submit" className="w-full" disabled={submitting}>
              {submitting && <Loader2 className="animate-spin" />}
              确认修改并进入系统
            </Button>

            <Button
              type="button"
              variant="ghost"
              className="w-full text-muted-foreground"
              disabled={submitting}
              onClick={() => void handleLogout()}
            >
              <LogOut className="size-4" />
              退出登录
            </Button>
          </form>
        </CardContent>
      </Card>
    </div>
  );
}
