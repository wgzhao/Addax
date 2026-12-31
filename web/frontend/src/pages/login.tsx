import { useState } from 'react';
import { useNavigate, useSearchParams } from 'react-router-dom';
import { Database, Eye, EyeOff, Loader2, ShieldCheck, Terminal } from 'lucide-react';
import { toast } from 'sonner';
import { Alert } from '@/components/ui/alert';
import { Button } from '@/components/ui/button';
import { Card, CardContent } from '@/components/ui/card';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { useAuth } from '@/hooks/use-auth';
import { resolveSafeRedirect } from '@/lib/format';
import { authService } from '@/services';

export function LoginPage() {
  const { applyLogin, probeError } = useAuth();
  const navigate = useNavigate();
  const [searchParams] = useSearchParams();

  const [username, setUsername] = useState('');
  const [password, setPassword] = useState('');
  const [showPassword, setShowPassword] = useState(false);
  const [loading, setLoading] = useState(false);

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!username.trim() || !password) {
      toast.warning('请输入用户名和密码');
      return;
    }
    setLoading(true);
    try {
      const res = await authService.login(username.trim(), password);
      const mustChange = Boolean(res.mustChangePassword ?? res.user?.mustChangePassword);
      applyLogin(res.token, res.user, res.operateSources || [], mustChange);
      const target = resolveSafeRedirect(searchParams.get('redirect'));
      if (mustChange) {
        const qs = target !== '/' ? `?redirect=${encodeURIComponent(target)}` : '';
        navigate(`/force-change-password${qs}`, { replace: true });
      } else {
        navigate(target, { replace: true });
      }
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '登录失败');
    } finally {
      setLoading(false);
    }
  };

  return (
    <div className="grid min-h-screen grid-cols-1 bg-background lg:grid-cols-2">
      <section className="hidden flex-col justify-center gap-8 border-r border-border bg-card px-14 lg:flex">
        <div className="flex items-center gap-3">
          <img src="/brand-mark.svg" alt="" className="size-10 rounded-lg" />
          <div>
            <div className="text-lg font-semibold">Addax Admin</div>
            <div className="text-xs text-muted-foreground">离线数据采集控制台</div>
          </div>
        </div>
        <div className="max-w-md space-y-3">
          <h1 className="text-3xl font-semibold tracking-tight">离线数据采集，统一调度与治理</h1>
          <p className="text-sm leading-relaxed text-muted-foreground">
            统一管理数据源、采集契约、补数任务、实时日志与告警审计。
          </p>
        </div>
        <ul className="space-y-3 text-sm text-muted-foreground">
          <li className="flex items-center gap-2.5">
            <Database className="size-4 text-primary" />
            多源采集 · 关系型数据库、MongoDB、Elasticsearch、HDFS
          </li>
          <li className="flex items-center gap-2.5">
            <Terminal className="size-4 text-primary" />
            实时观测 · 执行日志流与节点状态监控
          </li>
          <li className="flex items-center gap-2.5">
            <ShieldCheck className="size-4 text-primary" />
            权限与审计 · 角色控制与源级操作授权
          </li>
        </ul>
      </section>

      <section className="flex items-center justify-center p-6">
        <Card className="w-full max-w-md">
          <CardContent className="space-y-5 p-7">
            <div>
              <h2 className="text-xl font-semibold">登录</h2>
              <p className="mt-1 text-sm text-muted-foreground">使用系统账号登录以继续</p>
            </div>

            {probeError && <Alert variant="warning">{probeError}</Alert>}

            <form onSubmit={e => void handleSubmit(e)} className="space-y-4">
              <div className="space-y-1.5">
                <Label htmlFor="login-username">用户名</Label>
                <Input
                  id="login-username"
                  autoComplete="username"
                  value={username}
                  onChange={e => setUsername(e.target.value)}
                  disabled={loading}
                />
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="login-password">密码</Label>
                <div className="relative">
                  <Input
                    id="login-password"
                    type={showPassword ? 'text' : 'password'}
                    autoComplete="current-password"
                    value={password}
                    onChange={e => setPassword(e.target.value)}
                    disabled={loading}
                    className="pr-9"
                  />
                  <button
                    type="button"
                    aria-label={showPassword ? '隐藏密码' : '显示密码'}
                    className="absolute right-2.5 top-1/2 -translate-y-1/2 cursor-pointer text-muted-foreground hover:text-foreground"
                    onClick={() => setShowPassword(v => !v)}
                  >
                    {showPassword ? <EyeOff className="size-4" /> : <Eye className="size-4" />}
                  </button>
                </div>
              </div>
              <Button type="submit" className="w-full" disabled={loading}>
                {loading && <Loader2 className="animate-spin" />}
                登录
              </Button>
            </form>
          </CardContent>
        </Card>
      </section>
    </div>
  );
}
