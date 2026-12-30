import { useNavigate } from 'react-router-dom';
import { Button } from '@/components/ui/button';

function StatePage({ code, title, desc }: { code: string; title: string; desc: string }) {
  const navigate = useNavigate();
  return (
    <div className="flex min-h-[60vh] flex-col items-center justify-center text-center">
      <div className="font-mono text-7xl font-bold text-primary/25">{code}</div>
      <h1 className="mt-3 text-xl font-semibold">{title}</h1>
      <p className="mt-2 max-w-md text-sm text-muted-foreground">{desc}</p>
      <div className="mt-6 flex gap-2">
        <Button onClick={() => navigate('/')}>返回首页</Button>
        <Button variant="outline" onClick={() => navigate(-1)}>返回上一页</Button>
      </div>
    </div>
  );
}

export function ForbiddenPage() {
  return <StatePage code="403" title="无权访问" desc="当前账号没有访问该页面的权限。如需开通，请联系系统管理员。" />;
}

export function NotFoundPage() {
  return <StatePage code="404" title="页面不存在" desc="你访问的页面可能已被移动、删除，或者地址有误。" />;
}
