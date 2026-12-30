import * as React from 'react';
import { cn } from '@/lib/utils';

export function Alert({
  variant = 'info',
  className,
  ...props
}: React.HTMLAttributes<HTMLDivElement> & {
  variant?: 'info' | 'success' | 'warning' | 'destructive';
}) {
  const styles = {
    info: 'border-info/25 bg-info/8 text-foreground',
    success: 'border-success/25 bg-success/8 text-foreground',
    warning: 'border-warning/30 bg-warning/10 text-foreground',
    destructive: 'border-destructive/30 bg-destructive/10 text-destructive',
  }[variant];
  return (
    <div
      role="alert"
      className={cn('rounded-md border px-3.5 py-2.5 text-sm leading-relaxed', styles, className)}
      {...props}
    />
  );
}
