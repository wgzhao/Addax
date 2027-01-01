import { useMemo, useState, type ReactNode } from 'react';
import { Link } from 'react-router-dom';
import { Check, Copy } from 'lucide-react';
import { toast } from 'sonner';
import { chapterMap } from '@/help/manual';
import { createHeadingSlugger } from '@/help/slug';

export interface ManualLinkTarget {
  slug: string;
  hash?: string;
}

interface MarkdownViewProps {
  content: string;
  currentSlug: string;
  onNavigate: (target: ManualLinkTarget) => void;
}

function normalizeManualPath(currentSlug: string, relativePath: string): string {
  const parts = currentSlug.split('/').slice(0, -1);
  for (const part of relativePath.split('/')) {
    if (!part || part === '.') continue;
    if (part === '..') {
      parts.pop();
      continue;
    }
    parts.push(part);
  }
  return parts.join('/');
}

function resolveHref(
  rawHref: string,
  currentSlug: string
): { kind: 'manual'; slug: string; hash?: string } | { kind: 'anchor'; hash: string } | { kind: 'external'; href: string } | { kind: 'internal-route'; href: string } | { kind: 'text' } {
  const href = rawHref.trim();
  if (!href) return { kind: 'text' };
  if (href.startsWith('#')) {
    return { kind: 'anchor', hash: decodeURIComponent(href.slice(1)) };
  }
  if (/^(https?:|mailto:)/i.test(href)) {
    return { kind: 'external', href };
  }
  if (href.startsWith('/') && !href.startsWith('//')) {
    return { kind: 'internal-route', href };
  }

  const [rawPath, rawHash = ''] = href.split('#');
  if (rawPath && rawPath.endsWith('.md')) {
    const slug = normalizeManualPath(currentSlug, decodeURIComponent(rawPath)).replace(/\.md$/, '');
    if (chapterMap.has(slug)) {
      return {
        kind: 'manual',
        slug,
        hash: rawHash ? decodeURIComponent(rawHash) : undefined,
      };
    }
  }
  return { kind: 'text' };
}

function plainTextFromInline(text: string): string {
  return text
    .replace(/\[([^\]]+)\]\([^)]+\)/g, '$1')
    .replace(/`([^`]+)`/g, '$1')
    .replace(/\*\*([^*]+)\*\*/g, '$1')
    .replace(/\*([^*]+)\*/g, '$1')
    .trim();
}

function renderInline(
  text: string,
  currentSlug: string,
  onNavigate: (target: ManualLinkTarget) => void,
  keyPrefix: string
): ReactNode[] {
  const nodes: ReactNode[] = [];
  let i = 0;
  let tokenIdx = 0;
  let buf = '';

  const flush = () => {
    if (buf) {
      nodes.push(buf);
      buf = '';
    }
  };

  while (i < text.length) {
    // Inline code: `...`
    if (text[i] === '`') {
      const end = text.indexOf('`', i + 1);
      if (end !== -1) {
        flush();
        nodes.push(
          <code
            key={`${keyPrefix}-c-${tokenIdx++}`}
            className="rounded bg-primary/10 px-1.5 py-0.5 font-mono text-[0.88em] text-primary"
          >
            {text.slice(i + 1, end)}
          </code>
        );
        i = end + 1;
        continue;
      }
    }

    // Link: [label](href)
    if (text[i] === '[') {
      const closeBracket = text.indexOf(']', i + 1);
      if (closeBracket !== -1 && text[closeBracket + 1] === '(') {
        const closeParen = text.indexOf(')', closeBracket + 2);
        if (closeParen !== -1) {
          flush();
          const label = text.slice(i + 1, closeBracket);
          const rawHref = text.slice(closeBracket + 2, closeParen);
          const resolved = resolveHref(rawHref, currentSlug);
          const k = `${keyPrefix}-a-${tokenIdx++}`;
          const children = renderInline(label, currentSlug, onNavigate, k);

          if (resolved.kind === 'manual') {
            nodes.push(
              <a
                key={k}
                href={`/help?chapter=${encodeURIComponent(resolved.slug)}${resolved.hash ? `#${encodeURIComponent(resolved.hash)}` : ''}`}
                className="font-medium text-primary underline-offset-4 hover:underline"
                onClick={e => {
                  e.preventDefault();
                  onNavigate({ slug: resolved.slug, hash: resolved.hash });
                }}
              >
                {children}
              </a>
            );
          } else if (resolved.kind === 'anchor') {
            nodes.push(
              <a
                key={k}
                href={`#${encodeURIComponent(resolved.hash)}`}
                className="font-medium text-primary underline-offset-4 hover:underline"
                onClick={e => {
                  e.preventDefault();
                  onNavigate({ slug: currentSlug, hash: resolved.hash });
                }}
              >
                {children}
              </a>
            );
          } else if (resolved.kind === 'internal-route') {
            nodes.push(
              <Link
                key={k}
                to={resolved.href}
                className="font-medium text-primary underline-offset-4 hover:underline"
              >
                {children}
              </Link>
            );
          } else if (resolved.kind === 'external') {
            nodes.push(
              <a
                key={k}
                href={resolved.href}
                target="_blank"
                rel="noopener noreferrer"
                className="font-medium text-primary underline-offset-4 hover:underline"
              >
                {children}
              </a>
            );
          } else {
            nodes.push(<span key={k}>{children}</span>);
          }
          i = closeParen + 1;
          continue;
        }
      }
    }

    // Bold: **...**
    if (text[i] === '*' && text[i + 1] === '*') {
      const end = text.indexOf('**', i + 2);
      if (end !== -1) {
        flush();
        const k = `${keyPrefix}-b-${tokenIdx++}`;
        nodes.push(
          <strong key={k} className="font-semibold text-foreground">
            {renderInline(text.slice(i + 2, end), currentSlug, onNavigate, k)}
          </strong>
        );
        i = end + 2;
        continue;
      }
    }

    // Italic: *...*
    if (text[i] === '*' && text[i + 1] !== ' ' && text[i + 1] !== undefined) {
      const end = text.indexOf('*', i + 1);
      if (end !== -1 && text[end - 1] !== ' ') {
        flush();
        const k = `${keyPrefix}-i-${tokenIdx++}`;
        nodes.push(
          <em key={k} className="italic">
            {renderInline(text.slice(i + 1, end), currentSlug, onNavigate, k)}
          </em>
        );
        i = end + 1;
        continue;
      }
    }

    buf += text[i];
    i++;
  }

  flush();
  return nodes;
}

function CodeBlock({ code, language }: { code: string; language: string }) {
  const [copied, setCopied] = useState(false);

  const handleCopy = async () => {
    try {
      await navigator.clipboard.writeText(code);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 1600);
    } catch {
      toast.error('复制失败，请手动复制');
    }
  };

  return (
    <div className="group relative my-4 overflow-hidden rounded-lg border border-border bg-muted/50">
      <div className="flex items-center justify-between border-b border-border/70 bg-muted/70 px-3 py-1.5 text-[11px] text-muted-foreground">
        <span className="font-mono uppercase tracking-wide">{language || 'text'}</span>
        <button
          type="button"
          onClick={() => void handleCopy()}
          className="inline-flex cursor-pointer items-center gap-1 rounded px-1.5 py-0.5 text-muted-foreground transition-colors hover:bg-background hover:text-foreground"
          aria-label="复制代码"
        >
          {copied ? <Check className="size-3 text-emerald-500" /> : <Copy className="size-3" />}
          {copied ? '已复制' : '复制'}
        </button>
      </div>
      <pre className="overflow-x-auto p-3.5 text-[13px] leading-relaxed">
        <code className="font-mono text-foreground">{code}</code>
      </pre>
    </div>
  );
}

function splitTableRow(line: string): string[] {
  const trimmed = line.trim().replace(/^\|/, '').replace(/\|$/, '');
  const cells: string[] = [];
  let current = '';
  for (let i = 0; i < trimmed.length; i++) {
    if (trimmed[i] === '\\' && trimmed[i + 1] === '|') {
      current += '|';
      i++;
      continue;
    }
    if (trimmed[i] === '|') {
      cells.push(current.trim());
      current = '';
      continue;
    }
    current += trimmed[i];
  }
  cells.push(current.trim());
  return cells;
}

function isTableSeparator(line: string): boolean {
  const trimmed = line.trim();
  if (!trimmed.includes('-')) return false;
  return /^\|?(\s*:?-{3,}:?\s*\|)+\s*:?-{3,}:?\s*\|?$/.test(trimmed);
}

export function MarkdownView({ content, currentSlug, onNavigate }: MarkdownViewProps) {
  const blocks = useMemo(() => {
    const lines = content.replace(/\r\n/g, '\n').split('\n');
    const slugger = createHeadingSlugger();
    const out: ReactNode[] = [];
    let i = 0;
    let blockKey = 0;

    while (i < lines.length) {
      const line = lines[i];
      const trimmed = line.trim();

      if (!trimmed) {
        i++;
        continue;
      }

      // Fenced code block
      const fenceMatch = trimmed.match(/^```([a-zA-Z0-9_-]*)/);
      if (fenceMatch) {
        const lang = fenceMatch[1] || '';
        const codeLines: string[] = [];
        i++;
        while (i < lines.length && !lines[i].trim().startsWith('```')) {
          codeLines.push(lines[i]);
          i++;
        }
        i++; // skip closing fence
        out.push(<CodeBlock key={`b-${blockKey++}`} code={codeLines.join('\n')} language={lang} />);
        continue;
      }

      // Horizontal rule
      if (/^(---|\*\*\*|___)$/.test(trimmed)) {
        out.push(<hr key={`b-${blockKey++}`} className="my-7 border-t border-border" />);
        i++;
        continue;
      }

      // Heading
      const headingMatch = trimmed.match(/^(#{1,4})\s+(.+)$/);
      if (headingMatch) {
        const depth = headingMatch[1].length;
        const rawText = headingMatch[2].trim();
        const k = `b-${blockKey++}`;
        if (depth === 1) {
          out.push(
            <h1 key={k} className="mb-4 text-2xl font-semibold tracking-tight text-foreground">
              {renderInline(rawText, currentSlug, onNavigate, k)}
            </h1>
          );
        } else if (depth === 2) {
          const id = slugger(plainTextFromInline(rawText));
          out.push(
            <h2
              key={k}
              id={id}
              className="mb-3 mt-8 scroll-mt-20 border-b border-border pb-2 text-lg font-semibold text-foreground"
            >
              {renderInline(rawText, currentSlug, onNavigate, k)}
            </h2>
          );
        } else if (depth === 3) {
          const id = slugger(plainTextFromInline(rawText));
          out.push(
            <h3 key={k} id={id} className="mb-2 mt-6 scroll-mt-20 text-base font-semibold text-foreground">
              {renderInline(rawText, currentSlug, onNavigate, k)}
            </h3>
          );
        } else {
          out.push(
            <h4 key={k} className="mb-1.5 mt-4 text-sm font-semibold text-foreground">
              {renderInline(rawText, currentSlug, onNavigate, k)}
            </h4>
          );
        }
        i++;
        continue;
      }

      // Blockquote
      if (trimmed.startsWith('>')) {
        const quoteLines: string[] = [];
        while (i < lines.length && lines[i].trim().startsWith('>')) {
          quoteLines.push(lines[i].trim().replace(/^>\s?/, ''));
          i++;
        }
        const k = `b-${blockKey++}`;
        out.push(
          <blockquote
            key={k}
            className="my-4 rounded-r-md border-l-3 border-primary bg-primary/5 px-4 py-2.5 text-sm leading-relaxed text-muted-foreground"
          >
            {quoteLines.map((ql, idx) => (
              <p key={`${k}-p-${idx}`} className={idx > 0 ? 'mt-1.5' : ''}>
                {renderInline(ql, currentSlug, onNavigate, `${k}-p-${idx}`)}
              </p>
            ))}
          </blockquote>
        );
        continue;
      }

      // GFM Table
      if (trimmed.includes('|') && i + 1 < lines.length && isTableSeparator(lines[i + 1])) {
        const header = splitTableRow(trimmed);
        i += 2;
        const rows: string[][] = [];
        while (i < lines.length && lines[i].trim().includes('|') && !lines[i].trim().startsWith('```')) {
          rows.push(splitTableRow(lines[i]));
          i++;
        }
        const k = `b-${blockKey++}`;
        out.push(
          <div key={k} className="my-4 overflow-x-auto rounded-lg border border-border">
            <table className="w-full border-collapse text-left text-[13px]">
              <thead className="bg-muted/60">
                <tr>
                  {header.map((cell, ci) => (
                    <th
                      key={`${k}-h-${ci}`}
                      className="border-b border-border px-3 py-2 font-semibold whitespace-nowrap text-foreground"
                    >
                      {renderInline(cell, currentSlug, onNavigate, `${k}-h-${ci}`)}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody className="divide-y divide-border/70">
                {rows.map((row, ri) => (
                  <tr key={`${k}-r-${ri}`} className="transition-colors hover:bg-muted/30">
                    {header.map((_, ci) => (
                      <td key={`${k}-r-${ri}-c-${ci}`} className="px-3 py-2 align-top text-muted-foreground">
                        {renderInline(row[ci] ?? '', currentSlug, onNavigate, `${k}-r-${ri}-c-${ci}`)}
                      </td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        );
        continue;
      }

      // Unordered list
      if (/^[-*+]\s+/.test(trimmed)) {
        const items: string[] = [];
        while (i < lines.length && /^[-*+]\s+/.test(lines[i].trim())) {
          items.push(lines[i].trim().replace(/^[-*+]\s+/, ''));
          i++;
        }
        const k = `b-${blockKey++}`;
        out.push(
          <ul key={k} className="my-3 list-disc space-y-1.5 pl-5 text-sm leading-relaxed text-muted-foreground">
            {items.map((item, idx) => (
              <li key={`${k}-li-${idx}`}>
                {renderInline(item, currentSlug, onNavigate, `${k}-li-${idx}`)}
              </li>
            ))}
          </ul>
        );
        continue;
      }

      // Ordered list
      if (/^\d+\.\s+/.test(trimmed)) {
        const items: string[] = [];
        while (i < lines.length && /^\d+\.\s+/.test(lines[i].trim())) {
          items.push(lines[i].trim().replace(/^\d+\.\s+/, ''));
          i++;
        }
        const k = `b-${blockKey++}`;
        out.push(
          <ol key={k} className="my-3 list-decimal space-y-1.5 pl-5 text-sm leading-relaxed text-muted-foreground">
            {items.map((item, idx) => (
              <li key={`${k}-li-${idx}`}>
                {renderInline(item, currentSlug, onNavigate, `${k}-li-${idx}`)}
              </li>
            ))}
          </ol>
        );
        continue;
      }

      // Paragraph
      const paraLines: string[] = [];
      while (i < lines.length) {
        const cur = lines[i].trim();
        if (
          !cur ||
          cur.startsWith('```') ||
          cur.startsWith('#') ||
          cur.startsWith('>') ||
          /^(---|\*\*\*|___)$/.test(cur) ||
          /^[-*+]\s+/.test(cur) ||
          /^\d+\.\s+/.test(cur) ||
          (cur.includes('|') && i + 1 < lines.length && isTableSeparator(lines[i + 1]))
        ) {
          break;
        }
        paraLines.push(cur);
        i++;
      }
      const k = `b-${blockKey++}`;
      out.push(
        <p key={k} className="my-3 text-sm leading-7 text-muted-foreground">
          {renderInline(paraLines.join(' '), currentSlug, onNavigate, k)}
        </p>
      );
    }

    return out;
  }, [content, currentSlug, onNavigate]);

  return <div className="space-y-0.5">{blocks}</div>;
}
