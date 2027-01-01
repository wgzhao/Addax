import { useCallback, useEffect, useMemo, useState } from 'react';
import { useLocation, useNavigate, useSearchParams } from 'react-router-dom';
import { BookOpen, ChevronLeft, ChevronRight, ExternalLink, Search, X } from 'lucide-react';
import { PageHeader } from '@/components/common/page-header';
import { MarkdownView, type ManualLinkTarget } from '@/components/help/markdown-view';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card } from '@/components/ui/card';
import { Input } from '@/components/ui/input';
import { NativeSelect } from '@/components/ui/native-select';
import {
  chapterMap,
  chapters,
  defaultChapterSlug,
  manualGroups,
  searchManual,
} from '@/help/manual';
import { cn } from '@/lib/utils';

const DOCS_EXTERNAL_URL = 'https://github.com/wgzhao/Addax';

export function HelpPage() {
  const [searchParams] = useSearchParams();
  const location = useLocation();
  const navigate = useNavigate();
  const [query, setQuery] = useState('');

  const rawChapter = searchParams.get('chapter') || '';
  const currentSlug = chapterMap.has(rawChapter) ? rawChapter : defaultChapterSlug;
  const currentChapter = chapterMap.get(currentSlug);
  const currentIndex = useMemo(
    () => chapters.findIndex(c => c.slug === currentSlug),
    [currentSlug]
  );
  const prevChapter = currentIndex > 0 ? chapters[currentIndex - 1] : undefined;
  const nextChapter =
    currentIndex >= 0 && currentIndex < chapters.length - 1 ? chapters[currentIndex + 1] : undefined;

  const searchResults = useMemo(() => searchManual(query), [query]);

  const scrollToHeading = useCallback((id: string) => {
    window.requestAnimationFrame(() => {
      document.getElementById(id)?.scrollIntoView({ behavior: 'smooth', block: 'start' });
    });
  }, []);

  const navigateTo = useCallback(
    (target: ManualLinkTarget) => {
      const hash = target.hash ? `#${encodeURIComponent(target.hash)}` : '';
      const url = `/help?chapter=${encodeURIComponent(target.slug)}${hash}`;
      if (target.slug === currentSlug && !target.hash) {
        window.scrollTo({ top: 0, behavior: 'auto' });
        return;
      }
      if (target.slug === currentSlug && target.hash) {
        navigate(url, { replace: true });
        scrollToHeading(target.hash);
        return;
      }
      navigate(url);
    },
    [currentSlug, navigate, scrollToHeading]
  );

  useEffect(() => {
    if (!rawChapter || !chapterMap.has(rawChapter)) {
      if (defaultChapterSlug) {
        navigate(`/help?chapter=${encodeURIComponent(defaultChapterSlug)}${location.hash}`, {
          replace: true,
        });
      }
    }
  }, [rawChapter, location.hash, navigate]);

  useEffect(() => {
    if (location.hash) {
      scrollToHeading(decodeURIComponent(location.hash.slice(1)));
    } else {
      window.scrollTo({ top: 0, behavior: 'auto' });
    }
  }, [currentSlug, location.hash, scrollToHeading]);

  useEffect(() => {
    const prev = document.title;
    document.title = currentChapter
      ? `${currentChapter.title} - 帮助中心`
      : '帮助中心 - Addax Admin';
    return () => {
      document.title = prev;
    };
  }, [currentChapter]);

  return (
    <div>
      <PageHeader
        title="帮助中心"
        subtitle="适配当前 Go Addax Engine 与 Addax Server 控制台的使用与运维手册。"
        actions={
          <>
            <Button variant="ghost" size="sm" asChild>
              <a href={DOCS_EXTERNAL_URL} target="_blank" rel="noopener noreferrer">
                项目仓库与文档
                <ExternalLink className="size-3.5" />
              </a>
            </Button>
            <Badge variant="outline" className="tabular-nums">
              v{import.meta.env.VITE_APP_VERSION || 'dev'}
            </Badge>
          </>
        }
      />

      <Card className="grid min-h-[68vh] grid-cols-1 overflow-hidden p-0 lg:grid-cols-[248px_minmax(0,1fr)] xl:grid-cols-[248px_minmax(0,1fr)_212px]">
        {/* Left navigation & search */}
        <aside className="hidden border-r border-border bg-muted/20 lg:block">
          <div className="sticky top-14 flex max-h-[calc(100vh-88px)] flex-col overflow-y-auto p-3">
            <div className="relative mb-3">
              <Search className="pointer-events-none absolute left-2.5 top-1/2 size-3.5 -translate-y-1/2 text-muted-foreground" />
              <Input
                value={query}
                onChange={e => setQuery(e.target.value)}
                placeholder="搜索章节或关键词…"
                className="h-8 pl-8 pr-7 text-xs"
                aria-label="搜索帮助文档"
              />
              {query && (
                <button
                  type="button"
                  onClick={() => setQuery('')}
                  aria-label="清空搜索"
                  className="absolute right-2 top-1/2 -translate-y-1/2 cursor-pointer text-muted-foreground hover:text-foreground"
                >
                  <X className="size-3.5" />
                </button>
              )}
            </div>

            {query.trim() ? (
              <div className="space-y-1">
                <div className="px-2 pb-1 text-[11px] font-medium text-muted-foreground">
                  搜索结果 ({searchResults.length})
                </div>
                {searchResults.length === 0 ? (
                  <p className="px-2 py-4 text-xs text-muted-foreground">未找到匹配的章节或标题。</p>
                ) : (
                  searchResults.map((res, idx) => (
                    <button
                      key={`${res.slug}-${res.hash || idx}`}
                      type="button"
                      onClick={() => navigateTo({ slug: res.slug, hash: res.hash })}
                      className="w-full cursor-pointer rounded-md px-2 py-1.5 text-left transition-colors hover:bg-accent"
                    >
                      <div className="flex items-center gap-1.5 text-xs font-medium text-foreground">
                        <Badge variant="outline" className="px-1 py-0 text-[10px]">
                          {res.kind === 'chapter' ? '章' : '节'}
                        </Badge>
                        <span className="truncate">{res.title}</span>
                      </div>
                      {res.context && (
                        <div className="mt-0.5 truncate text-[11px] text-muted-foreground">
                          {res.context}
                        </div>
                      )}
                    </button>
                  ))
                )}
              </div>
            ) : (
              <nav className="space-y-4" aria-label="手册章节导航">
                {manualGroups.map(group => (
                  <div key={group.key}>
                    <div className="mb-1.5 px-2 text-[11px] font-semibold tracking-wide text-muted-foreground">
                      {group.label}
                    </div>
                    <ul className="space-y-0.5">
                      {group.chapters.map(chapter => {
                        const active = chapter.slug === currentSlug;
                        return (
                          <li key={chapter.slug}>
                            <button
                              type="button"
                              onClick={() => navigateTo({ slug: chapter.slug })}
                              className={cn(
                                'flex w-full cursor-pointer items-center gap-2 rounded-md px-2 py-1.5 text-left text-[13px] transition-colors',
                                active
                                  ? 'bg-primary/10 font-medium text-primary'
                                  : 'text-muted-foreground hover:bg-accent hover:text-foreground'
                              )}
                            >
                              <BookOpen className="size-3.5 shrink-0 opacity-70" />
                              <span className="truncate">{chapter.title}</span>
                            </button>
                          </li>
                        );
                      })}
                    </ul>
                  </div>
                ))}
              </nav>
            )}
          </div>
        </aside>

        {/* Main article */}
        <div className="min-w-0 px-5 py-6 sm:px-8 sm:py-7">
          <div className="mb-5 lg:hidden">
            <NativeSelect
              value={currentSlug}
              onChange={e => navigateTo({ slug: e.target.value })}
              aria-label="切换帮助章节"
            >
              {manualGroups.map(group => (
                <optgroup key={group.key} label={group.label}>
                  {group.chapters.map(ch => (
                    <option key={ch.slug} value={ch.slug}>
                      {ch.title}
                    </option>
                  ))}
                </optgroup>
              ))}
            </NativeSelect>
          </div>

          {currentChapter ? (
            <article className="mx-auto max-w-[820px]">
              <MarkdownView
                content={currentChapter.content}
                currentSlug={currentChapter.slug}
                onNavigate={navigateTo}
              />

              <div className="mt-10 flex flex-wrap items-center justify-between gap-3 border-t border-border pt-5">
                {prevChapter ? (
                  <Button
                    variant="outline"
                    size="sm"
                    onClick={() => navigateTo({ slug: prevChapter.slug })}
                    className="gap-1.5"
                  >
                    <ChevronLeft className="size-4" />
                    上一章：{prevChapter.title}
                  </Button>
                ) : (
                  <span />
                )}
                {nextChapter && (
                  <Button
                    variant="outline"
                    size="sm"
                    onClick={() => navigateTo({ slug: nextChapter.slug })}
                    className="gap-1.5"
                  >
                    下一章：{nextChapter.title}
                    <ChevronRight className="size-4" />
                  </Button>
                )}
              </div>
            </article>
          ) : (
            <p className="text-sm text-muted-foreground">没有可显示的手册章节。</p>
          )}
        </div>

        {/* Right sticky TOC rail */}
        <aside className="hidden border-l border-border bg-muted/10 xl:block">
          <div className="sticky top-14 max-h-[calc(100vh-88px)] overflow-y-auto p-4">
            <div className="mb-2 text-[11px] font-semibold tracking-wide text-muted-foreground">
              本页目录
            </div>
            {currentChapter && currentChapter.headings.length > 0 ? (
              <ul className="space-y-1 text-xs">
                {currentChapter.headings.map(heading => (
                  <li key={heading.id}>
                    <button
                      type="button"
                      onClick={() => navigateTo({ slug: currentSlug, hash: heading.id })}
                      className={cn(
                        'block w-full cursor-pointer truncate rounded py-1 text-left text-muted-foreground transition-colors hover:text-foreground',
                        heading.depth === 3 ? 'pl-3 text-[11px]' : 'font-medium'
                      )}
                      title={heading.text}
                    >
                      {heading.text}
                    </button>
                  </li>
                ))}
              </ul>
            ) : (
              <p className="text-xs text-muted-foreground">无子标题</p>
            )}
          </div>
        </aside>
      </Card>
    </div>
  );
}
