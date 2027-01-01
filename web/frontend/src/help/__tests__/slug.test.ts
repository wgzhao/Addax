import { describe, expect, it } from 'vitest';
import { createHeadingSlugger, slugifyHeading } from '@/help/slug';

describe('heading slugger', () => {
  it('normalizes english, CJK, inline HTML and punctuation', () => {
    expect(slugifyHeading('Quick Start: Step 1!')).toBe('quick-start-step-1');
    expect(slugifyHeading('数据源（MySQL / Doris）')).toBe('数据源mysql-doris');
    expect(slugifyHeading('<code>API</code> 参数说明')).toBe('api-参数说明');
    expect(slugifyHeading('---')).toBe('');
  });

  it('produces deterministic unique anchors for duplicate headings', () => {
    const slug = createHeadingSlugger();
    expect(slug('FAQ')).toBe('faq');
    expect(slug('FAQ')).toBe('faq-1');
    expect(slug('FAQ')).toBe('faq-2');
    expect(slug('!!!')).toBe('section');
    expect(slug('???')).toBe('section-1');
  });
});
