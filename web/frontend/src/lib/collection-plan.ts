import type { CollectionPlanPreviewItem, ColumnMapping } from '@/types';

export type PlanRowIssueCode =
  | 'PLAN_BLOCKED'
  | 'EMPTY_TARGET'
  | 'DUPLICATE_TARGET'
  | 'MISSING_TARGET';

export interface PlanRowIssue {
  code: PlanRowIssueCode;
  message: string;
}

export interface PlanRowValidation {
  valid: boolean;
  issues: PlanRowIssue[];
}

export function validatePlanRow(
  item: CollectionPlanPreviewItem,
  mappings: ColumnMapping[]
): PlanRowValidation {
  const issues: PlanRowIssue[] = [];

  if (!item.canCommit || item.status === 'ERROR') {
    const firstErr = item.findings.find(f => f.severity === 'ERROR');
    issues.push({
      code: 'PLAN_BLOCKED',
      message: firstErr?.message || '预检存在阻断项，无法直接创建',
    });
  }

  const active = mappings.filter(m => m.sourceActive !== false);
  const emptyCols = active.filter(m => !m.targetColumn || !m.targetColumn.trim());
  if (emptyCols.length > 0) {
    issues.push({
      code: 'EMPTY_TARGET',
      message: `有 ${emptyCols.length} 个源字段未填写目标列名（如 ${emptyCols[0].sourceColumn}）`,
    });
  }

  const seenTargets = new Set<string>();
  const duplicates = new Set<string>();
  for (const m of active) {
    const key = (m.targetColumn || '').trim().toLowerCase();
    if (!key) continue;
    if (seenTargets.has(key)) {
      duplicates.add(m.targetColumn.trim());
    } else {
      seenTargets.add(key);
    }
  }
  if (duplicates.size > 0) {
    issues.push({
      code: 'DUPLICATE_TARGET',
      message: `目标列名重复：${Array.from(duplicates).join(', ')}`,
    });
  }

  if (item.schemaMode === 'EXTERNAL' && item.targetExists && item.targetTableMeta?.columns?.length) {
    const targetColSet = new Set(
      item.targetTableMeta.columns.map(c => c.name.trim().toLowerCase())
    );
    const missing = active.filter(
      m => m.targetColumn.trim() && !targetColSet.has(m.targetColumn.trim().toLowerCase())
    );
    if (missing.length > 0) {
      issues.push({
        code: 'MISSING_TARGET',
        message: `外部目标表不存在映射列：${missing.map(m => m.targetColumn).slice(0, 3).join(', ')}${missing.length > 3 ? '…' : ''}`,
      });
    }
  }

  return {
    valid: issues.length === 0,
    issues,
  };
}

export function autoCompleteRowMappings(
  item: CollectionPlanPreviewItem,
  mappings: ColumnMapping[]
): ColumnMapping[] {
  const targetCols = item.targetTableMeta?.columns || [];
  const targetByLower = new Map<string, string>();
  for (const tc of targetCols) {
    targetByLower.set(tc.name.trim().toLowerCase(), tc.name);
  }
  const usedTargets = new Set(
    mappings
      .map(m => (m.targetColumn || '').trim().toLowerCase())
      .filter(Boolean)
  );

  return mappings.map(m => {
    if (m.targetColumn && m.targetColumn.trim()) {
      return m;
    }
    const srcKey = m.sourceColumn.trim().toLowerCase();
    if (item.schemaMode === 'EXTERNAL' && targetCols.length > 0) {
      const exact = targetByLower.get(srcKey);
      if (exact && !usedTargets.has(exact.toLowerCase())) {
        usedTargets.add(exact.toLowerCase());
        return { ...m, targetColumn: exact };
      }
      return m;
    }
    const candidate = m.sourceColumn.trim();
    usedTargets.add(candidate.toLowerCase());
    return { ...m, targetColumn: candidate };
  });
}

const SEVERITY_RANK: Record<string, number> = {
  ERROR: 0,
  WARNING: 1,
  READY: 2,
};

export function sortPlanItemsBySeverity(
  items: CollectionPlanPreviewItem[]
): CollectionPlanPreviewItem[] {
  return [...items].sort((a, b) => {
    const ra = SEVERITY_RANK[a.status] ?? 9;
    const rb = SEVERITY_RANK[b.status] ?? 9;
    if (ra !== rb) return ra - rb;
    return a.sourceTable.localeCompare(b.sourceTable);
  });
}
