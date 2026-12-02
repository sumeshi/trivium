import type { ConditionNode } from "./types.ts";

/** Strip Unicode whitespace and the BOM accepted as padding by the search box. */
export function normalizeSearchText(search: string): string {
  let start = 0, end = search.length;
  const padding = /[\p{White_Space}\uFEFF]/u;
  while (start < end && padding.test(search[start])) start++;
  while (end > start && padding.test(search[end - 1])) end--;
  return search.slice(start, end);
}

function ruleUsesSearchScope(rule: ConditionNode): boolean {
  if ("children" in rule) return rule.children.some(ruleUsesSearchScope);
  return "column" in rule && rule.column === "";
}

/** The search box and unscoped Rules share the Search in selection. */
export function effectiveSearchColumns(search: string, columns: readonly string[], condition?: ConditionNode | null): string[] {
  const usesScope = normalizeSearchText(search).length > 0 || (condition != null && ruleUsesSearchScope(condition));
  return usesScope ? [...columns] : [];
}

export function effectiveSearchScopeKey(search: string, columns: readonly string[], condition?: ConditionNode | null): string {
  return JSON.stringify(effectiveSearchColumns(search, columns, condition));
}
