import type { ConditionNode, QueryFilters } from "../types.ts";

export function emptyFilters(): QueryFilters {
  return { search: "", flagFilter: "all", bookmarkedOnly: false, searchColumns: [], condition: null };
}

export function queryFilters({ search, flagFilter, bookmarkedOnly, searchColumns, condition }: QueryFilters): QueryFilters {
  return { search: normalizeSearchText(search), flagFilter, bookmarkedOnly, searchColumns: [...searchColumns], condition };
}

export const MAX_SEARCH_BYTES = 64 * 1024;

export function fitsSearchLimit(text: string): boolean {
  return text.length <= MAX_SEARCH_BYTES && new TextEncoder().encode(text).byteLength <= MAX_SEARCH_BYTES;
}

/** Strip Unicode whitespace and the BOM accepted as padding by the search box. */
export function normalizeSearchText(search: string): string {
  let start = 0, end = search.length;
  const padding = /[\p{White_Space}\uFEFF]/u;
  while (start < end && padding.test(search[start])) start++;
  while (end > start && padding.test(search[end - 1])) end--;
  return search.slice(start, end);
}

export function ruleUsesSearchScope(rule: ConditionNode | null | undefined): boolean {
  if (!rule) return false;
  if ("children" in rule) return rule.children.some(ruleUsesSearchScope);
  return "column" in rule && rule.column === "";
}

/** Order a Search in selection by the source or by a restored join order. */
export function orderSearchColumns(selected: readonly string[], columnOrder: readonly string[]): string[] {
  const pending = new Set(selected);
  const ordered = columnOrder.filter(column => pending.delete(column));
  // Preserve invalid IDs for normal validation rather than broadening the search.
  return [...ordered, ...pending];
}

/** The search box and unscoped Rules share the Search in selection. */
export function effectiveSearchColumns(search: string, columns: readonly string[], condition?: ConditionNode | null): string[] {
  const usesScope = normalizeSearchText(search).length > 0 || ruleUsesSearchScope(condition);
  return usesScope ? [...columns] : [];
}

export function effectiveSearchScopeKey(search: string, columns: readonly string[], condition?: ConditionNode | null): string {
  return JSON.stringify(effectiveSearchColumns(search, columns, condition));
}
