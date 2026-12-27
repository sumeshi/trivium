import type { ConditionNode, QueryFilters } from "../types.ts";
import { isUnrestrictedFlagFilter } from "./flagFilters.ts";

export function emptyFilters(): QueryFilters {
  return { search: "", flagFilter: "all", bookmarkedOnly: false, searchColumns: [], condition: null };
}

export function queryFilters({ search, flagFilter, bookmarkedOnly, searchColumns, condition }: QueryFilters): QueryFilters {
  return { search: normalizeSearchText(search), flagFilter, bookmarkedOnly, searchColumns: [...searchColumns], condition };
}

// Only result comparisons ignore sibling order. Keep the editor and the query payload intact.
export function conditionKey(node: ConditionNode | null): string {
  if (!node || !("children" in node)) return JSON.stringify(node);
  return `${node.kind}(${node.children.map(conditionKey).sort().join(",")})`;
}

export function filterIdentity(filters: QueryFilters, condition = conditionKey(filters.condition)) {
  const { search, searchColumns, flagFilter, bookmarkedOnly } = filters;
  return { search, scope: JSON.stringify(searchColumns),
    flagFilter: isUnrestrictedFlagFilter(flagFilter) ? "all" : flagFilter, bookmarkedOnly, condition };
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
export function orderSearchColumns(
  selected: readonly string[], source: readonly string[], preferred: readonly string[] = [],
): string[] {
  const pending = new Set(selected);
  const take = (column: string) => pending.delete(column);
  // Preserve invalid IDs for normal validation rather than broadening the search.
  return [...preferred.filter(take), ...source.filter(take), ...pending];
}

export function sameColumnOrder(a: readonly string[], b: readonly string[]): boolean {
  return a.length === b.length && a.every((id, index) => id === b[index]);
}

/** The search box and unscoped Rules share the Search in selection. */
export function usesSearchScope(search: string, condition?: ConditionNode | null, qualified = false): boolean {
  return (!qualified && normalizeSearchText(search).length > 0) || ruleUsesSearchScope(condition);
}

export function effectiveSearchColumns(search: string, columns: readonly string[], condition?: ConditionNode | null, qualified = false): string[] {
  return usesSearchScope(search, condition, qualified) ? [...columns] : [];
}
