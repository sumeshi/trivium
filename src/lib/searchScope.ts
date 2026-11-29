/** Strip Unicode whitespace and the BOM accepted as padding by the search box. */
export function normalizeSearchText(search: string): string {
  let start = 0, end = search.length;
  const padding = /[\p{White_Space}\uFEFF]/u;
  while (start < end && padding.test(search[start])) start++;
  while (end > start && padding.test(search[end - 1])) end--;
  return search.slice(start, end);
}

/** An empty text query does not inspect columns; retain the picker state elsewhere. */
export function effectiveSearchColumns(search: string, columns: readonly string[]): string[] {
  return normalizeSearchText(search).length === 0 ? [] : [...columns];
}

export function effectiveSearchScopeKey(search: string, columns: readonly string[]): string {
  return JSON.stringify(effectiveSearchColumns(search, columns));
}
