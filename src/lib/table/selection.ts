import type { AnalysisQuery } from "../backend";

/** Original row IDs are inclusions for manual selection and exclusions for a whole result. */
export type RowSelection = {
  readonly ids: ReadonlySet<number>;
  readonly all?: { readonly total: number; readonly token?: string };
};

export interface RowSnapshot {
  query: AnalysisQuery;
  selection: RowSelection;
  selectedCount: number;
  totalFilteredRows: number;
}

export function emptySelection(): RowSelection {
  return { ids: new Set() };
}

export function selectionCount({ ids, all }: RowSelection): number {
  return all ? all.total - ids.size : ids.size;
}

export function isRowSelected(selection: RowSelection, id: number): boolean {
  return selection.ids.has(id) !== Boolean(selection.all);
}

export function toggleRowId(selection: RowSelection, id: number): RowSelection {
  const ids = new Set(selection.ids);
  if (!ids.delete(id)) ids.add(id);
  if (ids.size === selection.all?.total) return emptySelection();
  return { ...selection, ids };
}

export function selectionTarget<T extends "selection" | "selected">(
  scope: T | "all" | "filtered", { query, selection }: Pick<RowSnapshot, "query" | "selection">,
): AnalysisQuery & { scope: T | "all" | "filtered" | "filteredExcept"; rowIndices?: number[] } {
  const { expectedResultToken, ...filters } = query;
  if (scope === "all") return { scope, ...filters };
  const token = scope === "filtered" || !selection.all ? expectedResultToken : selection.all.token;
  const target = token ? { ...filters, expectedResultToken: token } : filters;
  if (scope !== "filtered" && !selection.all) return { scope, rowIndices: [...selection.ids], ...target };
  return scope !== "filtered" && selection.ids.size
    ? { scope: "filteredExcept", rowIndices: [...selection.ids], ...target }
    : { scope: "filtered", ...target };
}
