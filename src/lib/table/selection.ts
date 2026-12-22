/** Original row IDs are inclusions for manual selection and exclusions for a whole result. */
export type RowSelection = {
  ids: ReadonlySet<number>;
  all?: { total: number; token?: string };
};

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
  scope: T | "all" | "filtered", selection: RowSelection, resultToken?: string,
): { scope: T | "all" | "filtered" | "filteredExcept"; rowIndices?: number[]; expectedResultToken?: string } {
  if (scope === "all") return { scope };
  const token = scope === "filtered" || !selection.all ? resultToken : selection.all.token;
  const check = token ? { expectedResultToken: token } : {};
  if (scope !== "filtered" && !selection.all) return { scope, rowIndices: [...selection.ids], ...check };
  return scope !== "filtered" && selection.ids.size
    ? { scope: "filteredExcept", rowIndices: [...selection.ids], ...check }
    : { scope: "filtered", ...check };
}
