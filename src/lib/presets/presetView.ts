import { get } from "svelte/store";
import type { PresetData } from "../types";
import type { WorkspaceController } from "../workspace/controller";
import { columnLabelList } from "../columns/columnLabelFilter.ts";
import { describeAppliedFilters } from "../filters/appliedFilterSummary.ts";
import { emptyFilters } from "../filters/searchScope.ts";
import { presetTree } from "../stores/condition.ts";
import { displayColumnOrder } from "../columns/columnLayoutActions.ts";
import { clampDataWidth } from "../table/state.ts";

/** Omitted layout fields leave the destination case's presentation alone. */
export function changedPresetLayout(
  columns: readonly string[], order: readonly string[], widths: ReadonlyMap<string, number>,
  defaultWidths: ReadonlyMap<string, number>,
): Pick<PresetData, "columnOrder" | "columnWidths"> {
  const layout: Pick<PresetData, "columnOrder" | "columnWidths"> = {};
  const displayed = displayColumnOrder(columns, order);
  if (displayed.some((column, index) => column !== columns[index])) layout.columnOrder = displayed;
  const changed: Record<string, number> = Object.create(null);
  for (const column of columns) {
    const width = widths.get(column);
    if (width !== undefined && Number.isFinite(width) && width > 0 && width !== defaultWidths.get(column)) changed[column] = width;
  }
  if (Object.keys(changed).length) layout.columnWidths = changed;
  return layout;
}

export function presetColumnWidths(widths: Record<string, number>) {
  return Object.entries(widths).map(([id, width]) => [id, clampDataWidth(width)] as const);
}

export function presetPreview(preset: PresetData, labels: ReadonlyMap<string, string>, currentSearchColumns: string[]) {
  const { filters, sortKey, sortDirection, columnOrder, columnWidths } = preset;
  const summary = describeAppliedFilters({
    ...emptyFilters(), searchColumns: currentSearchColumns, ...filters, condition: preset.condition ?? null,
  }, labels);
  const values = new Map(summary.filters.map(item => [item.label, item.value]));
  const names = (ids: string[]) => columnLabelList(ids, labels);
  const items: [string, string][] = [];
  if (filters) {
    items.push(["Search", filters.search || "None"], ["Search in", names(filters.searchColumns) || "All columns"],
      ["Flags", values.get("Flags") ?? "All"], ["Bookmarks", values.get("Bookmarks") ?? "All rows"]);
  }
  items.push(["Patterns", preset.patterns?.map(pattern => pattern.name).join(", ") || "None"],
    ["Rules", values.get("Rules") ?? "None"],
    ["Hidden columns", names(preset.hiddenColumns) || "None"],
    ["Sort", sortKey ? `${names([sortKey])} ${sortDirection === "desc" ? "↓" : "↑"}` : "None"]);
  if (columnOrder) items.push(["Column order", names(columnOrder) || "Source order"]);
  if (columnWidths) {
    const widths = presetColumnWidths(columnWidths).map(([id, width]) => `${names([id])} ${width}px`);
    items.push(["Column widths", widths.join(", ") || "Default"]);
  }
  return items;
}

type PresetWorkspace = Pick<WorkspaceController,
  "conditionTree" | "hiddenColumns" | "sortKey" | "sortDirection" | "sortRevision" | "columnOrder"
  | "search" | "searchColumns" | "flagFilter" | "bookmarkedOnly">;

/** Apply exactly the view fields saved by the preset, in this case only. */
export function applyPresetView(workspace: PresetWorkspace, preset: Omit<PresetData, "version">): void {
  if (preset.filters !== undefined) {
    workspace.search.set(preset.filters.search);
    workspace.searchColumns.restore(preset.filters.searchColumns);
    workspace.flagFilter.set(preset.filters.flagFilter);
    workspace.bookmarkedOnly.set(preset.filters.bookmarkedOnly);
  }
  workspace.conditionTree.set(presetTree(preset.condition, preset.patterns));
  workspace.hiddenColumns.set(new Set(preset.hiddenColumns));
  if (preset.columnOrder !== undefined) workspace.columnOrder.set([...preset.columnOrder]);
  const nextDirection = preset.sortDirection === "desc" ? "desc" : "asc";
  const nextKey = preset.sortKey ?? null;
  const sortChanged = get(workspace.sortKey) !== nextKey || get(workspace.sortDirection) !== nextDirection;
  workspace.sortKey.set(nextKey);
  workspace.sortDirection.set(nextDirection);
  if (sortChanged) workspace.sortRevision.update((revision) => revision + 1);
}
