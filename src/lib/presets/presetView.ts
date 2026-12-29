import type { PresetData } from "../types";
import type { WorkspaceController } from "../workspace/controller";
import { columnLabelList } from "../columns/columnLabelFilter.ts";
import { describeAppliedFilters, summaryField, type SummaryField } from "../filters/appliedFilterSummary.ts";
import { emptyFilters } from "../filters/searchScope.ts";
import { exactValueLabel, listItemLabel } from "../ipcValues.ts";
import { presetTree } from "../stores/condition.ts";
import { displayColumnOrder } from "../columns/columnLayoutActions.ts";
import { clampDataWidth } from "../table/state.ts";

/** Omitted layout fields leave the destination case's presentation alone. */
export function changedPresetLayout(
  columns: readonly string[], order: readonly string[], widths: Record<string, number>,
): Pick<PresetData, "columnOrder" | "columnWidths"> {
  const layout: Pick<PresetData, "columnOrder" | "columnWidths"> = {};
  const displayed = displayColumnOrder(columns, order);
  if (displayed.some((column, index) => column !== columns[index])) layout.columnOrder = displayed;
  if (Object.keys(widths).length) layout.columnWidths = widths;
  return layout;
}

export function presetPreview(preset: PresetData, labels: ReadonlyMap<string, string>, currentSearchColumns: string[]) {
  const { filters, sortKey, sortDirection, columnOrder, columnWidths } = preset;
  const summary = describeAppliedFilters({
    ...emptyFilters(), searchColumns: currentSearchColumns, ...filters, condition: preset.condition ?? null,
  }, labels);
  const field = (label: string, fallback: string) =>
    summary.filters.find(item => item.label === label) ?? summaryField(label, fallback);
  const names = (ids: string[], emptyLabel?: string) => columnLabelList(ids, labels, emptyLabel);
  const items: SummaryField[] = [];
  if (filters) {
    const search = field("Search", "");
    if (!search.fullValue) search.value = exactValueLabel(search.value, "None");
    items.push(search, summaryField("Search in", names(filters.searchColumns, "All columns")),
      field("Flags", "All"), field("Bookmarks", "All rows"));
  }
  items.push(summaryField("Patterns", preset.patterns?.map(pattern => listItemLabel(pattern.name, "None")).join(", ") || "None"),
    field("Rules", "None"),
    summaryField("Hidden columns", names(preset.hiddenColumns, "None")),
    summaryField("Sort", sortKey ? `${names([sortKey])} ${sortDirection === "desc" ? "↓" : "↑"}` : "None"));
  if (columnOrder) items.push(summaryField("Column order", names(columnOrder, "Source order")));
  if (columnWidths) {
    const widths = Object.entries(columnWidths).map(([id, width]) => `${names([id])} ${clampDataWidth(width)}px`);
    items.push(summaryField("Column widths", widths.join(", ") || "Default"));
  }
  return items;
}

type PresetWorkspace = Pick<WorkspaceController,
  "conditionTree" | "hiddenColumns" | "sortKey" | "sortDirection" | "columnOrder" | "columnWidths"
  | "search" | "searchColumns" | "flagFilter" | "bookmarkedOnly">;

/** Apply exactly the view fields saved by the preset, in this case only. */
export function applyPresetView(workspace: PresetWorkspace, preset: Omit<PresetData, "version">): void {
  if (preset.filters !== undefined) {
    workspace.search.set(preset.filters.search);
    workspace.searchColumns.restore(preset.filters);
    workspace.flagFilter.set(preset.filters.flagFilter);
    workspace.bookmarkedOnly.set(preset.filters.bookmarkedOnly);
  }
  workspace.conditionTree.set(presetTree(preset.condition, preset.patterns));
  workspace.hiddenColumns.set(new Set(preset.hiddenColumns));
  if (preset.columnWidths !== undefined) workspace.columnWidths.apply(preset.columnWidths);
  if (preset.columnOrder !== undefined) workspace.columnOrder.set([...preset.columnOrder]);
  workspace.sortKey.set(preset.sortKey ?? null);
  workspace.sortDirection.set(preset.sortDirection === "desc" ? "desc" : "asc");
}
