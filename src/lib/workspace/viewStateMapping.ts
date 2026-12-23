import { isCellKind } from "../ipcValues.ts";
import type { ViewState } from "../types";
import { isCompareOp, rootGroup, type EditorGroup, type EditorNode } from "../stores/condition.ts";
import type { SavedView } from "./viewState";
import { isFlagFilterValue } from "../filters/flagFilters.ts";
import { isColumnDisplayFormat } from "../analysis/dateDisplay.ts";
import { isFormatDefinition } from "../patterns/formats.ts";

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function uniqueId(id: unknown, ids: Set<string>): boolean {
  if (typeof id !== "string" || !id || ids.has(id)) return false;
  ids.add(id);
  return true;
}

function isNode(value: unknown, ids: Set<string>): value is EditorNode {
  if (!isRecord(value) || !uniqueId(value.id, ids)) {
    return false;
  }
  if (value.type === "condition") {
    return (
      typeof value.column === "string" &&
      isCompareOp(value.op) &&
      typeof value.value === "string" &&
      typeof value.negated === "boolean" &&
      (value.exact === undefined || typeof value.exact === "boolean") &&
      (value.searchScope === undefined || value.searchScope === true) &&
      (value.sourceValues === undefined || (strings(value.sourceValues) && value.sourceValues.join(",") === value.value)) &&
      (value.op !== "kind" || (value.column !== "" && !value.searchScope && value.value !== "" &&
        (value.sourceValues ?? [value.value]).every(isCellKind)))
    );
  }
  if (value.type === "format") {
    return strings(value.columns) && isFormatDefinition(value.format)
      && typeof value.negated === "boolean" && (value.equals === undefined || typeof value.equals === "string");
  }
  if (value.type === "tag") {
    return typeof value.tag === "string" && typeof value.negated === "boolean";
  }
  if (value.type === "group") {
    return (
      (value.kind === "and" || value.kind === "or") &&
      typeof value.collapsed === "boolean" &&
      (value.literalEmpty === undefined || value.literalEmpty === true) &&
      Array.isArray(value.children) &&
      value.children.every((child) => isNode(child, ids)) &&
      (value.snippets === undefined || (Array.isArray(value.snippets)
        && (value.snippets.length === 0 || value.id === "root") && value.snippets.every(snippet =>
        isRecord(snippet) && uniqueId(snippet.id, ids) && isFormatDefinition(snippet.format))))
    );
  }
  return false;
}

function conditionTree(value: unknown): EditorGroup | null {
  if (!isNode(value, new Set()) || value.type !== "group" || value.id !== "root") {
    return null;
  }
  return value;
}

function strings(value: unknown): value is string[] {
  return Array.isArray(value) && value.every(item => typeof item === "string");
}

function positiveWidth(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value) && value > 0;
}

function columnMap<T>(value: unknown, validate: (item: unknown) => item is T): value is Record<string, T> {
  return isRecord(value) && Object.values(value).every(validate);
}

/** Native storage validates the wire schema. A live tab can still have stale column IDs. */
export function restoreView(
  value: ViewState,
  columns: readonly string[],
  warnings: string[] = [],
): SavedView | null {
  if (!isRecord(value) || value.version !== 1 || Object.hasOwn(value, "offset")
    || typeof value.search !== "string" || !strings(value.searchColumns)
    || !isFlagFilterValue(value.flagFilter) || typeof value.bookmarkedOnly !== "boolean"
    || !strings(value.hiddenColumns) || (value.sortKey !== null && typeof value.sortKey !== "string")
    || (value.sortDirection !== "asc" && value.sortDirection !== "desc")
    || !columnMap(value.columnWidths, positiveWidth)
    || typeof value.logicalRow !== "number" || !Number.isSafeInteger(value.logicalRow) || value.logicalRow < 0
    || (value.frozenThrough !== undefined && typeof value.frozenThrough !== "string")
    || (value.noteColumnWidth !== undefined && !positiveWidth(value.noteColumnWidth))
    || (value.columnOrder !== undefined && !strings(value.columnOrder))
    || (value.columnFormats !== undefined && !columnMap(value.columnFormats, isColumnDisplayFormat))) {
    return null;
  }
  const condition = value.condition === null ? rootGroup() : conditionTree(value.condition);
  if (!condition) {
    return null;
  }
  const known = new Set(columns);
  function ids(items: string[], name: string): string[] {
    const missing: string[] = [];
    const result = items.filter(id => {
      if (known.has(id)) return true;
      missing.push(id);
      return false;
    });
    if (missing.length) warnings.push(name + " " + missing.join(", "));
    return result;
  }
  function entries<T>(items: Record<string, T>, name: string): Record<string, T> {
    const all = Object.entries(items);
    const kept = all.filter(([id]) => known.has(id));
    if (kept.length !== all.length) warnings.push(name);
    return Object.fromEntries(kept);
  }

  const searchColumns = ids(value.searchColumns, "search columns");
  let { sortKey, frozenThrough, groupPanel } = value;
  if (sortKey !== null && !known.has(sortKey)) {
    warnings.push("sort column " + sortKey);
    sortKey = null;
  }
  if (frozenThrough && !known.has(frozenThrough)) {
    warnings.push("frozen column " + frozenThrough);
    frozenThrough = undefined;
  }
  if (groupPanel && (groupPanel.columns.some(id => !known.has(id))
    || groupPanel.filter?.selection.columns.some(id => !known.has(id))
    || (groupPanel.timeColumn !== undefined && !known.has(groupPanel.timeColumn)))) {
    warnings.push("grouping");
    groupPanel = undefined;
  }
  return {
    condition, search: value.search, searchColumns,
    flagFilter: value.flagFilter, bookmarkedOnly: value.bookmarkedOnly,
    hiddenColumns: ids(value.hiddenColumns, "hidden columns"),
    ...(frozenThrough !== undefined ? { frozenThrough } : {}),
    sortKey, sortDirection: value.sortDirection,
    columnWidths: entries(value.columnWidths, "column widths"),
    ...(value.noteColumnWidth !== undefined ? { noteColumnWidth: value.noteColumnWidth } : {}),
    ...(value.columnOrder ? { columnOrder: [...new Set(ids(value.columnOrder, "column order"))] } : {}),
    ...(value.columnFormats ? { columnFormats: entries(value.columnFormats, "column formats") } : {}),
    ...(groupPanel ? { groupPanel } : {}),
    logicalRow: value.logicalRow,
  };
}
