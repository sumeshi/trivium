import { isCellKind } from "../ipcValues.ts";
import type { ViewState } from "../types";
import { isCompareOp, rootGroup, type EditorGroup, type EditorNode } from "../stores/condition.ts";
import type { History, SavedView } from "./viewState";
import { isFlagFilterValue } from "../filters/flagFilters.ts";
import { orderSearchColumns, sameColumnOrder } from "../filters/searchScope.ts";
import { isColumnDisplayFormat } from "../columns/columnDisplay.ts";
import { isFormatDefinition } from "../patterns/formats.ts";

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function uniqueId(id: unknown, ids: Set<string>): boolean {
  if (typeof id !== "string" || !id || ids.has(id)) return false;
  ids.add(id);
  return true;
}

function isNode(value: unknown, ids: Set<string>, isColumn: (id: unknown) => boolean): value is EditorNode {
  if (!isRecord(value) || !uniqueId(value.id, ids)) {
    return false;
  }
  if (value.type === "condition") {
    return (
      (value.column === "" || isColumn(value.column)) &&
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
    return Array.isArray(value.columns) && value.columns.every(isColumn) && isFormatDefinition(value.format)
      && typeof value.negated === "boolean" && (value.equals === undefined || typeof value.equals === "string");
  }
  if (value.type === "tag") {
    return typeof value.tag === "string" && typeof value.negated === "boolean";
  }
  if (value.type === "group") {
    if (isRecord(value.period) && "column" in value.period && !isColumn(value.period.column)) return false;
    return (
      (value.kind === "and" || value.kind === "or") &&
      typeof value.collapsed === "boolean" &&
      (value.literalEmpty === undefined || value.literalEmpty === true) &&
      Array.isArray(value.children) &&
      value.children.every((child) => isNode(child, ids, isColumn)) &&
      (value.snippets === undefined || (Array.isArray(value.snippets)
        && (value.snippets.length === 0 || value.id === "root") && value.snippets.every(snippet =>
        isRecord(snippet) && uniqueId(snippet.id, ids) && isFormatDefinition(snippet.format))))
    );
  }
  return false;
}

function conditionTree(value: unknown, known: ReadonlySet<string>): EditorGroup | null {
  const isColumn = (id: unknown) => typeof id === "string" && known.has(id);
  if (!isNode(value, new Set(), isColumn) || value.type !== "group" || value.id !== "root") {
    return null;
  }
  return value;
}

/** Back and Forward can mention columns no longer used in the current view. */
export function historyForColumns(history: History, columns: readonly string[]): History | null {
  const known = new Set(columns);
  const entries = history.entries.filter(({ condition, groupFilter }) =>
    conditionTree(condition, known) && !groupFilter?.selection.columns.some(id => !known.has(id)));
  if (entries.length === history.entries.length) return history;
  const index = entries.indexOf(history.entries[history.index]);
  return index < 0 ? null : { entries, index };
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
): SavedView | null {
  if (!isRecord(value) || typeof value.search !== "string" || !strings(value.searchColumns)
    || !isFlagFilterValue(value.flagFilter) || typeof value.bookmarkedOnly !== "boolean"
    || !strings(value.hiddenColumns) || (value.sortKey !== null && typeof value.sortKey !== "string")
    || (value.sortDirection !== "asc" && value.sortDirection !== "desc")
    || !columnMap(value.columnWidths, positiveWidth)
    || typeof value.logicalRow !== "number" || !Number.isSafeInteger(value.logicalRow) || value.logicalRow < 0
    || (value.frozenThrough !== undefined && typeof value.frozenThrough !== "string")
    || (value.noteColumnWidth !== undefined && !positiveWidth(value.noteColumnWidth))
    || (value.columnOrder !== undefined && !strings(value.columnOrder))) {
    return null;
  }
  const { columnFormats, ...view } = value;
  if (columnFormats !== undefined && !columnMap(columnFormats, isColumnDisplayFormat)) return null;
  const known = new Set(columns);
  const condition = value.condition === null ? rootGroup() : conditionTree(value.condition, known);
  if (!condition) {
    return null;
  }
  const { sortKey, frozenThrough, groupPanel, searchColumns, searchJoinOrder } = value;
  const unknown = (id: string) => !known.has(id);
  if (searchJoinOrder !== undefined && (!strings(searchJoinOrder) || searchJoinOrder.some(unknown)
    || new Set(searchJoinOrder).size !== searchJoinOrder.length
    || !sameColumnOrder(searchColumns, orderSearchColumns(searchColumns, columns, searchJoinOrder)))) return null;
  if (searchColumns.some(unknown) || value.hiddenColumns.some(unknown)
    || value.columnOrder?.some(unknown) || Object.keys(value.columnWidths).some(unknown)
    || Object.keys(columnFormats ?? {}).some(unknown)
    || (sortKey !== null && unknown(sortKey)) || (frozenThrough && unknown(frozenThrough))
    || groupPanel?.columns.some(unknown) || groupPanel?.filter?.selection.columns.some(unknown)
    || (groupPanel?.timeColumn !== undefined && unknown(groupPanel.timeColumn))) return null;
  return { ...view, condition, ...(columnFormats ? { columnFormats } : {}) };
}
