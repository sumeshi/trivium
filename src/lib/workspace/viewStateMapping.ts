import { isCellKind } from "../ipcValues.ts";
import type { ViewState } from "../types";
import { isCompareOp, rootGroup, type EditorGroup, type EditorNode } from "../stores/condition.ts";
import type { SavedView } from "./viewState";
import { isFlagFilterValue } from "../filters/flagFilters.ts";
import { isColumnDisplayFormat } from "../analysis/dateDisplay.ts";
import { isFormatDefinition } from "../patterns/formats.ts";
import { GROUP_GRANULARITIES, MAX_GROUP_LEVELS, type SavedGroupFilter, type SavedGroupPanel } from "../analysis/grouping.ts";
import type { GroupTreeNode } from "../types";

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

function knownColumns(value: readonly string[], known: Set<string>): string[] {
  return value.filter(column => known.has(column));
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

function knownEntries<T>(value: Record<string, T>, known: Set<string>) {
  return Object.fromEntries(Object.entries(value).filter(([id]) => known.has(id)));
}

const groupGranularities = new Set<string>(GROUP_GRANULARITIES.map(([key]) => key));
// The engine caps all group labels at 32 MiB. Never retain a nested result tree.
const GROUP_LABEL_LIMIT = 32 * 1024 * 1024;

function groupColumns(value: unknown, known: Set<string>): value is string[] {
  return Array.isArray(value) && value.length <= MAX_GROUP_LEVELS && strings(value)
    && new Set(value).size === value.length && value.every(column => known.has(column));
}

function savedGroupFilter(value: unknown, known: Set<string>): SavedGroupFilter | null {
  if (!isRecord(value) || !Array.isArray(value.ids) || value.ids.length === 0 || value.ids.length > 3 * MAX_GROUP_LEVELS
    || !strings(value.ids) || new Set(value.ids).size !== value.ids.length || value.ids.some(id => id.length === 0 || id.length > 128)
    || !isRecord(value.selection)) return null;
  const { columns, path } = value.selection;
  if (!groupColumns(columns, known) || columns.length === 0 || !Array.isArray(path) || path.length !== columns.length) return null;
  let labelLength = 0;
  const selected: GroupTreeNode[] = [];
  for (const node of path) {
    if (!isRecord(node) || typeof node.label !== "string" || (node.value !== null && node.value !== node.label)
      || (node.valueKind !== undefined && !isCellKind(node.valueKind))
      || (node.quoted !== undefined && (typeof node.quoted !== "boolean" || node.quoted && node.valueKind !== "string"))
      || typeof node.count !== "number" || !Number.isSafeInteger(node.count) || node.count < 1
      || !Array.isArray(node.children) || node.children.length !== 0) return null;
    labelLength += node.label.length;
    if (labelLength > GROUP_LABEL_LIMIT) return null;
    let range: GroupTreeNode["range"];
    if (node.range !== undefined) {
      const bounds = node.range;
      if (!isRecord(bounds) || typeof bounds.start !== "string" || typeof bounds.end !== "string"
        || bounds.start.length === 0 || bounds.end.length === 0 || bounds.start.length > 128 || bounds.end.length > 128) return null;
      range = { start: bounds.start, end: bounds.end };
    }
    selected.push({ label: node.label, value: node.value, count: node.count, children: [],
      ...(node.valueKind ? { valueKind: node.valueKind } : {}), ...(node.quoted === true ? { quoted: true } : {}),
      ...(range ? { range } : {}) });
  }
  return { ids: [...value.ids], selection: { columns: [...columns], path: selected } };
}

function savedGroupPanel(value: unknown, known: Set<string>): SavedGroupPanel | null {
  if (!isRecord(value) || typeof value.open !== "boolean" || !groupColumns(value.columns, known)
    || (value.sortBy !== "count" && value.sortBy !== "name") || (value.sortDirection !== "asc" && value.sortDirection !== "desc")
    || !isRecord(value.granularities)) return null;
  const columns = value.columns;
  const granularities = Object.entries(value.granularities);
  if (granularities.length > MAX_GROUP_LEVELS || granularities.some(([name, granularity]) =>
    !columns.includes(name) || typeof granularity !== "string" || !groupGranularities.has(granularity))) return null;
  const filter = value.filter === null ? null : savedGroupFilter(value.filter, known);
  if (value.filter !== null && filter === null) return null;
  const timeColumn = typeof value.timeColumn === "string" && known.has(value.timeColumn) ? value.timeColumn : undefined;
  return { open: value.open, columns: [...columns],
    sortBy: value.sortBy, sortDirection: value.sortDirection,
    ...(timeColumn ? { timeColumn } : {}),
    granularities: Object.fromEntries(granularities) as SavedGroupPanel["granularities"], filter };
}

/**
 * Validates the current persisted schema before resolving its column IDs.
 */
export function savedViewFromUnknown(
  value: unknown,
  columns: readonly string[]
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
  const groupPanel = savedGroupPanel(value.groupPanel, known);
  const frozenThrough = typeof value.frozenThrough === "string" &&
    (value.frozenThrough === "" || known.has(value.frozenThrough)) ? value.frozenThrough : undefined;
  return {
    condition,
    search: value.search,
    searchColumns: knownColumns(value.searchColumns, known),
    flagFilter: value.flagFilter,
    bookmarkedOnly: value.bookmarkedOnly,
    hiddenColumns: knownColumns(value.hiddenColumns, known),
    ...(frozenThrough !== undefined ? { frozenThrough } : {}),
    sortKey:
      typeof value.sortKey === "string" && known.has(value.sortKey)
        ? value.sortKey
        : null,
    sortDirection: value.sortDirection,
    columnWidths: knownEntries(value.columnWidths, known),
    ...(value.noteColumnWidth !== undefined
      ? { noteColumnWidth: value.noteColumnWidth } : {}),
    ...(Array.isArray(value.columnOrder) ? { columnOrder: [...new Set(knownColumns(value.columnOrder, known))] } : {}),
    ...(value.columnFormats ? { columnFormats: knownEntries(value.columnFormats, known) } : {}),
    ...(groupPanel ? { groupPanel } : {}),
    logicalRow: value.logicalRow,
  };
}

/**
 * Names saved fields whose stored values cannot be applied to the current
 * project. The caller shows a notice; the original file is not rewritten.
 */
export function viewStateWarnings(
  state: ViewState,
  columns: readonly string[]
): string[] {
  const known = new Set(columns);
  const warnings: string[] = [];
  const unknownSearch = state.searchColumns.filter((column) => !known.has(column));
  if (unknownSearch.length > 0) {
    warnings.push(`search columns ${unknownSearch.join(", ")}`);
  }
  if (!isFlagFilterValue(state.flagFilter)) {
    warnings.push("flag filter");
  }
  if (state.sortKey !== null && !known.has(state.sortKey)) {
    warnings.push(`sort column ${state.sortKey}`);
  }
  if (state.sortDirection !== "asc" && state.sortDirection !== "desc") warnings.push("sort direction");
  if (state.frozenThrough !== undefined && state.frozenThrough !== "" && !known.has(state.frozenThrough)) {
    warnings.push(`frozen column ${state.frozenThrough}`);
  }
  const unknownHidden = state.hiddenColumns.filter((column) => !known.has(column));
  if (unknownHidden.length > 0) {
    warnings.push(`hidden columns ${unknownHidden.join(", ")}`);
  }
  if (state.columnOrder?.some((id) => !known.has(id))) warnings.push('column order');
  if (Object.entries(state.columnFormats ?? {}).some(([id, format]) => !known.has(id) || !isColumnDisplayFormat(format))) warnings.push('column formats');
  if (Object.entries(state.columnWidths).some(([id, width]) => !known.has(id) || !positiveWidth(width))) warnings.push('column widths');
  if (state.noteColumnWidth !== undefined && !positiveWidth(state.noteColumnWidth)) warnings.push('note column width');
  if (state.groupPanel !== undefined && !savedGroupPanel(state.groupPanel, known)) warnings.push("grouping");
  return warnings;
}
