import type { FlagEntry, FlagSymbol, JsonParent, LoadProjectResponse, ProjectRow } from "../types";
import type { RowSnapshot } from "./selection";
import { buildCellCaches } from "../ipcValues.ts";
import { ROW_HEIGHT } from "./virtualScroll.ts";

// An empty map explicitly expects automatic parsing on every column.
export function tableFormats(detail: LoadProjectResponse | null) {
  return detail?.project.meta.datetime_formats ?? {};
}

export const FLAG_OPTIONS = [
  { value: "critical", label: "Critical", hint: "!", tone: "critical" },
  { value: "suspicious", label: "Suspicious", hint: "?", tone: "suspicious" },
  { value: "safe", label: "Safe", hint: "✓", tone: "safe" },
] as const;

export type { FlagFilterValue } from "../types";

export const FLAG_FILTER_OPTIONS = [
  ...FLAG_OPTIONS,
  { value: "none", label: "Unflagged", hint: "–" },
] as const;

export { ROW_HEIGHT };
export const BUFFER = 8;
export const SELECT_COL_WIDTH = 40;
export const INDEX_COL_WIDTH = 80;
export const FLAG_COL_WIDTH = 96;
export const MEMO_COL_WIDTH = 200;
export const MIN_MEMO_WIDTH = 120;
export const MAX_MEMO_WIDTH = 600;
export const MIN_DATA_WIDTH = 80;
export const WIDTH_LIMIT_CHARS = 100;
export const CHAR_PIXEL = 9;
export const COLUMN_PADDING = 32;
export const MAX_DATA_WIDTH = WIDTH_LIMIT_CHARS * CHAR_PIXEL + COLUMN_PADDING;
export const STICKY_COLUMNS_WIDTH =
  SELECT_COL_WIDTH + INDEX_COL_WIDTH + FLAG_COL_WIDTH + MEMO_COL_WIDTH;

export const PAGE_SIZE = 250;
export const PREFETCH_PAGES = 1;

export function clampDataWidth(width: number): number {
  return Math.round(Math.min(MAX_DATA_WIDTH, Math.max(MIN_DATA_WIDTH, width)));
}

export type CachedRow = ProjectRow & {
  memo: string;
  /** Text rendered in the table/detail view (null/missing are distinguished). */
  displayCache: Record<string, string>;
  /** Stable source-cell estimate, calculated while the display cache is built. */
  readonly cellBytes: number;
};

export type VirtualRow = { position: number; row: CachedRow | null };

/**
 * Frozen output target captured when the export dialog opens. Background
 * search edits must not change what the dialog is about to write.
 */
export type ExportSnapshot = RowSnapshot & {
  totalRows: number;
  allColumns: string[];
  annotationSourceLabels: Map<string, string>;
  possibleAnnotationLabels?: Map<string, string>;
  jsonParents?: (JsonParent & { label: string })[];
  /** Visible data column ids for the "Visible columns" option. */
  visibleColumns: string[];
};

export type ExportOptions = {
  scope: "all" | "filtered" | "selected";
  columns?: string[];
  includeAnnotations: boolean;
};

export type MemoEditorTarget = {
  projectId: string;
  /** Original row id, independent of page-cache lifetime. */
  rowIndex: number;
  /**
   * Row snapshot supplying the editor's initial values and patch baseline.
   * It is not part of the page cache and survives page eviction. The explicit
   * selection is kept by row id in a separate store for the same reason.
   */
  row: CachedRow;
};


export function normalizeFlag(f: string | null | undefined): FlagSymbol | "" {
  if (!f) return "";
  if (f === "safe" || f === "suspicious" || f === "critical") return f;
  return "";
}

export function flagCountDelta(previous: string, next: string): number {
  return Number(Boolean(normalizeFlag(next))) - Number(Boolean(normalizeFlag(previous)));
}

export function normalizeRow(incoming: ProjectRow): CachedRow {
  const { displayCache, cellBytes } = buildCellCaches(incoming.cells);
  return {
    ...incoming,
    flag: normalizeFlag(incoming.flag) || "",
    memo: incoming.memo ?? "",
    displayCache,
    cellBytes,
  };
}

/**
 * Applies an update result to an existing cached row. The row data and caches
 * stay untouched; only annotation fields are replaced.
 */
export function applyAnnotationEntry(
  row: CachedRow,
  entry: FlagEntry | null
): CachedRow {
  const flag = normalizeFlag(entry?.flag);
  const memo = entry?.memo ?? "";
  const tags = entry?.tags ?? [];
  const bookmarked = entry?.bookmarked ?? false;
  if (row.flag === flag && row.memo === memo && row.bookmarked === bookmarked
    && (row.tags ?? []).length === tags.length && tags.every((tag, index) => tag === row.tags?.[index])) return row;
  return { ...row, flag, memo, tags, bookmarked };
}
