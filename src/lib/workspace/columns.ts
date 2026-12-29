import { derived, get, writable, type Readable } from "svelte/store";
import type { LoadProjectResponse } from "../types";
import { sameColumnOrder } from "../filters/searchScope.ts";
import {
  MEMO_COL_WIDTH, MIN_MEMO_WIDTH, MAX_MEMO_WIDTH, CHAR_PIXEL, COLUMN_PADDING, clampDataWidth,
} from "../table/state.ts";
import type { ColumnMeta } from "../generated/engine";
import { createPageColumnWindow } from "../columns/columnWindow.ts";
import type { TableColumn } from "../columns/columnWindow";
import { displayColumnOrder } from "../columns/columnLayoutActions.ts";
import { columnPickerLabels } from "../columns/columnLabelFilter.ts";
import { isDecodeFormat } from "../columns/decode.ts";
import type { ColumnDisplayFormat } from "../columns/columnDisplay";

function createColumnWidths(labels: Readable<ReadonlyMap<string, string>>) {
  let defaults = new Map<string, number>();
  const widths = writable<ReadonlyMap<string, number>>(defaults);
  const note = writable(MEMO_COL_WIDTH);

  function initialize(detail: Pick<LoadProjectResponse, "columns" | "column_max_chars">) {
    const names = get(labels);
    defaults = new Map();
    for (const id of detail.columns) {
      const maxChars = detail.column_max_chars?.[id];
      const chars = Math.max((names.get(id) ?? id).length, typeof maxChars === "number" ? maxChars : 0);
      defaults.set(id, clampDataWidth(chars * CHAR_PIXEL + COLUMN_PADDING));
    }
    widths.set(defaults);
    note.set(MEMO_COL_WIDTH);
  }

  function resize(changes: Iterable<readonly [string, number]>) {
    const current = get(widths);
    let next: Map<string, number> | undefined;
    for (const [id, width] of changes) {
      if (!current.has(id) || !Number.isFinite(width)) continue;
      const bounded = clampDataWidth(width);
      if ((next ?? current).get(id) === bounded) continue;
      next ??= new Map(current);
      next.set(id, bounded);
    }
    if (next) widths.set(next);
  }

  return {
    subscribe: widths.subscribe, initialize, resize,
    snapshot(): Record<string, number> {
      const current = get(widths);
      if (current === defaults) return {};
      const changed: [string, number][] = [];
      for (const [id, width] of current) {
        if (width !== defaults.get(id)) changed.push([id, width]);
      }
      return Object.fromEntries(changed);
    },
    apply(values: Record<string, number>) {
      const entries = Object.entries(values);
      if (entries.length) resize(entries);
      else widths.set(defaults);
    },
    note: {
      subscribe: note.subscribe,
      set(width: number) {
        if (Number.isFinite(width)) note.set(Math.min(MAX_MEMO_WIDTH, Math.max(MIN_MEMO_WIDTH, Math.round(width))));
      },
    },
  };
}

export function createWorkspaceColumns(projectDetail: Readable<LoadProjectResponse | null>) {
  let labelMetadata: ColumnMeta[] | undefined;
  const columnLabels = derived(projectDetail, (detail, set) => {
    const columns = detail?.project?.meta.columns;
    if (columns === labelMetadata) return;
    labelMetadata = columns;
    set(columnPickerLabels(columns ?? []));
  }, new Map<string, string>());

  const columnWidths = createColumnWidths(columnLabels);
  const hiddenColumns = writable(new Set<string>());
  /** Missing keeps the first-visible default; empty explicitly unfreezes data. */
  const frozenThrough = writable<string | undefined>(undefined);
  const columnOrder = writable<string[]>([]);
  let kindMetadata: LoadProjectResponse["column_kinds"] | undefined;
  const columnKinds = derived(projectDetail, (detail, set) => {
    if (detail?.column_kinds === kindMetadata) return;
    kindMetadata = detail?.column_kinds;
    set(kindMetadata ?? {});
  }, {} as LoadProjectResponse["column_kinds"]);
  // Auto can turn a manually parsed timestamp back into a mixed text column.
  const columnFormatPreferences = writable<Record<string, ColumnDisplayFormat>>({});
  const columnFormats = derived([columnKinds, columnFormatPreferences], ([kinds, formats]) =>
    Object.fromEntries(Object.entries(formats).filter(([id, format]) => isDecodeFormat(format) || kinds[id] === "datetime")));
  let previousColumns: LoadProjectResponse["columns"] | undefined;
  const sourceColumns = derived(projectDetail, (detail, set) => {
    if (detail?.columns === previousColumns) return;
    previousColumns = detail?.columns;
    set(previousColumns ?? []);
  }, [] as string[]);
  const orderedColumns = derived([sourceColumns, columnOrder], ([columns, order]) => displayColumnOrder(columns, order));

  function setColumnFormat({ columnId, format }: { columnId: string; format: "original" | ColumnDisplayFormat }) {
    if (!get(projectDetail)?.columns.includes(columnId)) return;
    const formats = get(columnFormatPreferences);
    if ((formats[columnId] ?? "original") === format) return;
    const next = { ...formats };
    if (format === "original") delete next[columnId];
    else next[columnId] = format;
    columnFormatPreferences.set(next);
  }

  const visibleColumns = derived([orderedColumns, hiddenColumns], ([ordered, hidden]) =>
    ordered.filter(column => !hidden.has(column)));
  const columnWindow = writable({ rendered: [] as readonly TableColumn[], fixedCount: 0 });
  const pageColumnWindow = createPageColumnWindow();
  let projection: string[] = [];
  const pageColumns = derived([visibleColumns, columnWindow], ([visible, { rendered, fixedCount }], set) => {
    const next = pageColumnWindow(visible, rendered, fixedCount);
    if (next === projection || sameColumnOrder(next, projection)) return;
    projection = next;
    set(next);
  }, projection);

  return {
    sourceColumns, columnLabels, columnWidths, hiddenColumns, frozenThrough, columnOrder, columnKinds,
    columnFormatPreferences, columnFormats, setColumnFormat, orderedColumns, visibleColumns, columnWindow, pageColumns,
  };
}
