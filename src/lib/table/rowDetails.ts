import type { GetCellResult, GetRowCellsResult } from "../backend";
import type { Cell } from "../types";
import { originalColumnLabel } from "../columns/columnLabelFilter.ts";
import { COLUMN_BLOCK, FULL_COLUMN_LIMIT } from "../columns/columnWindow.ts";
import { errorMessage } from "../errors.ts";

export type DetailTarget = { projectId: string; rowIndex: number; columnId: string };
export type DetailField =
  | { state: "loaded"; value: GetCellResult }
  | { state: "error"; error: string };

export function detailFilterValue(value: GetCellResult | undefined): string | null {
  if (!value || value.truncated || value.kind === "null" || value.kind === "missing") return null;
  return value.text;
}

/** Missing has no clipboard value; explicit null copies its source spelling. */
export function detailCopyValue(value: GetCellResult | undefined): string | null {
  if (!value || value.truncated || value.kind === "missing") return null;
  return value.kind === "null" ? "null" : value.text;
}

/** Keep display order and source text, including whitespace and line breaks within values. */
export function detailCopyRow(columns: readonly string[], labels: ReadonlyMap<string, string>, cells: GetRowCellsResult): string | null {
  const lines: string[] = [];
  for (const column of columns) {
    const cell = cells[column];
    if (!cell || cell.truncated) throw new Error("The full row was not returned.");
    const value = detailCopyValue(cell);
    if (value !== null) lines.push(`${originalColumnLabel(labels, column)}: ${value}`);
  }
  return lines.length > 0 ? lines.join("\n") : null;
}

interface DetailOptions {
  read: (target: DetailTarget, columns: readonly string[]) => Promise<GetRowCellsResult>;
  cancel: () => void;
  changed: (fields: ReadonlyMap<string, DetailField>) => void;
}

/** One read at a time. After a scroll, only the latest viewport needs fetching. */
export function createRowDetails(options: DetailOptions) {
  let target: DetailTarget | null = null;
  let fields = new Map<string, DetailField>();
  let visible: readonly string[] = [];
  let reading: Promise<void> | undefined;
  let disposed = false;
  let deferred = false;
  const publish = () => {
    deferred = false;
    options.changed(new Map(fields));
  };

  function load(scan?: readonly string[]) {
    if (!target || reading) return reading;
    const missing = (scan ?? visible).filter(column => !fields.has(column));
    if (!missing.length) return;
    const current = target;
    reading = read(current, missing).then(() => {
      if (current !== target) return;
      reading = undefined;
      // A single Tab can scan many blocks. Only visible values need an intermediate render.
      if (scan && !missing.some(column => visible.includes(column))) deferred = true;
      else publish();
      load();
    });
    return reading;
  }

  async function read(current: DetailTarget, columns: string[]) {
    try {
      const cells = await options.read(current, columns);
      if (current !== target) return;
      for (const column of columns) {
        const value = cells[column];
        fields.set(column, value?.truncated === false
          ? { state: "loaded", value }
          : { state: "error", error: "The full field value was not returned." });
      }
    } catch (error) {
      if (current !== target) return;
      for (const column of columns) fields.set(column, { state: "error", error: errorMessage(error) });
    }
  }

  async function nextAction(columns: readonly string[], index: number, step: -1 | 1,
    canCopy: boolean, current: () => boolean) {
    const owner = target;
    const origin = index;
    let result: string | undefined;
    while (owner && owner === target && current() && index >= 0 && index < columns.length) {
      const column = columns[index];
      const field = fields.get(column);
      if (!field) {
        // Widen only after skipping a full block of fields with no action.
        const size = Math.abs(index - origin) < COLUMN_BLOCK ? COLUMN_BLOCK : FULL_COLUMN_LIMIT;
        const start = step === 1 ? index : Math.max(0, index + 1 - size);
        await load(columns.slice(start, step === 1 ? index + size : index + 1));
        continue;
      }
      if (field.state === "error" || (canCopy ? detailCopyValue : detailFilterValue)(field.value) !== null) {
        result = column;
        break;
      }
      index += step;
    }
    if (owner === target && deferred) publish();
    return result;
  }

  function reset(next: DetailTarget | null, cells: Record<string, Cell> = {}) {
    options.cancel();
    target = next;
    visible = [];
    reading = undefined;
    fields = new Map();
    for (const [column, cell] of Object.entries(cells)) {
      if (cell.truncated === false) fields.set(column, { state: "loaded", value: cell });
    }
    publish();
  }

  return {
    nextAction,
    load({ projectId, rowIndex, columnId }: DetailTarget, cells: Record<string, Cell>) {
      if (disposed || (target?.projectId === projectId && target.rowIndex === rowIndex)) return;
      reset({ projectId, rowIndex, columnId }, cells);
    },
    setVisible(columns: readonly string[]) {
      if (!target) return;
      visible = columns;
      if (deferred) publish();
      load();
    },
    retry(column: string) {
      if (fields.get(column)?.state !== "error") return;
      fields.delete(column);
      publish();
      load();
    },
    clear() { reset(null); },
    dispose() {
      if (disposed) return;
      disposed = true;
      reset(null);
    },
  };
}
