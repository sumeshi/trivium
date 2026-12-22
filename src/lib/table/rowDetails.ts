import type { GetCellResult, GetRowCellsResult } from "../backend";
import type { Cell } from "../types";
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
    if (value !== null) lines.push(`${labels.get(column) ?? column}: ${value}`);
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
  let reading = false;
  let disposed = false;
  const publish = () => options.changed(new Map(fields));

  async function loadVisible() {
    if (!target || reading) return;
    const columns = visible.filter(column => !fields.has(column));
    if (!columns.length) return;
    const current = target;
    reading = true;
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
    reading = false;
    publish();
    void loadVisible();
  }

  function reset(next: DetailTarget | null, cells: Record<string, Cell> = {}) {
    options.cancel();
    target = next;
    visible = [];
    reading = false;
    fields = new Map();
    for (const [column, cell] of Object.entries(cells)) {
      if (cell.truncated === false) fields.set(column, { state: "loaded", value: cell });
    }
    publish();
  }

  return {
    load({ projectId, rowIndex, columnId }: DetailTarget, cells: Record<string, Cell>) {
      if (disposed || (target?.projectId === projectId && target.rowIndex === rowIndex)) return;
      reset({ projectId, rowIndex, columnId }, cells);
    },
    setVisible(columns: readonly string[]) {
      if (!target) return;
      visible = columns;
      void loadVisible();
    },
    retry(column: string) {
      if (fields.get(column)?.state !== "error") return;
      fields.delete(column);
      publish();
      void loadVisible();
    },
    clear() { reset(null); },
    dispose() {
      if (disposed) return;
      disposed = true;
      reset(null);
    },
  };
}
