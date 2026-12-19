import { diffChars, diffWordsWithSpace } from "diff";
import type { GetRowCellsResult, QueryProjectRowsResponse } from "../backend";
import { exactValueLabel } from "../ipcValues.ts";
import { isRowSelected, selectionCount, type RowSelection } from "../table/selection.ts";
import type { Cell } from "../types";

export const MAX_COMPARE_ROWS = 100;

export type ComparedRow = { index: number; cells: Record<string, Cell> };
export type Pattern = { indices: number[]; cells: Record<string, Cell> };

export async function loadComparison(selection: RowSelection, source: {
  readRows: (indices: number[]) => Promise<Record<number, GetRowCellsResult>>;
  readPage: (offset: number) => Promise<QueryProjectRowsResponse>;
  current: () => boolean;
}): Promise<ComparedRow[]> {
  const count = selectionCount(selection);
  if (count > MAX_COMPARE_ROWS) throw new Error(`Compare rows is limited to ${MAX_COMPARE_ROWS} rows.`);
  const changed = "The current results changed. Refresh the table and try again.";
  const indices: number[] = [];
  if (selection.all) {
    const { total, token } = selection.all;
    for (let offset = 0; offset < total;) {
      if (!source.current()) return [];
      const page = await source.readPage(offset);
      if (page.result_token !== token || page.total_filtered_rows !== total || page.offset !== offset || !page.rows.length) {
        throw new Error(changed);
      }
      for (const { row_index: index } of page.rows) {
        if (isRowSelected(selection, index)) indices.push(index);
      }
      offset += page.rows.length;
    }
    if (indices.length !== count) throw new Error(changed);
  } else {
    indices.push(...selection.ids);
  }
  if (!indices.length || !source.current()) return [];
  const rows = await source.readRows(indices);
  if (!source.current()) return [];
  return indices.map(index => {
    if (!rows[index]) throw new Error(changed);
    return { index, cells: rows[index] };
  });
}

export function groupRows(rows: ComparedRow[], fields: string[]): Pattern[] {
  const patterns = new Map<string, Pattern>();
  for (const { index, cells } of rows) {
    const key = JSON.stringify(fields.map(id => [cells[id]?.kind, cells[id]?.text]));
    const pattern = patterns.get(key);
    if (pattern) pattern.indices.push(index);
    else patterns.set(key, { indices: [index], cells });
  }
  return [...patterns.values()];
}

export function differs(a?: Cell, b?: Cell) {
  return a?.kind !== b?.kind || a?.text !== b?.text;
}

function cellText(cell: Cell | undefined, mixed: boolean) {
  if (cell?.text == null) return cell?.kind === "null" ? "(null)" : "(missing)";
  if (cell.kind === "mixed") return `${JSON.stringify(cell.text)} (mixed types)`;
  if (cell.kind !== "string") return cell.text;
  if (cell.text && (mixed || cell.text === "(missing)")) return JSON.stringify(cell.text);
  return exactValueLabel(cell.text, "(empty)", "(null)");
}

type Segment = { text: string; changed: boolean };

export function difference(base?: Cell, cell?: Cell, mixed = false): Segment[] {
  const text = cellText(cell, mixed);
  if (!differs(base, cell)) return [{ text, changed: false }];
  if (base?.kind !== cell?.kind || !base?.text || !cell?.text) {
    return [{ text, changed: true }];
  }
  const parts = textDifference(base.text, cell.text);
  if (text === cell.text) return parts;
  // Quoting and escaping belong to the display, not the edit sequence.
  const quote = { text: '"', changed: false };
  const end = cell.kind === "mixed" ? { text: '" (mixed types)', changed: false } : quote;
  return [quote, ...parts.map(part => ({ ...part, text: JSON.stringify(part.text).slice(1, -1) })), end];
}

function textDifference(left: string, right: string): Segment[] {
  let i = 0, j = 0;
  while (i < Math.min(left.length, right.length) && left[i] === right[i]) i++;
  if (/[\uD800-\uDBFF]/.test(right[i - 1])) i--;
  while (j < Math.min(left.length, right.length) - i && left.at(-1 - j) === right.at(-1 - j)) j++;
  if (j && /[\uDC00-\uDFFF]/.test(right.at(-j)!)) j--;
  const before = left.slice(i, left.length - j);
  const after = right.slice(i, right.length - j);
  const segments: Segment[] = [];
  if (i) segments.push({ text: right.slice(0, i), changed: false });

  // Bound both tokenization and edit distance when comparing large payloads in the WebView.
  const changes = before && after && before.length + after.length <= 256 * 1024
    ? diffChars(before, after, { maxEditLength: 32 }) ?? diffWordsWithSpace(before, after, { maxEditLength: 64 })
    : undefined;
  if (changes) {
    for (const [index, part] of changes.entries()) {
      if (part.removed && (changes[index - 1]?.added || changes[index + 1]?.added)) continue;
      segments.push({ text: part.removed ? "" : part.value, changed: part.added || part.removed });
    }
  } else {
    segments.push({ text: after, changed: true });
  }
  if (j) segments.push({ text: right.slice(-j), changed: false });
  return segments;
}
