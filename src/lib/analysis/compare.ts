import { diffChars, diffWordsWithSpace } from "diff";
import { exactValueLabel } from "../ipcValues.ts";
import { incompleteParents } from "../columns/jsonParents.ts";
import type { Cell } from "../types";

export const MAX_COMPARE_ROWS = 100;

export type ComparedRow = { index: number; cells: Record<string, Cell>; remainders?: Record<string, string> };
export type Pattern = { indices: number[]; cells: Record<string, Cell> };

export function groupRows(rows: ComparedRow[], fields: string[], parents?: { id: string; children: string[] }[]): Pattern[] {
  const patterns = new Map<string, Pattern>();
  const incomplete = incompleteParents(parents?.filter(parent => parent.children.length), fields);
  for (const { index, cells: source, remainders } of rows) {
    let cells = source;
    for (const { id } of incomplete) {
      const cell = source[id];
      if (cell?.kind !== "object" && !(cell?.kind === "mixed" && cell.text?.startsWith("{"))) continue;
      if (cells === source) cells = { ...source };
      cells[id] = { ...cell, text: remainders?.[id] ?? "{…}" };
    }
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
