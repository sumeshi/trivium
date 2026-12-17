import type { Cell } from "../types";

export type ComparedRow = { index: number; cells: Record<string, Cell> };
export type Pattern = { indices: number[]; cells: Record<string, Cell> };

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

export function cellText(cell?: Cell) {
  return cell?.text === "" ? "(empty)" : cell?.text ?? `(${cell?.kind ?? "missing"})`;
}

export function difference(base: Cell, cell: Cell) {
  const text = cellText(cell);
  if (!differs(base, cell)) return { prefix: text, change: "", suffix: "" };
  if (base?.kind !== cell?.kind || !base?.text || !cell?.text) {
    return { prefix: "", change: text, suffix: "" };
  }
  const left = base.text, right = cell.text;
  let i = 0, j = 0;
  while (i < Math.min(left.length, right.length) && left[i] === right[i]) i++;
  if (/[\uD800-\uDBFF]/.test(right[i - 1])) i--;
  while (j < Math.min(left.length, right.length) - i && left.at(-1 - j) === right.at(-1 - j)) j++;
  if (j && /[\uDC00-\uDFFF]/.test(right.at(-j)!)) j--;
  return { prefix: right.slice(0, i), change: right.slice(i, right.length - j) || "∅", suffix: right.slice(right.length - j) };
}
