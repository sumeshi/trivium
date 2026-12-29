import { diffChars, diffWordsWithSpace } from "diff";
import { escapeControls, exactValueLabel, quoteValue } from "../ipcValues.ts";
import type { Cell } from "../types";

export type ComparedRow = { index: number; cells: Record<string, Cell> };
export type Pattern = { indices: number[]; cells: Record<string, Cell> };

function compareValue(a: string | null, b: string | null) {
  if (a === b) return 0;
  if (a === null) return -1;
  if (b === null) return 1;
  return a < b ? -1 : 1;
}

export function groupRows(rows: ComparedRow[], fields: string[]): Pattern[] {
  if (!rows.length) return [];
  const groups = [rows.slice()];
  for (const id of fields) {
    if (groups.length === rows.length) break;
    // Only split rows that still match on every preceding field.
    for (let i = groups.length - 1; i >= 0; i--) {
      const group = groups[i];
      if (group.length === 1) continue;
      const first = group[0].cells[id];
      if (group.every(row => !differs(first, row.cells[id]))) continue;
      group.sort((a, b) => compareValue(a.cells[id]?.kind ?? null, b.cells[id]?.kind ?? null)
        || compareValue(a.cells[id]?.text ?? null, b.cells[id]?.text ?? null));
      const parts: ComparedRow[][] = [];
      for (const row of group) {
        const part = parts.at(-1);
        if (part && !differs(part[0].cells[id], row.cells[id])) part.push(row);
        else parts.push([row]);
      }
      groups.splice(i, 1, ...parts);
    }
  }
  groups.sort((a, b) => rows.indexOf(a[0]) - rows.indexOf(b[0]));
  return groups.map(group => ({ indices: group.map(row => row.index), cells: group[0].cells }));
}

export function differs(a?: Cell, b?: Cell) {
  return a?.kind !== b?.kind || a?.text !== b?.text;
}

function cellText(cell: Cell | undefined, mixed: boolean) {
  if (cell?.text == null) return cell?.kind === "null" ? "(null)" : "(missing)";
  if (cell.kind !== "string") return escapeControls(cell.text);
  if (cell.text && (mixed || cell.quoted || cell.text === "(missing)")) return quoteValue(cell.text);
  return exactValueLabel(cell.text, "(empty)", "(null)");
}

type Segment = { text: string; changed: boolean };

export function changeMarker(text: string): string | undefined {
  if (!text) return "Text removed";
  if (/[^\p{Default_Ignorable_Code_Point}\p{Cc}]/u.test(text)) return undefined;
  const codes: string[] = [];
  for (const char of text) {
    if (codes.length === 8) {
      codes.push("…");
      break;
    }
    codes.push("U+" + char.codePointAt(0)!.toString(16).toUpperCase().padStart(4, "0"));
  }
  return `Invisible change (${codes.join(" ")})`;
}

export function difference(base?: Cell, cell?: Cell, mixed = false): Segment[] {
  const text = cellText(cell, mixed);
  if (!differs(base, cell)) return [{ text, changed: false }];
  if (base?.kind !== cell?.kind || !base?.text || !cell?.text) {
    return [{ text, changed: true }];
  }
  const parts = textDifference(base.text, cell.text);
  if (text === cell.text) return parts;
  if (cell.kind !== "string") return parts.map(part => ({ ...part, text: escapeControls(part.text) }));
  // Quoting and escaping belong to the display, not the edit sequence.
  const quote = { text: '"', changed: false };
  return [quote, ...parts.map(part => ({ ...part, text: quoteValue(part.text).slice(1, -1) })), quote];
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
