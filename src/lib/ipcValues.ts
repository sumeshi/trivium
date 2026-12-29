import { CELL_KINDS, type CellKind } from "./generated/engine.ts";
import type { Cell } from "./types";

export function isCellKind(value: unknown): value is CellKind {
  return CELL_KINDS.some(kind => kind === value);
}

export function exactKind(cell: Cell | undefined): CellKind | undefined {
  return cell?.kind === "string" && !cell.jsonString ? undefined : cell?.kind;
}

export type CellLiteral = { projectId: string; columnId: string; value: string; kind?: CellKind };

export function cellLiteral(projectId: string, columnId: string, value: string, kind?: CellKind): CellLiteral {
  return { projectId, columnId, value, ...(kind && { kind }) };
}

/** Escape literal markers and the quotes used to distinguish them. */
export function displayString(text: string, missing = "—"): string {
  return text === "null" || text === missing || text.startsWith('"') ? JSON.stringify(text) : text;
}

const LABEL_EDGE = 256;

export function previewPrefix(text: string, limit: number): string {
  return text.slice(0, limit).replace(/[\uD800-\uDBFF]$/u, "");
}

/** Bound single-line layout while keeping identifiers at both ends and whole UTF-16 pairs. */
export function previewLabel(text: string): string {
  if (text.length <= LABEL_EDGE * 2) return text;
  const start = previewPrefix(text, LABEL_EDGE);
  const end = text.slice(-LABEL_EDGE).replace(/^[\uDC00-\uDFFF]/u, "");
  return `${start}…${end}`;
}

/** Compare labels as rendered by single-line controls without changing the source text. */
export function visibleLabel(text: string): string {
  return text.trim().replace(/\s+/g, " ");
}

/** Render exact-value labels without hiding whitespace or colliding with placeholders. */
export function exactValueLabel(value: string, emptyLabel: string, reservedLabel?: string,
  source?: { valueKind?: CellKind; quoted?: boolean }): string {
  if (source?.quoted) return JSON.stringify(value);
  if (source?.valueKind && source.valueKind !== "string") return value;
  if (value === "") return emptyLabel;
  const trimmed = value.trim();
  if (trimmed !== value || trimmed === emptyLabel || trimmed === reservedLabel || trimmed.startsWith('"')
    || / {2,}|[\x00-\x1f]/.test(value)) {
    return JSON.stringify(value);
  }
  return source ? displayString(value) : value;
}

/**
 * Text shown in the table and detail view.
 *
 * Empty strings stay blank, explicit nulls read "null", and a key absent from
 * the source record reads "—". The exact value is never parsed as a number.
 */
export function displayText(cell: Cell | null | undefined, layout: "row" | "detail" = "row"): string {
  if (!cell) return "";
  if (cell.kind === "null") return "null";
  if (cell.kind === "missing") return "—";
  const text = cell.text ?? "";
  if (cell.kind !== "string") return text;
  const multiline = text.includes("\n") || text.includes("\r");
  if (multiline && layout === "detail") return text;
  if (cell.quoted || multiline || text.includes("\t") || text.trim() !== text) return JSON.stringify(text);
  return displayString(text);
}

/**
 * Source text used for a dialog hint, copying, or filtering.
 *
 * This is the source representation, not the display decoration: an explicit
 * null copies as "null", while a missing key has no value to copy. Truncated
 * previews are initial hints only; copying and filtering require the full value.
 */
export function copyText(cell: Cell | null | undefined): string {
  if (!cell) return "";
  if (cell.kind === "null") return "null";
  if (cell.kind === "missing") return "";
  return cell.text ?? "";
}

export type CellCaches = {
  displayCache: Record<string, string>;
  /** Conservative estimate for source/display text and exact datetime metadata. */
  cellBytes: number;
};

export function previewText(cell: Cell): string {
  const text = displayText(cell);
  return cell.truncated ? `${text}…` : text;
}

export function buildCellCaches(
  cells: Record<string, Cell> | null | undefined
): CellCaches {
  const displayCache: Record<string, string> = Object.create(null);
  let cellBytes = 0;
  for (const column in cells) {
    if (!Object.hasOwn(cells, column)) continue;
    const cell = cells[column];
    const display = previewText(cell);
    const preview = copyText(cell);
    displayCache[column] = display;
    cellBytes += display.length + preview.length + (cell.datetime_nanos?.length ?? 0);
  }
  return { displayCache, cellBytes };
}
