import { CELL_KINDS, SIMPLE_FOLD, type CellKind } from "./generated/engine.ts";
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

/** Match JSON literals by spelling so even large numbers remain exact. */
export function jsonLiteralKind(value: string): CellKind | undefined {
  if (value === "true" || value === "false") return "bool";
  if (value === "null") return "null";
  if (/^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$/.test(value)) {
    return /[.eE]/.test(value) ? "float" : "int";
  }
  const array = value.startsWith("[") && value.endsWith("]");
  if (!array && !(value.startsWith("{") && value.endsWith("}"))) return;
  try {
    JSON.parse(value);
    return array ? "array" : "object";
  } catch { return; }
}

// Keep joiners and variation selectors intact for text shaping and emoji.
const hidden = /[\p{Bidi_Control}\u00ad\u200b\u2060-\u2064\ufeff\x00-\x08\x0b\x0c\x0e-\x1f\x7f-\x9f]/u;
const allHidden = new RegExp(hidden.source, "gu");

export function escapeControls(text: string): string {
  return hidden.test(text)
    ? text.replace(allHidden, char => "\\u" + char.charCodeAt(0).toString(16).padStart(4, "0"))
    : text;
}

export function quoteValue(value: string | readonly string[]): string {
  return escapeControls(JSON.stringify(value));
}

export function quoteIfHidden(text: string): string {
  return hidden.test(text) ? quoteValue(text) : text;
}

export function displayName(text: string): string {
  return exactValueLabel(text, "");
}

export function listItemLabel(name: string, reservedLabel?: string): string {
  return /[,"]/.test(name) ? quoteValue(name) : exactValueLabel(name, '""', reservedLabel);
}

/** Escape literal markers and the quotes used to distinguish them. */
export function displayString(text: string, missing = "—"): string {
  return text === "null" || text === missing || text.startsWith('"') ? quoteValue(text) : quoteIfHidden(text);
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

// The engine supplies non-ASCII case pairs. Never compile pasted text as a pattern.
const foldable = new RegExp("[A-Z" + Object.keys(SIMPLE_FOLD).join("") + "]", "gu");

function foldLabel(value: string) {
  if (!/[^\x00-\x7f]/.test(value)) return value.toLowerCase();
  return value.replace(foldable, ch => SIMPLE_FOLD[ch] ?? ch.toLowerCase());
}

export function labelMatcher(query: string) {
  const term = foldLabel(query.trim());
  return (label: string) => label.length >= term.length && foldLabel(label).includes(term);
}

/** Render exact-value labels without hiding whitespace or colliding with placeholders. */
export function exactValueLabel(value: string, emptyLabel: string, reservedLabel?: string,
  source?: { valueKind?: CellKind; quoted?: boolean }): string {
  if (source?.quoted) return quoteValue(value);
  if (source?.valueKind && source.valueKind !== "string") return escapeControls(value);
  if (value === "") return emptyLabel;
  const trimmed = value.trim();
  if (trimmed !== value || trimmed === emptyLabel || trimmed === reservedLabel || trimmed.startsWith('"')
    || / {2,}|[\r\n\t]/.test(value)) {
    return quoteValue(value);
  }
  return source ? displayString(value) : quoteIfHidden(value);
}

/**
 * Text shown in the table and detail view.
 *
 * Empty strings stay blank, explicit nulls read "null", and a key absent from
 * the source record reads "—". The exact value is never parsed as a number.
 */
export function displayText(cell: Cell | null | undefined, layout: "row" | "detail" = "row", decoded?: string): string {
  if (!cell) return "";
  if (cell.kind === "null") return "null";
  if (cell.kind === "missing") return "—";
  const text = decoded ?? cell.text ?? "";
  if (cell.kind !== "string") return escapeControls(text);
  const quoted = decoded === undefined ? cell.quoted : cell.jsonString && jsonLiteralKind(text) !== undefined;
  const multiline = text.includes("\n") || text.includes("\r");
  if (multiline && layout === "detail" && !quoted && !hidden.test(text) && /\S/.test(text)) return text;
  if (quoted || multiline || text.includes("\t") || text.trim() !== text) return quoteValue(text);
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

type CellCaches = {
  displayCache: Record<string, string>;
  /** Conservative estimate for source/display text and exact datetime metadata. */
  cellBytes: number;
};

export function previewText(cell: Cell, decoded?: string): string {
  const text = displayText(cell, "row", decoded);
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
