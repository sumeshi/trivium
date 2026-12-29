import type { ColumnMeta } from "../generated/engine";
import { displayName, listItemLabel, quoteValue, visibleLabel } from "../ipcValues.ts";

class ColumnLabels extends Map<string, string> {
  readonly originals = new Map<string, string>();
}

export function originalColumnLabel(labels: ReadonlyMap<string, string>, id: string): string {
  const original = labels instanceof ColumnLabels ? labels.originals.get(id) : undefined;
  return original ?? labels.get(id) ?? id;
}

export function columnLabelList(columns: readonly string[], labels: ReadonlyMap<string, string>, emptyLabel = ""): string {
  return columns.map(column => {
    const name = originalColumnLabel(labels, column);
    return /^all (?:data )?columns$/i.test(name) ? quoteValue(name) : listItemLabel(name, emptyLabel);
  }).join(", ") || emptyLabel;
}

export function columnPickerLabels(columns: readonly Pick<ColumnMeta, "id" | "label">[]) {
  const labels = new ColumnLabels();
  for (const { id, label } of columns) {
    const text = displayName(label);
    labels.set(id, text);
    if (text !== label) labels.originals.set(id, label);
  }
  return labels;
}

export function columnOptions(columns: readonly string[], value: string, expanded: boolean) {
  if (expanded) return columns;
  return value && columns.includes(value) ? [value] : [];
}

export function filterColumnLabels(
  columns: readonly string[],
  labels: ReadonlyMap<string, string>,
  query: string,
): string[] {
  // Unicode ignore-case uses simple case folding, like the engine's scoped
  // search. Escaping keeps column lookup literal.
  const literal = query.trim().replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const matcher = new RegExp(literal, "iu");
  const originals = labels instanceof ColumnLabels ? labels.originals : undefined;
  return columns.filter(column => {
    const label = labels.get(column) ?? column;
    const original = originals?.get(column);
    return matcher.test(label) || (original !== undefined && matcher.test(original))
      || (literal.includes(" ") && matcher.test(visibleLabel(original ?? label)));
  });
}
