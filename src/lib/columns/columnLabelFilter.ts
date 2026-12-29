import type { ColumnMeta } from "../generated/engine";
import { exactValueLabel, quoteValue, visibleLabel } from "../ipcValues.ts";

export function columnLabelList(columns: readonly string[], labels: ReadonlyMap<string, string>): string {
  return columns.map(column => {
    const name = labels.get(column) ?? column;
    return /[,"]/.test(name) || /^all (?:data )?columns$/i.test(name)
      ? quoteValue(name) : exactValueLabel(name, '""');
  }).join(", ");
}

export function columnPickerLabels(columns: readonly ColumnMeta[]) {
  return new Map(columns.map(({ id, label }) => [id, label]));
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
  return columns.filter(column => {
    const label = labels.get(column) ?? column;
    return matcher.test(label) || (literal.includes(" ") && matcher.test(visibleLabel(label)));
  });
}
