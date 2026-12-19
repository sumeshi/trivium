import type { ColumnMeta } from "../generated/engine";
import { exactValueLabel } from "../ipcValues.ts";

export function columnLabelList(columns: readonly string[], labels: ReadonlyMap<string, string>): string {
  return columns.map(column => {
    const name = labels.get(column) ?? column;
    return /[,"]/.test(name) || /^all (?:data )?columns$/i.test(name)
      ? JSON.stringify(name) : exactValueLabel(name, '""');
  }).join(", ");
}

export function columnPickerLabels(columns: readonly string[], metadata: readonly ColumnMeta[]): Map<string, string> {
  const labels = new Map(metadata.map(column => [column.id, column.label]));
  return new Map(columns.map(id => [id, labels.get(id) ?? id]));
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
  return columns.filter(column => matcher.test(labels.get(column) ?? column));
}
