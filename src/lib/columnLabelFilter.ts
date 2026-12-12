import { exactValueLabel } from "./ipcValues.ts";

export function columnLabelList(columns: readonly string[], labels: ReadonlyMap<string, string>): string {
  return columns.map(column => {
    const name = labels.get(column) ?? column;
    return /[,"]/.test(name) || /^all (?:data )?columns$/i.test(name)
      ? JSON.stringify(name) : exactValueLabel(name, '""');
  }).join(", ");
}

/** Label column choices by source position when the displayed names repeat. */
export function columnPickerLabels(columns: readonly string[], labels: ReadonlyMap<string, string>): Map<string, string> {
  const names = columns.map(id => labels.get(id) ?? id);
  const counts = new Map<string, number>();
  for (const name of names) counts.set(name, (counts.get(name) ?? 0) + 1);
  return new Map(columns.map((id, index) => {
    const name = names[index];
    if (counts.get(name) === 1) return [id, name];
    const suffix = ` (column ${index + 1})`;
    let label = name + suffix;
    while (counts.has(label)) label += suffix;
    return [id, label];
  }));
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
