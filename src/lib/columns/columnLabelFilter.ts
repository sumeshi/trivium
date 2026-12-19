import type { ColumnMeta } from "../generated/engine";
import { exactValueLabel } from "../ipcValues.ts";
import { normalizeSearchText } from "../filters/searchScope.ts";

export function columnLabelList(columns: readonly string[], labels: ReadonlyMap<string, string>): string {
  return columns.map(column => {
    const name = labels.get(column) ?? column;
    return /[,"]/.test(name) || /^all (?:data )?columns$/i.test(name)
      ? JSON.stringify(name) : exactValueLabel(name, '""');
  }).join(", ");
}

/** Keep unnamed and repeated headings distinct by their original positions. */
export function columnDisplayNames(headings: readonly string[], positions: (number | undefined)[] = []): string[] {
  const counts = new Map<string, number>();
  for (const name of headings) counts.set(name, (counts.get(name) ?? 0) + 1);
  return headings.map((name, index) => {
    const blank = !normalizeSearchText(name);
    if (!blank && positions[index] === undefined && counts.get(name) === 1) return name;
    const position = `column ${positions[index] ?? index + 1}`;
    const suffix = blank ? " (unnamed)" : ` (${position})`;
    let label = blank ? position : name + suffix;
    while (counts.has(label)) label += suffix;
    return label;
  });
}

export function columnPickerLabels(columns: readonly string[], metadata: readonly ColumnMeta[]): Map<string, string> {
  const byId = new Map(metadata.map(c => [c.id, c]));
  const ordered = columns.map(id => byId.get(id));
  const names = columnDisplayNames(
    ordered.map((c, i) => c?.source === "" ? "" : c?.label ?? columns[i]),
    ordered.map(c => c?.source_position),
  );
  return new Map(columns.map((id, index) => [id, names[index]]));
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
