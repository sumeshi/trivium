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
