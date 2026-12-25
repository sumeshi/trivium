type LogName = { id: string; name: string };

export function shortLogLabel({ name, id }: LogName): string {
  return `${name} [${id.slice(0, 8)}]`;
}

export function logLabels(logs: LogName[]): Map<string, string> {
  const names = new Map<string, number>();
  const prefixes = new Map<string, number>();
  for (const log of logs) {
    names.set(log.name, (names.get(log.name) ?? 0) + 1);
    const prefix = shortLogLabel(log);
    prefixes.set(prefix, (prefixes.get(prefix) ?? 0) + 1);
  }
  const labels = new Map<string, string>();
  for (const log of logs) {
    if (names.get(log.name) === 1) continue;
    const prefix = shortLogLabel(log);
    let label = prefixes.get(prefix) === 1 ? prefix : `${log.name} [${log.id}]`;
    while (names.has(label)) label += ` [${log.id}]`;
    labels.set(log.id, label);
  }
  return labels;
}
