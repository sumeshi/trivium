import { displayName, visibleLabel } from "../ipcValues.ts";

type LogName = { id: string; name: string };
export type ProjectTab = LogName & { sourcePath: string | null; temporary?: boolean };

export function logNameKey(name: string): string {
  return visibleLabel(name).normalize();
}

export function logTitle(log: LogName, labels: ReadonlyMap<string, string>) {
  const name = displayName(log.name);
  const suffix = labels.get(log.id)?.slice(log.name.length) ?? "";
  return { name, suffix, label: name + suffix };
}

export function shortLogLabel({ name, id }: LogName): string {
  return `${name} [${id.slice(0, 8)}]`;
}

export function logLabels(logs: LogName[]): Map<string, string> {
  const names = new Map<string, number>();
  const prefixes = new Map<string, number>();
  for (const log of logs) {
    const name = logNameKey(log.name);
    names.set(name, (names.get(name) ?? 0) + 1);
    const prefix = logNameKey(shortLogLabel(log));
    prefixes.set(prefix, (prefixes.get(prefix) ?? 0) + 1);
  }
  const labels = new Map<string, string>();
  for (const log of logs) {
    if (names.get(logNameKey(log.name)) === 1) continue;
    const prefix = shortLogLabel(log);
    let label = prefixes.get(logNameKey(prefix)) === 1 ? prefix : `${log.name} [${log.id}]`;
    while (names.has(logNameKey(label))) label += ` [${log.id}]`;
    labels.set(log.id, label);
  }
  return labels;
}
