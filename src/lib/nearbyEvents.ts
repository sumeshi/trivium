import type { Cell, ColumnKind } from "./types";

export const NEARBY_DURATIONS = [
  { minutes: 5, label: "±5 min" },
  { minutes: 30, label: "±30 min" },
  { minutes: 60, label: "±1 hour" },
] as const;

export type NearbyMinutes = typeof NEARBY_DURATIONS[number]["minutes"];

export interface NearbyIntent {
  projectId: string;
  rowIndex: number;
  columnId: string;
  minutes: NearbyMinutes;
}

export function nearbyTimeColumns(
  columns: readonly string[],
  kinds: Readonly<Record<string, ColumnKind>>,
  preferred?: string,
  cells?: Readonly<Record<string, Cell>>,
): string[] {
  const timestamps = columns.filter(column => kinds[column] === "datetime" || cells?.[column]?.datetime_nanos != null);
  const preferredColumn = preferred && timestamps.includes(preferred) ? preferred : undefined;
  const first = preferredColumn && cells?.[preferredColumn]?.datetime_nanos != null ? preferredColumn
    : timestamps.find(column => cells?.[column]?.datetime_nanos != null) ?? preferredColumn;
  return first && timestamps[0] !== first
    ? [first, ...timestamps.filter(column => column !== first)] : timestamps;
}

/** Source order identifies duplicate CSV headers and includes hidden columns. */
export function nearbyColumnChoices(columns: readonly string[], labels: ReadonlyMap<string, string>) {
  const names = columns.map(id => labels.get(id) ?? id);
  const counts = new Map<string, number>();
  for (const name of names) counts.set(name, (counts.get(name) ?? 0) + 1);
  return columns.map((id, index) => ({
    id,
    label: (counts.get(names[index]) ?? 0) > 1 ? `${names[index]} (column ${index + 1})` : names[index],
  }));
}
