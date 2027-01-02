import type { Cell, ColumnKind } from "../types";
import type { OpenNearbyCsvPayload } from "../generated/engine";

export const NEARBY_DURATIONS = [
  { minutes: 5, label: "±5 min" },
  { minutes: 30, label: "±30 min" },
  { minutes: 60, label: "±1 hour" },
] as const;

export type NearbyMinutes = typeof NEARBY_DURATIONS[number]["minutes"];

export interface NearbyIntent extends OpenNearbyCsvPayload {
  minutes: NearbyMinutes;
}

export function isVisibleNearbyTimestamp(
  column: string, cell: Cell | undefined, hiddenColumns?: ReadonlySet<string>,
): boolean {
  return cell?.datetime_nanos != null && !hiddenColumns?.has(column);
}

export function nearbyTimeColumns(
  columns: readonly string[],
  kinds: Readonly<Record<string, ColumnKind>>,
  preferred?: string,
  cells?: Readonly<Record<string, Cell>>,
  hiddenColumns?: ReadonlySet<string>,
  mixedTimeColumns?: ReadonlySet<string>,
): string[] {
  const timestamps = columns.filter(column => kinds[column] === "datetime" ||
    isVisibleNearbyTimestamp(column, cells?.[column], hiddenColumns) ||
    (mixedTimeColumns?.has(column) && !cells?.[column]));
  const preferredColumn = preferred && timestamps.includes(preferred) ? preferred : undefined;
  const first = preferredColumn && cells?.[preferredColumn]?.datetime_nanos != null ? preferredColumn
    : timestamps.find(column => cells?.[column]?.datetime_nanos != null) ?? preferredColumn;
  return first && timestamps[0] !== first
    ? [first, ...timestamps.filter(column => column !== first)] : timestamps;
}
