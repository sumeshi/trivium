import type { AppliedFilters } from "./components/project_view/state";
import type { Cell, ColumnKind, ConditionNode } from "./types";
import { formatTimelineNanos } from "./timelineRange.ts";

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
  matchColumnId?: string;
}

type NearbyAnchor = Omit<NearbyIntent, "matchColumnId">;

export interface NearbyWindow extends NearbyAnchor {
  start: string;
  end: string;
  match?: { columnId: string; value: string };
}

export function nearbyTimeColumns(
  columns: readonly string[],
  kinds: Readonly<Record<string, ColumnKind>>,
  preferred?: string,
  cells?: Readonly<Record<string, Cell>>,
): string[] {
  const timestamps = columns.filter(column => kinds[column] === "datetime" || cells?.[column]?.datetime_nanos != null);
  const first = preferred && timestamps.includes(preferred) ? preferred
    : timestamps.find(column => cells?.[column]?.datetime_nanos != null);
  return first && timestamps[0] !== first
    ? [first, ...timestamps.filter(column => column !== first)] : timestamps;
}

/** Source order identifies duplicate CSV headers and includes hidden columns. */
export function nearbyScopeColumns(columns: readonly string[], labels: ReadonlyMap<string, string>) {
  const names = columns.map(id => labels.get(id) ?? id);
  const counts = new Map<string, number>();
  for (const name of names) counts.set(name, (counts.get(name) ?? 0) + 1);
  return columns.map((id, index) => ({
    id,
    label: (counts.get(names[index]) ?? 0) > 1 ? `${names[index]} (column ${index + 1})` : names[index],
  }));
}

const FIRST_NANOSECOND = -(1n << 63n);
const LAST_NANOSECOND = (1n << 63n) - 1n;

/** Use the exact UTC nanoseconds supplied by the engine, including pre-epoch timestamps. */
export function makeNearbyWindow(intent: NearbyAnchor, timestamp: string | null | undefined): NearbyWindow | null {
  if (!timestamp || !/^-?\d+$/.test(timestamp)) return null;
  const anchor = BigInt(timestamp);
  if (anchor < FIRST_NANOSECOND || anchor > LAST_NANOSECOND) return null;
  const radius = BigInt(intent.minutes) * 60_000_000_000n;
  const start = anchor - radius;
  const end = anchor + radius;
  return {
    ...intent,
    start: `${formatTimelineNanos(start < FIRST_NANOSECOND ? FIRST_NANOSECOND : start)}Z`,
    end: `${formatTimelineNanos(end > LAST_NANOSECOND ? LAST_NANOSECOND : end)}Z`,
  };
}

/** Keep the exact source value, including its case and surrounding whitespace. */
export function nearbyMatchValue(cell: Cell): string | null {
  const value = cell.text;
  return cell.truncated || cell.kind === "null" || cell.kind === "missing" || !value?.trim() ? null : value;
}

export function nearbyFilters(window: NearbyWindow): AppliedFilters {
  const column = window.columnId;
  const children: ConditionNode[] = [
    { column, op: "ge", values: [window.start], negated: false },
    { column, op: "le", values: [window.end], negated: false },
  ];
  if (window.match) {
    children.push({ column: window.match.columnId, op: "eq", values: [window.match.value], negated: false });
  }
  return {
    search: "", searchColumns: [], flag: "all", bookmarkedOnly: false,
    condition: { kind: "and", children },
  };
}
