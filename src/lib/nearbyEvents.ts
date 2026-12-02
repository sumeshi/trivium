import type { AppliedFilters } from "./components/project_view/state";
import type { Cell, ColumnKind } from "./types";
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
}

export interface NearbyWindow extends NearbyIntent {
  start: string;
  end: string;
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

const FIRST_NANOSECOND = -(1n << 63n);
const LAST_NANOSECOND = (1n << 63n) - 1n;

/** Use the exact UTC nanoseconds supplied by the engine, including pre-epoch timestamps. */
export function makeNearbyWindow(intent: NearbyIntent, timestamp: string | null | undefined): NearbyWindow | null {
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

export function nearbyFilters(window: NearbyWindow): AppliedFilters {
  const column = window.columnId;
  return {
    search: "", searchColumns: [], flag: "all", bookmarkedOnly: false,
    condition: {
      kind: "and",
      children: [
        { column, op: "ge", values: [window.start], negated: false },
        { column, op: "le", values: [window.end], negated: false },
      ],
    },
  };
}
