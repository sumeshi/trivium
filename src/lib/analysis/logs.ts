import type { QueryProjectRowsArgs, QueryProjectRowsResponse } from "../backend";
import type { ConditionNode, LoadProjectResponse, ProjectRow, QueryFilters } from "../types";
import { columnPickerLabels } from "../columns/columnLabelFilter.ts";
import { formatTimelineNanos } from "./timelineRange.ts";
import { initialDatetimeColumn } from "./analysisColumns.ts";

export type Investigation = { mode: "search" | "timeline" | "compare"; value?: string };
export type RowTarget = { projectId: string; rowIndex: number };
export type OpenLog = { id: string; name: string; filters?: QueryFilters };

export function configureLog(log: OpenLog, detail: LoadProjectResponse) {
  const { columns, column_kinds, columns_meta } = detail;
  const time = initialDatetimeColumn(columns, column_kinds);
  const labels = columnPickerLabels(columns, new Map(columns_meta.map(c => [c.id, c.label])));
  return { ...log, columns, labels, time, enabled: true, fields: columns.slice(0, 5) };
}

export type LogSource = ReturnType<typeof configureLog>;
export type LogEvent = { log: LogSource; row: ProjectRow; time?: bigint };
type Cursor = { offset: number; token?: string; total?: number };
type Read = (args: QueryProjectRowsArgs) => Promise<QueryProjectRowsResponse>;

// An ordered date bound excludes unparseable values before sorting and paging.
const earliestInstant = formatTimelineNanos(-(1n << 63n)) + "Z";

function filtersFor(log: LogSource, literal: string, within: boolean, timeline: boolean): QueryFilters {
  const filters: QueryFilters | undefined = within ? log.filters : {
    search: "", flagFilter: "all", bookmarkedOnly: false, searchColumns: [], condition: null,
  };
  if (!filters) throw new Error(`Open ${log.name} first to load its filters.`);
  const rules: ConditionNode[] = filters.condition ? [filters.condition] : [];
  if (literal) rules.push({ column: "", op: "contains", values: [literal], negated: false });
  if (timeline) rules.push({ column: log.time, op: "ge", values: [earliestInstant], negated: false });
  return { ...filters, condition: rules.length > 1 ? { kind: "and", children: rules } : rules[0] ?? null };
}

export async function logPage(read: Read, logs: LogSource[], literal: string, within: boolean,
  timeline: boolean, start: Cursor[] = [], limit = 40) {
  const cursors: Cursor[] = logs.map((_, i) => start[i] ? { ...start[i] } : { offset: 0 });
  async function* stream(log: LogSource, cursor: Cursor): AsyncGenerator<LogEvent> {
    const filters = filtersFor(log, literal, within, timeline);
    const pageColumns = [...new Set([...log.fields, ...(timeline ? [log.time] : [])])];
    while (cursor.total === undefined || cursor.offset < cursor.total) {
      const page = await read({
        projectId: log.id, ...filters, sortKey: timeline ? log.time : null, sortDirection: "asc",
        pageColumns, offset: cursor.offset, limit,
      });
      if (cursor.total !== undefined && (cursor.token !== page.result_token || cursor.total !== page.total_filtered_rows)) {
        throw new Error(`${log.name} changed. Run the query again.`);
      }
      cursor.total = page.total_filtered_rows;
      cursor.token = page.result_token;
      if (!page.rows.length && cursor.offset < cursor.total) throw new Error(`Cannot load rows from ${log.name}.`);
      for (const row of page.rows) {
        const nanos = timeline ? row.cells[log.time]?.datetime_nanos : undefined;
        if (!timeline || nanos != null) yield { log, row, time: nanos == null ? undefined : BigInt(nanos) };
        cursor.offset++;
      }
    }
  }

  // Only advance the winning stream. Unconsumed heads belong to the next page.
  const streams = logs.map((log, i) => stream(log, cursors[i]));
  const heads: (LogEvent | undefined)[] = [];
  for (const source of streams) heads.push((await source.next()).value);
  const events: LogEvent[] = [];
  while (events.length < limit) {
    let first = -1;
    for (const [i, head] of heads.entries()) {
      if (head && (first < 0 || (timeline && head.time! < heads[first]!.time!))) first = i;
    }
    if (first < 0) break;
    events.push(heads[first]!);
    if (events.length === limit) {
      cursors[first].offset++;
      break;
    }
    heads[first] = (await streams[first].next()).value;
  }
  return { events, cursors, more: cursors.some(c => c.offset < (c.total ?? 0)) };
}
