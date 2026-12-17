import { formatTimelineNanos } from "./timelineRange.ts";
import { errorMessage } from "../errors.ts";
import { effectiveSearchColumns, emptyFilters } from "../filters/searchScope.ts";
import type { Backend } from "../backend";
import type { LogInput } from "../generated/engine";
import type { ConditionNode, LoadProjectResponse, QueryFilters } from "../types";
import { columnPickerLabels } from "../columns/columnLabelFilter.ts";
import { initialDatetimeColumn } from "./analysisColumns.ts";

export type Investigation = { mode: "search" | "timeline" | "compare"; value?: string; columnId?: string };
export type RowTarget = { projectId: string; rowIndex: number };
export type OpenLog = { id: string; name: string; filters?: QueryFilters };

export type LogOrigins = { source: string } | { timeline: ReadonlyMap<string, string> };

export async function readOrigin(api: Backend, origins: LogOrigins, columns: readonly string[],
  { projectId, rowIndex }: RowTarget, requestId: string): Promise<RowTarget> {
  // Matches prepend the source row. Timelines start with Timestamp, Source, Row.
  const columnIds = "source" in origins ? columns.slice(0, 1) : columns.slice(1, 3);
  const cells = await api.getRowCells({ projectId, rowIndex, columnIds, requestId });
  const id = "source" in origins ? origins.source : origins.timeline.get(cells[columnIds[0]]?.text ?? "");
  const number = Number(cells[columnIds[columnIds.length - 1]]?.text);
  if (!id || !Number.isSafeInteger(number) || number < 1) throw new Error("Source row unavailable.");
  return { projectId: id, rowIndex: number - 1 };
}

export function logLabels(logs: Pick<OpenLog, "id" | "name">[]): Map<string, string> {
  const names = new Map<string, number>();
  const prefixes = new Map<string, number>();
  const short = ({ name, id }: OpenLog) => `${name} [${id.slice(0, 8)}]`;
  for (const log of logs) {
    names.set(log.name, (names.get(log.name) ?? 0) + 1);
    const prefix = short(log);
    prefixes.set(prefix, (prefixes.get(prefix) ?? 0) + 1);
  }
  const labels = new Map<string, string>();
  for (const log of logs) {
    if (names.get(log.name) === 1) continue;
    const prefix = short(log);
    let label = prefixes.get(prefix) === 1 ? prefix : `${log.name} [${log.id}]`;
    while (names.has(label)) label += ` [${log.id}]`;
    labels.set(log.id, label);
  }
  return labels;
}

export async function scanLogs<T extends OpenLog, R>(
  logs: readonly T[], current: () => boolean, read: (log: T) => Promise<R>,
  success: (log: T, value: R) => void, failure: (log: T, message: string) => void,
) {
  for (const log of logs) {
    if (!current()) return;
    let result: R;
    try { result = await read(log); }
    catch (error) {
      if (current()) failure(log, errorMessage(error));
      continue;
    }
    if (current()) success(log, result);
  }
}

export function configureLog(log: OpenLog, detail: LoadProjectResponse, clicked?: string) {
  const { columns, column_kinds, columns_meta } = detail;
  const time = initialDatetimeColumn(columns, column_kinds);
  const labels = columnPickerLabels(columns, new Map(columns_meta.map(c => [c.id, c.label])));
  const fields = columns.filter(id => id !== time).slice(0, 5);
  if (clicked && columns.includes(clicked) && !fields.includes(clicked)) fields.push(clicked);
  return { ...log, columns, labels, time, enabled: !!time, fields };
}

export type LogSource = ReturnType<typeof configureLog>;

// The engine skips unparseable cells when comparing against a timestamp.
const earliestInstant = formatTimelineNanos(-(1n << 63n)) + "Z";

export function logFilters(log: OpenLog, literal: string, within: boolean, time?: string): QueryFilters {
  const filters = within ? log.filters : emptyFilters();
  if (!filters) throw new Error(`Open ${log.name} first to load its filters.`);
  const searchColumns = effectiveSearchColumns(filters.search, filters.searchColumns, filters.condition);
  const rules: ConditionNode[] = filters.condition ? [filters.condition] : [];
  if (literal) rules.push({ column: "", op: "contains", values: [literal], negated: false });
  if (time) rules.push({ column: time, op: "ge", values: [earliestInstant], negated: false });
  return { ...filters, searchColumns, condition: rules.length <= 1 ? rules[0] ?? null : { kind: "and", children: rules } };
}

export async function countLog(api: Backend, log: OpenLog, literal: string, requestId: string,
  within = false, time?: string): Promise<LogInput> {
  if (within && !log.filters) {
    const saved = await api.loadViewState({ projectId: log.id });
    if (saved.status === "missing") within = false;
  }
  const filters = logFilters(log, literal, within, time);
  const page = await api.queryProjectRows({
    ...filters, projectId: log.id, pageColumns: [],
    sortKey: null, sortDirection: "asc", offset: 0, limit: 1, requestId,
  });
  return { projectId: log.id, name: log.name, time: time ?? null, filters, fields: [],
    expectedCount: page.total_filtered_rows, expectedResultToken: page.result_token ?? null };
}
