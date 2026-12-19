import { writable } from "svelte/store";
import { errorMessage } from "../errors.ts";
import { describeAppliedFilters } from "../filters/appliedFilterSummary.ts";
import { buildCondition } from "../stores/condition.ts";
import { savedViewFromUnknown, viewStateWarnings } from "../workspace/viewStateMapping.ts";
import { waitForWorkspaceSave } from "../workspace/session.ts";
import { emptyFilters, queryFilters } from "../filters/searchScope.ts";
import type { Backend } from "../backend";
import type { LogInput } from "../generated/engine";
import type { LoadProjectResponse, ViewState } from "../types";
import { columnPickerLabels } from "../columns/columnLabelFilter.ts";
import { displayColumnOrder } from "../columns/columnLayoutActions.ts";
import { datetimeAnalysisColumns } from "./analysisColumns.ts";

export const temporaryHint = 'Closing this tab discards the temporary data and its annotations.';

export type Investigation = { mode: "search" | "timeline" | "compare"; value?: string };
export type RowTarget = { projectId: string; rowIndex: number };
export interface OpenLog {
  id: string;
  name: string;
  columnsMeta: LoadProjectResponse["columns_meta"];
  view?: ViewState;
  matchCount?: number;
  temporary?: boolean;
}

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
  const short = ({ name, id }: Pick<OpenLog, "id" | "name">) => `${name} [${id.slice(0, 8)}]`;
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

export type LogResult = { input?: LogInput; error?: string };

export function logResults(logs: readonly OpenLog[]) {
  return new Map(logs.map(log => [log.id, writable<LogResult>({})]));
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

export async function configureLog(api: Pick<Backend, "loadViewState">, log: OpenLog,
  kinds: LoadProjectResponse["column_kinds"]) {
  const ids = log.columnsMeta.map(c => c.id);
  let state = log.view;
  const unavailable = "Open this tab first to review its saved settings.";
  if (!state) {
    await waitForWorkspaceSave(log.id);
    const saved = await api.loadViewState({ projectId: log.id });
    if (saved.status === "ok" && saved.state) state = saved.state;
    else if (saved.status !== "missing") throw new Error(unavailable);
  }
  const view = state && savedViewFromUnknown(state, ids);
  if (state && (!view || (!log.view && viewStateWarnings(state, ids).length))) {
    throw new Error(unavailable);
  }
  const searchColumns = [...new Set(view?.searchColumns)];
  const filters = view ? queryFilters({
    ...view, searchColumns,
    condition: buildCondition(view.condition, searchColumns.length ? searchColumns : ids),
  }) : emptyFilters();
  const labels = columnPickerLabels(ids, new Map(log.columnsMeta.map(c => [c.id, c.label])));
  const columns = displayColumnOrder(ids, view?.columnOrder ?? []);
  const hidden = new Set(view?.hiddenColumns);
  const times = datetimeAnalysisColumns(columns, kinds).inferred;
  const visibleTime = times.find(id => !hidden.has(id));
  return {
    ...log, filters, columns, labels, hidden, times, time: visibleTime ?? times[0] ?? "",
    enabled: !!visibleTime && !log.temporary,
    filterSummary: describeAppliedFilters(filters, labels),
  };
}

export type LogSource = Awaited<ReturnType<typeof configureLog>>;

export function eventColumns(log: LogSource) {
  return log.columns.filter(id => id !== log.time);
}

export async function countLog(api: Backend, log: OpenLog, literal: string, requestId: string,
  filters = emptyFilters(), time?: string): Promise<LogInput> {
  const query = { projectId: log.id, filters, literal, time: time ?? null };
  const count = await api.countLog({ ...query, requestId });
  return { ...query, ...count, name: log.name, fields: [] };
}
