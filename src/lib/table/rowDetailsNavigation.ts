import type { LocateProjectRowResponse, QueryProjectRowsResponse } from "../backend";
import type { ProjectRow, QuerySpec } from "../types";
import type { DetailTarget } from "./rowDetails";
import { errorMessage } from "../errors.ts";

export interface DetailResultScope {
  /** Includes result generation, filters, sort and relevant annotation changes. */
  key: string;
  projectId: string;
  query: QuerySpec;
  total: number;
}

export interface DetailNavigationState {
  busy: boolean;
  position: number | null;
  total: number;
  error: string;
}

interface NavigationOptions {
  current: () => { scope: string; projectId: string; rowIndex: number } | null;
  locate: (scope: DetailResultScope, rowIndex: number) => Promise<LocateProjectRowResponse>;
  prepareDetailRead: (projectId: string, columnId: string) => {
    pageColumns: string[];
    open: (row: ProjectRow, revision: number) => boolean;
  };
  read: (scope: DetailResultScope, offset: number, limit: number, pageColumns: string[]) => Promise<QueryProjectRowsResponse>;
  cancel: () => void;
  changed: (state: DetailNavigationState) => void;
}

/** Result positions navigate; original row ids identify the displayed records. */
export function createRowDetailsNavigation(options: NavigationOptions) {
  let generation = 0;
  let disposed = false;
  let scope: DetailResultScope | null = null;
  let target: DetailTarget | null = null;
  let resultToken: string | undefined;
  let state: DetailNavigationState = { busy: false, position: null, total: 0, error: "" };
  const publish = () => options.changed({ ...state });
  const isCurrent = (ticket: number) => {
    const current = options.current();
    return !disposed && ticket === generation && scope && target && current
      && current.scope === scope.key && current.projectId === target.projectId
      && current.rowIndex === target.rowIndex;
  };
  const clear = () => {
    generation += 1;
    options.cancel();
    scope = null;
    target = null;
    resultToken = undefined;
    state = { busy: false, position: null, total: 0, error: "" };
    publish();
  };
  const setLocation = (located: LocateProjectRowResponse) => {
    resultToken = located.result_token;
    state.position = located.position;
    state.total = located.total_filtered_rows;
    if (located.position === null) state.error = "This row is not in the current results.";
  };

  return {
    async load(next: DetailTarget, result: DetailResultScope) {
      if (disposed) return;
      if (target?.projectId === next.projectId && target.rowIndex === next.rowIndex
        && target.columnId === next.columnId && scope?.key === result.key) return;
      clear();
      target = { ...next };
      scope = result;
      const ticket = generation;
      // Table maps/counts can predate a just-saved annotation. Resolve the
      // original row against the current query once per opened row/scope.
      state = { busy: true, position: null, total: 0, error: "" };
      publish();
      try {
        const located = await options.locate(result, next.rowIndex);
        if (!isCurrent(ticket)) return;
        setLocation(located);
      } catch (error) {
        if (!isCurrent(ticket)) return;
        state.error = errorMessage(error, "Failed to locate this row in the current results.");
      } finally {
        if (isCurrent(ticket)) { state.busy = false; publish(); }
      }
    },
    async move(direction: -1 | 1 | Pick<DetailTarget, "rowIndex" | "columnId">) {
      if (!scope || !target || state.busy || !isCurrent(generation)) return;
      if (typeof direction === "number" && state.position === null) return;
      const anchorRow = target.rowIndex;
      const columnId = typeof direction === "number" ? target.columnId : direction.columnId;
      const ticket = generation;
      const activeScope = scope;
      state.busy = true;
      state.error = "";
      publish();
      try {
        for (let attempt = 0; attempt < 2; attempt += 1) {
          const destination = typeof direction === "number" ? null : await options.locate(activeScope, direction.rowIndex);
          if (!isCurrent(ticket)) return;
          const position = typeof direction === "number" && state.position !== null
            ? state.position + direction : destination?.position;
          if (position == null) { state.error = "This row is not in the current results."; return; }
          if (position < 0 || position >= (destination?.total_filtered_rows ?? state.total)) return;
          const detail = options.prepareDetailRead(activeScope.projectId, columnId);
          const response = await options.read(activeScope, position, 1, detail.pageColumns);
          if (!isCurrent(ticket)) return;
          if (response.result_token !== (destination ? destination.result_token : resultToken)) {
            if (attempt > 0) break;
            if (destination) continue;
            const located = await options.locate(activeScope, anchorRow);
            if (!isCurrent(ticket)) return;
            setLocation(located);
            if (located.position === null) return;
            continue;
          }
          if (response.offset !== position || response.rows.length !== 1) break;
          const row = response.rows[0];
          if (typeof direction !== "number" && row.row_index !== direction.rowIndex) break;
          if (!detail.open(row, response.annotation_revision)) continue;
          resultToken = response.result_token;
          state.total = response.total_filtered_rows;
          target = { ...target, rowIndex: row.row_index, columnId };
          state.position = position;
          state.busy = false;
          publish();
          return;
        }
        state.error = "The result changed. Reopen the row to continue.";
      } catch (error) {
        if (!isCurrent(ticket)) return;
        state.error = errorMessage(error, "Failed to load the requested row.");
      } finally {
        if (isCurrent(ticket)) { state.busy = false; publish(); }
      }
    },
    clear,
    dispose() {
      if (disposed) return;
      clear();
      disposed = true;
    },
  };
}
