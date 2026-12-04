import type { LocateProjectRowResponse, QueryProjectRowsResponse } from "../../backend";
import type { ProjectRow, QuerySpec } from "../../types";
import type { DetailTarget } from "./rowDetails";
import { errorMessage } from "../../errors.ts";
import { annotationChangeAffectsResult } from "../../workspaceAnnotations.ts";

export interface DetailResultScope {
  /** Includes project, result generation, filters, sort and annotation version. */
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
  read: (scope: DetailResultScope, offset: number, limit: number) => Promise<QueryProjectRowsResponse>;
  cancel: () => void;
  changed: (state: DetailNavigationState) => void;
  open: (row: ProjectRow) => void;
}

/** Result positions navigate; original row ids identify the displayed records. */
export function createRowDetailsNavigation(options: NavigationOptions) {
  let generation = 0;
  let disposed = false;
  let scope: DetailResultScope | null = null;
  let target: DetailTarget | null = null;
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
    state = { busy: false, position: null, total: 0, error: "" };
    publish();
  };

  return {
    async load(next: DetailTarget, result: DetailResultScope) {
      if (disposed) return;
      if (target?.projectId === next.projectId && target.rowIndex === next.rowIndex && scope?.key === result.key) return;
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
        state.position = located.position;
        state.total = located.total_filtered_rows;
        if (located.position === null) state.error = "This row is not in the current results.";
      } catch (error) {
        if (!isCurrent(ticket)) return;
        state.error = errorMessage(error, "Failed to locate this row in the current results.");
      } finally {
        if (isCurrent(ticket)) { state.busy = false; publish(); }
      }
    },
    async move(direction: -1 | 1) {
      if (!scope || !target || state.busy || state.position === null || !isCurrent(generation)) return;
      let anchor = state.position;
      if (anchor + direction < 0 || anchor + direction >= state.total) return;
      const anchorRow = target.rowIndex;
      const ticket = generation;
      const activeScope = scope;
      const verifyAnchor = annotationChangeAffectsResult(activeScope.query);
      state.busy = true;
      state.error = "";
      publish();
      try {
        const limit = verifyAnchor ? 2 : 1;
        for (let attempt = 0; attempt < (verifyAnchor ? 2 : 1); attempt += 1) {
          const position = anchor + direction;
          if (position < 0 || position >= state.total) return;
          const offset = verifyAnchor ? Math.min(anchor, position) : position;
          const response = await options.read(activeScope, offset, limit);
          if (!isCurrent(ticket)) return;
          if (response.offset !== offset || response.rows.length > limit) break;
          state.total = response.total_filtered_rows;
          if (verifyAnchor && response.rows[anchor - offset]?.row_index !== anchorRow) {
            if (attempt > 0) break;
            const located = await options.locate(activeScope, anchorRow);
            if (!isCurrent(ticket)) return;
            state.position = located.position;
            state.total = located.total_filtered_rows;
            if (located.position === null) {
              state.error = "This row is not in the current results.";
              return;
            }
            anchor = located.position;
            continue;
          }
          const row = response.rows[position - offset];
          if (!row) {
            if (verifyAnchor && position >= state.total) return;
            break;
          }
          target = { ...target, rowIndex: row.row_index };
          state.position = position;
          state.busy = false;
          options.open(row);
          publish();
          return;
        }
        state.error = "The result changed. Reopen the row to continue.";
      } catch (error) {
        if (!isCurrent(ticket)) return;
        state.error = errorMessage(error, "Failed to load the adjacent row.");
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
