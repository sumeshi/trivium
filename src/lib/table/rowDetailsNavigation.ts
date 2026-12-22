import type { LocateProjectRowResponse, QueryProjectRowsResponse } from "../backend";
import type { ProjectRow, QuerySpec } from "../types";
import type { DetailTarget } from "./rowDetails";
import { errorMessage } from "../errors.ts";
import { emptyFilters } from "../filters/searchScope.ts";
import { createLatestRequest } from "../utils/latestRequest.ts";

export interface DetailResultScope {
  /** Includes result generation, filters, sort and relevant annotation changes. */
  key: string;
  projectId: string;
  query: QuerySpec;
}

export interface DetailNavigationState {
  busy: boolean;
  position: number | null;
  total: number;
  error: string;
}

interface NavigationOptions {
  current: () => { scope: string; projectId: string; rowIndex: number; revision: number } | null;
  locate: (scope: DetailResultScope, rowIndex: number) => Promise<LocateProjectRowResponse>;
  prepareDetailRead: (projectId: string, columnId: string) => {
    pageColumns: string[];
    open: (row: ProjectRow, revision: number) => boolean;
    refresh: (revision: number, row?: ProjectRow) => void;
  };
  read: (scope: DetailResultScope, offset: number, limit: number, pageColumns: string[]) => Promise<QueryProjectRowsResponse>;
  cancel: () => void;
  changed: (state: DetailNavigationState) => void;
}

/** Result positions navigate; original row ids identify the displayed records. */
export function createRowDetailsNavigation(options: NavigationOptions) {
  const requests = createLatestRequest(options.cancel);
  let disposed = false;
  let scope: DetailResultScope | null = null;
  let target: DetailTarget | null = null;
  let location: Pick<LocateProjectRowResponse, "result_token" | "annotation_revision"> | undefined;
  let state: DetailNavigationState = { busy: false, position: null, total: 0, error: "" };
  const publish = () => options.changed({ ...state });
  const isCurrent = (ticket?: number) => {
    const current = options.current();
    return !disposed && (ticket === undefined || requests.isCurrent(ticket)) && scope && target && current
      && current.scope === scope.key && current.projectId === target.projectId
      && current.rowIndex === target.rowIndex;
  };
  const clear = () => {
    requests.invalidate();
    scope = null;
    target = null;
    location = undefined;
    state = { busy: false, position: null, total: 0, error: "" };
    publish();
  };
  const setLocation = (result: LocateProjectRowResponse | QueryProjectRowsResponse) => {
    const position = "position" in result ? result.position : result.offset;
    location = { result_token: result.result_token, annotation_revision: result.annotation_revision };
    state.position = position;
    state.total = result.total_filtered_rows;
    if (position === null) state.error = "This row is not in the current results.";
  };

  // Publishing a newer annotation revision can invalidate the table's result.
  // The dialog already knows its position if it came from that same revision.
  function acceptRevision(revision: number) {
    const current = options.current();
    if (scope && current && scope.key !== current.scope
      && current.revision === revision && location?.annotation_revision === revision) {
      scope = { ...scope, key: current.scope };
    }
  }

  // The row can have left the filter and no longer be present on any refreshed page.
  async function refreshAnchor(ticket: number, result: DetailResultScope, anchor: DetailTarget, revision: number) {
    const current = options.current();
    if (!current || revision <= current.revision) return;
    const detail = options.prepareDetailRead(anchor.projectId, anchor.columnId);
    const query = { ...emptyFilters(), sortKey: null, sortDirection: "asc" as const };
    try {
      const page = await options.read({ ...result, query }, anchor.rowIndex, 1, []);
      if (!isCurrent(ticket)) return;
      const row = page.rows[0];
      detail.refresh(page.annotation_revision, row?.row_index === anchor.rowIndex ? row : undefined);
      acceptRevision(page.annotation_revision);
    } catch (error) {
      if (!isCurrent(ticket)) return;
      detail.refresh(revision);
      state.error = errorMessage(error, "Failed to refresh this row.");
    }
  }

  async function resolveAnchor(ticket: number, result: DetailResultScope, anchor: DetailTarget) {
    try {
      const located = await options.locate(result, anchor.rowIndex);
      if (!isCurrent(ticket)) return;
      setLocation(located);
      await refreshAnchor(ticket, result, anchor, located.annotation_revision);
    } catch (error) {
      if (isCurrent(ticket)) state.error = errorMessage(error, "Failed to locate this row in the current results.");
    }
  }

  return {
    async load(next: DetailTarget, result: DetailResultScope) {
      if (disposed) return;
      if (target?.projectId === next.projectId && target.rowIndex === next.rowIndex && scope?.key === result.key) {
        target.columnId = next.columnId;
        return;
      }
      const ticket = requests.next();
      location = undefined;
      target = { projectId: next.projectId, rowIndex: next.rowIndex, columnId: next.columnId };
      scope = result;
      // Table maps/counts can predate a just-saved annotation. Resolve the
      // original row against the current query once per opened row/scope.
      state = { busy: true, position: null, total: 0, error: "" };
      publish();
      await resolveAnchor(ticket, result, next);
      if (isCurrent(ticket)) { state.busy = false; publish(); }
    },
    async followOrigin<T>(read: () => Promise<T>) {
      if (disposed) return;
      const ticket = requests.next();
      state.busy = false;
      publish();
      try {
        const destination = await read();
        if (requests.isCurrent(ticket)) return destination;
      } catch (error) {
        if (!location && scope && target && isCurrent(ticket)) await resolveAnchor(ticket, scope, target);
        if (requests.isCurrent(ticket)) {
          state.error = errorMessage(error);
          publish();
        }
      }
    },
    async move(direction: -1 | 1 | Pick<DetailTarget, "rowIndex" | "columnId">) {
      if (!scope || !target || !isCurrent()) return;
      // Only relative moves need the previous lookup's position.
      if (typeof direction === "number" && (state.busy || state.position === null)) return;
      const anchor = target;
      let staleRevision: number | undefined;
      const columnId = typeof direction === "number" ? target.columnId : direction.columnId;
      const ticket = requests.next();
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
          if (position == null) {
            state.error = "This row is not in the current results.";
            staleRevision = destination?.annotation_revision;
            return;
          }
          if (position < 0 || position >= (destination?.total_filtered_rows ?? state.total)) return;
          const detail = options.prepareDetailRead(activeScope.projectId, columnId);
          const response = await options.read(activeScope, position, 1, detail.pageColumns);
          if (!isCurrent(ticket)) return;
          if (response.result_token !== (destination ?? location)?.result_token) {
            staleRevision = response.annotation_revision;
            if (attempt > 0) break;
            if (destination) continue;
            const located = await options.locate(activeScope, anchor.rowIndex);
            if (!isCurrent(ticket)) return;
            setLocation(located);
            staleRevision = located.annotation_revision;
            if (located.position === null) return;
            continue;
          }
          if (response.offset !== position || response.rows.length !== 1) break;
          const row = response.rows[0];
          if (typeof direction !== "number" && row.row_index !== direction.rowIndex) break;
          if (!detail.open(row, response.annotation_revision)) continue;
          staleRevision = undefined;
          setLocation(response);
          acceptRevision(response.annotation_revision);
          target = { ...target, rowIndex: row.row_index, columnId };
          return;
        }
        state.error = "The result changed. Reopen the row to continue.";
      } catch (error) {
        if (!isCurrent(ticket)) return;
        state.error = errorMessage(error, "Failed to load the requested row.");
      } finally {
        if (isCurrent(ticket)) {
          // A failed absolute move may have cancelled the initial position lookup.
          if (!location) await resolveAnchor(ticket, activeScope, anchor);
          else if (staleRevision !== undefined) await refreshAnchor(ticket, activeScope, anchor, staleRevision);
        }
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
