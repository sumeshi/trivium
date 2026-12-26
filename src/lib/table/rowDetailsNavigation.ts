import type { LocateProjectRowResponse, QueryProjectRowsResponse } from "../backend";
import { readSnapshot, sameSnapshot, type AnnotationSnapshot } from "../annotations/annotationVersions.ts";
import type { ProjectRow, QuerySpec } from "../types";
import type { RowJump } from "../analysis/observationLinks";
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
  current: () => (AnnotationSnapshot & { scope: string; projectId: string; rowIndex: number }) | null;
  locate: (scope: DetailResultScope, rowIndex: number) => Promise<LocateProjectRowResponse>;
  prepareDetailRead: (projectId: string, columnId: string) => {
    pageColumns: string[];
    open: (row: ProjectRow, snapshot: AnnotationSnapshot) => boolean;
    refresh: (snapshot: AnnotationSnapshot, row?: ProjectRow) => void;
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
  let location: (AnnotationSnapshot & { result_token?: string }) | undefined;
  let state: DetailNavigationState = { busy: false, position: null, total: 0, error: "" };
  const outsideResult = "This row is not in the current results.";
  const publish = () => options.changed({
    ...state,
    error: state.error || (!state.busy && location && state.position === null ? outsideResult : ""),
  });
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
    location = { result_token: result.result_token, ...readSnapshot(result) };
    state.position = position;
    state.total = result.total_filtered_rows;
  };

  // Publishing a newer annotation revision can invalidate the table's result.
  // The dialog already knows its position if it came from that same revision.
  function acceptSnapshot(snapshot: AnnotationSnapshot) {
    const current = options.current();
    if (scope && current && scope.key !== current.scope
      && location && sameSnapshot(current, snapshot) && sameSnapshot(location, snapshot)) {
      scope = { ...scope, key: current.scope };
    }
  }

  // The row can have left the filter and no longer be present on any refreshed page.
  async function refreshAnchor(ticket: number, result: DetailResultScope, anchor: DetailTarget, snapshot: AnnotationSnapshot) {
    const current = options.current();
    if (!current || sameSnapshot(snapshot, current)) return;
    const detail = options.prepareDetailRead(anchor.projectId, anchor.columnId);
    const query = { ...emptyFilters(), sortKey: null, sortDirection: "asc" as const };
    try {
      const page = await options.read({ ...result, query }, anchor.rowIndex, 1, []);
      if (!isCurrent(ticket)) return;
      const row = page.rows[0];
      detail.refresh(readSnapshot(page), row?.row_index === anchor.rowIndex ? row : undefined);
      acceptSnapshot(readSnapshot(page));
    } catch (error) {
      if (!isCurrent(ticket)) return;
      state.error = errorMessage(error, "Failed to refresh this row.");
    }
  }

  async function resolveAnchor(ticket: number, result: DetailResultScope, anchor: DetailTarget) {
    try {
      const located = await options.locate(result, anchor.rowIndex);
      if (!isCurrent(ticket)) return;
      setLocation(located);
      await refreshAnchor(ticket, result, anchor, readSnapshot(located));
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
    async move(direction: -1 | 1 | (RowJump & { columnId: string })) {
      const signal = typeof direction === "number" ? undefined : direction.signal;
      if (signal?.aborted || !scope || !target || !isCurrent()) return;
      // Only relative moves need the previous lookup's position.
      if (typeof direction === "number" && (state.busy || state.position === null)) return;
      const anchor = target;
      let staleSnapshot: AnnotationSnapshot | undefined;
      const columnId = typeof direction === "number" ? target.columnId : direction.columnId;
      const ticket = requests.next();
      const activeScope = scope;
      const finish = async (id: number) => {
        if (!isCurrent(id)) return;
        // An absolute move can interrupt the initial lookup before we know the anchor.
        if (!location) await resolveAnchor(id, activeScope, anchor);
        else if (target === anchor) await refreshAnchor(id, activeScope, anchor, staleSnapshot ?? location);
        if (isCurrent(id)) { state.busy = false; publish(); }
      };
      const cancel = () => {
        if (isCurrent(ticket)) void finish(requests.next());
      };
      signal?.addEventListener("abort", cancel);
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
            state.error = outsideResult;
            staleSnapshot = destination ? readSnapshot(destination) : undefined;
            return;
          }
          if (position < 0 || position >= (destination?.total_filtered_rows ?? state.total)) return;
          const detail = options.prepareDetailRead(activeScope.projectId, columnId);
          const response = await options.read(activeScope, position, 1, detail.pageColumns);
          if (!isCurrent(ticket)) return;
          if (response.result_token !== (destination ?? location)?.result_token) {
            staleSnapshot = readSnapshot(response);
            if (attempt > 0) break;
            if (destination) continue;
            const located = await options.locate(activeScope, anchor.rowIndex);
            if (!isCurrent(ticket)) return;
            setLocation(located);
            staleSnapshot = readSnapshot(located);
            if (located.position === null) return;
            continue;
          }
          if (response.offset !== position || response.rows.length !== 1) break;
          const row = response.rows[0];
          if (typeof direction !== "number" && row.row_index !== direction.rowIndex) break;
          if (!detail.open(row, readSnapshot(response))) continue;
          staleSnapshot = undefined;
          setLocation(response);
          acceptSnapshot(readSnapshot(response));
          target = { ...target, rowIndex: row.row_index, columnId };
          return;
        }
        state.error = "The result changed. Reopen the row to continue.";
      } catch (error) {
        if (!isCurrent(ticket)) return;
        state.error = errorMessage(error, "Failed to load the requested row.");
      } finally {
        signal?.removeEventListener("abort", cancel);
        await finish(ticket);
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
