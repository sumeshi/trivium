import { get } from "svelte/store";
import type { Backend, QueryProjectRowsResponse } from "../backend";
import { confirmAnnotationPage, readSnapshot, type AnnotationSnapshot } from "../annotations/annotationVersions.ts";
import type { QueryFilters, QuerySpec } from "../types";
import { filterSignature } from "../filters/searchScope.ts";
import { fittedPageSize, projectedPageSize } from "../table/pageCache.ts";
import { PREFETCH_PAGES, normalizeRow } from "../table/state.ts";
import { errorMessage, isJobLimitError } from "../errors.ts";
import { logicalRowAt } from "../table/virtualScroll.ts";
import { beginPageTiming } from "../table/renderPerformance.ts";
import type { WorkspaceController } from "./controller";
import type { WorkspaceViewport } from "./session";

type ResultPosition = { logicalRow: number; viewport?: WorkspaceViewport; scrollLeft?: number };

interface QueryOptions {
  backend: Backend;
  isReady: () => boolean;
  restoreViewport: (filteredRowCount: number, isCurrent: () => boolean, position: ResultPosition) => Promise<void>;
  scopeChanged: () => void;
  summary: (committedFlagged: number) => void;
  notify: (message: string) => void;
}

type PageObserver = (response: QueryProjectRowsResponse) => void;
export type ContextPage = {
  page: QueryProjectRowsResponse;
  position: number;
  projectId: string;
  querySignature: string;
  resultToken?: string;
};
type PageRequest = {
  key: string;
  page: number;
  owner: "viewport" | "jump" | "explicit";
  running: boolean;
  cancelled: boolean;
  pageColumns: string[];
  priority: number;
  promise: Promise<void>;
  cancelBackoff?: () => void;
  observers?: PageObserver[];
};
type SlotWaiter = {
  priority: () => number;
  isCurrent: () => boolean;
  resolve: (ready: boolean) => void;
};
type PrefetchViewport = { first: number; last: number; start: number; end: number };

/** Paging, result generations and read-job ownership for one investigation. */
export function createWorkspaceQuery(workspace: WorkspaceController, options: QueryOptions) {
  const reads = workspace.createReadScope();
  let disposed = false;
  // Membership changes invalidate navigation; presentation changes retire pages only.
  let revision = 0;
  let pageEpoch = 0;
  let selectionRevision = 0;
  let signature = "";
  let pendingPosition: ResultPosition | undefined;
  let projectionProject: string | null = null;
  let projectedColumns = new Set<string>();
  let slots = 2;
  const waiters: SlotWaiter[] = [];
  const pageRequests = new Map<string, PageRequest>();
  let wantedPages = new Set<number>();
  let deferredPrefetch: { page: number; viewport?: PrefetchViewport } | null = null;
  let previousStart: number | null = null;
  let direction = 1;
  const failedPages = new Map<number, string>();
  let cancelledPage: number | null = null;
  const pageReadsPaused = () => cancelledPage !== null;
  const publishError = () => {
    if (cancelledPage !== null) {
      workspace.queryError.set({ page: cancelledPage, message: "Search canceled.", cancelled: true });
      return;
    }
    const last = [...failedPages].at(-1);
    workspace.queryError.set(last ? { page: last[0], message: last[1] } : null);
  };

  const discardStaleWaiters = () => {
    for (let index = waiters.length - 1; index >= 0; index -= 1) {
      if (disposed || !waiters[index].isCurrent()) waiters.splice(index, 1)[0].resolve(false);
    }
  };
  const acquire = async (isCurrent: () => boolean, priority: () => number) => {
    if (disposed || !isCurrent()) return false;
    discardStaleWaiters();
    if (slots > 0) { slots -= 1; return true; }
    return new Promise<boolean>((resolve) => waiters.push({ isCurrent, priority, resolve }));
  };
  const release = () => {
    discardStaleWaiters();
    let best = 0;
    for (let index = 1; index < waiters.length; index += 1) {
      if (waiters[index].priority() < waiters[best].priority()) best = index;
    }
    if (waiters.length) waiters.splice(best, 1)[0].resolve(true);
    else slots += 1;
  };
  const withSlot = async <T>(isCurrent: () => boolean, work: () => Promise<T>, priority = () => 0): Promise<T | undefined> => {
    if (!await acquire(isCurrent, priority)) return undefined;
    try { return !disposed && isCurrent() ? await work() : undefined; }
    finally { release(); }
  };
  const forgetPageRequest = (request: PageRequest) => {
    if (pageRequests.get(request.key) !== request) return;
    pageRequests.delete(request.key);
    workspace.pendingPages.update((pending) => {
      if (!pending.has(request.key)) return pending;
      const next = new Set(pending); next.delete(request.key); return next;
    });
  };
  const clearPages = (keepRows = false) => {
    workspace.resetPageCache(keepRows);
    failedPages.clear();
    publishError();
  };
  const clearResultCount = () => {
    // Synchronous subscribers must not see the loading placeholder as a confirmed result.
    workspace.queryCountKnown.set(false);
    workspace.totalFilteredRows.set(0);
  };
  const resetCache = () => {
    clearPages();
    clearResultCount();
    workspace.totalRows.set(get(workspace.projectDetail)?.project.meta.total_records ?? 0);
    workspace.resultToken.set(undefined);
    workspace.flaggedCount.set(0);
    workspace.filteredFlaggedCount.set(0);
  };
  const waitBackoff = (request: PageRequest, delay: number) => new Promise<void>((resolve) => {
    let settled = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const finish = () => {
      if (settled) return;
      settled = true;
      if (timer !== undefined) clearTimeout(timer);
      if (request.cancelBackoff === finish) request.cancelBackoff = undefined;
      resolve();
    };
    request.cancelBackoff = finish;
    timer = setTimeout(finish, delay);
  });
  const normalize = (filters: QueryFilters) => structuredClone(workspace.scopedFilters(filters));
  const retirePageReads = () => {
    pageEpoch += 1;
    for (const request of pageRequests.values()) {
      reads.cancel(request.key);
      request.cancelBackoff?.();
    }
    discardStaleWaiters();
    pageRequests.clear();
    workspace.pendingPages.set(new Set());
    wantedPages.clear();
    deferredPrefetch = null;
    previousStart = null;
    direction = 1;
  };
  const sizeForProjection = () => projectedPageSize(
    get(workspace.pageColumns), get(workspace.projectDetail)?.column_max_chars ?? {},
  );
  const cancel = () => {
    revision += 1;
    reads.cancel("locate");
    retirePageReads();
    for (const waiter of waiters.splice(0)) waiter.resolve(false);
  };
  const initialize = (filters: QueryFilters, cancelledSearchPage?: number, position?: ResultPosition) => {
    cancel();
    const previousProject = projectionProject;
    projectionProject = get(workspace.currentProjectId);
    projectedColumns = new Set(get(workspace.pageColumns));
    workspace.pageSize.set(sizeForProjection());
    const applied = normalize(filters);
    signature = workspace.querySignature(applied);
    cancelledPage = cancelledSearchPage ?? null;
    pendingPosition = position;
    resetCache();
    if (previousProject !== projectionProject || filterSignature(get(workspace.appliedFilters)) !== filterSignature(applied)) {
      workspace.clearSelection();
    }
    workspace.appliedFilters.set(applied);
    workspace.selectionNeedsValidation.set(get(workspace.selectedCount) > 0);
    options.scopeChanged();
    return !pageReadsPaused();
  };

  const invalidateSelection = () => {
    selectionRevision += 1;
    workspace.selectionNeedsValidation.set(true);
  };
  const requireSelectionCheck = () => {
    if (get(workspace.selectedCount) > 0 && !get(workspace.selectionNeedsValidation)) invalidateSelection();
  };

  function beginPageRead(projectId: string) {
    // A forced refresh can join an in-flight page. Only a later read can satisfy it.
    const sequence = get(workspace.annotationRefreshRequested);
    const fresh = workspace.beginAnnotationRead(projectId);
    return (snapshot: AnnotationSnapshot) => sequence === get(workspace.annotationRefreshRequested) && fresh(snapshot);
  }

  const loadPage = async (pageIndex: number, {
    force = false, owner = "explicit", observe, initial,
  }: {
    force?: boolean; owner?: PageRequest["owner"]; observe?: PageObserver;
    initial?: QueryProjectRowsResponse;
  } = {}): Promise<void> => {
    const detail = get(workspace.projectDetail);
    if (disposed || !detail || pageReadsPaused()) return;
    const page = Math.max(0, Math.floor(pageIndex));
    const projectId = detail.project.meta.id;
    const generation = get(workspace.viewGeneration);
    const requestEpoch = pageEpoch;
    const key = workspace.pendingPageKey(generation, requestEpoch, page);
    const isCurrent = () => !disposed && pageEpoch === requestEpoch &&
      generation === get(workspace.viewGeneration) && projectId === get(workspace.currentProjectId);
    const existing = pageRequests.get(key);
    if (existing) {
      if (owner === "explicit" || existing.owner === "viewport") existing.owner = owner;
      existing.priority = existing.owner === "viewport" ? 1 : 0;
      if (observe) (existing.observers ??= []).push(observe);
      return existing.promise;
    }
    if (!force && get(workspace.loadedPages).has(page)) return;
    if (owner === "viewport" && failedPages.has(page)) return;
    failedPages.delete(page);
    publishError();
    if (!get(workspace.queryCountKnown)) workspace.appliedResultLoading.set(true);
    const pageColumns = [...get(workspace.pageColumns)];
    const request: PageRequest = { key, page, owner, running: false, cancelled: false, pageColumns,
      priority: owner === "viewport" ? 1 : 0, promise: Promise.resolve() };
    if (observe) request.observers = [observe];
    const limit = get(workspace.pageSize);
    const offset = page * limit;
    const timing = beginPageTiming(offset, limit);
    pageRequests.set(key, request);
    const initialCurrent = initial && beginPageRead(projectId);
    const filters = get(workspace.appliedFilters);
    const payload = {
      projectId, ...filters, searchColumns: [...filters.searchColumns],
      condition: structuredClone(filters.condition), offset, limit,
      sortKey: get(workspace.sortKey), sortDirection: get(workspace.sortDirection),
      pageColumns,
    };
    request.promise = (async () => {
      try {
        for (let attempt = 0; attempt < 3; attempt += 1) {
          try {
            const published = await withSlot(() => isCurrent() && !request.cancelled &&
              (request.owner !== "viewport" || wantedPages.has(page)), async () => {
              request.running = true;
              try {
                const annotationsCurrent = beginPageRead(projectId);
                const selectionToCheck = get(workspace.selectionNeedsValidation)
                  ? { revision: selectionRevision, selected: get(workspace.rowSelection) } : null;
                timing?.mark("dispatched");
                const response = initial && !attempt && !selectionToCheck && initialCurrent?.(readSnapshot(initial)) ? initial : await reads.runUntilCancelled(key, options.backend, (requestId) =>
                  options.backend.queryProjectRows({
                    ...payload, requestId,
                    ...(selectionToCheck && !selectionToCheck.selected.all && selectionToCheck.selected.ids.size
                      ? { selectedRowIds: [...selectionToCheck.selected.ids] } : {}),
                  }));
                if (!response || request.cancelled || !isCurrent()) return true;
                timing?.mark("responded");
                const snapshot = readSnapshot(response);
                const isFresh = () => !request.cancelled && isCurrent() && annotationsCurrent(snapshot);
                if (!isFresh()) return false;
                workspace.observeAnnotations(snapshot);
                if (response.qualified_search && get(workspace.qualifiedSearch) !== filters.search) {
                  workspace.qualifiedSearch.set(filters.search);
                  const effective = workspace.scopedFilters(filters);
                  if (effective.searchColumns.length !== filters.searchColumns.length) {
                    signature = workspace.querySignature(effective, payload.sortKey, payload.sortDirection);
                    workspace.appliedFilters.set(effective);
                  }
                }
                workspace.recordTagUsage(get(workspace.appliedFilters), !!response.reads_tags);
                if (get(workspace.resultToken) !== response.result_token && get(workspace.queryCountKnown)) {
                  if (get(workspace.rowsCache).size > 0) {
                    void applyFilters(filters, false, true);
                    return true;
                  }
                  // The old result is no longer valid while we verify membership and restore the viewport.
                  workspace.appliedResultLoading.set(true);
                  clearResultCount();
                  requireSelectionCheck();
                }
                const needsMembershipCheck = () => {
                  if (!get(workspace.selectionNeedsValidation) || response.total_filtered_rows === 0) return false;
                  const currentSelection = get(workspace.rowSelection);
                  return !currentSelection.all && currentSelection.ids.size > 0 && (selectionToCheck?.revision !== selectionRevision
                    || selectionToCheck.selected !== currentSelection);
                };
                if (needsMembershipCheck()) return false;
                workspace.totalRows.set(response.total_rows);
                workspace.totalFilteredRows.set(response.total_filtered_rows);
                while (pendingPosition && isFresh()) {
                  const position = pendingPosition;
                  await options.restoreViewport(response.total_filtered_rows, () => position === pendingPosition && isFresh(), position);
                  if (position === pendingPosition) break;
                }
                if (!isCurrent()) return true;
                if (!isFresh() || needsMembershipCheck()) return false;
                pendingPosition = undefined;
                if (get(workspace.selectionNeedsValidation)) {
                  workspace.reconcileSelection(response.total_filtered_rows, response.result_token, response.matching_selected_row_ids);
                  workspace.selectionNeedsValidation.set(false);
                }
                workspace.resultToken.set(response.result_token);
                workspace.queryCountKnown.set(true);
                workspace.appliedResultLoading.set(false);
                failedPages.delete(page);
                publishError();
                timing?.rows(response.rows.length, Object.keys(response.rows[0]?.cells ?? {}).length);
                timing?.mark("normalizeStarted");
                const currentColumns = get(workspace.pageColumns);
                // A wider read may finish after columns were hidden. Cache its
                // requested subset without a second IPC or charging hidden cells.
                const rows = currentColumns.length < pageColumns.length
                  ? response.rows.map(row => normalizeRow({ ...row, cells: Object.fromEntries(
                      currentColumns.filter(column => Object.hasOwn(row.cells, column))
                        .map(column => [column, row.cells[column]]),
                    ) }))
                  : response.rows.map(normalizeRow);
                timing?.mark("normalized");
                const size = fittedPageSize(limit, rows);
                if (size === limit) {
                  workspace.registerLoadedPage(page, response.offset, rows);
                } else {
                  retirePageReads();
                  clearPages();
                  workspace.pageSize.set(size);
                  for (let start = 0; start < rows.length; start += size) {
                    const position = response.offset + start;
                    workspace.registerLoadedPage(workspace.pageAt(position), position,
                      rows.slice(start, start + size));
                  }
                }
                workspace.applyAnnotationCounts(response.annotated_total, response.annotated_filtered);
                confirmAnnotationPage(projectId, snapshot);
                request.observers?.forEach(observe => observe(response));
                timing?.mark("published");
                options.summary(response.annotated_total);
                timing?.present(isCurrent);
                return true;
              } finally {
                request.running = false;
              }
            }, () => request.priority);
            if (published !== false) return;
            if (attempt === 2) throw new Error("Annotations keep changing while rows load. Refresh the project to retry.");
          } catch (error) {
            if (attempt < 2 && isJobLimitError(error) && !request.cancelled && isCurrent()) {
              await waitBackoff(request, 250 * (attempt + 1));
            } else throw error;
          }
        }
      } catch (error) {
        if (isCurrent() && !request.cancelled) {
          const message = errorMessage(error, "Failed to load rows.");
          failedPages.set(page, message);
          publishError();
          workspace.appliedResultLoading.set(false);
          options.notify(message);
        }
      } finally {
        forgetPageRequest(request);
      }
    })();
    workspace.pendingPages.update((pending) => new Set([...pending, key]));
    return request.promise;
  };
  const requestPage = (pageIndex: number, force = false) => loadPage(pageIndex, { force });
  const runLookup = <T>(isCurrent: () => boolean, run: (requestId: string) => Promise<T>) =>
    withSlot(isCurrent, () => reads.runUntilCancelled("locate", options.backend, run));
  const readContextPage = async (projectId: string, query: QuerySpec, position: number, isCurrent: () => boolean) => {
    const pageColumns = get(workspace.pageColumns);
    const limit = sizeForProjection();
    const offset = Math.floor(position / limit) * limit;
    const fresh = beginPageRead(projectId);
    const page = await runLookup(isCurrent, requestId => options.backend.queryProjectRows({
      ...query, projectId, requestId, offset, limit, pageColumns,
    }));
    return page && { page, current: () => fresh(readSnapshot(page)) && pageColumns === get(workspace.pageColumns) };
  };
  const readRowAtPosition = async (position: number) => {
    let delivered: { rowIndex: number | undefined; bookmarked: boolean; snapshot: AnnotationSnapshot } | undefined;
    const query = revision;
    let epoch: number;
    do {
      epoch = pageEpoch;
      await loadPage(workspace.pageAt(position), {
        force: true, owner: "jump", observe: response => {
          const row = response.rows[position - response.offset];
          delivered = { rowIndex: row?.row_index, bookmarked: !!row?.bookmarked, snapshot: readSnapshot(response) };
        },
      });
      // Resizing pages and scrolling horizontally preserve result membership.
    } while (!delivered && query === revision && pageEpoch !== epoch);
    return delivered;
  };
  const viewportPage = () => pendingPosition ? workspace.pageAt(pendingPosition.logicalRow) : workspace.currentVisiblePage();
  const requestViewportPage = (page = viewportPage()) => {
    // A new viewport outside the loaded or scheduled pages gets the slots
    // before speculative neighbors, both on open and after navigation.
    if (!wantedPages.has(page) && !get(workspace.loadedPages).has(page)) deferredPrefetch = { page };
    return loadPage(page, { owner: get(workspace.queryCountKnown) ? "jump" : "explicit" });
  };

  const ensureRangeLoaded = (start: number, end: number) => {
    if (disposed || !options.isReady() || end <= start || pageReadsPaused()
      || (!get(workspace.queryCountKnown) && failedPages.size > 0)) return;
    const maximum = workspace.pageAt(Math.max(get(workspace.totalFilteredRows) - 1, 0));
    const first = Math.min(maximum, Math.max(0, workspace.pageAt(start)));
    const last = Math.min(maximum, workspace.pageAt(Math.max(start, end - 1)));
    if (previousStart !== null && start !== previousStart) direction = Math.sign(start - previousStart);
    previousStart = start;
    const visible = Array.from({ length: last - first + 1 }, (_, index) => first + index);
    if (deferredPrefetch && (deferredPrefetch.page < first || deferredPrefetch.page > last)) deferredPrefetch = null;
    const deferred = deferredPrefetch;
    const prefetch: number[] = [];
    for (let distance = 1; !deferred && visible.length <= 2 && distance <= PREFETCH_PAGES; distance += 1) {
      const ahead = last + distance, behind = first - distance;
      for (const page of direction > 0 ? [ahead, behind] : [behind, ahead]) {
        if (page >= 0 && page <= maximum) prefetch.push(page);
      }
    }
    wantedPages = new Set([...visible, ...prefetch]);
    // A fast jump must not queue every page crossed before the new viewport.
    // Running reads still have useful values for this query and may fill cache.
    for (const request of pageRequests.values()) {
      if (!request.running && request.owner === "viewport" && !wantedPages.has(request.page)) {
        request.cancelled = true;
        request.cancelBackoff?.();
        forgetPageRequest(request);
      }
    }
    discardStaleWaiters();
    const generation = get(workspace.viewGeneration);
    const large = get(workspace.largePages), loaded = get(workspace.loadedPages);
    for (const page of [...visible, ...prefetch]) {
      const key = workspace.pendingPageKey(generation, pageEpoch, page);
      const priority = visible.includes(page) ? 1 : 2 + prefetch.indexOf(page);
      const pending = pageRequests.get(key);
      if (pending) {
        if (pending.owner === "viewport") pending.priority = priority;
      } else if (!failedPages.has(page) && !large.has(page) && !loaded.has(page)) {
        void loadPage(page, { owner: "viewport" });
        const request = pageRequests.get(key);
        if (request) request.priority = priority;
      }
    }
    for (const page of visible) workspace.touchPage(page);

    if (deferred) {
      const previous = deferred.viewport;
      if (previous && previous.first === first && previous.last === last) {
        previous.start = start;
        previous.end = end;
        return;
      }
      const viewport = { first, last, start, end };
      deferred.viewport = viewport;
      const isCurrent = () => deferredPrefetch === deferred && deferred.viewport === viewport
        && generation === get(workspace.viewGeneration);
      const resumePrefetch = () => {
        if (!isCurrent()) return;
        deferredPrefetch = null;
        ensureRangeLoaded(viewport.start, viewport.end);
      };
      // Leave both slots available for the viewport until it has been published
      // and the browser has had a chance to paint. A newer range can load its
      // own visible pages immediately while this prefetch is waiting.
      const viewportRequests = visible.map(page => {
        const key = workspace.pendingPageKey(generation, pageEpoch, page);
        return pageRequests.get(key)?.promise;
      });
      void Promise.all(viewportRequests).then(() => {
        if (!isCurrent()) return;
        if (typeof requestAnimationFrame === "function") {
          requestAnimationFrame(() => requestAnimationFrame(resumePrefetch));
        } else resumePrefetch();
      });
    }
  };

  const nextPosition = (resetScroll: boolean, restoredRow?: number): ResultPosition => {
    if (resetScroll) return { logicalRow: 0 };
    if (restoredRow !== undefined) return { logicalRow: restoredRow, scrollLeft: pendingPosition?.scrollLeft };
    // A replacement query can arrive while the table still has a placeholder count of zero.
    if (pendingPosition) return pendingPosition;
    const body = get(workspace.bodyScrollEl);
    const top = body?.isConnected ? body.scrollTop : get(workspace.scrollTop);
    const height = body?.isConnected ? body.clientHeight : get(workspace.viewportHeight);
    const totalRows = get(workspace.totalFilteredRows), rowHeight = get(workspace.rowHeight);
    // Repeated row-to-pixel round trips can drift on compressed scroll ranges.
    return { logicalRow: logicalRowAt(top, totalRows, height, rowHeight), viewport: { top, height, totalRows, rowHeight } };
  };

  const applyFilters = (filters: QueryFilters, resetScroll: boolean, force: boolean, restoredRow?: number,
    context?: ContextPage): Promise<void> => {
    if (disposed || !get(workspace.projectDetail)) return Promise.resolve();
    const sameScope = workspace.querySignature(filters) === signature;
    if (!force && sameScope) {
      // History can revisit the same rows at a different position, even during a read.
      if (restoredRow === undefined) return Promise.resolve();
      const position = nextPosition(false, restoredRow);
      if (pendingPosition) {
        pendingPosition = position;
        return Promise.resolve();
      }
      const owner = revision;
      return options.restoreViewport(get(workspace.totalFilteredRows), () => !disposed && revision === owner, position);
    }
    const canLoadRows = initialize(filters, undefined, nextPosition(resetScroll, restoredRow));
    workspace.appliedResultLoading.set(canLoadRows);
    if (resetScroll) {
      workspace.scrollTop.set(0);
      workspace.scrollLeft.set(0);
      const body = get(workspace.bodyScrollEl), header = get(workspace.headerScrollEl);
      if (body) { body.scrollTop = 0; body.scrollLeft = 0; }
      if (header) header.scrollLeft = 0;
    }
    if (context && context.projectId === projectionProject && context.querySignature === signature) {
      const { page, position, resultToken } = context;
      const index = workspace.pageAt(position);
      const limit = get(workspace.pageSize);
      const columns = get(workspace.pageColumns);
      if (page.result_token === resultToken && page.offset === index * limit && page.rows.length <= limit
          && page.rows[position - page.offset] && page.rows.every(({ cells }) =>
            Object.keys(cells).length === columns.length && columns.every(key => Object.hasOwn(cells, key)))) {
        return loadPage(index, { force: true, initial: page });
      }
    }
    return loadPage(viewportPage(), { force: true });
  };

  const stopAnnotationRefresh = workspace.annotationRefreshRequested.subscribe((sequence) => {
    if (sequence > 0 && !disposed && options.isReady()) void requestPage(viewportPage(), true);
  });
  const stopProjectionRefresh = workspace.pageColumns.subscribe(columns => {
    const projectId = get(workspace.currentProjectId);
    if (disposed || !projectId || projectId !== projectionProject) return;
    // Display order does not change which cells a page contains.
    const previous = projectedColumns;
    if (columns.length === previous.size && columns.every(column => previous.has(column))) return;
    projectedColumns = new Set(columns);
    if (!options.isReady() || pageReadsPaused()) return;
    // Hiding columns, or revealing cells retained from an earlier projection,
    // does not change any delivered evidence. Future pages capture the new set.
    const cachedComplete = [...get(workspace.rowsCache).values()]
      .every(row => columns.every(column => Object.hasOwn(row.cells, column)));
    const pendingComplete = [...pageRequests.values()]
      .every(request => columns.every(column => request.pageColumns.includes(column)));
    if (cachedComplete && pendingComplete) {
      // The size limit applies to the previous set of columns. Let the
      // viewport request discarded pages again while keeping all usable rows.
      if ((get(workspace.largePages).size || get(workspace.overflowPages).size)
        && [...previous].some(column => !projectedColumns.has(column))) {
        workspace.overflowPages.set(new Set());
        workspace.largePages.set(new Set());
      }
      return;
    }
    retirePageReads();
    // Horizontal shifts keep the same row positions, page boundaries and
    // keyboard focus while the new columns load. Dense responses still split.
    const windowed = columns.length < get(workspace.visibleColumns).length;
    clearPages(windowed);
    if (!windowed) workspace.pageSize.set(sizeForProjection());
    void requestPage(viewportPage(), true);
  });
  const cancelResult = () => {
    if (disposed || get(workspace.queryCountKnown) || !get(workspace.appliedResultLoading)) return;
    const first = [...pageRequests.values()].find(request => request.owner !== "viewport");
    cancelledPage = first?.page ?? viewportPage();
    cancel();
    resetCache();
    workspace.appliedResultLoading.set(false);
  };
  const dispose = () => {
    if (disposed) return;
    stopAnnotationRefresh();
    stopProjectionRefresh();
    disposed = true;
    cancel();
    reads.dispose();
    failedPages.clear();
  };
  workspace.onDispose(dispose);
  return {
    get revision() { return revision; },
    get signature() { return signature; },
    get pendingPosition() { return pendingPosition; },
    normalize, initialize, invalidateSelection, requestPage, requestViewportPage, readRowAtPosition, ensureRangeLoaded, applyFilters,
    retryFailedPage: () => {
      const error = get(workspace.queryError);
      if (error?.cancelled) cancelledPage = null;
      return error ? requestPage(error.page, true) : Promise.resolve();
    },
    cancelResult,
    cancel,
    cancelLookup: () => {
      reads.cancel("locate");
      for (const request of pageRequests.values()) {
        if (request.owner !== "jump" || wantedPages.has(request.page)) continue;
        request.cancelled = true;
        reads.cancel(request.key);
        request.cancelBackoff?.();
        forgetPageRequest(request);
      }
      discardStaleWaiters();
    },
    runLookup, readContextPage,
  };
}

export type WorkspaceQuery = ReturnType<typeof createWorkspaceQuery>;
