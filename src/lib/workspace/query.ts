import { get } from "svelte/store";
import type { Backend, QueryProjectRowsArgs, QueryProjectRowsResponse } from "../backend";
import { confirmAnnotationPage, readSnapshot, type AnnotationSnapshot } from "../annotations/annotationVersions.ts";
import type { QueryFilters, QuerySpec } from "../types";
import type { RowSelection } from "../table/selection";
import { fittedPageSize, projectedPageSize } from "../table/pageCache.ts";
import { PREFETCH_PAGES, normalizeRow, tableFormats } from "../table/state.ts";
import { ERROR_MESSAGES, errorMessage, isJobLimitError } from "../errors.ts";
import { readScrollTop, setHorizontalPosition, writeScrollTop } from "../table/tableViewport.ts";
import { logicalRowAt } from "../table/virtualScroll.ts";
import { beginPageTiming } from "../table/renderPerformance.ts";
import type { WorkspaceController } from "./controller";
import type { WorkspaceViewport } from "./session";

type ResultPosition = { logicalRow: number; viewport?: WorkspaceViewport; scrollLeft?: number };

interface QueryOptions {
  backend: Backend;
  isReady: () => boolean;
  restoreViewport: (filteredRowCount: number, isCurrent: () => boolean, position: ResultPosition) => Promise<void>;
  beginSummary?: (projectId: string) => (flagged: number) => void;
  notify: (message: string) => void;
}

type PageObserver = (response: QueryProjectRowsResponse) => void;
type PageRead = { page: QueryProjectRowsResponse; summary?: (flagged: number) => void };
export type ContextPage = PageRead & {
  position: number;
  projectId: string;
  querySignature: string;
  resultToken?: string;
};
type PageRequest = {
  key: string;
  generation: number;
  pages: number[];
  owner: "viewport" | "jump" | "explicit";
  running: boolean;
  cancelled: boolean;
  pageColumns: string[];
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
  const activePageRequests = () => new Set(pageRequests.values());
  const pageKey = (generation: number, page: number) => `${generation}:${pageEpoch}:${page}`;
  const publishPending = () => workspace.pendingPageCount.set(pageRequests.size);
  // A queued read takes the current priority of its most urgent page.
  const wantedPages = new Map<number, number>();
  const viewportPriority = (request: PageRequest) => {
    let priority = Infinity;
    for (const page of request.pages) priority = Math.min(priority, wantedPages.get(page) ?? Infinity);
    return priority;
  };
  let pagesPerRead = 1;
  let deferredPrefetch: { page: number; viewport?: PrefetchViewport } | null = null;
  let previousStart: number | null = null;
  let direction = 1;
  const failedPages = new Map<number, { message: string; reload?: true }>();
  let cancelledPage: number | null = null;
  const hasResult = () => get(workspace.appliedResultStatus) === "ready";
  const pageReadsPaused = () => cancelledPage !== null;
  const publishError = () => {
    if (cancelledPage !== null) {
      workspace.queryError.set({ page: cancelledPage, message: "Search canceled.", cancelled: true });
      return;
    }
    const last = [...failedPages].at(-1);
    workspace.queryError.set(last ? { page: last[0], ...last[1] } : null);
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
    for (const page of request.pages) pageRequests.delete(pageKey(request.generation, page));
    publishPending();
  };
  const clearPages = (keepRows = false) => {
    workspace.resetPageCache(keepRows);
    failedPages.clear();
    publishError();
  };
  const clearResultCount = () => {
    // Synchronous subscribers must not see the loading placeholder as a confirmed result.
    workspace.appliedResultStatus.set(pageReadsPaused() ? "unavailable" : "pending");
    workspace.totalFilteredRows.set(0);
  };
  const resetCache = () => {
    clearPages();
    clearResultCount();
    workspace.totalRows.set(get(workspace.projectDetail)?.project.meta.total_records ?? 0);
    workspace.resultToken.set(undefined);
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
  // A reordered rule tree can still describe the same result. Reuse its cached execution order.
  const lookupFilters = (scope: string) => scope === signature
    ? get(workspace.appliedFilters)
    : structuredClone(workspace.scopedFilters(get(workspace.filterInputs)));
  const retirePageReads = () => {
    pageEpoch += 1;
    pagesPerRead = 1;
    for (const request of activePageRequests()) {
      reads.cancel(request.key);
      request.cancelBackoff?.();
    }
    discardStaleWaiters();
    pageRequests.clear();
    publishPending();
    wantedPages.clear();
    deferredPrefetch = null;
    previousStart = null;
    direction = 1;
  };
  const sizeForProjection = (columns = get(workspace.pageColumns)) => projectedPageSize(
    columns, get(workspace.projectDetail)?.column_max_chars ?? {},
  );
  const cancel = () => {
    revision += 1;
    reads.cancel("locate");
    retirePageReads();
    for (const waiter of waiters.splice(0)) waiter.resolve(false);
  };
  const startQuery = (next: ReturnType<typeof workspace.prepareQuery>, cancelledSearchPage?: number, position?: ResultPosition) => {
    const filters = structuredClone(next.filters);
    cancel();
    const previousProject = projectionProject;
    projectionProject = get(workspace.currentProjectId);
    projectedColumns = new Set(get(workspace.pageColumns));
    workspace.pageSize.set(sizeForProjection());
    signature = next.signature;
    cancelledPage = cancelledSearchPage ?? null;
    pendingPosition = position;
    resetCache();
    if (previousProject !== projectionProject || workspace.appliedFilters.identity.signature !== next.identity.signature) {
      workspace.clearSelection();
    }
    workspace.appliedFilters.publish({ filters, identity: next.identity });
    workspace.selectionNeedsValidation.set(get(workspace.selectedCount) > 0);
    return !pageReadsPaused();
  };
  const initialize = (filters: QueryFilters, cancelledSearchPage?: number, position?: ResultPosition) =>
    startQuery(workspace.prepareQuery(filters), cancelledSearchPage, position);

  const invalidateSelection = () => {
    selectionRevision += 1;
    workspace.selectionNeedsValidation.set(true);
  };
  const requireSelectionCheck = () => {
    if (get(workspace.selectedCount) > 0 && !get(workspace.selectionNeedsValidation)) invalidateSelection();
  };

  async function readPage(args: QueryProjectRowsArgs): Promise<PageRead> {
    const summary = options.beginSummary?.(args.projectId);
    const page = await options.backend.queryProjectRows({ ...args, tableFormats: tableFormats(get(workspace.projectDetail)) });
    return { page, summary };
  }

  function beginPageRead(projectId: string) {
    // A forced refresh can join an in-flight page. Only a later read can satisfy it.
    const sequence = get(workspace.annotationRefreshRequested);
    const fresh = workspace.beginAnnotationRead(projectId);
    return (snapshot: AnnotationSnapshot) => sequence === get(workspace.annotationRefreshRequested) && fresh(snapshot);
  }

  const loadPage = async (pageIndex: number, {
    force = false, owner = "explicit", observe, initial, batch, priorSelection,
  }: {
    force?: boolean; owner?: PageRequest["owner"]; observe?: PageObserver;
    initial?: PageRead; batch?: number[];
    priorSelection?: { token: string; total: number; selected: RowSelection };
  } = {}): Promise<void> => {
    const detail = get(workspace.projectDetail);
    if (disposed || !detail || pageReadsPaused()) return;
    const page = Math.max(0, Math.floor(pageIndex));
    const projectId = detail.project.meta.id;
    const generation = get(workspace.viewGeneration);
    const requestEpoch = pageEpoch;
    const key = pageKey(generation, page);
    const isCurrent = () => !disposed && pageEpoch === requestEpoch &&
      generation === get(workspace.viewGeneration) && projectId === get(workspace.currentProjectId);
    const existing = pageRequests.get(key);
    if (existing) {
      if (owner === "explicit" || existing.owner === "viewport") existing.owner = owner;
      if (observe) (existing.observers ??= []).push(observe);
      return existing.promise;
    }
    if (!force && get(workspace.loadedPages).has(page)) return;
    if (owner === "viewport" && failedPages.has(page)) return;
    failedPages.delete(page);
    publishError();
    if (!hasResult()) workspace.appliedResultStatus.set("pending");
    const pages = batch ?? [page];
    const request: PageRequest = { key, generation, pages, owner, running: false, cancelled: false, pageColumns: get(workspace.pageColumns),
      promise: Promise.resolve() };
    if (observe) request.observers = [observe];
    const pageSize = get(workspace.pageSize);
    const offset = Math.min(...pages) * pageSize;
    const limit = pages.length * pageSize;
    const timing = beginPageTiming(offset, limit);
    const initialCurrent = initial && beginPageRead(projectId);
    const filters = get(workspace.appliedFilters);
    const payload = {
      projectId, ...filters, offset, limit,
      sortKey: get(workspace.sortKey), sortDirection: get(workspace.sortDirection),
    };
    request.promise = (async () => {
      try {
        for (let attempt = 0; attempt < 3; attempt += 1) {
          try {
            const published = await withSlot(() => isCurrent() && !request.cancelled &&
              (request.owner !== "viewport" || viewportPriority(request) < Infinity), async () => {
              request.running = true;
              try {
                const annotationsCurrent = beginPageRead(projectId);
                const selectionToCheck = get(workspace.selectionNeedsValidation)
                  ? { revision: selectionRevision, selected: get(workspace.rowSelection) } : null;
                const checkByToken = !attempt && priorSelection && selectionToCheck?.selected === priorSelection.selected;
                timing?.mark("dispatched");
                const read = initial && !attempt && !selectionToCheck && initialCurrent?.(readSnapshot(initial.page))
                  ? initial : await reads.runUntilCancelled(key, options.backend, (requestId) => {
                    // The column window can narrow while waiting for a slot.
                    request.pageColumns = get(workspace.pageColumns);
                    return readPage({
                      ...payload, requestId, pageColumns: request.pageColumns,
                      ...(selectionToCheck && !checkByToken && !selectionToCheck.selected.all && selectionToCheck.selected.ids.size
                        ? { selectedRowIds: [...selectionToCheck.selected.ids] } : {}),
                    });
                  });
                if (!read || request.cancelled || !isCurrent()) return true;
                const { page: response, summary } = read;
                timing?.mark("responded");
                const snapshot = readSnapshot(response);
                const isFresh = () => !request.cancelled && isCurrent() && annotationsCurrent(snapshot);
                if (!isFresh()) return false;
                workspace.observeAnnotations(snapshot);
                if (response.qualified_search && get(workspace.qualifiedSearch) !== filters.search) {
                  workspace.qualifiedSearch.set(filters.search);
                  const effective = workspace.prepareQuery(filters, payload.sortKey, payload.sortDirection,
                    workspace.appliedFilters.identity.condition);
                  if (effective.filters.searchColumns.length !== filters.searchColumns.length) {
                    signature = effective.signature;
                    workspace.appliedFilters.publish(effective);
                  }
                }
                workspace.recordTagUsage(get(workspace.appliedFilters), !!response.reads_tags);
                if (get(workspace.resultToken) !== response.result_token && hasResult()) {
                  if (get(workspace.rowsCache).size > 0) {
                    void applyFilters(filters, false, true);
                    return true;
                  }
                  // The old result is no longer valid while we verify membership and restore the viewport.
                  clearResultCount();
                  requireSelectionCheck();
                }
                const sameResult = checkByToken && priorSelection.token === response.result_token
                  && priorSelection.total === response.total_filtered_rows;
                const needsMembershipCheck = () => {
                  if (!get(workspace.selectionNeedsValidation) || response.total_filtered_rows === 0) return false;
                  const currentSelection = get(workspace.rowSelection);
                  return !currentSelection.all && currentSelection.ids.size > 0 && (selectionToCheck?.revision !== selectionRevision
                    || selectionToCheck.selected !== currentSelection || (checkByToken && !sameResult));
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
                  if (!sameResult) {
                    workspace.reconcileSelection(response.total_filtered_rows, response.result_token, response.matching_selected_row_ids);
                  }
                  workspace.selectionNeedsValidation.set(false);
                }
                const firstPage = !hasResult();
                workspace.resultToken.set(response.result_token);
                workspace.appliedResultStatus.set("ready");
                failedPages.delete(page);
                publishError();
                timing?.rows(response.rows.length, Object.keys(response.rows[0]?.cells ?? {}).length);
                timing?.mark("normalizeStarted");
                const currentColumns = get(workspace.pageColumns);
                // A wider read may finish after columns were hidden. Cache its
                // requested subset without a second IPC or charging hidden cells.
                const rows = currentColumns.length < request.pageColumns.length
                  ? response.rows.map(row => normalizeRow({ ...row, cells: Object.fromEntries(
                      currentColumns.filter(column => Object.hasOwn(row.cells, column))
                        .map(column => [column, row.cells[column]]),
                    ) }))
                  : response.rows.map(normalizeRow);
                timing?.mark("normalized");
                const size = fittedPageSize(pageSize, rows);
                if (size !== pageSize) {
                  retirePageReads();
                  clearPages();
                  workspace.pageSize.set(size);
                }
                workspace.registerLoadedPage(workspace.pageAt(response.offset), response.offset, rows);
                workspace.applyFilteredFlagCount(response.annotated_filtered);
                confirmAnnotationPage(projectId, snapshot);
                request.observers?.forEach(observe => observe(response));
                timing?.mark("published");
                // The first page also reconciles a separately refreshed Recent list.
                if (firstPage || response.annotated_total !== get(workspace.projectDetail)?.project.meta.flagged_records) {
                  summary?.(response.annotated_total);
                }
                timing?.present(isCurrent);
                return true;
              } finally {
                request.running = false;
              }
            }, () => request.owner === "viewport" ? viewportPriority(request) : 0);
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
          const reload = message === ERROR_MESSAGES.datetimeFormatsChanged;
          if (reload) {
            cancel();
            resetCache();
            invalidateSelection();
          }
          const failure = reload ? { message, reload: true as const } : { message };
          for (const index of pages) {
            if (index === page || wantedPages.has(index)) failedPages.set(index, failure);
          }
          publishError();
          if (!hasResult()) workspace.appliedResultStatus.set("unavailable");
          options.notify(message);
        }
      } finally {
        forgetPageRequest(request);
      }
    })();
    for (const index of pages) pageRequests.set(pageKey(generation, index), request);
    publishPending();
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
    const read = await runLookup(isCurrent, requestId => readPage({
      ...query, projectId, requestId, offset, limit, pageColumns,
    }));
    return read && { ...read, current: () => fresh(readSnapshot(read.page)) && pageColumns === get(workspace.pageColumns) };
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
    return loadPage(page, { owner: hasResult() ? "jump" : "explicit" });
  };

  const ensureRangeLoaded = (start: number, end: number) => {
    if (disposed || !options.isReady() || end <= start || pageReadsPaused()
      || (!hasResult() && failedPages.size > 0)) return;
    const maximum = workspace.pageAt(Math.max(get(workspace.totalFilteredRows) - 1, 0));
    const first = Math.min(maximum, Math.max(0, workspace.pageAt(start)));
    const last = Math.min(maximum, workspace.pageAt(Math.max(start, end - 1)));
    if (previousStart !== null && start !== previousStart) direction = Math.sign(start - previousStart);
    previousStart = start;
    const visible = Array.from({ length: last - first + 1 }, (_, index) => first + index);
    if (deferredPrefetch && (deferredPrefetch.page < first || deferredPrefetch.page > last)) deferredPrefetch = null;
    const deferred = deferredPrefetch;
    wantedPages.clear();
    for (const page of visible) wantedPages.set(page, 1);
    for (let distance = 1; !deferred && visible.length <= 2 && distance <= PREFETCH_PAGES; distance += 1) {
      const ahead = last + distance, behind = first - distance;
      for (const page of direction > 0 ? [ahead, behind] : [behind, ahead]) {
        if (page >= 0 && page <= maximum) wantedPages.set(page, wantedPages.size + 1);
      }
    }
    // A fast jump must not queue every page crossed before the new viewport.
    // Running reads still have useful values for this query and may fill cache.
    for (const request of activePageRequests()) {
      if (!request.running && request.owner === "viewport" && viewportPriority(request) === Infinity) {
        request.cancelled = true;
        request.cancelBackoff?.();
        forgetPageRequest(request);
      }
    }
    discardStaleWaiters();
    const generation = get(workspace.viewGeneration);
    const large = get(workspace.largePages), loaded = get(workspace.loadedPages);
    const missing = (page: number) => !failedPages.has(page) && !large.has(page) &&
      !loaded.has(page) && !pageRequests.has(pageKey(generation, page));
    for (const page of wantedPages.keys()) {
      if (!missing(page)) continue;
      const batch = [page];
      const step = page < first ? -1 : page > last ? 1 : direction;
      if (!deferred && pagesPerRead > 1 && loaded.has(page - step)) {
        for (let next = page + step; batch.length < pagesPerRead && next >= 0 && next <= maximum; next += step) {
          if (!missing(next)) break;
          batch.push(next);
        }
      }
      void loadPage(page, { owner: "viewport", batch });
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
      const viewportRequests = visible.map(page => pageRequests.get(pageKey(generation, page))?.promise);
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
    const top = body?.isConnected ? readScrollTop(body) : get(workspace.scrollTop);
    const height = body?.isConnected ? body.clientHeight : get(workspace.viewportHeight);
    const totalRows = get(workspace.totalFilteredRows), rowHeight = get(workspace.rowHeight);
    // Repeated row-to-pixel round trips can drift on compressed scroll ranges.
    return { logicalRow: logicalRowAt(top, totalRows, height, rowHeight), viewport: { top, height, totalRows, rowHeight } };
  };

  const applyFilters = (filters: QueryFilters, resetScroll: boolean, force: boolean, restoredRow?: number,
    context?: ContextPage): Promise<void> => {
    if (disposed || !get(workspace.projectDetail)) return Promise.resolve();
    const next = workspace.prepareQuery(filters);
    if (!force && next.signature === signature) {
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
    // A bulk refresh can verify an unchanged result without sending every selected ID again.
    const token = next.signature === signature && hasResult() && get(workspace.pendingFilters)?.annotations
      && !get(workspace.selectionNeedsValidation) && get(workspace.resultToken);
    const selected = get(workspace.rowSelection);
    const priorSelection = token && !selected.all && selected.ids.size
      ? { token, total: get(workspace.totalFilteredRows), selected } : undefined;
    startQuery(next, undefined, nextPosition(resetScroll, restoredRow));
    if (resetScroll) {
      workspace.scrollTop.set(0);
      const body = get(workspace.bodyScrollEl);
      if (body) writeScrollTop(body, 0);
      setHorizontalPosition(workspace, 0);
    }
    if (context && context.projectId === projectionProject && context.querySignature === signature) {
      const { page, position, resultToken } = context;
      const index = workspace.pageAt(position);
      const limit = get(workspace.pageSize);
      const columns = get(workspace.pageColumns);
      if (page.result_token === resultToken && page.offset === index * limit && page.rows.length <= limit
          && page.rows[position - page.offset] && page.rows.every(({ cells }) =>
            Object.keys(cells).length === columns.length && columns.every(key => Object.hasOwn(cells, key)))) {
        return loadPage(index, { force: true, initial: context });
      }
    }
    return loadPage(viewportPage(), { force: true, priorSelection });
  };

  const stopAnnotationRefresh = workspace.annotationRefreshRequested.subscribe((sequence) => {
    if (sequence <= 0 || disposed || !options.isReady() || get(workspace.pendingFilters)?.annotations) return;
    void requestPage(viewportPage(), true);
  });
  const stopProjectionRefresh = workspace.pageColumns.subscribe(columns => {
    const projectId = get(workspace.currentProjectId);
    if (disposed || !projectId || projectId !== projectionProject) return;
    // Display order does not change which cells a page contains.
    const previous = projectedColumns;
    const subset = columns.every(column => previous.has(column));
    if (subset && columns.length === previous.size) return;
    projectedColumns = new Set(columns);
    if (!options.isReady() || pageReadsPaused()) return;
    // Retained rows from earlier windows may lack cells even when all loaded pages have them.
    const settledSubset = subset && hasResult() && !pageRequests.size && !failedPages.size;
    const cachedComplete = settledSubset || [...get(workspace.rowsCache).values()]
      .every(row => columns.every(column => Object.hasOwn(row.cells, column)));
    const pendingComplete = [...activePageRequests()]
      .every(request => columns.every(column => request.pageColumns.includes(column)));
    const windowed = columns.length < get(workspace.visibleColumns).length;
    if (cachedComplete && pendingComplete) {
      // Keep cached page boundaries. Only combine future reads after hiding columns.
      const size = get(workspace.pageSize);
      const canBatch = !windowed && (pagesPerRead > 1 || sizeForProjection([...previous]) === size);
      pagesPerRead = canBatch ? Math.max(1, Math.floor(sizeForProjection() / size)) : 1;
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
    clearPages(windowed);
    if (!windowed) workspace.pageSize.set(sizeForProjection());
    void requestPage(viewportPage(), true);
  });
  const cancelResult = () => {
    if (disposed || get(workspace.appliedResultStatus) !== "pending") return;
    const first = [...pageRequests.values()].find(request => request.owner !== "viewport");
    cancelledPage = first?.pages[0] ?? viewportPage();
    cancel();
    resetCache();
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
    lookupFilters, initialize, invalidateSelection, requestPage, requestViewportPage, readRowAtPosition, ensureRangeLoaded, applyFilters,
    retryFailedPage: async () => {
      const error = get(workspace.queryError);
      if (!error) return;
      if (error.cancelled) cancelledPage = null;
      // Retry only the outstanding pages of this read, individually.
      const failure = failedPages.get(error.page);
      const pages = failure ? [...failedPages.keys()].filter(page => failedPages.get(page) === failure) : [error.page];
      await Promise.all(pages.map(page => requestPage(page, true)));
    },
    cancelResult,
    cancel,
    cancelLookup: () => {
      reads.cancel("locate");
      for (const request of activePageRequests()) {
        if (request.owner !== "jump") continue;
        // Scroll events interrupt the jump before publishing the new viewport.
        if (viewportPriority(request) < Infinity) {
          request.owner = "viewport";
          continue;
        }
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
