import { get, writable } from "svelte/store";
import { readSnapshot, sameSnapshot } from "../annotations/annotationVersions.ts";
import type { Backend } from "../backend";
import type { WorkspaceController } from "./controller";
import type { ContextPage, WorkspaceQuery } from "./query";
import { tableFormats } from "../table/state.ts";
import { readScrollTop, writeScrollTop } from "../table/tableViewport.ts";
import { clampRow, logicalRowAt, scrollTopForRow } from "../table/virtualScroll.ts";
import { errorMessage } from "../errors.ts";
import { emptyFilters } from "../filters/searchScope.ts";
import { awaitAnnotationWritesChecked } from "../annotations/annotationWrites.ts";
import type { RowJump } from "../analysis/observationLinks";

export type RowLocation = { rowIndex: number; bookmark: boolean };
type ShowContext = (top: number, context: ContextPage) => Promise<void>;

interface NavigationOptions {
  backend: Backend;
  isReady: () => boolean;
  notify: (message: string) => void;
}

/** Distinguishes original evidence IDs from positions in the current result. */
export function createWorkspaceNavigation(
  workspace: WorkspaceController,
  queries: WorkspaceQuery,
  options: NavigationOptions,
) {
  const { pendingJump, interruptJump } = workspace;
  const location = writable<RowLocation | null>(null);
  let disposed = false;
  const resetLocationOnQuery = workspace.appliedResultStatus.subscribe(status => {
    if (status === "pending") location.set(null);
  });

  const rowOffset = () => {
    const body = get(workspace.bodyScrollEl);
    const connected = body?.isConnected === true;
    return clampRow(logicalRowAt(connected ? readScrollTop(body) : get(workspace.scrollTop),
      get(workspace.totalFilteredRows), connected ? body.clientHeight : get(workspace.viewportHeight),
      get(workspace.rowHeight)), get(workspace.totalFilteredRows));
  };

  const applyScrollOffset = (offset: number, totalOverride?: number) => {
    const total = totalOverride ?? get(workspace.totalFilteredRows);
    const px = scrollTopForRow(clampRow(offset, total), total, get(workspace.viewportHeight), get(workspace.rowHeight));
    workspace.scrollTop.set(px);
    const body = get(workspace.bodyScrollEl);
    if (body) writeScrollTop(body, px);
  };

  const centeredTop = (position: number) =>
    Math.max(0, position - Math.floor(get(workspace.viewportHeight) / get(workspace.rowHeight) / 2));

  const scrollToRow = (position: number, center = false, pageReady = false) => {
    if (disposed || !options.isReady()) return;
    const total = get(workspace.totalFilteredRows);
    if (total <= 0) return;
    const target = clampRow(position, total);
    applyScrollOffset(center ? centeredTop(target) : target, total);
    if (!pageReady) return queries.requestViewportPage(workspace.pageAt(target));
  };

  // Inputs can change before the debounced query advances its revision.
  const { inputScope } = workspace;

  const jumpToOriginalRow = async (number: number | undefined,
    { showContext, source, signal }: { showContext?: ShowContext; source?: () => boolean; signal?: AbortSignal } = {}) => {
    if (disposed || signal?.aborted || !options.isReady() || (source && !source())) return;
    const status = get(workspace.resultStatus);
    if (status === "pending" || (status === "unavailable" && !source)) return;
    const total = get(workspace.totalRows);
    if (number === undefined || !Number.isSafeInteger(number) || number < 1 || number > total) {
      options.notify(`Enter an original row number from 1 to ${total.toLocaleString()}.`);
      return;
    }
    const projectId = get(workspace.currentProjectId);
    if (!projectId) return;
    let liveScope = "";
    const unsubscribe = inputScope.subscribe(value => { liveScope = value; });
    let signature = liveScope;
    const query = {
      ...queries.lookupFilters(signature),
      sortKey: get(workspace.sortKey), sortDirection: get(workspace.sortDirection),
    };
    const rowIndex = number - 1;
    const missingBookmark = () => options.notify(`Row ${number.toLocaleString()} is no longer bookmarked.`);
    const contextQuery = showContext ? { ...query, bookmarkedOnly: false } : query;
    const contextSignature = showContext ? workspace.querySignature(contextQuery) : "";
    const linkedRow = !!source || !!signal;
    const readsAnnotations = !!showContext || workspace.resultDependsOnAnnotations();
    const generation = get(workspace.viewGeneration);
    let revision = queries.revision;
    interruptJump();
    const ticket = { cancel: queries.cancelLookup };
    pendingJump.set(ticket);
    const cancel = () => { if (get(pendingJump) === ticket) interruptJump(); };
    signal?.addEventListener("abort", cancel);
    const isCurrent = () => get(pendingJump) === ticket && options.isReady() && (!source || source()) &&
      generation === get(workspace.viewGeneration) && revision === queries.revision &&
      get(workspace.resultStatus) === status &&
      projectId === get(workspace.currentProjectId) && signature === liveScope;
    const readOriginal = (pageColumns: string[]) => queries.runLookup(isCurrent, requestId =>
      options.backend.queryProjectRows({
        ...emptyFilters(), projectId, requestId, sortKey: null, sortDirection: "asc",
        offset: rowIndex, limit: 1, pageColumns, tableFormats: tableFormats(get(workspace.projectDetail)),
      }));
    location.set(null);
    try {
      if (showContext) await awaitAnnotationWritesChecked([projectId], "Bookmark jump", undefined, isCurrent);
      for (let attempt = 0; attempt < 2; attempt += 1) {
        if (!isCurrent()) return;
        // A cancelled or failed search has no positions. Read the source row directly.
        const fresh = workspace.beginAnnotationRead(projectId);
        const result = status === "unavailable" ? null : await queries.runLookup(isCurrent, requestId =>
          options.backend.locateProjectRow({ ...contextQuery, projectId, rowIndex, requestId, tableFormats: tableFormats(get(workspace.projectDetail)) }));
        if (result === undefined || !isCurrent()) return;
        if (result && !fresh(readSnapshot(result))) continue;
        const position = result?.position ?? null;
        const openContext = showContext && get(workspace.bookmarkedOnly);
        let reload: Promise<void> | undefined;
        if (openContext && result && position !== null) {
          // Verify the actual destination before changing the filter or clearing selection.
          const context = await queries.readContextPage(projectId, contextQuery, position, isCurrent);
          if (!context || !isCurrent()) return;
          const { page } = context;
          const row = page.rows[position - page.offset];
          if (!context.current() ||
              row?.row_index !== rowIndex || page.result_token !== result.result_token) continue;
          if (!row.bookmarked) {
            workspace.refreshAnnotations(readSnapshot(page));
            missingBookmark();
            return;
          }
          reload = showContext(centeredTop(position), {
            ...context, position, projectId, querySignature: contextSignature, resultToken: result.result_token,
          });
        } else if (!openContext && result && result.result_token !== get(workspace.resultToken)) {
          // A link can lose ownership during reload. Defer its scroll until the row is verified.
          const top = position === null ? rowOffset() : centeredTop(position);
          reload = queries.applyFilters(get(workspace.appliedFilters), false, true, linkedRow ? undefined : top);
        }
        if (reload && result) {
          revision = queries.revision;
          signature = liveScope;
          await reload;
          if (!isCurrent() || get(workspace.appliedResultStatus) !== "ready" || get(workspace.queryError)) return;
          if (result.result_token !== get(workspace.resultToken)) continue;
        }
        if (!result || position === null) {
          if (result && fresh(readSnapshot(result))) workspace.refreshAnnotations(readSnapshot(result));
          if (!source) {
            options.notify(`Row ${number.toLocaleString()} is not in the current filtered result.`);
            return;
          }
          const column = get(workspace.visibleColumns)[0] ?? get(workspace.orderedColumns)[0];
          if (!column) throw new Error("Source row unavailable.");
          const detail = workspace.prepareDetailRead(projectId, column);
          const page = await readOriginal(detail.pageColumns);
          if (!isCurrent()) return;
          if (page?.rows[0]?.row_index !== rowIndex) throw new Error("Source row unavailable.");
          if (!detail.open(page.rows[0], readSnapshot(page))) continue;
          return true;
        }
        const snapshot = readSnapshot(result);
        const currentSnapshot = sameSnapshot(snapshot, workspace.annotationSnapshot());
        const verifyPage = linkedRow || readsAnnotations || !!result.result_token || !currentSnapshot;
        const pageReady = currentSnapshot && get(workspace.loadedPages).has(workspace.pageAt(position))
          && get(workspace.positionToRowIndex).get(position) === rowIndex
          && get(workspace.totalFilteredRows) === result.total_filtered_rows;
        let bookmarked = get(workspace.rowsCache).get(rowIndex)?.bookmarked;
        if (verifyPage && !pageReady) {
          // An in-flight page must meet the same revision as the lookup it serves.
          if (fresh(snapshot)) workspace.observeAnnotations(snapshot);
          const delivered = await queries.readRowAtPosition(position);
          if (!delivered || !isCurrent()) return;
          if (delivered.rowIndex !== rowIndex || !sameSnapshot(delivered.snapshot, workspace.annotationSnapshot())) continue;
          bookmarked = delivered.bookmarked;
        }
        if (showContext && !bookmarked) {
          missingBookmark();
          return;
        }
        scrollToRow(position, true, verifyPage);
        if (showContext || linkedRow) location.set({ rowIndex, bookmark: !!showContext });
        return true;
      }
      options.notify("The filtered result changed during the jump. Try again.");
    } catch (error) {
      if (isCurrent()) options.notify(errorMessage(error));
    } finally {
      signal?.removeEventListener("abort", cancel);
      unsubscribe();
      if (get(pendingJump) === ticket) pendingJump.set(null);
    }
  };

  const cancelNavigation = () => {
    interruptJump();
    location.set(null);
  };
  const queueJump = (run: () => void) => {
    cancelNavigation();
    pendingJump.set({ run });
  };
  const runQueuedJump = () => {
    const jump = get(pendingJump);
    if (!jump || !("run" in jump)) return;
    pendingJump.set(null);
    jump.run();
  };
  const jumpToBoundary = (last: boolean) => {
    cancelNavigation();
    scrollToRow(last ? Math.max(0, get(workspace.totalFilteredRows) - 1) : 0);
  };
  workspace.onDispose(() => { disposed = true; interruptJump(); resetLocationOnQuery(); });
  return {
    location, rowOffset, applyScrollOffset, queueJump, runQueuedJump, cancelNavigation,
    jumpToEnteredRow: (number: number | undefined) => jumpToOriginalRow(number),
    jumpToResultRow: ({ rowIndex, signal }: RowJump) => jumpToOriginalRow(rowIndex + 1, { signal }),
    jumpToSourceRow: (rowIndex: number, current = () => true) => jumpToOriginalRow(rowIndex + 1, { source: current }),
    jumpToBookmark: (rowIndex: number, showContext: ShowContext) => jumpToOriginalRow(rowIndex + 1, { showContext }),
    jumpToFirstRow: () => jumpToBoundary(false),
    jumpToLastRow: () => jumpToBoundary(true),
  };
}
