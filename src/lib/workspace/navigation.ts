import { get, writable } from "svelte/store";
import type { Backend } from "../backend";
import type { WorkspaceController } from "./controller";
import type { WorkspaceQuery } from "./query";
import { clampRow, logicalRowAt, scrollTopForRow } from "../table/virtualScroll.ts";
import { errorMessage } from "../errors.ts";
import { emptyFilters, effectiveSearchColumns, normalizeSearchText } from "../filters/searchScope.ts";
import { annotationWriteVersion } from "../annotations/annotationVersions.ts";
import { waitForAnnotationWrites } from "../annotations/annotationWrites.ts";
import { annotationChangeAffectsResult } from "./annotations.ts";
import { createLatestRequest } from "../utils/latestRequest.ts";

export type RowLocation = { rowIndex: number; bookmark: boolean };

interface NavigationOptions {
  backend: Backend;
  isReady: () => boolean;
  isFilterPending: () => boolean;
  beforeScroll: () => void;
  notify: (message: string) => void;
}

/** Distinguishes original evidence IDs from positions in the current result. */
export function createWorkspaceNavigation(
  workspace: WorkspaceController,
  queries: WorkspaceQuery,
  options: NavigationOptions,
) {
  const locatingRow = writable(false);
  const location = writable<RowLocation | null>(null);
  const requests = createLatestRequest(queries.cancelLookup);
  let disposed = false;
  const resetLocationOnQuery = workspace.appliedResultLoading.subscribe(loading => {
    if (loading) location.set(null);
  });

  const rowOffset = () => {
    const body = get(workspace.bodyScrollEl);
    const connected = body?.isConnected === true;
    return clampRow(logicalRowAt(connected ? body.scrollTop : get(workspace.scrollTop),
      get(workspace.totalFilteredRows), connected ? body.clientHeight : get(workspace.viewportHeight),
      get(workspace.rowHeight)), get(workspace.totalFilteredRows));
  };

  const applyScrollOffset = (offset: number, totalOverride?: number) => {
    const total = totalOverride ?? get(workspace.totalFilteredRows);
    const px = scrollTopForRow(clampRow(offset, total), total, get(workspace.viewportHeight), get(workspace.rowHeight));
    workspace.scrollTop.set(px);
    const body = get(workspace.bodyScrollEl);
    if (body) body.scrollTop = px;
  };

  const centeredTop = (position: number) =>
    Math.max(0, position - Math.floor(get(workspace.viewportHeight) / get(workspace.rowHeight) / 2));

  const scrollToRow = (position: number, center = false, pageReady = false) => {
    if (disposed || !options.isReady()) return;
    const total = get(workspace.totalFilteredRows);
    if (total <= 0) return;
    const target = clampRow(position, total);
    options.beforeScroll();
    applyScrollOffset(center ? centeredTop(target) : target, total);
    workspace.rememberOffset(rowOffset());
    if (!pageReady) void queries.requestViewportPage(workspace.pageAt(target));
  };

  const navigationQuery = () => {
    const search = normalizeSearchText(get(workspace.search));
    const condition = structuredClone(get(workspace.conditionPayload));
    return {
      projectId: get(workspace.currentProjectId),
      search,
      searchColumns: effectiveSearchColumns(search, get(workspace.searchColumns), condition),
      condition,
      flagFilter: get(workspace.flagFilter),
      bookmarkedOnly: get(workspace.bookmarkedOnly),
      sortKey: get(workspace.sortKey),
      sortDirection: get(workspace.sortDirection),
    };
  };

  const jumpToOriginalRow = async (number: number | undefined,
    { showContext, source }: { showContext?: (top: number) => Promise<void>; source?: boolean } = {}) => {
    if (disposed || !options.isReady() || options.isFilterPending()) return;
    const status = get(workspace.resultStatus);
    if (status === "pending" || (status === "unavailable" && !source)) return;
    const total = get(workspace.totalRows);
    if (number === undefined || !Number.isSafeInteger(number) || number < 1 || number > total) {
      options.notify(`Enter an original row number from 1 to ${total.toLocaleString()}.`);
      return;
    }
    const query = navigationQuery();
    const projectId = query.projectId;
    if (!projectId) return;
    const rowIndex = number - 1;
    const contextQuery = showContext ? { ...query, bookmarkedOnly: false } : query;
    const readsAnnotations = showContext ? annotationChangeAffectsResult(contextQuery) : workspace.resultDependsOnAnnotations();
    let signature = JSON.stringify(query);
    const generation = get(workspace.viewGeneration);
    let revision = queries.revision;
    const ticket = requests.next();
    const isCurrent = () => requests.isCurrent(ticket) && options.isReady() &&
      generation === get(workspace.viewGeneration) && revision === queries.revision &&
      !options.isFilterPending() && get(workspace.resultStatus) === status &&
      signature === JSON.stringify(navigationQuery());
    location.set(null);
    locatingRow.set(true);
    try {
      if (showContext) await waitForAnnotationWrites(projectId);
      const writeVersion = annotationWriteVersion(projectId);
      const isFresh = () => isCurrent()
        && (!(showContext || readsAnnotations) || writeVersion === annotationWriteVersion(projectId));
      let contextOpened = false;
      for (let attempt = 0; attempt < 2; attempt += 1) {
        if (!isFresh()) return;
        // A cancelled or failed search has no positions. Read the source row directly.
        const result = status === "unavailable" ? null : await queries.runLookup(isFresh, requestId =>
          options.backend.locateProjectRow({ ...contextQuery, projectId, rowIndex, requestId }));
        if (result === undefined || !isFresh()) return;
        if (readsAnnotations && !workspace.isAnnotationRevisionCurrent(result?.annotation_revision)) continue;
        const position = result?.position ?? null;
        const openContext = showContext && query.bookmarkedOnly && !contextOpened;
        // A context lookup uses a different filter until the bookmark is found.
        if (result && (openContext ? position !== null : result.result_token !== get(workspace.resultToken))) {
          const top = position === null ? rowOffset() : centeredTop(position);
          const reload = openContext ? showContext(top) : queries.applyFilters(get(workspace.appliedFilters), false, true, top);
          revision = queries.revision;
          signature = JSON.stringify(contextQuery);
          await reload;
          if (!isFresh() || !get(workspace.queryCountKnown) || get(workspace.queryError)) return;
          contextOpened = true;
          if (result.result_token !== get(workspace.resultToken)) continue;
        }
        if (!result || position === null) {
          if (result) workspace.refreshAnnotations(result.annotation_revision);
          if (!source) {
            options.notify(`Row ${number.toLocaleString()} is not in the current filtered result.`);
            return;
          }
          const column = get(workspace.visibleColumns)[0] ?? get(workspace.orderedColumns)[0];
          if (!column) throw new Error("Source row unavailable.");
          const detail = workspace.prepareDetailRead(projectId, column);
          const page = await queries.runLookup(isFresh, requestId => options.backend.queryProjectRows({
            ...emptyFilters(), projectId, requestId, sortKey: null, sortDirection: "asc", offset: rowIndex, limit: 1,
            pageColumns: detail.pageColumns,
          }));
          if (!isFresh()) return;
          if (page?.rows[0]?.row_index !== rowIndex) throw new Error("Source row unavailable.");
          if (!detail.open(page.rows[0], page.annotation_revision)) continue;
          return true;
        }
        const checkPosition = (readsAnnotations || !!result.result_token)
          && (get(workspace.totalFilteredRows) !== result.total_filtered_rows
            || get(workspace.positionToRowIndex).get(position) !== rowIndex);
        const needsPageCheck = checkPosition || result.annotation_revision > workspace.annotationRevision();
        if (needsPageCheck) {
          // An in-flight page must meet the same revision as the lookup it serves.
          workspace.observeAnnotationRevision(result.annotation_revision);
          const delivered = await queries.readRowAtPosition(position);
          if (!delivered || !isFresh()) return;
          if (delivered.rowIndex !== rowIndex || !workspace.isAnnotationRevisionCurrent(delivered.annotationRevision)) continue;
        }
        scrollToRow(position, true, needsPageCheck);
        if (showContext || source) location.set({ rowIndex, bookmark: !!showContext });
        return true;
      }
      options.notify("The filtered result changed during the jump. Try again.");
    } catch (error) {
      if (isCurrent()) options.notify(errorMessage(error));
    } finally {
      if (requests.isCurrent(ticket)) locatingRow.set(false);
    }
  };

  const cancelLookup = () => {
    location.set(null);
    requests.invalidate();
    locatingRow.set(false);
  };
  const jumpToBoundary = (last: boolean) => {
    cancelLookup();
    scrollToRow(last ? Math.max(0, get(workspace.totalFilteredRows) - 1) : 0);
  };
  workspace.onDispose(() => { disposed = true; requests.dispose(); locatingRow.set(false); resetLocationOnQuery(); });
  return {
    locatingRow, location, rowOffset, applyScrollOffset, cancelLookup,
    jumpToEnteredRow: (number: number | undefined) => jumpToOriginalRow(number),
    jumpToSourceRow: (rowIndex: number) => jumpToOriginalRow(rowIndex + 1, { source: true }),
    jumpToBookmark: (rowIndex: number, showContext: (top: number) => Promise<void>) => jumpToOriginalRow(rowIndex + 1, { showContext }),
    jumpToFirstRow: () => jumpToBoundary(false),
    jumpToLastRow: () => jumpToBoundary(true),
  };
}
