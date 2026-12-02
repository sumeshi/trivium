import { get, writable } from "svelte/store";
import type { Backend } from "./backend";
import type { WorkspaceController } from "./workspaceController";
import type { WorkspaceQuery } from "./workspaceQuery";
import { PAGE_SIZE } from "./components/project_view/state.ts";
import { clampRow, logicalRowAt, scrollTopForRow } from "./virtualScroll.ts";
import { errorMessage } from "./errors.ts";
import { effectiveSearchColumns, normalizeSearchText } from "./searchScope.ts";
import { annotationVersions } from "./annotationVersions.ts";
import { waitForAnnotationWrites } from "./annotationWrites.ts";

interface NavigationOptions {
  backend: Backend;
  isReady: () => boolean;
  isFilterPending: () => boolean;
  beforeScroll: () => void;
  notify: (message: string) => void;
  useAppliedFilters?: () => boolean;
}

/** Distinguishes original evidence IDs from positions in the current result. */
export function createWorkspaceNavigation(
  workspace: WorkspaceController,
  queries: WorkspaceQuery,
  options: NavigationOptions,
) {
  const locatingRow = writable(false);
  const bookmarkRowIndex = writable<number | null>(null);
  let sequence = 0;
  let disposed = false;
  const resetBookmarkOnQuery = workspace.appliedResultLoading.subscribe(loading => {
    if (loading) bookmarkRowIndex.set(null);
  });

  const rowOffset = () => {
    const body = get(workspace.bodyScrollEl);
    return clampRow(logicalRowAt(body?.isConnected ? body.scrollTop : get(workspace.scrollTop),
      get(workspace.totalFilteredRows), get(workspace.viewportHeight), get(workspace.rowHeight)), get(workspace.totalFilteredRows));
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

  const scrollToRow = (position: number, center = false) => {
    if (disposed || !options.isReady()) return;
    const total = get(workspace.totalFilteredRows);
    if (total <= 0) return;
    const target = clampRow(position, total);
    options.beforeScroll();
    applyScrollOffset(center ? centeredTop(target) : target, total);
    workspace.rememberOffset(rowOffset());
    void queries.requestPage(Math.floor(target / PAGE_SIZE));
  };

  const navigationQuery = () => {
    const applied = options.useAppliedFilters?.() ? get(workspace.appliedFilters) : null;
    const search = normalizeSearchText(applied?.search ?? get(workspace.search));
    const condition = structuredClone(applied ? applied.condition : get(workspace.conditionPayload));
    return {
      projectId: get(workspace.currentProjectId),
      search,
      searchColumns: effectiveSearchColumns(search, applied?.searchColumns ?? get(workspace.searchColumns), condition),
      condition,
      flagFilter: applied?.flag ?? get(workspace.flagFilter),
      bookmarkedOnly: applied?.bookmarkedOnly ?? get(workspace.bookmarkedOnly),
      sortKey: get(workspace.sortKey),
      sortDirection: get(workspace.sortDirection),
    };
  };

  const jumpToOriginalRow = async (number: number | undefined, showContext?: (top: number) => Promise<void>) => {
    if (disposed || !options.isReady() || get(locatingRow) ||
      get(workspace.appliedResultLoading) || options.isFilterPending()) return;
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
    let signature = JSON.stringify(query);
    const generation = get(workspace.viewGeneration);
    let revision = queries.revision;
    const ticket = ++sequence;
    const isCurrent = () => !disposed && options.isReady() && ticket === sequence &&
      generation === get(workspace.viewGeneration) && revision === queries.revision &&
      !options.isFilterPending() && !get(workspace.appliedResultLoading) &&
      signature === JSON.stringify(navigationQuery());
    bookmarkRowIndex.set(null);
    locatingRow.set(true);
    try {
      if (showContext) await waitForAnnotationWrites(projectId);
      const version = get(annotationVersions)[projectId];
      const isFresh = () => isCurrent() && (!showContext || version === get(annotationVersions)[projectId]);
      if (!isFresh()) return;
      const result = await queries.runLookup(isFresh, requestId =>
        options.backend.locateProjectRow({ ...contextQuery, projectId, rowIndex, requestId }));
      if (!result || !isFresh()) return;
      if (result.position === null) {
        options.notify(`Row ${number.toLocaleString()} is not in the current filtered result.`);
        return;
      }
      if (showContext && query.bookmarkedOnly) {
        // Resolve the row in context before changing the displayed query.
        const reload = showContext(centeredTop(result.position));
        revision = queries.revision;
        signature = JSON.stringify(contextQuery);
        await reload;
        if (!isFresh() || !get(workspace.queryCountKnown) || get(workspace.queryError)) return;
      }
      scrollToRow(result.position, true);
      if (showContext) bookmarkRowIndex.set(rowIndex);
      return true;
    } catch (error) {
      if (isCurrent()) options.notify(errorMessage(error));
    } finally {
      if (ticket === sequence) locatingRow.set(false);
    }
  };

  const cancelLookup = () => {
    bookmarkRowIndex.set(null);
    sequence += 1;
    locatingRow.set(false);
    queries.cancelLookup();
  };
  const jumpToBoundary = (last: boolean) => {
    cancelLookup();
    scrollToRow(last ? Math.max(0, get(workspace.totalFilteredRows) - 1) : 0);
  };
  workspace.onDispose(() => { disposed = true; sequence += 1; locatingRow.set(false); resetBookmarkOnQuery(); });
  return {
    locatingRow, bookmarkRowIndex, rowOffset, applyScrollOffset, cancelLookup,
    jumpToEnteredRow: (number: number | undefined) => jumpToOriginalRow(number),
    jumpToBookmark: (rowIndex: number, showContext: (top: number) => Promise<void>) => jumpToOriginalRow(rowIndex + 1, showContext),
    jumpToFirstRow: () => jumpToBoundary(false),
    jumpToLastRow: () => jumpToBoundary(true),
  };
}
