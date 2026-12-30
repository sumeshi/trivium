import { get } from "svelte/store";
import { clearFilterInputs } from "../filters/appliedFilterSummary.ts";
import { type filterIdentity, usesSearchScope } from "../filters/searchScope.ts";
import type { HistoryRestore } from "../stores/viewHistory";
import { createWorkspaceAnnotationObserver } from "./annotations.ts";
import type { WorkspaceController } from "./controller";
import type { ContextPage, WorkspaceQuery } from "./query";
import type { History } from "./viewState.ts";

type Identity = ReturnType<typeof filterIdentity>;

function resetsViewport(next: Identity, previous: Identity) {
  return next.flagFilter !== previous.flagFilter || next.bookmarkedOnly !== previous.bookmarkedOnly
    || next.condition !== previous.condition;
}

export function createFilterUpdates(workspace: WorkspaceController, queries: WorkspaceQuery, options: {
  currentViewRow: () => number;
  cancelNavigation: () => void;
  isActive: () => boolean;
}) {
  const { appliedFilters, filterInputs, inputIdentity, ruleHistoryKey, conditionTree, pendingFilters, recordAppliedCondition } = workspace;
  let previous: Identity;
  let previousRules: string;
  let lastSortKey: string | null;
  let lastSortDirection: "asc" | "desc";
  let timer: ReturnType<typeof setTimeout> | undefined;

  const annotations = createWorkspaceAnnotationObserver(workspace, resultChanged => {
    if (!options.isActive()) return;
    if (resultChanged) queries.invalidateSelection();
    pendingFilters.update(pending => ({ resetScroll: false, ...pending, annotations: true }));
    schedule(50);
  });

  function schedule(delay: number) {
    clearTimeout(timer);
    timer = setTimeout(flush, delay);
  }

  function pause() {
    annotations.suspend();
    clearTimeout(timer);
  }
  workspace.onDispose(pause);

  function reset() {
    pause();
    pendingFilters.set(null);
  }

  function resume() {
    annotations.initialize();
    flush("resume");
  }

  function initialize(row: number, history?: History) {
    const filters = get(filterInputs);
    previous = get(inputIdentity);
    previousRules = get(ruleHistoryKey);
    lastSortKey = get(workspace.sortKey);
    lastSortDirection = get(workspace.sortDirection);
    if (history) workspace.restoreHistory(history);
    else {
      workspace.resetHistory(get(conditionTree), row);
      const group = workspace.snapshotGroupFilter();
      if (group) recordAppliedCondition(row, get(conditionTree), row, group);
    }
    annotations.initialize();
    return filters;
  }

  function flush(reason: "submit" | "resume" | "formats" | "clear" | "sort" = "submit") {
    if (!options.isActive()) return;
    clearTimeout(timer);
    const pending = get(pendingFilters);
    const error = get(workspace.queryError);
    const refresh = reason === "resume" || !!pending?.annotations || (reason === "clear" && !!error);
    const force = reason === "formats" || reason === "sort" || (refresh && !error?.cancelled);
    const resetScroll = reason === "clear" ? get(workspace.inputScope) !== queries.signature : !!pending?.resetScroll;
    if (!pending && !force && !resetScroll) return;
    void queries.applyFilters(get(filterInputs), resetScroll, force, resetScroll ? undefined : pending?.restoredRow);
    // Keep the old rows unavailable until the query has claimed the new result.
    pendingFilters.set(null);
  }

  // Observe a single Svelte update, including presets that change both filters and sort.
  function observe(
    next: Identity, rules: string, sortKey: string | null, sortDirection: "asc" | "desc", restore: HistoryRestore | null,
  ) {
    if (restore) {
      workspace.historyRestore.set(null);
      if (restore.projectId === get(workspace.currentProjectId)) {
        workspace.restoreViewConditions(restore.tree);
        workspace.restoreGroupFilter(restore.groupFilter);
        next = get(inputIdentity);
        rules = get(ruleHistoryKey);
      } else restore = null;
    }
    const reset = resetsViewport(next, previous);
    if (!restore && rules !== previousRules) {
      const row = options.currentViewRow();
      recordAppliedCondition(row, get(conditionTree), reset ? 0 : row, workspace.snapshotGroupFilter());
    }

    const scopeChanged = next.scope !== previous.scope
      && usesSearchScope(next.search, get(filterInputs).condition, next.search === get(workspace.qualifiedSearch));
    const sortChanged = sortKey !== lastSortKey || sortDirection !== lastSortDirection;
    const changed = restore !== null || reset || next.search !== previous.search || scopeChanged;
    previous = next;
    previousRules = rules;
    lastSortKey = sortKey;
    lastSortDirection = sortDirection;
    if (!changed && !sortChanged) return;

    options.cancelNavigation();
    const pending = get(pendingFilters);
    if (changed) {
      const restoredRow = restore?.offset ?? (reset ? undefined : pending?.restoredRow);
      const resetScroll = restoredRow === undefined && resetsViewport(next, appliedFilters.identity);
      pendingFilters.set({ ...pending, resetScroll, restoredRow });
    }
    if (!options.isActive()) return;
    if (sortChanged) flush("sort");
    else if (!pending?.annotations) schedule(160);
  }

  function clearAllFilters() {
    if (!options.isActive()) return;
    const offset = options.currentViewRow();
    const rules = get(ruleHistoryKey);
    clearFilterInputs(workspace);
    previous = get(inputIdentity);
    previousRules = get(ruleHistoryKey);
    if (rules !== previousRules) recordAppliedCondition(offset, get(conditionTree), 0);
    options.cancelNavigation();
    flush("clear");
  }

  function showBookmarkContext(top: number, context: ContextPage) {
    previous = { ...previous, bookmarkedOnly: false };
    workspace.bookmarkedOnly.set(false);
    return queries.applyFilters({ ...get(appliedFilters), bookmarkedOnly: false }, false, false, top, context);
  }

  return { initialize, observe, pause, resume, reset, flush, clearAllFilters, showBookmarkContext };
}
