import { createWorkspaceState } from "./state.ts";
import { createConditionState } from "../stores/condition.ts";
import { createViewHistory } from "../stores/viewHistory.ts";
import { createOwnedRequests } from "./requests.ts";
import { derived, get } from "svelte/store";
import { createIocEditor } from "../annotations/iocEditor.ts";
import { createBulkEditor } from "../annotations/bulkAnnotation.ts";
import { hasPendingFilterWrites } from "../annotations/annotationWrites.ts";
import { emptyFilters, queryFilters } from "../filters/searchScope.ts";
import type { IocEntry } from "../types";
import { emptySelection, type RowSnapshot } from "../table/selection.ts";

/** A mounted investigation owns data; inactive tabs retain only snapshots. */
export function createWorkspaceController(
  onIocsSaved: (projectId: string, entries: IocEntry[]) => void = () => {},
  annotationRefreshPending = () => false,
  bulkEditor = createBulkEditor(),
  currentViewRow?: () => number,
  tabName?: (id: string) => string,
) {
  const state = createWorkspaceState(undefined, tabName);
  const iocEditor = createIocEditor({
    backend: () => get(state.backend),
    project: () => get(state.projectDetail),
    saved: (projectId, entries) => {
      state.projectDetail.update(detail => detail?.project.meta.id === projectId
        ? { ...detail, iocs: entries, ioc_error: undefined } : detail);
      onIocsSaved(projectId, entries);
    },
  });
  const conditions = createConditionState({
    columns: derived(state.projectDetail, detail => detail?.columns ?? []),
    searchColumns: state.searchColumns,
  });
  const filterInputs = derived(
    [state.search, state.flagFilter, state.bookmarkedOnly, state.searchColumns, conditions.conditionPayload],
    ([search, flagFilter, bookmarkedOnly, searchColumns, condition]) =>
      queryFilters({ search, flagFilter, bookmarkedOnly, searchColumns, condition }),
  );
  const history = createViewHistory(currentViewRow);
  const cleanups = new Set<() => void>();
  let disposed = false;
  const onDispose = (cleanup: () => void) => {
    if (disposed) cleanup();
    else cleanups.add(cleanup);
    return () => cleanups.delete(cleanup);
  };
  // Check filter-affecting writes at the time of the action, before it joins the write queue.
  function captureRows(scope: "all" | "filtered" | "selection"): RowSnapshot | string {
    if (scope === "all") return {
      query: { ...emptyFilters(), sortKey: undefined, sortDirection: "asc" },
      selection: emptySelection(), selectedCount: 0, totalFilteredRows: get(state.totalRows),
    };
    const id = get(state.currentProjectId);
    if (id && state.resultDependsOnAnnotations() && (annotationRefreshPending() || hasPendingFilterWrites(id))) {
      return "Wait for annotation changes to finish.";
    }
    const status = get(state.resultStatus);
    if (status === "unavailable") return "Retry the failed query first.";
    if (status === "pending" || (scope === "selection" && !get(state.selectionReady))) {
      return "Wait for the current query to finish.";
    }
    const query = get(state.analysisQuery);
    return {
      query: { ...query, searchColumns: [...query.searchColumns] },
      selection: scope === "selection" ? get(state.rowSelection) : emptySelection(),
      selectedCount: scope === "selection" ? get(state.selectedCount) : 0,
      totalFilteredRows: get(state.totalFilteredRows),
    };
  }
  return {
    ...state,
    ...conditions,
    ...history,
    filterInputs,
    inputScope: derived([filterInputs, state.sortKey, state.sortDirection], ([filters]) => state.querySignature(filters)),
    captureRows,
    makeGroupRulesEditable() {
      conditions.makeGroupRulesEditable();
      // Conversion changes provenance, not the query or its current scroll.
      history.recordAppliedCondition(0, get(conditions.conditionTree), 0, null);
    },
    iocEditor,
    bulkEditor,
    onDispose,
    createReadScope() {
      const scope = createOwnedRequests();
      const unregister = onDispose(() => scope.dispose());
      return { ...scope, dispose() { unregister(); scope.dispose(); } };
    },
    dispose() {
      if (disposed) return;
      disposed = true;
      for (const cleanup of [...cleanups]) cleanup();
      cleanups.clear();
      iocEditor.dispose();
      state.dispose();
      const empty = { type: "group" as const, id: "root", kind: "and" as const, collapsed: false, children: [] };
      conditions.conditionTree.set(empty);
      history.setHistoryProject(null);
      history.resetHistory(empty, 0);
    },
  };
}

export type WorkspaceController = ReturnType<typeof createWorkspaceController>;
