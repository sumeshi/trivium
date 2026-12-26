import { derived, get, writable } from "svelte/store";
import type { ColumnMeta } from "../generated/engine";
import type { AnnotationPatch, Backend } from "../backend";
import type { FlagEntry, FlagFilterValue, FlagSymbol, LoadProjectResponse, ProjectRow, QueryFilters, ViewState } from "../types";
import { createWorkspacePages } from "./pages.ts";
import { emptySelection, selectionCount, toggleRowId } from "../table/selection.ts";
import { pageColumnWindow } from "../columns/columnWindow.ts";
import type { TableColumn } from "../columns/columnWindow";
import { displayColumnOrder } from "../columns/columnLayoutActions.ts";
import { columnPickerLabels } from "../columns/columnLabelFilter.ts";
import { isDecodeFormat } from "../columns/decode.ts";
import type { ColumnDisplayFormat } from "../columns/columnDisplay";
import { virtualWindow } from "../table/virtualScroll.ts";
import { tableRowHeight } from "../appearance/tableTextSize.ts";
import { queueSaveError } from "../utils/toast.ts";
import { annotationChangeAffectsResult } from "./annotations.ts";
import {
  annotationVersions, annotationWriteVersion, followsSnapshot, invalidateAnnotationAnalyses,
  sameSnapshot, type AnnotationSnapshot, type RowChange,
} from "../annotations/annotationVersions.ts";
import {
  emptyFilters, effectiveSearchColumns, filterIdentity, filterSignature, orderSearchColumns, queryFilters, sameColumnOrder,
} from "../filters/searchScope.ts";
import { normalizeFlag, normalizeRow, applyAnnotationEntry } from "../table/state.ts";
import type { CachedRow, MemoEditorTarget } from "../table/state";

export interface AnnotationSaveOptions {
  /** Message used when the initiating view can no longer report this failure. */
  detachedFailure?: string | ((error: unknown, source: string) => string);
  /** False once the initiating dialog or row target has changed. */
  isAttached?: () => boolean;
}

/** Owns one active investigation's stores, bounded pages and row mutations. */
export function createWorkspaceState(notifyError = queueSaveError, tabName?: (id: string) => string) {
  let disposed = false;
  const projectDetail = writable<LoadProjectResponse | null>(null);
  const sourceName = (meta: LoadProjectResponse["project"]["meta"]) =>
    tabName?.(meta.id) || meta.source_file_name || meta.name || meta.id;
  const backend = writable<Backend | null>(null);

  let labelMetadata: ColumnMeta[] | undefined;
  const columnLabels = derived(projectDetail, (detail, set) => {
    const columns = detail?.project?.meta.columns;
    if (columns === labelMetadata) return;
    labelMetadata = columns;
    set(columnPickerLabels(columns ?? []));
  }, new Map<string, string>());

  const currentProjectId = writable<string | null>(null);
  const hiddenColumns = writable(new Set<string>());
  /** Missing keeps the first-visible default; empty explicitly unfreezes data. */
  const frozenThrough = writable<string | undefined>(undefined);
  const columnOrder = writable<string[]>([]);
  let kindMetadata: LoadProjectResponse["column_kinds"] | undefined;
  const columnKinds = derived(projectDetail, (detail, set) => {
    if (detail?.column_kinds === kindMetadata) return;
    kindMetadata = detail?.column_kinds;
    set(kindMetadata ?? {});
  }, {} as LoadProjectResponse["column_kinds"]);
  // Auto can turn a manually parsed timestamp back into a mixed text column.
  const columnFormatPreferences = writable<Record<string, ColumnDisplayFormat>>({});
  const columnFormats = derived([columnKinds, columnFormatPreferences], ([kinds, formats]) =>
    Object.fromEntries(Object.entries(formats).filter(([id, format]) => isDecodeFormat(format) || kinds[id] === "datetime")));
  let orderColumns: LoadProjectResponse["columns"] | undefined;
  let previousOrder: string[] | undefined;
  const orderedColumns = derived([projectDetail, columnOrder], ([detail, order], set) => {
    if (detail?.columns === orderColumns && order === previousOrder) return;
    orderColumns = detail?.columns;
    previousOrder = order;
    set(displayColumnOrder(detail?.columns ?? [], order));
  }, [] as string[]);

  const search = writable("");
  // Only the engine knows which terms inherit a column through OR.
  const qualifiedSearch = writable<string | undefined>();
  const storedSearchColumns = writable<string[]>([]);
  // Checkbox edits change membership, not the order of text joined for a rule.
  let restoredSearchOrder: string[] | undefined;
  const searchColumnOrder = (columns: readonly string[]) =>
    orderSearchColumns(columns, get(projectDetail)?.columns ?? [], restoredSearchOrder);
  const publishSearchColumns = (columns: readonly string[], order?: string[]) => {
    const changedOrder = restoredSearchOrder !== order;
    restoredSearchOrder = order;
    const next = searchColumnOrder(columns);
    if (changedOrder || !sameColumnOrder(next, get(storedSearchColumns))) storedSearchColumns.set(next);
  };
  const searchColumns = {
    subscribe: storedSearchColumns.subscribe,
    set(columns: readonly string[]) {
      publishSearchColumns(columns);
    },
    update(change: (current: string[]) => string[]) {
      publishSearchColumns(change(get(storedSearchColumns)), restoredSearchOrder);
    },
    snapshot() {
      const searchColumns = [...get(storedSearchColumns)];
      return restoredSearchOrder
        ? { searchColumns, searchJoinOrder: [...restoredSearchOrder] } : { searchColumns };
    },
    restore({ searchColumns, searchJoinOrder }: Pick<ViewState, "searchColumns" | "searchJoinOrder">) {
      if (searchJoinOrder) return publishSearchColumns(searchColumns, [...searchJoinOrder]);
      const selected = [...new Set(searchColumns)];
      const sourceOrder = orderSearchColumns(selected, get(projectDetail)?.columns ?? []);
      publishSearchColumns(selected, sameColumnOrder(selected, sourceOrder) ? undefined : selected);
    },
  };
  const flagFilter = writable<FlagFilterValue>("all");
  const bookmarkedOnly = writable(false);
  /**
   * The QuerySpec that produced the current table result. Panels, bulk actions
   * and export read this snapshot instead of the live inputs, which may still be
   * waiting for the debounce.
   */
  const appliedFilters = writable<QueryFilters>(emptyFilters());
  const resultAnnotationVersion = writable(0);
  const externalAnnotationRevision = writable(0);

  let tagUsage: { filters: QueryFilters; readsTags: boolean } | undefined;
  function resultDependsOnAnnotations(change?: RowChange): boolean {
    const filters = get(appliedFilters);
    return annotationChangeAffectsResult(filters, change, tagUsage?.filters === filters ? tagUsage.readsTags : undefined);
  }

  function observeResultChange(change?: RowChange): boolean {
    const id = get(currentProjectId);
    if (!id || !resultDependsOnAnnotations(change)) return false;
    // Cached rows may stay visible until the refresh, but no longer prove a match.
    tagUsage = undefined;
    resultAnnotationVersion.set(get(annotationVersions)[id]?.all ?? 0);
    return true;
  }

  const sortKey = writable<string | null>(null);
  const sortDirection = writable<"asc" | "desc">("asc");

  const scopedFilters = (filters: QueryFilters) => {
    const columns = effectiveSearchColumns(filters.search, filters.searchColumns, filters.condition,
      filters.search === get(qualifiedSearch));
    return queryFilters({ ...filters, searchColumns: columns.length ? searchColumnOrder(columns) : [] });
  };
  const querySignature = (filters: QueryFilters, key = get(sortKey), direction = get(sortDirection)) =>
    JSON.stringify([filterIdentity(scopedFilters(filters)), key, direction]);

  const isExporting = writable(false);
  const sortRevision = writable(0);

  /** Current screen generation. Bumped on project changes and on unmount. */
  const viewGeneration = writable(0);
  function pendingPageKey(
    generation: number,
    searchGeneration: number,
    page: number
  ): string {
    return `${generation}:${searchGeneration}:${page}`;
  }

  function invalidateViewRequests(): void {
    viewGeneration.update((value) => value + 1);
    pendingAnnotations.clear();
    lastSnapshot = { revision: -1 };
    externalAnnotationRevision.set(0);
    tagUsage = undefined;
    resultAnnotationVersion.set(0);
    needsAnnotationRefresh = false;
    annotationBlockedPages.clear();
  }
  const totalRows = writable(0);
  /** Rows matching the applied QuerySpec. Sole source for the virtual row count. */
  const totalFilteredRows = writable(0);
  /** True while the first page of a newly applied result is loading. */
  const appliedResultLoading = writable(false);
  /** A result count is available only after this query has returned successfully. */
  const queryCountKnown = writable(false);
  const pendingFilters = writable<{ filters: QueryFilters; resetScroll: boolean; restoredRow?: number } | null>(null);
  const resultStatus = derived(
    [pendingFilters, appliedResultLoading, queryCountKnown],
    ([pending, loading, known]) => pending || loading ? "pending" : known ? "ready" : "unavailable",
  );
  const resultToken = writable<string | undefined>();
  const analysisQuery = derived(
    [appliedFilters, sortKey, sortDirection, resultToken],
    ([filters, sortKey, sortDirection, expectedResultToken]) => ({ ...filters, sortKey, sortDirection, expectedResultToken }),
  );
  // Refreshing a query temporarily clears the token, even for identical results.
  const confirmedRows = derived([resultStatus, resultToken, totalFilteredRows], ([status, token, total], set) => {
    if (status === "ready") set(JSON.stringify([token, total]));
  }, "");
  const queryError = writable<{ message: string; page: number; cancelled?: true } | null>(null);
  /** Annotated rows in the whole project. */
  const flaggedCount = writable(0);
  /** Annotated rows inside the current result set. */
  const filteredFlaggedCount = writable(0);
  const pages = createWorkspacePages(() => virtualWindow(
    get(scrollTop), get(totalFilteredRows), get(viewportHeight), 0, get(tableRowHeight),
  ));
  const {
    rowsCache, positionToRowIndex, pendingPages, loadedPages, largePages, updateCachedRow,
    pageSize, pageAt, currentVisiblePage, touchPage, registerLoadedPage: registerPage, resetPageCache,
  } = pages;

  function registerLoadedPage(page: number, offset: number, rows: CachedRow[]): void {
    const reconciled = rows.map(row => reconcileRow(row, true));
    registerPage(page, offset, reconciled);
    const detail = get(expandedCell);
    if (detail) {
      const row = reconciled.find(row => row.row_index === detail.rowIndex);
      if (row) updateDetailAnnotation(row.row_index, annotationEntry(row), lastSnapshot);
    }
  }

  const rowSelection = writable(emptySelection());
  const selectedCount = derived(rowSelection, selectionCount);
  const pendingJump = writable<{ run: () => void } | { cancel: () => void } | null>(null);
  function interruptJump() {
    const jump = get(pendingJump);
    if (!jump) return;
    pendingJump.set(null);
    if ("cancel" in jump) jump.cancel();
  }

  const selectionNeedsValidation = writable(false);
  const selectionReady = derived([resultStatus, selectionNeedsValidation],
    ([status, validating]) => status === "ready" && !validating);

  function toggleRowSelection(rowIndex: number): void {
    if (!get(selectionReady)) return;
    interruptJump();
    rowSelection.update((selection) => toggleRowId(selection, rowIndex));
  }

  function selectAllRows(checked: boolean): void {
    const total = get(totalFilteredRows);
    if (!get(selectionReady) || !total) return;
    interruptJump();
    rowSelection.set(checked ? { all: { total, token: get(resultToken) }, ids: new Set() } : emptySelection());
  }

  function clearSelection(): void {
    rowSelection.set(emptySelection());
  }

  function reconcileSelection(total: number, token?: string, matchingIds?: number[]): void {
    const { ids, all } = get(rowSelection);
    if (all) {
      // Never extend a previous Select all to rows newly matching the same query.
      if (all.total !== total || all.token !== token) clearSelection();
      return;
    }
    if (!ids.size) return;
    if (!total) return clearSelection();
    if (!matchingIds) throw new Error("Could not check selected rows. Retry the query.");
    const matching = new Set(matchingIds);
    const retained = new Set([...ids].filter(id => matching.has(id)));
    if (retained.size !== ids.size) rowSelection.set({ ids: retained });
  }

  const expandedCell = writable<{
    projectId: string;
    /** Original row id, stable across page-cache eviction. */
    rowIndex: number;
    columnId: string;
    row: CachedRow;
    /** Last confirmed annotations for this row, even after its page is evicted. */
    annotationSnapshot: AnnotationSnapshot;
  } | null>(null);
  const memoEditor = writable<MemoEditorTarget | null>(null);

  interface PendingAnnotation {
    confirmed: FlagEntry;
    patches: Map<number, AnnotationPatch>;
    displayedFlag: string;
    snapshot: AnnotationSnapshot;
    scopeKey: string;
  }
  // Retain only annotation fields for rows with outstanding saves, never row data.
  const pendingAnnotations = new Map<number, PendingAnnotation>();
  let annotationSequence = 0;
  let lastSnapshot: AnnotationSnapshot = { revision: -1 };
  const annotationRefreshRequested = writable(0);
  const requestAnnotationRefresh = () => annotationRefreshRequested.update(value => value + 1);
  let needsAnnotationRefresh = false;
  const annotationBlockedPages = new Set<number>();

  const annotationScopeKey = () => filterSignature(get(appliedFilters));

  function annotationEntry(row: CachedRow): FlagEntry {
    return { flag: normalizeFlag(row.flag), memo: row.memo,
      tags: [...(row.tags ?? [])], bookmarked: row.bookmarked ?? false };
  }

  function pendingEntry(state: PendingAnnotation): FlagEntry {
    let entry = { ...state.confirmed };
    for (const { add_tags, remove_tags, ...patch } of state.patches.values()) {
      entry = { ...entry, ...patch };
      if (add_tags?.length) {
        const tags = [...entry.tags];
        for (const tag of add_tags) {
          if (!tags.includes(tag)) tags.push(tag);
        }
        entry.tags = tags;
      }
      if (remove_tags?.length) {
        entry.tags = entry.tags.filter(tag => !remove_tags.includes(tag));
      }
    }
    return entry;
  }

  function reconcileRow(row: CachedRow, inResult: boolean): CachedRow {
    const pending = pendingAnnotations.get(row.row_index);
    if (!pending) return row;
    pending.confirmed = annotationEntry(row);
    pending.snapshot = lastSnapshot;
    const entry = pendingEntry(pending);
    if (inResult) {
      pending.scopeKey = annotationScopeKey();
      pending.displayedFlag = normalizeFlag(entry.flag);
    }
    return applyAnnotationEntry(row, entry);
  }

  function pendingFlagDelta(filtered = false, snapshot?: AnnotationSnapshot): number {
    let delta = 0;
    const scopeKey = filtered ? annotationScopeKey() : null;
    for (const state of pendingAnnotations.values()) {
      if (filtered && state.scopeKey !== scopeKey) continue;
      const change = Number(Boolean(state.displayedFlag)) - Number(Boolean(state.confirmed.flag));
      if (!change) continue;
      // A newer page can count a committed edit without returning its row.
      // Trust those counts until the outstanding saves settle, then recount.
      if (snapshot && !sameSnapshot(snapshot, state.snapshot)) needsAnnotationRefresh = true;
      else delta += change;
    }
    return delta;
  }

  function beginAnnotationRead(projectId: string) {
    const writes = annotationWriteVersion(projectId);
    const start = lastSnapshot;
    // A competing read may have published a different copy while this one ran.
    return (snapshot: AnnotationSnapshot) => writes === annotationWriteVersion(projectId)
      && (start === lastSnapshot || sameSnapshot(snapshot, lastSnapshot));
  }

  function observeAnnotations(
    snapshot: AnnotationSnapshot,
    { ownEdit, verifiedToken }: { ownEdit?: boolean; verifiedToken?: string } = {},
  ): boolean {
    const projectId = get(currentProjectId);
    if (projectId) invalidateAnnotationAnalyses(projectId, snapshot);
    if (sameSnapshot(lastSnapshot, snapshot)) return false;
    const unseenChange = lastSnapshot.revision >= 0 && !ownEdit;
    lastSnapshot = snapshot;
    if (unseenChange) {
      externalAnnotationRevision.update(value => value + 1);
      // A successful histogram with the current token already verified row membership and order.
      const sameRows = verifiedToken !== undefined && verifiedToken === get(resultToken);
      if (!sameRows && observeResultChange() && get(selectedCount) > 0) {
        selectionNeedsValidation.set(true);
      }
      resetPageCache();
    }
    return unseenChange;
  }

  // Auxiliary reads can discover changes without delivering a new table page.
  function refreshAnnotations(snapshot: AnnotationSnapshot, verifiedToken?: string) {
    if (observeAnnotations(snapshot, { verifiedToken })) requestAnnotationRefresh();
  }

  /** Backend counts describe committed annotations; add only outstanding changes. */
  function applyAnnotationCounts(total: number, filtered: number): void {
    flaggedCount.set(Math.max(0, total + pendingFlagDelta(false, lastSnapshot)));
    filteredFlaggedCount.set(Math.max(0, filtered + pendingFlagDelta(true, lastSnapshot)));
  }

  function detailForRow(rowIndex: number) {
    const detail = get(expandedCell);
    return detail?.rowIndex === rowIndex && detail.projectId === get(currentProjectId) ? detail : null;
  }

  function updateDetailAnnotation(rowIndex: number, entry: FlagEntry, snapshot: AnnotationSnapshot) {
    const detail = detailForRow(rowIndex);
    if (!detail) return;
    detail.annotationSnapshot = snapshot;
    const row = applyAnnotationEntry(detail.row, entry);
    if (row === detail.row) return;
    // Keep the open target stable for in-flight reads, even outside the page cache.
    detail.row = row;
    expandedCell.set(detail);
  }

  function publishAnnotation(rowIndex: number, state: PendingAnnotation): void {
    const entry = pendingEntry(state);
    const flag = normalizeFlag(entry.flag);
    const delta = Number(Boolean(flag)) - Number(Boolean(state.displayedFlag));
    state.displayedFlag = flag;
    const previouslyBlocked = get(largePages);
    updateCachedRow(rowIndex, (cached) => applyAnnotationEntry(cached, entry));
    updateDetailAnnotation(rowIndex, entry, state.snapshot);
    const blocked = get(largePages);
    if (blocked !== previouslyBlocked) {
      for (const page of blocked) {
        if (!previouslyBlocked.has(page)) annotationBlockedPages.add(page);
      }
      if (annotationBlockedPages.size > 0) needsAnnotationRefresh = true;
    }
    // An optimistic note/tag can exceed the cache bound and remove this page.
    // Retry once after pending saves settle, when a rollback or smaller retry
    // can fit again. Do not repeatedly reload the oversized pending value.
    if (!get(rowsCache).has(rowIndex) && get(largePages).has(currentVisiblePage())) {
      needsAnnotationRefresh = true;
    }
    if (delta !== 0) {
      flaggedCount.update((value) => Math.max(0, value + delta));
      if (state.scopeKey === annotationScopeKey()) {
        filteredFlaggedCount.update((value) => Math.max(0, value + delta));
      }
    }
  }

  /** Reconcile every save against confirmed storage, then replay pending fields. */
  async function saveAnnotation(
    projectId: string, row: CachedRow, patch: AnnotationPatch, options: AnnotationSaveOptions = {},
  ): Promise<boolean> {
    const meta = get(projectDetail)?.project.meta;
    if (disposed || meta?.id !== projectId) return false;
    const rowIndex = row.row_index;
    const generation = get(viewGeneration);
    let state = pendingAnnotations.get(rowIndex);
    if (!state) {
      const open = detailForRow(rowIndex);
      const baseline = open?.row ?? get(rowsCache).get(rowIndex) ?? row;
      state = {
        confirmed: annotationEntry(baseline),
        patches: new Map(), displayedFlag: normalizeFlag(baseline.flag),
        snapshot: open?.annotationSnapshot ?? lastSnapshot,
        scopeKey: annotationScopeKey(),
      };
      pendingAnnotations.set(rowIndex, state);
    }
    const sequence = ++annotationSequence;
    const snapshot = structuredClone(patch);
    state.patches.set(sequence, snapshot);
    publishAnnotation(rowIndex, state);
    const isCurrent = () => !disposed && get(viewGeneration) === generation
      && get(projectDetail)?.project.meta.id === projectId && pendingAnnotations.get(rowIndex) === state;
    try {
      const api = get(backend);
      if (!api) throw new Error("Backend is not available.");
      const editsTags = snapshot.tags || snapshot.add_tags || snapshot.remove_tags;
      const filters = get(appliedFilters);
      const before = lastSnapshot;
      const updated = await api.updateFlag({
        projectId, rowIndex, ...snapshot,
        ...(editsTags && tagUsage?.filters === filters && tagUsage.readsTags ? {
          tagFilter: {
            filters, matchedGeneration: get(rowsCache).has(rowIndex) ? before.generation : undefined,
          },
        } : {}),
        ...(snapshot.memo !== undefined ? { expectedMemo: row.memo ?? null } : {}),
      });
      if (!isCurrent()) return false;
      const committed = { revision: updated.revision, generation: updated.generation };
      const ownEdit = updated.changed && followsSnapshot(lastSnapshot, updated);
      const current = before === lastSnapshot || sameSnapshot(committed, lastSnapshot) || ownEdit;
      if (current) {
        state.confirmed = { flag: normalizeFlag(updated.entry?.flag), memo: updated.entry?.memo ?? "",
          tags: [...(updated.entry?.tags ?? [])], bookmarked: updated.entry?.bookmarked ?? false };
        state.snapshot = committed;
      }
      state.patches.delete(sequence);
      publishAnnotation(rowIndex, state);
      if (current) {
        if (observeAnnotations(committed, { ownEdit })) {
          needsAnnotationRefresh = true;
        }
        flaggedCount.set(Math.max(0, updated.flaggedRecords + pendingFlagDelta()));
      }
      // A changed result may contain this row outside its loaded pages. Let the
      // existing query path recount it instead of guessing result membership.
      if (state.scopeKey !== annotationScopeKey() || !current) needsAnnotationRefresh = true;
      return true;
    } catch (error) {
      if (isCurrent()) {
        state.patches.delete(sequence);
        publishAnnotation(rowIndex, state);
        if (!options.isAttached || options.isAttached()) throw error;
      }
      const source = sourceName(meta);
      const failure = options.detachedFailure;
      notifyError(typeof failure === "function" ? failure(error, source)
        : failure ?? `Failed to save annotation for ${source}.`);
      return false;
    } finally {
      if (isCurrent() && state.patches.size === 0) {
        pendingAnnotations.delete(rowIndex);
        if (pendingAnnotations.size === 0 && needsAnnotationRefresh) {
          // Only optimistic annotation growth created these markers. Permit one
          // fresh read after settlement, including pages the user scrolled away
          // from. A truly oversized saved page marks itself again when read.
          if (annotationBlockedPages.size > 0) {
            largePages.update(pages => new Set([...pages].filter(page => !annotationBlockedPages.has(page))));
            annotationBlockedPages.clear();
          }
          needsAnnotationRefresh = false;
          requestAnnotationRefresh();
        }
      }
    }
  }

  const viewportHeight = writable(0);
  const scrollTop = writable(0);
  const scrollLeft = writable(0);
  const tableWidth = writable(0);
  const bodyScrollEl = writable<HTMLDivElement | null>(null);
  const headerScrollEl = writable<HTMLDivElement | null>(null);

  const visibleColumns = derived(
    [orderedColumns, hiddenColumns],
    ([$orderedColumns, $hiddenColumns]) => {
      return $orderedColumns.filter(
        (column) => !$hiddenColumns.has(column)
      );
    }
  );

  const columnWindow = writable<readonly TableColumn[]>([]);
  let projection: string[] = [];
  const pageColumns = derived([visibleColumns, columnWindow], ([visible, rendered], set) => {
    const next = pageColumnWindow(visible, rendered);
    if (next === projection || (next.length === projection.length &&
      next.every((id, index) => id === projection[index]))) return;
    projection = next;
    set(next);
  }, projection);

  const toggleSort = (column: string) => {
    if (get(sortKey) === column) {
      if (get(sortDirection) === "asc") {
        sortDirection.set("desc");
      } else {
        sortKey.set(null);
        sortDirection.set("asc");
      }
    } else {
      sortKey.set(column);
      sortDirection.set("asc");
    }

    sortRevision.update((revision) => revision + 1);
  };

  const setFlag = async (row: CachedRow, flag: FlagSymbol) => {
    if (disposed) return;
    const meta = get(projectDetail)?.project.meta;
    if (!meta?.id) return;
    interruptJump();
    const failure = `Failed to save flag for ${sourceName(meta)}.`;
    const currentRow = get(rowsCache).get(row.row_index) ?? row;
    const nextFlag = normalizeFlag(currentRow.flag) === flag ? "" : flag;
    try {
      await saveAnnotation(meta.id, row, { flag: nextFlag }, { detachedFailure: failure });
    } catch {
      notifyError(failure);
    }
  };

  const editMemo = (row: CachedRow, projectId: string) => {
    interruptJump();
    memoEditor.set({ projectId, rowIndex: row.row_index, row });
  };

  const showCell = (projectId: string, columnId: string, row: CachedRow) => {
    expandedCell.set({ projectId, rowIndex: row.row_index, columnId, row, annotationSnapshot: lastSnapshot });
  };

  function openCell(projectId: string, columnId: string, row: CachedRow) {
    interruptJump();
    showCell(projectId, columnId, row);
  }

  function prepareDetailRead(projectId: string, columnId: string, resolveColumn = (id: string) => id) {
    const isFresh = beginAnnotationRead(projectId);
    const columns = get(pageColumns);
    const focus = resolveColumn(columnId);
    function accept(snapshot: AnnotationSnapshot, row?: ProjectRow) {
      if (disposed || get(currentProjectId) !== projectId || !isFresh(snapshot)) return;
      refreshAnnotations(snapshot);
      return row && reconcileRow(normalizeRow(row), false);
    }
    return {
      pageColumns: columns.includes(focus) ? columns : [...columns, focus],
      refresh(snapshot: AnnotationSnapshot, row?: ProjectRow) {
        const current = accept(snapshot, row);
        if (current) updateDetailAnnotation(current.row_index, annotationEntry(current), snapshot);
      },
      open(row: ProjectRow, snapshot: AnnotationSnapshot) {
        const current = accept(snapshot, row);
        if (!current) return false;
        showCell(projectId, resolveColumn(columnId), current);
        return true;
      },
    };
  }

  const handleCellKeydown = (
    event: KeyboardEvent,
    projectId: string,
    columnId: string,
    row: CachedRow
  ) => {
    if (event.key === "Enter" || event.key === " ") {
      event.preventDefault();
      openCell(projectId, columnId, row);
    }
  };

  const dispose = () => {
    if (disposed) return;
    disposed = true;
    invalidateViewRequests();
    pendingPages.set(new Set());
    resetPageCache();
    clearSelection();
    selectionNeedsValidation.set(false);
    expandedCell.set(null);
    memoEditor.set(null);
    projectDetail.set(null);
    currentProjectId.set(null);
    backend.set(null);
    bodyScrollEl.set(null);
    headerScrollEl.set(null);
  };

  return {
    rowHeight: tableRowHeight,
    projectDetail,
    sourceName,
    backend,
    columnLabels,
    currentProjectId,
    hiddenColumns,
    search,
    qualifiedSearch,
    searchColumns,
    flagFilter,
    bookmarkedOnly,
    appliedFilters,
    analysisQuery,
    scopedFilters,
    querySignature,
    sortKey,
    sortDirection,
    isExporting,
    rowsCache,
    viewGeneration,
    pendingPages,
    loadedPages,
    largePages,
    overflowPages: pages.overflowPages,
    pendingPageKey,
    invalidateViewRequests,
    totalRows,
    totalFilteredRows,
    appliedResultLoading,
    queryCountKnown,
    pendingFilters,
    resultStatus,
    resultToken,
    confirmedRows,
    queryError,
    flaggedCount,
    filteredFlaggedCount,
    positionToRowIndex,
    rowSelection,
    selectedCount,
    pendingJump, interruptJump,
    selectionReady,
    selectionNeedsValidation,
    reconcileSelection,
    toggleRowSelection,
    selectAllRows,
    clearSelection,
    expandedCell,
    memoEditor,
    saveAnnotation,
    applyAnnotationCounts,
    annotationSnapshot: () => lastSnapshot,
    beginAnnotationRead,
    beginPanelRead(projectId: string, verifiedToken?: string) {
      const fresh = beginAnnotationRead(projectId);
      return (snapshot?: AnnotationSnapshot) => {
        if (!snapshot || disposed || get(currentProjectId) !== projectId) return false;
        if (!fresh(snapshot)) {
          // A concurrent edit makes the order ambiguous. Recheck against the table.
          if (!sameSnapshot(snapshot, lastSnapshot)) requestAnnotationRefresh();
          return false;
        }
        refreshAnnotations(snapshot, verifiedToken);
        return true;
      };
    },
    prepareDetailRead,
    observeAnnotations,
    refreshAnnotations,
    recordTagUsage(filters: QueryFilters, readsTags: boolean) { tagUsage = { filters, readsTags }; },
    resultDependsOnAnnotations,
    observeResultChange,
    resultAnnotationVersion: { subscribe: resultAnnotationVersion.subscribe },
    externalAnnotationRevision: { subscribe: externalAnnotationRevision.subscribe },
    annotationRefreshRequested,
    requestAnnotationRefresh,
    updateCachedRow,
    viewportHeight,
    scrollTop,
    scrollLeft,
    tableWidth,
    bodyScrollEl,
    headerScrollEl,
    pageSize,
    pageAt,
    currentVisiblePage,
    touchPage,
    registerLoadedPage,
    resetPageCache,
    visibleColumns,
    columnWindow,
    pageColumns,
    frozenThrough,
    columnOrder,
    columnKinds,
    columnFormatPreferences,
    columnFormats,
    orderedColumns,
    toggleSort,
    setFlag,
    editMemo,
    openCell,
    handleCellKeydown,
    sortRevision,
    dispose
  };
}
