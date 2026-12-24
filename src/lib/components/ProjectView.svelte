<script lang="ts">
  import Icon from "./Icon.svelte";
  import { chooseSaveDestination, forgetSaveDestination } from '../saveDestination';
  import { createEventDispatcher, onDestroy, tick } from 'svelte';
  import { get } from 'svelte/store';
  import InvestigationDialog from './investigation/InvestigationDialog.svelte';
  import type { Investigation, OpenLog, RowTarget } from '../analysis/logs';
  import DataTable from './table/DataTable.svelte';
  import MemoEditorDialog from './annotations/MemoEditorDialog.svelte';
  import ExpandedCellDialog from './table/ExpandedCellDialog.svelte';
  import ExportDialog from './exports/ExportDialog.svelte';
  import FilterControls from './filters/FilterControls.svelte';
  import HistoryButtons from './filters/HistoryButtons.svelte';
  import FilterStatus from './filters/FilterStatus.svelte';
  import { isHistoryShortcut } from '../utils/keyboard';
  import { clearFilterInputs } from '../filters/appliedFilterSummary';
  import { effectiveSearchScopeKey } from '../filters/searchScope';
  import type { FlagFilterValue, LoadProjectResponse, QueryFilters, ViewState } from '../types';
  import type { Backend, ExportProjectArgs, OpenGroupCsvArgs, SaveDateTimeFormat } from '../backend';
  import type { ExtractIntent, ExtractPending } from '../patterns/extractTypes';
  import { errorMessage } from '../errors';
  import { buildExportArgs, exportFileName } from '../exports/exportFlow';
  import './project-view.css';
  import './filters/filters.css';
  import './table/table.css';
  import './dialogs.css';
  import './menus.css';

  import { cloneTree } from '../workspace/viewState';
  import type { GroupPanelSettings, SavedGroupPanel } from '../analysis/grouping';
  import type { WorkspaceSession, WorkspaceViewport } from '../workspace/session';
  import {
    MIN_DATA_WIDTH, MEMO_COL_WIDTH, MIN_MEMO_WIDTH, MAX_MEMO_WIDTH,
    WIDTH_LIMIT_CHARS, CHAR_PIXEL, COLUMN_PADDING, MAX_DATA_WIDTH,
  } from '../table/state';
  import type { ExportOptions, ExportSnapshot } from '../table/state';
  import { clampRow, logicalOffsetAt, scrollTopForLogicalOffset } from '../table/virtualScroll';
  import { createWorkspaceController } from "../workspace/controller";
  import { provideWorkspace } from "../workspace/context";
  import { createWorkspaceQuery } from "../workspace/query";
  import { createWorkspaceNavigation } from "../workspace/navigation";
  import { createWorkspaceView } from "../workspace/view";
  import { createWorkspaceAnnotationObserver } from "../workspace/annotations";
  import type { ColumnDisplayFormat } from "../analysis/dateDisplay";
  import { acceptSavePreparation } from '../workspace/saveDrain';
  import type { NearbyIntent } from '../analysis/nearbyEvents';
  import type { createBulkEditor } from '../annotations/bulkAnnotation';

  export let canSearchLogs = true;
  export let getOpenLogs: () => OpenLog[] = () => [];

  export function canOpenTimeline(): boolean {
    return !closing && !analysisBusy && canAutoNavigate();
  }

  export function openTimeline(): boolean {
    if (!canOpenTimeline()) return false;
    investigation = { mode: 'timeline' };
    return true;
  }

  export let jumpToSource: (target: RowTarget) => void = () => {};
  let investigation: Investigation | null = null;

  export function jumpFromLog(id: string, index: number) {
    if (projectDetail.project.meta.id === id) queueJump(() => navigation.jumpToSourceRow(index));
  }

  export let projectDetail: LoadProjectResponse;
  export let backend: Backend;
  export let session: WorkspaceSession | null = null;
  export let bulkEditor: ReturnType<typeof createBulkEditor> | undefined = undefined;
  export let onSessionSnapshot: (session: WorkspaceSession, saving?: Promise<void>) => void = () => {};
  export let closing = false;
  export let temporary = false;
  export let extractPending: ExtractPending | null = null;
  export let extractError: string | null = null;
  export let analysisBusy = false;
  export let exportPending = false;
  export let runProjectExport: (args: ExportProjectArgs, sourceName: string) => Promise<boolean | void>;
  export let saveDateTimeFormat: SaveDateTimeFormat;

  const workspace = createWorkspaceController(
    (projectId, entries) => dispatch('iocsSaved', { projectId, entries }),
    () => annotationRefreshTimer !== null,
    bulkEditor,
  );
  provideWorkspace(workspace);
  const {
    goBack, goForward, historyRestore, recordAppliedCondition, rememberOffset, resetHistory,
    restoreHistory, setHistoryProject, projectDetail: projectDetailStore, backend: backendStore,
    visibleColumns, hiddenColumns, frozenThrough, columnOrder, columnFormats, columnLabels, search, searchColumns, flagFilter,
    bookmarkedOnly, sortKey, sortDirection, isExporting,
    totalRows, totalFilteredRows, appliedResultLoading, queryCountKnown, resultStatus, queryError, flaggedCount,
    expandedCell, memoEditor, scrollLeft, pendingJump,
    bodyScrollEl, headerScrollEl, currentProjectId,
    viewGeneration, invalidateViewRequests, rowSelection, selectedCount, selectionNeedsValidation, appliedFilters, sortRevision,
    conditionPayload, conditionTree, filterInputs,
  } = workspace;

  const dispatch = createEventDispatcher<{
    refresh: void;
    notify: { message: string; tone: 'success' | 'error' };
    summary: { projectId: string; flagged: number };
    extract: ExtractIntent;
    openGroupResults: OpenGroupCsvArgs;
    openNearbyResults: NearbyIntent;
    openLogResults: import('../generated/engine').OpenLogsPayload;
    iocsSaved: { projectId: string; entries: LoadProjectResponse['iocs'] };
  }>();

  let filterControls: FilterControls | undefined;
  let dataTable: DataTable | undefined;
  let groupSettings: GroupPanelSettings | undefined;
  let groupRestore: SavedGroupPanel | null = null;
  let initialized = false;
  let filterStatusHeight = 26;
  let filterTimeout: ReturnType<typeof setTimeout> | null = null;
  let pendingFilters: { filters: QueryFilters; resetScroll: boolean; restoredRow?: number } | null = null;
  let lastSortRevision = 0;
  let lastSearchValue: string | null = null;
  let lastFlagFilter: FlagFilterValue | null = null;
  let lastBookmarkedOnly: boolean | null = null;
  let lastSearchColumnsSignature: string | null = null;
  let lastConditionJson = 'null';
  let applyingHistory: number | null = null;
  let appliedRestoreNonce = 0;
  let pendingScrollRow: number | null = null;
  let pendingScrollLeft: number | null = null;
  let pendingViewport: WorkspaceViewport | undefined;
  let gotoRowInput: number | undefined;
  let annotationRefreshTimer: ReturnType<typeof setTimeout> | null = null;
  let applyingProjectId: string | null = null;
  let lastSummaryFlagged = -1;
  let appliedDateTimeFormats = 'null';

  let columnWidths: Map<string, number> = new Map();
  let noteColumnWidth = MEMO_COL_WIDTH;
  let defaultColumnWidths: ReadonlyMap<string, number> = new Map();
  let exportSnapshot: ExportSnapshot | null = null;
  let exportStage: 'destination' | 'running' | null = null;
  $: isExporting.set(exportStage !== null || exportPending);

  let destroyed = false;
  let closePrepared = false;
  let persistenceWasClosing = false;
  let memoDialog: MemoEditorDialog | undefined;
  let expandedCellDialog: ExpandedCellDialog | undefined;
  const queries = createWorkspaceQuery(workspace, {
    backend,
    isReady: () => initialized && !destroyed,
    restoreViewport: async (filteredRowCount, isCurrent) => {
      if (pendingScrollRow === null && pendingScrollLeft === null) return;
      const savedRow = pendingScrollRow;
      const savedLeft = pendingScrollLeft;
      const savedViewport = pendingViewport;
      // Restore only after the spacer and column grid have their new dimensions.
      await tick();
      if (!isCurrent() || destroyed) return;
      if (savedRow !== null) {
        const row = clampRow(savedRow, filteredRowCount);
        const body = get(bodyScrollEl);
        if (body && savedViewport?.totalRows === filteredRowCount) {
          // The vertical scrollbar can change the width and bring back the
          // horizontal scrollbar. Settle both before restoring the saved top.
          workspace.tableWidth.set(body.clientWidth);
          await tick();
          if (!isCurrent() || destroyed || body !== get(bodyScrollEl)) return;
          const { top, height, rowHeight, totalRows } = savedViewport;
          const nextHeight = body.clientHeight;
          const nextRowHeight = get(workspace.rowHeight);
          workspace.viewportHeight.set(nextHeight);
          body.scrollTop = height === nextHeight && rowHeight === nextRowHeight ? top
            : scrollTopForLogicalOffset(logicalOffsetAt(top, totalRows, height, rowHeight) / rowHeight * nextRowHeight,
              totalRows, nextHeight, nextRowHeight);
          workspace.scrollTop.set(body.scrollTop);
          rememberOffset(rowOffset());
        } else {
          applyScrollOffset(row, filteredRowCount);
          rememberOffset(row);
        }
        if (savedLeft !== null) view.markRestoredRow(savedRow, rowOffset());
      }
      if (savedLeft !== null && $bodyScrollEl) {
        $bodyScrollEl.scrollLeft = savedLeft;
        scrollLeft.set($bodyScrollEl.scrollLeft);
        if ($headerScrollEl) $headerScrollEl.scrollLeft = $bodyScrollEl.scrollLeft;
      }
      // Browser clamping during the DOM update must not replace the saved row.
      if (pendingScrollRow === savedRow) pendingScrollRow = null;
      if (pendingScrollLeft === savedLeft) pendingScrollLeft = null;
      if (pendingViewport === savedViewport) pendingViewport = undefined;
    },
    scopeChanged: (logicalRow, viewport, resetScroll) => {
      if (resetScroll) pendingScrollLeft = null;
      pendingScrollRow = logicalRow;
      pendingViewport = viewport;
      lastSummaryFlagged = -1;
    },
    summary: (committedFlagged) => emitSummary(committedFlagged),
    notify: (message) => dispatch('notify', { message, tone: 'error' }),
  });
  const { ensureRangeLoaded, applyFilters } = queries;

  // Keep the case stores in sync when the parent replaces the project
  // detail (for example after a refresh); the one-time assignment used to
  // leave child components on the initial snapshot.
  $: projectDetailStore.set(projectDetail);
  $: backendStore.set(backend);

  const initializeColumnWidths = (savedWidths?: Record<string, number>) => {
    if (!projectDetail) {
      columnWidths = new Map();
      defaultColumnWidths = new Map();
      return;
    }
    const defaults = new Map<string, number>();
    const next = new Map<string, number>();
    for (const column of projectDetail.columns) {
      // Widths use the display label, while the column key stays the internal id.
      const label = $columnLabels.get(column) ?? column;
      const headerChars = Math.min(label.length, WIDTH_LIMIT_CHARS);
      const dataChars = Math.min(projectDetail.column_max_chars[column] ?? headerChars, WIDTH_LIMIT_CHARS);
      const maxChars = Math.max(headerChars, dataChars);
      const estimated = Math.round(maxChars * CHAR_PIXEL + COLUMN_PADDING);
      const width = Math.min(Math.max(estimated, MIN_DATA_WIDTH), MAX_DATA_WIDTH);
      defaults.set(column, width);
      const saved = savedWidths?.[column];
      next.set(column, typeof saved === 'number' && Number.isFinite(saved) && saved > 0
        ? Math.min(Math.max(saved, MIN_DATA_WIDTH), MAX_DATA_WIDTH) : width);
    }
    defaultColumnWidths = defaults;
    columnWidths = next;
  };

  const applyPresetColumnWidths = (widths: Record<string, number>) => {
    initializeColumnWidths({ ...Object.fromEntries(defaultColumnWidths), ...widths });
    schedulePersist();
  };

  const changeColumnWidth = (event: CustomEvent<{ columnId: string; width: number }>) => {
    const { columnId, width } = event.detail;
    if (!projectDetail.columns.includes(columnId) || !Number.isFinite(width)) return;
    const bounded = Math.min(MAX_DATA_WIDTH, Math.max(MIN_DATA_WIDTH, Math.round(width)));
    if (columnWidths.get(columnId) === bounded) return;
    columnWidths = new Map(columnWidths).set(columnId, bounded);
    schedulePersist();
  };

  const changeNoteWidth = (event: CustomEvent<{ width: number }>) => {
    if (!Number.isFinite(event.detail.width)) return;
    noteColumnWidth = Math.min(MAX_MEMO_WIDTH, Math.max(MIN_MEMO_WIDTH, Math.round(event.detail.width)));
    schedulePersist();
  };

  const changeColumnFormat = (event: CustomEvent<{ columnId: string; format: 'original' | ColumnDisplayFormat }>) => {
    const { columnId, format } = event.detail;
    if (!projectDetail.columns.includes(columnId)) return;
    const formats = get(columnFormats);
    if ((formats[columnId] ?? 'original') === format) return;
    const next = { ...formats };
    if (format === 'original') delete next[columnId];
    else next[columnId] = format;
    columnFormats.set(next);
  };

  const view = createWorkspaceView(workspace, {
    backend,
    isReady: () => initialized && !destroyed,
    persist: !temporary,
    columnWidths: () => columnWidths,
    noteColumnWidth: () => noteColumnWidth,
    groupPanel: () => filterControls?.snapshotGrouping() ?? (groupSettings
      ? { ...groupSettings, filter: workspace.snapshotGroupFilter() } : undefined),
    logicalRow: () => pendingFilters?.resetScroll ? 0 : pendingFilters?.restoredRow ?? pendingScrollRow ?? rowOffset(),
    scrollLeft: () => {
      if (pendingFilters?.resetScroll) return 0;
      if (pendingScrollLeft !== null) return pendingScrollLeft;
      const body = get(bodyScrollEl);
      return body?.isConnected ? body.scrollLeft : get(scrollLeft);
    },
    signature: () => queries.signature,
    notify: (message) => dispatch('notify', { message, tone: 'error' }),
  });
  const { flushPersist, schedulePersist } = view;
  view.watch();

  export function snapshotSession(): WorkspaceSession | null {
    const snapshot = view.snapshotSession();
    if (snapshot) {
      snapshot.extractPanel = filterControls?.snapshotExtraction() ?? session?.extractPanel;
      snapshot.analysisInputs = filterControls?.snapshotAnalysisInputs()
        ?? (session?.projectId === snapshot.projectId ? session.analysisInputs : undefined);
    }
    return snapshot;
  }

  export function unsavedDraftMessage(): string | null {
    if (memoDialog?.hasUnsavedChanges()) return 'Save or cancel your note before closing.';
    if (dataTable?.hasUnsavedDateTimeFormat()) return 'Apply or cancel your date/time format before closing.';
    if (workspace.iocEditor.hasUnsavedChanges() && !workspace.iocEditor.isBusy()) {
      return 'Save or discard your IOC rules before leaving this project.';
    }
    return filterControls?.hasUnsavedPattern() ? 'Save or cancel your pattern before leaving this project.' : null;
  }

  export function canAutoNavigate(protectOpenTools = false): boolean {
    if (protectOpenTools && ($expandedCell || $memoEditor)) return false;
    return !investigation && !memoDialog?.hasUncommittedChanges() && !workspace.iocEditor.hasUnsavedChanges()
      && !workspace.iocEditor.isBusy() && !filterControls?.hasUnsavedPattern()
      && !filterControls?.blocksToolNavigation(protectOpenTools)
      && !expandedCellDialog?.isCopyingAllFields()
      && !dataTable?.hasUnsavedDateTimeFormat()
      && !exportSnapshot && exportStage !== 'destination';
  }

  export function focusUnsavedDraft(): void {
    if (memoDialog?.hasUncommittedChanges()) memoDialog.focusDraft();
    else if (dataTable?.hasUnsavedDateTimeFormat()) dataTable.focusDateTimeFormat();
    else if (filterControls?.hasUnsavedPattern() &&
      !(workspace.iocEditor.hasUnsavedChanges() && !workspace.iocEditor.isBusy())) filterControls.focusUnsavedPattern();
    else if (workspace.iocEditor.hasUnsavedChanges() || workspace.iocEditor.isBusy()) void filterControls?.openIocEditor();
    else if (get(workspace.bulkEditor).draft) void filterControls?.openBulkEditor();
  }

  export function pauseForClose(): void {
    // Finish an accepted resize and abandon an unfinished timeline selection
    // before taking the final view snapshot. Inert alone cannot stop window listeners.
    window.dispatchEvent(new Event('trivium-pause-gestures'));
    view.suspendPersistence(true);
    cancelNavigation();
    queries.cancel();
    annotationObserver.suspend();
    if (annotationRefreshTimer) clearTimeout(annotationRefreshTimer);
    annotationRefreshTimer = null;
    if (filterTimeout) clearTimeout(filterTimeout);
    filterTimeout = null;
  }

  export async function flushForClose(): Promise<void> {
    const message = unsavedDraftMessage();
    if (message) throw new Error(message);
    closePrepared = true;
    view.suspendPersistence(true);
    await flushPersist(projectDetail.project.meta.id, false, true);
  }

  export async function saveBeforeTabClose(): Promise<void> {
    window.dispatchEvent(new Event('trivium-pause-gestures'));
    view.cancelScheduled();
    await flushPersist(projectDetail.project.meta.id, false, true);
  }

  export function markTabViewSaved(): void {
    closePrepared = true;
  }

  export function resumeAfterClose(): void {
    closePrepared = false;
    view.suspendPersistence(false);
    schedulePersist();
  }

  const navigation = createWorkspaceNavigation(workspace, queries, {
    backend,
    isReady: () => initialized && !destroyed && !closing,
    isFilterPending: () => filterTimeout !== null || annotationRefreshTimer !== null,
    beforeScroll: () => { pendingScrollRow = null; },
    notify: (message) => dispatch('notify', { message, tone: 'error' }),
  });
  const { location: rowLocation, rowOffset, applyScrollOffset, jumpToFirstRow, jumpToLastRow, queueJump, cancelNavigation } = navigation;
  $: if (initialized && !closing && $resultStatus !== 'pending' && annotationRefreshTimer === null && $pendingJump) {
    navigation.runQueuedJump();
  }
  const jumpToEnteredRow = (number: number | undefined) => queueJump(() => navigation.jumpToEnteredRow(number));
  const jumpToGroupOccurrence = (rowIndex: number) => navigation.jumpToEnteredRow(rowIndex + 1);
  const jumpToBookmark = (event: CustomEvent<number>) => navigation.jumpToBookmark(event.detail, (top, context) => {
    lastBookmarkedOnly = false;
    bookmarkedOnly.set(false);
    return applyFilters({ ...get(appliedFilters), bookmarkedOnly: false }, false, false, top, context);
  });

  const queueAnnotationRefresh = () => {
    if (closing) return;
    queries.invalidateSelection();
    if (annotationRefreshTimer) clearTimeout(annotationRefreshTimer);
    annotationRefreshTimer = setTimeout(() => {
      annotationRefreshTimer = null;
      if (!destroyed && initialized) void forceRefreshFilteredRows(false);
    }, 50);
  };

  const annotationObserver = createWorkspaceAnnotationObserver(workspace, queueAnnotationRefresh);

  $: if (closing !== persistenceWasClosing) {
    persistenceWasClosing = closing;
    view.suspendPersistence(closing);
    if (closing) {
      pauseForClose();
    } else if (initialized) {
      resumeAfterClose();
      annotationObserver.initialize();
      void forceRefreshFilteredRows(false);
    }
  }

  const applyProjectDetail = async (detail: LoadProjectResponse) => {
    appliedDateTimeFormats = JSON.stringify(detail.project.meta.datetime_formats ?? null);
    // Any response from the previous project or screen must be ignored from here on.
    annotationObserver.suspend();
    if (annotationRefreshTimer) clearTimeout(annotationRefreshTimer);
    annotationRefreshTimer = null;
    invalidateViewRequests();
    const generation = get(viewGeneration);
    const projectId = detail.project.meta.id;
    view.cancelScheduled();

    // Requests from the previous project or screen must not keep the job
    // slots while this project loads.
    queries.cancel();
    initialized = false;
    applyingProjectId = projectId;
    groupSettings = undefined;
    groupRestore = null;
    const tabSession = session?.projectId === projectId ? session : null;
    currentProjectId.set(projectId);
    workspace.iocEditor.initialize(projectId, detail.iocs);
    setHistoryProject(projectId);

    // Use this project's defaults while its saved view is loading.
    const emptyTree = {
      type: 'group' as const,
      id: 'root',
      kind: 'and' as const,
      collapsed: false,
      children: []
    };
    search.set('');
    searchColumns.set([]);
    flagFilter.set('all');
    bookmarkedOnly.set(false);
    sortKey.set(null);
    sortDirection.set('asc');
    conditionTree.set(emptyTree);
    appliedFilters.set(get(filterInputs));
    hiddenColumns.set(new Set());
    frozenThrough.set(undefined);
    columnOrder.set([]);
    columnFormats.set({});
    initializeColumnWidths();

    const saved = await view.loadSavedView(detail, tabSession, () =>
      !destroyed && generation === get(viewGeneration) && get(currentProjectId) === projectId);
    if (saved === undefined) {
      if (applyingProjectId === projectId) applyingProjectId = null;
      return;
    }

    const savedRow = saved?.logicalRow ?? 0;
    workspace.restoreViewConditions(saved ? cloneTree(saved.condition) : emptyTree);
    workspace.restoreGroupFilter(saved?.groupPanel?.filter);
    if (saved?.groupPanel?.filter && !get(workspace.groupSelection)) {
      dispatch('notify', { message: 'Saved group selection no longer matches the filter. Review the restored Rules.', tone: 'error' });
    }
    groupSettings = saved?.groupPanel;
    groupRestore = saved?.groupPanel ?? null;
    search.set(saved?.search ?? '');
    searchColumns.restore(saved?.searchColumns ?? []);
    flagFilter.set(saved?.flagFilter ?? 'all');
    bookmarkedOnly.set(saved?.bookmarkedOnly ?? false);
    hiddenColumns.set(new Set(saved?.hiddenColumns ?? []));
    frozenThrough.set(saved?.frozenThrough);
    columnOrder.set(saved?.columnOrder ?? []);
    columnFormats.set(saved?.columnFormats ?? {});
    sortKey.set(saved?.sortKey ?? null);
    sortDirection.set(saved?.sortDirection ?? 'asc');
    initializeColumnWidths(saved?.columnWidths);
    noteColumnWidth = Math.min(MAX_MEMO_WIDTH, Math.max(MIN_MEMO_WIDTH, Math.round(saved?.noteColumnWidth ?? MEMO_COL_WIDTH)));
    const filters = get(filterInputs);
    if (filterTimeout) {
      clearTimeout(filterTimeout);
      filterTimeout = null;
    }
    pendingFilters = null;
    const savedResult = tabSession?.selectionSignature === workspace.querySignature(filters) ? tabSession : null;
    const cancelledSearchPage = savedResult?.cancelledSearchPage;
    const canLoadRows = queries.initialize(filters, cancelledSearchPage);
    pendingViewport = savedResult?.viewport;
    if (savedResult) {
      rowSelection.set(savedResult.rowSelection);
      if (get(selectedCount) > 0) queries.invalidateSelection();
    }
    lastSearchValue = filters.search;
    lastFlagFilter = filters.flagFilter;
    lastBookmarkedOnly = filters.bookmarkedOnly;
    lastSearchColumnsSignature = effectiveSearchScopeKey(filters.search, filters.searchColumns, filters.condition);
    lastConditionJson = JSON.stringify(filters.condition);
    lastSummaryFlagged = -1;
    // Dialog state belongs to the previous project and must not be applied here.
    expandedCell.set(null);
    memoEditor.set(null);
    if (tabSession) restoreHistory(tabSession.history);
    else {
      resetHistory(get(conditionTree), savedRow);
      const groupFilter = workspace.snapshotGroupFilter();
      if (groupFilter) recordAppliedCondition(savedRow, get(conditionTree), savedRow, groupFilter);
    }

    totalRows.set(detail.project.meta.total_records);
    totalFilteredRows.set(0);
    appliedResultLoading.set(canLoadRows);
    flaggedCount.set(detail.project.meta.flagged_records);
    // The saved logical row is authoritative; the pixel offset derived from the
    // project total is only an estimate until the first page returns the
    // filtered count.
    pendingScrollRow = savedRow;
    pendingScrollLeft = tabSession?.scrollLeft ?? 0;
    scrollLeft.set(pendingScrollLeft);
    applyScrollOffset(savedRow, detail.project.meta.total_records);
    if ($bodyScrollEl) {
      $bodyScrollEl.scrollLeft = 0;
    }
    if ($headerScrollEl) {
      $headerScrollEl.scrollLeft = 0;
    }
    annotationObserver.initialize();
    initialized = true;
    await tick();
    if (destroyed || generation !== get(viewGeneration)) return;
    view.markRestored(tabSession);
    schedulePersist();
    applyingProjectId = null;
    if (!closing && canLoadRows) queries.requestViewportPage(0).catch((error) => {
      console.error('[debug] applyProjectDetail first page failed:', error);
    });
  };

  $: if (projectDetail) {
    const projectId = projectDetail.project.meta.id;
    const projectChanged = projectId !== $currentProjectId;
    if (!initialized || projectChanged) {
      // A pending async load owns the stores until it finishes; a second call
      // would reset the values that load is about to apply.
      if (applyingProjectId !== projectId) {
        applyingProjectId = projectId;
        void applyProjectDetail(projectDetail);
      }
    }
  }

  $: if (initialized && !closing && projectDetail.project.meta.id === $currentProjectId) {
    const formats = JSON.stringify(projectDetail.project.meta.datetime_formats ?? null);
    if (formats !== appliedDateTimeFormats) {
      appliedDateTimeFormats = formats;
      cancelNavigation();
      void forceRefreshFilteredRows(false, true);
    }
  }

  $: if ($historyRestore && initialized && $historyRestore.nonce !== appliedRestoreNonce) {
    appliedRestoreNonce = $historyRestore.nonce;
    // A restore recorded for another project must not rewrite this project's view.
    if ($historyRestore.projectId === $currentProjectId) {
      const previous = JSON.stringify(get(conditionPayload));
      workspace.restoreViewConditions(cloneTree($historyRestore.tree));
      workspace.restoreGroupFilter($historyRestore.groupFilter);
      if (previous === JSON.stringify(get(conditionPayload))) {
        applyingHistory = null;
        pendingScrollRow = null;
        applyScrollOffset($historyRestore.offset);
      } else {
        // Keep the original logical row until the restored query supplies its
        // own total. Clamping against the outgoing result loses deep offsets.
        applyingHistory = $historyRestore.offset;
        pendingScrollRow = applyingHistory;
      }
    }
  }

  $: if (initialized) {
    const filters = $filterInputs;
    const signature = effectiveSearchScopeKey(filters.search, filters.searchColumns, filters.condition);
    const conditionJson = JSON.stringify(filters.condition);
    const searchChanged = filters.search !== lastSearchValue;
    const flagChanged = filters.flagFilter !== lastFlagFilter;
    const bookmarkedChanged = filters.bookmarkedOnly !== lastBookmarkedOnly;
    const searchColumnsChanged = signature !== lastSearchColumnsSignature;
    const conditionChanged = conditionJson !== lastConditionJson;
    const restoredRow = conditionChanged ? applyingHistory ?? undefined
      : flagChanged || bookmarkedChanged ? undefined : pendingFilters?.restoredRow;
    if (conditionChanged && applyingHistory !== null) {
      applyingHistory = null;
    } else if (conditionChanged) {
      recordAppliedCondition(rowOffset(), get(conditionTree), 0, workspace.snapshotGroupFilter());
    }

    if (searchChanged || flagChanged || bookmarkedChanged || searchColumnsChanged || conditionChanged) {
      scheduleFilterRefresh(filters, restoredRow);
      lastSearchValue = filters.search;
      lastFlagFilter = filters.flagFilter;
      lastBookmarkedOnly = filters.bookmarkedOnly;
      lastSearchColumnsSignature = signature;
      lastConditionJson = conditionJson;
    }
    if ($sortRevision !== lastSortRevision) {
      cancelNavigation();
      lastSortRevision = $sortRevision;
      if (pendingFilters) flushPendingFilters();
      else void applyFilters(filters, false, true);
    }
  }

  $: workspace.filtersPending.set(pendingFilters !== null);

  const closeCell = () => {
    expandedCell.set(null);
  };

  const scheduleFilterRefresh = (filters: QueryFilters, restoredRow?: number) => {
    cancelNavigation();
    const applied = get(appliedFilters);
    const resetScroll = restoredRow === undefined && (filters.flagFilter !== applied.flagFilter
      || filters.bookmarkedOnly !== applied.bookmarkedOnly || JSON.stringify(filters.condition) !== JSON.stringify(applied.condition));
    pendingFilters = { filters, resetScroll, restoredRow };
    if (filterTimeout) {
      clearTimeout(filterTimeout);
    }
    if (closing) return;
    filterTimeout = setTimeout(flushPendingFilters, 160);
  };

  const flushPendingFilters = () => {
    if (filterTimeout) clearTimeout(filterTimeout);
    filterTimeout = null;
    if (!initialized || destroyed || closing) return;
    const scheduled = pendingFilters;
    pendingFilters = null;
    if (!scheduled) return;
    void applyFilters(scheduled.filters, scheduled.resetScroll, false, scheduled.restoredRow);
  };

  const submitSearch = async () => {
    const projectId = $currentProjectId;
    // Let bound inputs and the filter observer publish their latest snapshot.
    await tick();
    if (!initialized || destroyed || closing || projectId !== $currentProjectId) return;
    if (!pendingFilters && get(queryError)?.cancelled) void queries.retryFailedPage();
    else flushPendingFilters();
  };

  const forceRefreshFilteredRows = (resetScroll: boolean, retryCancelled = false) => {
    if (!projectDetail || closing) return Promise.resolve();
    if (!resetScroll && !retryCancelled && get(queryError)?.cancelled) return Promise.resolve();
    const restoredRow = pendingFilters?.restoredRow;
    resetScroll ||= pendingFilters?.resetScroll === true;
    if (filterTimeout) {
      clearTimeout(filterTimeout);
      filterTimeout = null;
    }
    pendingFilters = null;
    return applyFilters(get(filterInputs), resetScroll, true, restoredRow);
  };

  const clearAllFilters = () => {
    if (!initialized || destroyed) return;
    const previousOffset = rowOffset();
    const previousCondition = JSON.stringify(get(conditionPayload));
    clearFilterInputs(workspace);
    const nextCondition = JSON.stringify(get(conditionPayload));
    if (previousCondition !== nextCondition) {
      recordAppliedCondition(previousOffset, get(conditionTree), 0);
    }
    // Apply one clear operation immediately; the live-input observer must not
    // schedule a duplicate query or add the same rules to history twice.
    lastSearchValue = '';
    lastFlagFilter = 'all';
    lastBookmarkedOnly = false;
    lastSearchColumnsSignature = '[]';
    lastConditionJson = nextCondition;
    applyingHistory = null;
    cancelNavigation();
    void forceRefreshFilteredRows(true);
  };

  const addCellIoc = async (event: CustomEvent<import('../ipcValues').CellLiteral>) => {
    const { projectId, columnId, value } = event.detail;
    if (destroyed || closing || projectId !== $currentProjectId || !projectDetail.columns.includes(columnId)) return;
    if (workspace.iocEditor.isBusy()) {
      dispatch('notify', { message: 'Wait for the IOC operation to finish.', tone: 'error' });
      return;
    }
    try {
      const existingDraft = get(workspace.iocEditor.state).draftId;
      const id = workspace.iocEditor.addCell(columnId, value, event.detail.kind);
      if (id) await filterControls?.openIocEditor(id);
      if (existingDraft) {
        dispatch('notify', { message: 'Save or discard the open IOC rule before adding another.', tone: 'error' });
      }
    } catch (error) {
      dispatch('notify', { message: errorMessage(error, 'Could not create IOC rule.'), tone: 'error' });
    }
  };

  /**
   * Captures the applied QuerySpec and selection once, when the dialog opens.
   * Debounced search input or later edits must not change the exported rows.
   */
  const openExportDialog = () => {
    if (!projectDetail || closing || exportStage !== null || get(isExporting)) {
      return;
    }
    flushPendingFilters();
    const filters = get(appliedFilters);
    if (workspace.annotationResultPending()) {
      dispatch('notify', { message: 'Wait for annotation changes to finish before exporting.', tone: 'error' });
      return;
    }
    // The displayed result counts lag the applied QuerySpec until a page of
    // the new result returns. Do not open a dialog whose counts and export
    // target disagree. This covers a scrolled position too, where the first
    // request is not page 0.
    if ($appliedResultLoading || !$queryCountKnown || (get(selectionNeedsValidation) && get(selectedCount) > 0)) {
      const failure = get(queryError);
      const pending = $appliedResultLoading || (get(selectionNeedsValidation) && !failure);
      dispatch('notify', {
        message: pending ? 'Wait for the current query to finish before exporting.' : 'Retry the failed query before exporting.',
        tone: 'error'
      });
      return;
    }
    const labelsFor = (ids: string[] = []) => new Map(ids.map(id => [id, $columnLabels.get(id) ?? id]));
    exportSnapshot = {
      ...filters,
      resultToken: get(workspace.resultToken),
      searchColumns: [...filters.searchColumns],
      sortKey: $sortKey,
      sortDirection: $sortDirection,
      selection: $rowSelection,
      // The metadata preserves the evidence row count while a query loads.
      totalRows: projectDetail.project.meta.total_records,
      totalFilteredRows: $totalFilteredRows,
      selectedCount: $selectedCount,
      allColumns: [...projectDetail.columns],
      annotationSourceLabels: labelsFor(projectDetail.annotation_source_columns),
      possibleAnnotationLabels: labelsFor(projectDetail.possible_annotation_columns),
      jsonParents: projectDetail.project.meta.json_parents?.map(parent => ({
        ...parent, label: $columnLabels.get(parent.id) || parent.id
      })),
      visibleColumns: [...$visibleColumns]
    };
  };

  const runExport = async (options: ExportOptions) => {
    if (closing || exportStage !== null || get(isExporting)) return;
    const snapshot = exportSnapshot;
    exportSnapshot = null;
    if (!snapshot || !projectDetail) {
      return;
    }
    const projectId = projectDetail.project.meta.id;
    const generation = get(viewGeneration);
    const projectName = projectDetail.project.meta.name;
    const sourceName = projectDetail.project.meta.source_file_name || projectName;
    const isCurrent = () => !destroyed && generation === get(viewGeneration)
      && projectId === get(currentProjectId);
    exportStage = 'destination';
    try {
      await acceptSavePreparation(async () => {
        const suggested = exportFileName(projectName);
        const selected = await chooseSaveDestination('project', suggested, projectId);
        if (!selected) return;
        if (!isCurrent()) {
          await forgetSaveDestination('project', selected, projectId);
          return;
        }
        const args = buildExportArgs(projectId, snapshot, options, selected);
        // The native Save dialog confirms replacement before returning a path.
        exportStage = 'running';
        let started;
        try {
          started = await runProjectExport({ ...args, allowOverwrite: true }, sourceName);
        } catch (error) {
          await forgetSaveDestination('project', selected, projectId);
          throw error;
        }
        if (started === false) await forgetSaveDestination('project', selected, projectId);
      });
    } catch (error) {
      if (!isCurrent()) return;
      console.error(error);
      // Tauri returns the engine error as a plain string; keep the actionable
      // message (for example, choosing another destination).
      dispatch('notify', {
        message: errorMessage(error, 'Failed to export CSV.'),
        tone: 'error'
      });
    } finally {
      exportStage = null;
    }
  };

  const handleKeydown = (event: KeyboardEvent) => {
    if (investigation) return;
    if (closing || event.defaultPrevented) return;
    const target = event.target as HTMLElement | null;
    const typing = !!target && (
      target.tagName === 'INPUT' ||
      target.tagName === 'TEXTAREA' ||
      target.tagName === 'SELECT' ||
      target.isContentEditable
    );
    if (!typing && isHistoryShortcut(event)) {
      event.preventDefault();
      if (!$memoEditor) {
        if (event.key === 'ArrowLeft') goBack();
        else goForward();
      }
      return;
    }
    if (event.key === 'Escape') {
      if (exportSnapshot) {
        exportSnapshot = null;
      } else if ($memoEditor) {
        memoDialog?.dismissWithEscape(event);
      } else {
        closeCell();
      }
    }
  };

  onDestroy(() => {
    if (annotationRefreshTimer) clearTimeout(annotationRefreshTimer);
    const snapshot = snapshotSession();
    // Snapshot the owned stores before disposal releases the row cache.
    const saving = closePrepared || temporary ? undefined : flushPersist(projectDetail.project.meta.id, false, true);
    void saving?.catch(() => {});
    if (snapshot) onSessionSnapshot(snapshot, saving);
    destroyed = true;
    workspace.dispose();
    view.cancelScheduled();
    if (filterTimeout) {
      clearTimeout(filterTimeout);
      filterTimeout = null;
    }
  });

  const emitSummary = (committedFlagged: number) => {
    if (destroyed || !initialized) return;
    if (lastSummaryFlagged === committedFlagged) return;
    lastSummaryFlagged = committedFlagged;
    dispatch('summary', {
      projectId: projectDetail.project.meta.id,
      flagged: committedFlagged
    });
  };
</script>

<svelte:window on:keydown={handleKeydown} />

<section class="project-view" inert={!initialized} aria-busy={!initialized}
  style={`--filter-status-height: ${Math.max(26, filterStatusHeight)}px;`}>
  <FilterControls bind:this={filterControls} {columnWidths} {defaultColumnWidths}
    {extractPending} {extractError} {analysisBusy}
    extractSession={session?.projectId === projectDetail.project.meta.id ? session.extractPanel ?? null : null}
    analysisSession={session?.projectId === projectDetail.project.meta.id ? session.analysisInputs ?? null : null}
    groupSession={groupRestore}
    groupReady={initialized}
    resultReady={initialized && $resultStatus === 'ready' && annotationRefreshTimer === null}
    on:extract={(event) => dispatch('extract', event.detail)}
    on:openResults={(event) => dispatch('openGroupResults', event.detail)}
    {jumpToGroupOccurrence}
    on:jump={jumpToBookmark}
    on:columnWidths={event => applyPresetColumnWidths(event.detail)}
    on:grouping={event => { groupSettings = event.detail; schedulePersist(); }}
    on:export={openExportDialog} on:submit={submitSearch}>

  <HistoryButtons slot="history" />
  <div slot="navigation" class="table-navigation">
    <div class="row-jump" role="group" aria-label="Original row navigation">
    <div class="row-jump-field">
      <input
        type="number"
        min="1"
        max={Math.max(1, $totalRows)}
        step="1"
        placeholder={`1–${$totalRows}`}
        aria-label="Original row number"
        title="Original row number (#); press Enter to jump"
        aria-busy={$pendingJump !== null}
        bind:value={gotoRowInput}
        disabled={!initialized || $resultStatus === 'unavailable' || $totalRows === 0}
        on:keydown={(event) => {
          if (event.key === 'Enter') {
            event.preventDefault();
            jumpToEnteredRow(gotoRowInput);
          }
        }}
      />
    </div>
    <button
      type="button"
      class="ghost"
      on:click={() => queueJump(jumpToFirstRow)}
      aria-label="First"
      title="First row in the current result"
      disabled={!initialized || $resultStatus !== 'ready' || $totalFilteredRows === 0}
    >
      <Icon name="first" size={14} />
    </button>
    <button
      type="button"
      class="ghost"
      on:click={() => queueJump(jumpToLastRow)}
      aria-label="Last"
      title="Last row in the current result"
      disabled={!initialized || $resultStatus !== 'ready' || $totalFilteredRows === 0}
    >
      <Icon name="last" size={14} />
    </button>
    </div>
  </div>
  </FilterControls>

  <ExpandedCellDialog bind:this={expandedCellDialog} on:jump={event => jumpToSource(event.detail)} on:notify={(e) => dispatch('notify', e.detail)}
    on:iocRule={event => void addCellIoc(event)} />

  <MemoEditorDialog bind:this={memoDialog} on:notify={(e) => dispatch('notify', e.detail)} />

  {#if exportSnapshot}
    <ExportDialog
      snapshot={exportSnapshot}
      on:close={() => (exportSnapshot = null)}
      on:export={(event) => void runExport(event.detail)}
    />
  {/if}

  {#if investigation && initialized}
    <InvestigationDialog {investigation} {projectDetail} {backend}
      logs={getOpenLogs().map(log => log.id === projectDetail.project.meta.id
        ? { ...log, view: view.buildViewState(0) } : log)}
      on:close={() => investigation = null}
      on:submit={event => { investigation = null; dispatch('openLogResults', event.detail); }}
      on:jump={event => { investigation = null; jumpToSource(event.detail); }} />
  {/if}
  <DataTable {analysisBusy} {canSearchLogs} bind:this={dataTable} on:investigate={event => investigation = event.detail} {closing} {columnWidths} {noteColumnWidth} {ensureRangeLoaded} {saveDateTimeFormat} rowLocation={$rowLocation}
    on:nearby={(event) => dispatch('openNearbyResults', event.detail)}
    on:notify={(e) => dispatch('notify', e.detail)}
    on:iocRule={event => void addCellIoc(event)}
    on:noteWidth={changeNoteWidth}
    on:retry={() => void queries.retryFailedPage()}
    on:cancelSearch={queries.cancelResult}
    on:columnWidth={changeColumnWidth} on:columnFormat={changeColumnFormat}
    on:columnRule={(event) => void filterControls?.openRuleForColumn(event.detail.columnId)}
    on:columnGroup={(event) => void filterControls?.openGroupingForColumn(event.detail.columnId, event.detail.keyboard)} />
  <FilterStatus bind:height={filterStatusHeight} {temporary} on:clear={clearAllFilters} />
</section>
