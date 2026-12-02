<script lang="ts">
  import { chooseSaveDestination } from '../saveDestination';
  import { createEventDispatcher, onDestroy, onMount, tick } from 'svelte';
  import { get } from 'svelte/store';
  import DataTable from './project_view/DataTable.svelte';
  import MemoEditorDialog from './project_view/MemoEditorDialog.svelte';
  import ExpandedCellDialog from './project_view/ExpandedCellDialog.svelte';
  import ExportDialog from './project_view/ExportDialog.svelte';
  import FilterControls from './project_view/FilterControls.svelte';
  import HistoryButtons from './project_view/HistoryButtons.svelte';
  import FilterStatus from './project_view/FilterStatus.svelte';
  import { clearFilterInputs } from '../appliedFilterSummary';
  import { effectiveSearchScopeKey, normalizeSearchText } from '../searchScope';
  import type { LoadProjectResponse, ViewState } from '../types';
  import type { Backend, ExportProjectArgs, OpenGroupCsvArgs } from '../backend';
  import type { ExtractIntent, ExtractPending } from '../extractTypes';
  import { errorMessage } from '../errors';
  import { buildExportArgs, exportFileName } from '../exportFlow';
  import './project-view.css';

  import { cloneTree } from '../viewState';
  import type { GroupPanelSettings, SavedGroupPanel } from '../grouping';
  import type { WorkspaceSession } from '../workspaceSession';
  import {
    MIN_DATA_WIDTH, MEMO_COL_WIDTH, MIN_MEMO_WIDTH, MAX_MEMO_WIDTH,
    WIDTH_LIMIT_CHARS, CHAR_PIXEL, COLUMN_PADDING, MAX_DATA_WIDTH,
  } from './project_view/state';
  import type {
    FlagFilterValue,
    AppliedFilters,
    ExportOptions,
    ExportSnapshot
  } from './project_view/state';
  import { clampRow, logicalOffsetAt, scrollTopForLogicalOffset } from '../virtualScroll';
  import { createWorkspaceController } from "../workspaceController";
  import { provideWorkspace } from "../workspaceContext";
  import { createWorkspaceQuery } from "../workspaceQuery";
  import { createWorkspaceNavigation } from "../workspaceNavigation";
  import { createWorkspaceView } from "../workspaceView";
  import { annotationChangeAffectsResult, createWorkspaceAnnotationObserver } from "../workspaceAnnotations";
  import { formatDateTimeInColumn, type ColumnDisplayFormat } from "../dateDisplay";
  import { acceptSave } from '../saveDrain';
  import { makeNearbyWindow, nearbyFilters, nearbyMatchValue, NEARBY_DURATIONS } from '../nearbyEvents';
  import type { NearbyIntent, NearbyWindow } from '../nearbyEvents';
  import { shortTimelineLabel } from '../timelineRange';

  export let projectDetail: LoadProjectResponse;
  export let backend: Backend;
  export let session: WorkspaceSession | null = null;
  export let onSessionSnapshot: (session: WorkspaceSession) => void = () => {};
  export let closing = false;
  export let temporary = false;
  export let extractPending: ExtractPending | null = null;
  export let extractError: string | null = null;
  export let openingGroupResults = false;
  export let exportPending = false;
  export let runProjectExport: (args: ExportProjectArgs, sourceName: string) => Promise<void>;

  const workspace = createWorkspaceController((projectId, entries) => dispatch('iocsSaved', { projectId, entries }));
  provideWorkspace(workspace);
  const {
    goBack, goForward, historyRestore, recordAppliedCondition, rememberOffset, resetHistory,
    restoreHistory, setHistoryProject, projectDetail: projectDetailStore, backend: backendStore,
    visibleColumns, hiddenColumns, frozenThrough, columnOrder, columnFormats, columnLabels, search, searchColumns, flagFilter,
    bookmarkedOnly, sortKey, sortDirection, isExporting,
    totalRows, totalFilteredRows, appliedResultLoading, queryCountKnown, queryError, flaggedCount,
    expandedCell, memoEditor, scrollLeft,
    bodyScrollEl, headerScrollEl, currentProjectId, lastHiddenColumnsRef,
    viewGeneration, invalidateViewRequests, selectedRowIds, appliedFilters, sortRevision,
    conditionPayload, conditionTree,
  } = workspace;

  const dispatch = createEventDispatcher<{
    refresh: void;
    notify: { message: string; tone: 'success' | 'error' };
    summary: { projectId: string; flagged: number; hiddenColumns: string[] };
    extract: ExtractIntent;
    openGroupResults: OpenGroupCsvArgs;
    iocsSaved: { projectId: string; entries: LoadProjectResponse['iocs'] };
  }>();

  let filterControls: FilterControls | undefined;
  let groupSettings: GroupPanelSettings | undefined;
  let groupRestore: SavedGroupPanel | null = null;
  let initialized = false;
  let filterStatusHeight = 26;
  let filterTimeout: ReturnType<typeof setTimeout> | null = null;
  let pendingFilters: (AppliedFilters & { resetScroll: boolean; restoredRow?: number }) | null = null;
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
  let gotoRowInput: number | undefined;
  let annotationRefreshTimer: ReturnType<typeof setTimeout> | null = null;
  let applyingProjectId: string | null = null;
  let lastSummaryFlagged = -1;
  let lastSummaryHiddenKey = '';

  let columnWidths: Map<string, number> = new Map();
  let noteColumnWidth = MEMO_COL_WIDTH;
  let defaultColumnWidths: ReadonlyMap<string, number> = new Map();
  let exportSnapshot: ExportSnapshot | null = null;
  let exportInFlight = false;
  $: isExporting.set(exportInFlight || exportPending);

  let destroyed = false;
  let closePrepared = false;
  let persistenceWasClosing = false;
  let memoDialog: MemoEditorDialog | undefined;
  let nearby: NearbyWindow | null = null;
  type ViewportPosition = { top: number; height: number; rowHeight: number; totalRows: number; signature: string };
  let nearbyOriginal: { session: WorkspaceSession; filters: AppliedFilters; viewport: ViewportPosition } | null = null;
  let nearbyRestoreViewport: ViewportPosition | null = null;
  let nearbyReadRevision = 0;
  let nearbyLoading = false;
  const nearbyReads = workspace.createReadScope();

  // Persist the investigation's queries and viewport while showing a temporary
  // window. Presentation changes can still be made on the table in either view.
  const persistentView = (state: ViewState): ViewState => {
    const original = nearbyOriginal?.session.view;
    return original ? { ...state, sortKey: original.sortKey, sortDirection: original.sortDirection,
      logicalRow: original.logicalRow } : state;
  };

  const queries = createWorkspaceQuery(workspace, {
    backend,
    isReady: () => initialized && !destroyed,
    restoreViewport: async (response, isCurrent) => {
      if (pendingScrollRow === null && pendingScrollLeft === null) return;
      const savedRow = pendingScrollRow;
      const savedLeft = pendingScrollLeft;
      const savedViewport = nearbyRestoreViewport;
      // Restore only after the spacer and column grid have their new dimensions.
      await tick();
      if (!isCurrent() || destroyed) return;
      if (savedRow !== null) {
        const row = clampRow(savedRow, response.total_filtered_rows);
        const body = get(bodyScrollEl);
        if (savedViewport && body && savedViewport.signature === queries.signature
          && savedViewport.totalRows === response.total_filtered_rows) {
          // Restoring a long result can bring back a non-overlay vertical
          // scrollbar. Let the narrower client width update the horizontal
          // scrollbar before measuring how many rows fit.
          workspace.tableWidth.set(body.clientWidth);
          await tick();
          if (!isCurrent() || destroyed || body !== get(bodyScrollEl)) return;
          const height = body.clientHeight;
          const rowHeight = get(workspace.rowHeight);
          workspace.viewportHeight.set(height);
          const logicalTop = logicalOffsetAt(savedViewport.top, savedViewport.totalRows,
            savedViewport.height, savedViewport.rowHeight);
          body.scrollTop = savedViewport.height === height && savedViewport.rowHeight === rowHeight
            ? savedViewport.top
            : scrollTopForLogicalOffset(logicalTop / savedViewport.rowHeight * rowHeight,
              savedViewport.totalRows, height, rowHeight);
          workspace.scrollTop.set(body.scrollTop);
          rememberOffset(rowOffset());
        } else {
          applyScrollOffset(row, response.total_filtered_rows);
          rememberOffset(row);
        }
      }
      if (savedLeft !== null && $bodyScrollEl) {
        $bodyScrollEl.scrollLeft = savedLeft;
        scrollLeft.set($bodyScrollEl.scrollLeft);
        if ($headerScrollEl) $headerScrollEl.scrollLeft = $bodyScrollEl.scrollLeft;
      }
      // Browser clamping during the DOM update must not replace the saved row.
      if (pendingScrollRow === savedRow) pendingScrollRow = null;
      if (pendingScrollLeft === savedLeft) pendingScrollLeft = null;
      if (nearbyRestoreViewport === savedViewport) nearbyRestoreViewport = null;
    },
    scopeChanged: (logicalRow) => {
      pendingScrollRow = logicalRow;
      lastSummaryFlagged = -1;
      lastSummaryHiddenKey = '';
    },
    summary: (committedFlagged) => emitSummary(committedFlagged),
    notify: (message) => dispatch('notify', { message, tone: 'error' }),
  });
  const { requestPage, ensureRangeLoaded, applyFilters } = queries;

  // Keep the case stores in sync when the parent replaces the project
  // detail (for example after a refresh); the one-time assignment used to
  // leave child components on the initial snapshot.
  $: projectDetailStore.set(projectDetail);
  $: backendStore.set(backend);

  const areStringsEqual = (left: string[], right: string[]) => {
    if (left.length !== right.length) {
      return false;
    }
    for (let i = 0; i < left.length; i += 1) {
      if (left[i] !== right[i]) {
        return false;
      }
    }
    return true;
  };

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
    persistentView,
  });
  const { flushPersist, schedulePersist } = view;
  view.watch();

  export function snapshotSession(): WorkspaceSession | null {
    const current = view.snapshotSession();
    const snapshot = current && nearbyOriginal
      ? { ...nearbyOriginal.session, view: persistentView(current.view) } : current;
    if (snapshot) snapshot.extractPanel = filterControls?.snapshotExtraction() ?? session?.extractPanel;
    return snapshot;
  }

  export function unsavedDraftMessage(): string | null {
    if (memoDialog?.hasUnsavedChanges()) return 'Save or cancel your note before closing.';
    return workspace.iocEditor.hasUnsavedChanges() && !workspace.iocEditor.isBusy()
      ? 'Save or discard your IOC rules before leaving this project.' : null;
  }

  export function canAutoNavigate(): boolean {
    return !memoDialog?.hasUncommittedChanges() && !workspace.iocEditor.hasUnsavedChanges() && !workspace.iocEditor.isBusy();
  }

  export function focusUnsavedDraft(): void {
    if (memoDialog?.hasUncommittedChanges()) memoDialog.focusDraft();
    else void filterControls?.openIocEditor();
  }

  export function pauseForClose(): void {
    // Finish an accepted resize and abandon an unfinished timeline selection
    // before taking the final view snapshot. Inert alone cannot stop window listeners.
    window.dispatchEvent(new Event('trivium-pause-gestures'));
    view.suspendPersistence(true);
    cancelNearbyRead();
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

  export function resumeAfterClose(): void {
    closePrepared = false;
    view.suspendPersistence(false);
    schedulePersist();
  }

  const navigation = createWorkspaceNavigation(workspace, queries, {
    backend,
    isReady: () => initialized && !destroyed && !closing,
    isFilterPending: () => filterTimeout !== null || annotationRefreshTimer !== null,
    useAppliedFilters: () => nearby !== null,
    beforeScroll: () => { pendingScrollRow = null; },
    notify: (message) => dispatch('notify', { message, tone: 'error' }),
  });
  const { locatingRow, bookmarkRowIndex, rowOffset, applyScrollOffset, jumpToFirstRow, jumpToLastRow } = navigation;
  const jumpToEnteredRow = () => navigation.jumpToEnteredRow(gotoRowInput);
  const jumpToGroupOccurrence = async (event: CustomEvent<number>) => {
    if (await navigation.jumpToEnteredRow(event.detail + 1)) filterControls?.closeAfterGroupJump();
  };
  const jumpToBookmark = (event: CustomEvent<number>) => navigation.jumpToBookmark(event.detail, top => {
    lastBookmarkedOnly = false;
    bookmarkedOnly.set(false);
    return applyFilters({ ...get(appliedFilters), bookmarkedOnly: false }, false, false, top);
  });

  function cancelNearbyRead() {
    nearbyReadRevision += 1;
    nearbyLoading = false;
    nearbyReads.cancelAll();
  }

  async function showNearby(event: CustomEvent<NearbyIntent>) {
    const { matchColumnId, ...intent } = event.detail;
    if (!initialized || destroyed || closing || get(currentProjectId) !== intent.projectId
      || !projectDetail.columns.includes(intent.columnId)
      || (matchColumnId && !projectDetail.columns.includes(matchColumnId))) return;
    if (!canAutoNavigate()) {
      dispatch('notify', { message: 'Save or discard the open draft before viewing nearby events.', tone: 'error' });
      return;
    }
    if (get(appliedResultLoading) || filterTimeout !== null || annotationRefreshTimer !== null) {
      dispatch('notify', { message: 'Wait for the current search before viewing nearby events.', tone: 'error' });
      return;
    }
    cancelNearbyRead();
    const revision = nearbyReadRevision, queryRevision = queries.revision;
    const generation = get(viewGeneration);
    const current = () => !destroyed && !closing && initialized && revision === nearbyReadRevision
      && generation === get(viewGeneration) && get(currentProjectId) === intent.projectId
      && queryRevision === queries.revision && filterTimeout === null && annotationRefreshTimer === null;
    nearbyLoading = true;
    try {
      const cell = await nearbyReads.run('anchor', backend, requestId =>
        backend.getCell({ projectId: intent.projectId, rowIndex: intent.rowIndex, columnId: intent.columnId, requestId }));
      if (!current()) return;
      const window = makeNearbyWindow(intent, cell.datetime_nanos);
      if (!window) {
        const label = get(columnLabels).get(intent.columnId) ?? intent.columnId;
        throw new Error(`Row #${intent.rowIndex + 1} has no valid timestamp in ${label}.`);
      }
      if (matchColumnId) {
        const matchCell = matchColumnId === intent.columnId ? cell : await nearbyReads.run('match', backend, requestId =>
          backend.getCell({ projectId: intent.projectId, rowIndex: intent.rowIndex, columnId: matchColumnId, requestId }));
        if (!current()) return;
        const value = nearbyMatchValue(matchCell);
        if (value === null) {
          const label = get(columnLabels).get(matchColumnId) ?? matchColumnId;
          throw new Error(`Row #${intent.rowIndex + 1} has no complete, nonblank value in ${label}.`);
        }
        window.match = { columnId: matchColumnId, value };
      }
      const filters = nearbyFilters(window);
      const located = await nearbyReads.run('window', backend, requestId => backend.locateProjectRow({
        projectId: intent.projectId, rowIndex: intent.rowIndex, requestId,
        search: filters.search, searchColumns: filters.searchColumns, condition: filters.condition,
        flagFilter: filters.flag, bookmarkedOnly: filters.bookmarkedOnly, sortKey: intent.columnId, sortDirection: 'asc',
      }));
      if (!current()) return;
      if (located.position === null) throw new Error('The event is unavailable in that time window.');
      if (!nearbyOriginal) {
        const original = snapshotSession();
        if (!original) return;
        const body = get(bodyScrollEl);
        nearbyOriginal = {
          session: original,
          filters: get(appliedFilters),
          viewport: {
            top: body?.scrollTop ?? get(workspace.scrollTop),
            height: body?.clientHeight ?? get(workspace.viewportHeight),
            rowHeight: get(workspace.rowHeight),
            totalRows: get(totalFilteredRows),
            signature: queries.signature,
          },
        };
      }
      const height = get(workspace.viewportHeight) / get(workspace.rowHeight);
      const top = Math.max(0, located.position - Math.floor(height / 2));
      pendingScrollLeft = get(bodyScrollEl)?.scrollLeft ?? get(scrollLeft);
      navigation.cancelLookup();
      nearby = window;
      sortKey.set(intent.columnId);
      sortDirection.set('asc');
      void applyFilters(filters, false, true, top);
    } catch (error) {
      if (current()) dispatch('notify', { message: errorMessage(error, 'Could not load nearby events.'), tone: 'error' });
    } finally {
      if (revision === nearbyReadRevision) nearbyLoading = false;
    }
  }

  function restoreOriginalSearch() {
    if (!nearbyOriginal || closing) return;
    cancelNearbyRead();
    const original = nearbyOriginal;
    nearby = null;
    nearbyOriginal = null;
    navigation.cancelLookup();
    expandedCell.set(null);
    sortKey.set(original.session.view.sortKey);
    sortDirection.set(original.session.view.sortDirection);
    restoreHistory(original.session.history);
    pendingScrollLeft = original.session.scrollLeft;
    nearbyRestoreViewport = original.viewport;
    void applyFilters(original.filters, false, true, original.session.view.logicalRow);
    if (original.session.selectionSignature === queries.signature) {
      selectedRowIds.set(new Set(original.session.selectedRowIds));
    }
  }

  const queueAnnotationRefresh = () => {
    if (closing) return;
    if (annotationRefreshTimer) clearTimeout(annotationRefreshTimer);
    annotationRefreshTimer = setTimeout(() => {
      annotationRefreshTimer = null;
      if (!destroyed && initialized) void forceRefreshFilteredRows(false);
    }, 50);
  };

  const annotationObserver = createWorkspaceAnnotationObserver(workspace, {
    bulk: queueAnnotationRefresh,
    single: (change) => {
      if (annotationChangeAffectsResult(get(appliedFilters), change)) queueAnnotationRefresh();
    },
  });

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
    // Any response from the previous project or screen must be ignored from here on.
    annotationObserver.suspend();
    if (annotationRefreshTimer) clearTimeout(annotationRefreshTimer);
    annotationRefreshTimer = null;
    cancelNearbyRead();
    nearby = null;
    nearbyOriginal = null;
    nearbyRestoreViewport = null;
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
    appliedFilters.set({
      search: '',
      flag: 'all',
      bookmarkedOnly: false,
      searchColumns: [],
      condition: null,
    });
    sortKey.set(null);
    sortDirection.set('asc');
    conditionTree.set(emptyTree);
    hiddenColumns.set(new Set(detail.hidden_columns ?? []));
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
    groupSettings = saved?.groupPanel;
    groupRestore = saved?.groupPanel ?? null;
    lastConditionJson = JSON.stringify(get(conditionPayload));
    search.set(saved?.search ?? '');
    searchColumns.set(saved ? [...saved.searchColumns] : []);
    flagFilter.set(saved?.flagFilter ?? 'all');
    bookmarkedOnly.set(saved?.bookmarkedOnly ?? false);
    hiddenColumns.set(new Set(saved ? saved.hiddenColumns : (detail.hidden_columns ?? [])));
    frozenThrough.set(saved?.frozenThrough);
    columnOrder.set(saved?.columnOrder ?? []);
    columnFormats.set(saved?.columnFormats ?? {});
    sortKey.set(saved?.sortKey ?? null);
    sortDirection.set(saved?.sortDirection ?? 'asc');
    initializeColumnWidths(saved?.columnWidths);
    noteColumnWidth = Math.min(MAX_MEMO_WIDTH, Math.max(MIN_MEMO_WIDTH, Math.round(saved?.noteColumnWidth ?? MEMO_COL_WIDTH)));
    const filters: AppliedFilters = {
      search: normalizeSearchText($search),
      flag: $flagFilter,
      bookmarkedOnly: $bookmarkedOnly,
      searchColumns: [...$searchColumns],
      condition: get(conditionPayload),
    };
    lastHiddenColumnsRef.set([...(detail.hidden_columns ?? [])]);
    if (filterTimeout) {
      clearTimeout(filterTimeout);
      filterTimeout = null;
    }
    pendingFilters = null;
    queries.initialize(filters);
    if (tabSession?.selectionSignature === queries.signature) {
      selectedRowIds.set(new Set(tabSession.selectedRowIds));
    }
    lastSearchValue = filters.search;
    lastFlagFilter = filters.flag;
    lastBookmarkedOnly = filters.bookmarkedOnly;
    lastSearchColumnsSignature = effectiveSearchScopeKey(filters.search, filters.searchColumns, filters.condition);
    lastSummaryFlagged = -1;
    lastSummaryHiddenKey = '';
    // Dialog state belongs to the previous project and must not be applied here.
    expandedCell.set(null);
    memoEditor.set(null);
    if (tabSession) restoreHistory(tabSession.history);
    else {
      resetHistory(get(conditionTree), savedRow);
      const groupFilter = workspace.snapshotGroupFilter();
      if (groupFilter) recordAppliedCondition(savedRow, get(conditionTree), savedRow, groupFilter);
    }

    // Always fetch fresh data from backend to ensure flags and memos are current
    totalRows.set(detail.project.meta.total_records);
    totalFilteredRows.set(0);
    appliedResultLoading.set(true);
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
    schedulePersist();
    applyingProjectId = null;
    // Always request first page to ensure flags and memos are reflected after project reload
    // Wait for the first page to load before marking as ready to render
    if (!closing) requestPage(0, true).catch((error) => {
      console.error('[debug] applyProjectDetail first page failed:', error);
    });
  };

  $: if (projectDetail) {
    const projectId = projectDetail.project.meta.id;
    const projectChanged = projectId !== $currentProjectId;
    const nextHiddenColumns = projectDetail.hidden_columns ?? [];
    const hiddenChanged =
      $lastHiddenColumnsRef === null ||
      !areStringsEqual(nextHiddenColumns, $lastHiddenColumnsRef);
    if (!initialized || projectChanged) {
      // A pending async load owns the stores until it finishes; a second call
      // would reset the values that load is about to apply.
      if (applyingProjectId !== projectId) {
        applyingProjectId = projectId;
        void applyProjectDetail(projectDetail);
      }
    } else if (hiddenChanged) {
      // Visibility is presentation only: the search scope (and therefore the
      // result set) must not change when a column is hidden.
      hiddenColumns.set(new Set(nextHiddenColumns));
      initializeColumnWidths(Object.fromEntries(columnWidths));
    }
    lastHiddenColumnsRef.set([...nextHiddenColumns]);
  }

  $: if ($historyRestore && initialized && $historyRestore.nonce !== appliedRestoreNonce) {
    appliedRestoreNonce = $historyRestore.nonce;
    // A restore recorded for another project must not rewrite this project's view.
    if ($historyRestore.projectId === $currentProjectId) {
      const previous = JSON.stringify(get(conditionPayload));
      conditionTree.set(cloneTree($historyRestore.tree));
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

  $: if (initialized && !nearby) {
    const searchValue = normalizeSearchText($search);
    const flagValue = $flagFilter;
    const bookmarkedValue = $bookmarkedOnly;
    const scopedColumns = [...$searchColumns];
    const signature = effectiveSearchScopeKey(searchValue, scopedColumns, $conditionPayload);
    const conditionJson = JSON.stringify($conditionPayload);
    const searchChanged = lastSearchValue === null || searchValue !== lastSearchValue;
    const flagChanged = lastFlagFilter === null || flagValue !== lastFlagFilter;
    const bookmarkedChanged =
      lastBookmarkedOnly === null || bookmarkedValue !== lastBookmarkedOnly;
    const searchColumnsChanged =
      lastSearchColumnsSignature === null || signature !== lastSearchColumnsSignature;
    const conditionChanged = conditionJson !== lastConditionJson;
    const restoredRow = conditionChanged ? applyingHistory ?? undefined
      : flagChanged || bookmarkedChanged ? undefined : pendingFilters?.restoredRow;
    if (conditionChanged && applyingHistory !== null) {
      applyingHistory = null;
    } else if (conditionChanged) {
      recordAppliedCondition(rowOffset(), get(conditionTree), 0, workspace.snapshotGroupFilter());
    }

    if (searchChanged || flagChanged || bookmarkedChanged || searchColumnsChanged || conditionChanged) {
      scheduleFilterRefresh(searchValue, flagValue, scopedColumns, restoredRow);
      lastSearchValue = searchValue;
      lastFlagFilter = flagValue;
      lastBookmarkedOnly = bookmarkedValue;
      lastSearchColumnsSignature = signature;
      lastConditionJson = conditionJson;
    }
  }

  const closeCell = () => {
    expandedCell.set(null);
  };

  const scheduleFilterRefresh = (
    searchValue: string,
    flagValue: FlagFilterValue,
    scopedColumns: string[],
    restoredRow?: number
  ) => {
    if (nearbyLoading) cancelNearbyRead();
    navigation.cancelLookup();
    const applied = get(appliedFilters);
    const condition = get(conditionPayload);
    // Edits can coalesce before the debounce fires. Compare with the visible
    // result so typing after a flag change keeps its reset and reverting cancels it.
    const resetScroll = restoredRow === undefined && (flagValue !== applied.flag
      || $bookmarkedOnly !== applied.bookmarkedOnly || JSON.stringify(condition) !== JSON.stringify(applied.condition));
    pendingFilters = {
      search: searchValue,
      flag: flagValue,
      bookmarkedOnly: $bookmarkedOnly,
      searchColumns: [...scopedColumns],
      condition,
      resetScroll,
      restoredRow,
    };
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
    void applyFilters(
      {
        search: scheduled.search,
        flag: scheduled.flag,
        bookmarkedOnly: scheduled.bookmarkedOnly,
        searchColumns: scheduled.searchColumns,
        condition: scheduled.condition,
      },
      scheduled.resetScroll,
      false,
      scheduled.restoredRow
    );
  };

  const submitSearch = async () => {
    const projectId = $currentProjectId;
    // Let bound inputs and the filter observer publish their latest snapshot.
    await tick();
    if (!initialized || destroyed || closing || projectId !== $currentProjectId) return;
    if (!pendingFilters && get(queryError)?.cancelled) void queries.retryFailedPage();
    else flushPendingFilters();
  };

  const forceRefreshFilteredRows = (resetScroll: boolean) => {
    if (!projectDetail || closing) return Promise.resolve();
    if (!resetScroll && get(queryError)?.cancelled) return Promise.resolve();
    if (nearby) return applyFilters(get(appliedFilters), resetScroll, true);
    const restoredRow = pendingFilters?.restoredRow;
    resetScroll ||= pendingFilters?.resetScroll === true;
    if (filterTimeout) {
      clearTimeout(filterTimeout);
      filterTimeout = null;
    }
    pendingFilters = null;
    return applyFilters(
      {
        search: normalizeSearchText($search),
        flag: $flagFilter,
        bookmarkedOnly: $bookmarkedOnly,
        searchColumns: [...$searchColumns],
        condition: get(conditionPayload),
      },
      resetScroll,
      true,
      restoredRow
    );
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
    navigation.cancelLookup();
    void forceRefreshFilteredRows(true);
  };

  const addCellIoc = async (event: CustomEvent<{ projectId: string; columnId: string; value: string }>) => {
    const { projectId, columnId, value } = event.detail;
    if (destroyed || closing || projectId !== $currentProjectId || !projectDetail.columns.includes(columnId)) return;
    if (workspace.iocEditor.isBusy()) {
      dispatch('notify', { message: 'Wait for the IOC operation to finish.', tone: 'error' });
      return;
    }
    try {
      const existingDraft = get(workspace.iocEditor.state).draftId;
      const id = workspace.iocEditor.addCell(columnId, value);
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
    if (!projectDetail || closing || get(isExporting)) {
      return;
    }
    // The displayed result counts lag the applied QuerySpec until a page of
    // the new result returns. Do not open a dialog whose counts and export
    // target disagree. This covers a scrolled position too, where the first
    // request is not page 0.
    if ($appliedResultLoading || !$queryCountKnown) {
      dispatch('notify', {
        message: $appliedResultLoading ? 'Wait for the current query to finish before exporting.' : 'Retry the failed query before exporting.',
        tone: 'error'
      });
      return;
    }
    const filters = get(appliedFilters);
    exportSnapshot = {
      search: filters.search,
      searchColumns: [...filters.searchColumns],
      condition: filters.condition,
      flagFilter: filters.flag,
      bookmarkedOnly: filters.bookmarkedOnly,
      sortKey: $sortKey,
      sortDirection: $sortDirection,
      rowIndices: Array.from($selectedRowIds),
      // The metadata preserves the evidence row count while a query loads.
      totalRows: projectDetail.project.meta.total_records,
      totalFilteredRows: $totalFilteredRows,
      selectedCount: $selectedRowIds.size,
      visibleColumns: [...$visibleColumns]
    };
  };

  const runExport = async (options: ExportOptions) => {
    if (closing || get(isExporting)) return;
    const snapshot = exportSnapshot;
    exportSnapshot = null;
    if (!snapshot || !projectDetail) {
      return;
    }
    const projectId = projectDetail.project.meta.id;
    const generation = get(viewGeneration);
    const sourceName = projectDetail.project.meta.name;
    const isCurrent = () => !destroyed && generation === get(viewGeneration)
      && projectId === get(currentProjectId);
    exportInFlight = true;
    try {
      await acceptSave(async () => {
        const suggested = exportFileName(sourceName);
        const selected = await chooseSaveDestination('project', suggested, projectId);
        if (!selected || !isCurrent()) {
          return;
        }
        const args = buildExportArgs(projectId, snapshot, options, selected);
        // The native Save dialog confirms replacement before returning a path.
        await runProjectExport({ ...args, allowOverwrite: true }, sourceName);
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
      exportInFlight = false;
    }
  };

  const handleSortChanged = () => {
    if (nearbyLoading) cancelNearbyRead();
    const filters = get(appliedFilters);
    void applyFilters(
      {
        search: filters.search,
        flag: filters.flag,
        bookmarkedOnly: filters.bookmarkedOnly,
        searchColumns: [...filters.searchColumns],
        condition: filters.condition,
      },
      false,
      true
    );
  };

  $: if (initialized && $sortRevision !== lastSortRevision) {
    lastSortRevision = $sortRevision;
    handleSortChanged();
  }

  onMount(() => {
    const handleKeydown = (event: KeyboardEvent) => {
      if (closing) return;
      const target = event.target as HTMLElement | null;
      const typing = !!target && (
        target.tagName === 'INPUT' ||
        target.tagName === 'TEXTAREA' ||
        target.tagName === 'SELECT' ||
        target.isContentEditable
      );
      if (!nearby && !typing && event.altKey && event.key === 'ArrowLeft') {
        event.preventDefault();
        goBack();
        return;
      }
      if (!nearby && !typing && event.altKey && event.key === 'ArrowRight') {
        event.preventDefault();
        goForward();
        return;
      }
      if (event.key === 'Escape') {
        if (exportSnapshot) {
          exportSnapshot = null;
        } else if ($memoEditor) {
          memoEditor.set(null);
        } else {
          closeCell();
        }
      }
    };

    window.addEventListener('keydown', handleKeydown);

    return () => {
      window.removeEventListener('keydown', handleKeydown);
    };
  });

  onDestroy(() => {
    if (annotationRefreshTimer) clearTimeout(annotationRefreshTimer);
    const snapshot = snapshotSession();
    if (snapshot) onSessionSnapshot(snapshot);
    // Snapshot the owned stores before disposal releases the row cache.
    if (!closePrepared) void flushPersist(projectDetail.project.meta.id, false);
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
    const hidden = Array.from($hiddenColumns);
    const hiddenKey = hidden.join('|');
    if (lastSummaryFlagged === committedFlagged && lastSummaryHiddenKey === hiddenKey) {
      return;
    }
    lastSummaryFlagged = committedFlagged;
    lastSummaryHiddenKey = hiddenKey;
    dispatch('summary', {
      projectId: projectDetail.project.meta.id,
      flagged: committedFlagged,
      hiddenColumns: hidden
    });
  };
</script>

<section class="project-view" inert={!initialized} aria-busy={!initialized}
  style={`--filter-status-height: ${Math.max(26, filterStatusHeight)}px;`}>
  <FilterControls bind:this={filterControls} {columnWidths} {defaultColumnWidths}
    nearbyActive={nearby !== null}
    {extractPending} {extractError} {openingGroupResults}
    extractSession={session?.projectId === projectDetail.project.meta.id ? session.extractPanel ?? null : null}
    groupSession={groupRestore}
    groupReady={initialized}
    bookmarkJumpReady={initialized && !$locatingRow && $queryCountKnown && !$appliedResultLoading && filterTimeout === null && annotationRefreshTimer === null}
    on:extract={(event) => dispatch('extract', event.detail)}
    on:openResults={(event) => dispatch('openGroupResults', event.detail)}
    on:jumpOccurrence={jumpToGroupOccurrence}
    on:jump={jumpToBookmark}
    on:columnWidths={event => applyPresetColumnWidths(event.detail)}
    on:grouping={event => { groupSettings = event.detail; schedulePersist(); }}
    on:export={openExportDialog} on:refresh={queueAnnotationRefresh} on:submit={submitSearch}>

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
        aria-busy={$locatingRow}
        bind:value={gotoRowInput}
        disabled={!initialized || !$queryCountKnown || $totalRows === 0}
        on:keydown={(event) => {
          if (event.key === 'Enter') {
            event.preventDefault();
            void jumpToEnteredRow();
          }
        }}
      />
    </div>
    <button
      type="button"
      class="ghost"
      on:click={jumpToFirstRow}
      aria-label="First"
      title="First row in the current result"
      disabled={!initialized || !$queryCountKnown || $totalFilteredRows === 0 || $appliedResultLoading || filterTimeout !== null}
    >
      <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M5 5v14m13-14-7 7 7 7" /></svg>
    </button>
    <button
      type="button"
      class="ghost"
      on:click={jumpToLastRow}
      aria-label="Last"
      title="Last row in the current result"
      disabled={!initialized || !$queryCountKnown || $totalFilteredRows === 0 || $appliedResultLoading || filterTimeout !== null}
    >
      <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M19 5v14M6 5l7 7-7 7" /></svg>
    </button>
    </div>
  </div>
  </FilterControls>

  {#if nearby}
    {@const duration = NEARBY_DURATIONS.find(item => item.minutes === nearby?.minutes)?.label}
    {@const start = formatDateTimeInColumn(nearby.start, $columnFormats[nearby.columnId])}
    {@const end = formatDateTimeInColumn(nearby.end, $columnFormats[nearby.columnId])}
    {@const scope = nearby.match ? `Same ${$columnLabels.get(nearby.match.columnId) ?? nearby.match.columnId}` : 'Entire file'}
    <div class="nearby-events" aria-label="Nearby events">
      <div class="nearby-scope">
        <strong>{scope} · {duration} around row #{nearby.rowIndex + 1}</strong>
        {#if nearby.match}
          {@const value = nearby.match.value.length > 128 ? `${nearby.match.value.slice(0, 128)}…` : nearby.match.value}
          <span title={value}>{value}</span>
        {/if}
        <span title={`${start} → ${end}`}>
          {$columnLabels.get(nearby.columnId) ?? nearby.columnId} ·
          {shortTimelineLabel(start)} → {shortTimelineLabel(end)}
        </span>
      </div>
      <button type="button" class="tool-button export-button" on:click={openExportDialog} disabled={$isExporting}
        aria-label="Export nearby events" title="Export nearby events to CSV">
        <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
          <path d="M12 4v11m0 0 4-4m-4 4-4-4M4 20h16" />
        </svg>
      </button>
      <button type="button" class="ghost compact-action" on:click={restoreOriginalSearch}>Back to original search</button>
    </div>
  {/if}
  {#if nearbyLoading}
    <div class="nearby-pending" role="status">Finding nearby events…</div>
  {/if}

  <ExpandedCellDialog nearbyActive={nearby !== null} on:notify={(e) => dispatch('notify', e.detail)} on:iocRule={event => void addCellIoc(event)} />

  <MemoEditorDialog bind:this={memoDialog} on:notify={(e) => dispatch('notify', e.detail)} />

  {#if exportSnapshot}
    <ExportDialog
      snapshot={exportSnapshot}
      on:close={() => (exportSnapshot = null)}
      on:export={(event) => void runExport(event.detail)}
    />
  {/if}

  <DataTable {columnWidths} {noteColumnWidth} {ensureRangeLoaded} bookmarkRowIndex={$bookmarkRowIndex}
    nearbyRowIndex={nearby?.rowIndex ?? null}
    on:nearby={(event) => void showNearby(event)}
    on:notify={(e) => dispatch('notify', e.detail)}
    on:iocRule={event => void addCellIoc(event)}
    on:noteWidth={changeNoteWidth}
    on:retry={() => void queries.retryFailedPage()}
    on:cancelSearch={queries.cancelResult}
    on:columnWidth={changeColumnWidth} on:columnFormat={changeColumnFormat}
    on:columnRule={(event) => void filterControls?.openRuleForColumn(event.detail.columnId)}
    on:columnGroup={(event) => void filterControls?.openGroupingForColumn(event.detail.columnId)} />
  {#if !nearby}
    <FilterStatus bind:height={filterStatusHeight} {temporary} on:clear={clearAllFilters} />
  {/if}
</section>

<style>
  .nearby-events { display: flex; align-items: center; gap: 6px; min-width: 0; }
  .nearby-scope { flex: 1; min-width: 0; display: flex; align-items: baseline; gap: 7px; flex-wrap: wrap; font-size: 11px; }
  .nearby-scope span { min-width: 0; color: var(--muted); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .nearby-events button { flex-shrink: 0; }
  .nearby-pending {
    position: fixed; right: 16px; bottom: 16px; z-index: 30; padding: 6px 9px;
    border: 1px solid var(--border); border-radius: 5px; background: var(--surface); color: var(--fg);
    pointer-events: none; font-size: 11px;
  }
</style>
