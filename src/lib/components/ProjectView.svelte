<script lang="ts">
  import Icon from "./Icon.svelte";
  import { saveProjectFile } from '../saveDestination';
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
  import { isWorkspaceHistoryShortcut } from '../utils/keyboard';
  import { takePendingCloseWarnings } from '../utils/toast';
  import { createFilterUpdates } from '../workspace/filterUpdates';
  import type { LoadProjectResponse } from '../types';
  import type { Backend, ExportProjectArgs, OpenGroupCsvArgs, SaveDateTimeFormat } from '../backend';
  import type { ExtractIntent, ExtractPending } from '../patterns/extractTypes';
  import { errorMessage } from '../errors';
  import { buildExportArgs, exportFileName } from '../exports/exportFlow';
  import './project-view.css';
  import './filters/filters.css';
  import './table/table.css';
  import './dialogs.css';
  import './menus.css';

  import type { GroupPanelSettings, SavedGroupPanel } from '../analysis/grouping';
  import type { ViewSaveNotice, WorkspaceSession } from '../workspace/session';
  import type { ExportOptions, ExportSnapshot } from '../table/state';
  import { clampRow } from '../table/virtualScroll';
  import { restoreViewportPosition, setHorizontalPosition } from '../table/tableViewport';
  import { createWorkspaceController } from "../workspace/controller";
  import { provideWorkspace } from "../workspace/context";
  import { createWorkspaceQuery } from "../workspace/query";
  import { createWorkspaceNavigation } from "../workspace/navigation";
  import { createWorkspaceView } from "../workspace/view";
  import type { NearbyIntent } from '../analysis/nearbyEvents';
  import type { createBulkEditor } from '../annotations/bulkAnnotation';

  export let canSearchLogs = true;
  export let getOpenLogs: () => OpenLog[] = () => [];

  export function canOpenTimeline(): boolean {
    return !closing && !analysisBusy && canAutoNavigate();
  }

  let pendingTimeline: (() => boolean) | null = null;
  export function openTimeline(current: () => boolean): boolean {
    if (!canOpenTimeline()) return false;
    if (initialized) investigation = { mode: 'timeline' };
    else pendingTimeline = current;
    return true;
  }

  export let jumpToSource: (target: RowTarget) => void = () => {};
  let investigation: Investigation | null = null;

  export function jumpFromLog(id: string, index: number, current = () => true) {
    if (projectDetail.project.meta.id !== id) return;
    const opener = document.activeElement;
    queueJump(async () => {
      if (!await navigation.jumpToSourceRow(index, current)) return;
      await tick();
      if (current() && $rowLocation?.rowIndex === index) dataTable?.focusSourceRow(index, opener);
    });
  }

  export let projectDetail: LoadProjectResponse;
  export let backend: Backend;
  export let reloadView = false;
  export let session: WorkspaceSession | null = null;
  export let bulkEditor: ReturnType<typeof createBulkEditor> | undefined = undefined;
  export let onSessionSnapshot: (session: WorkspaceSession, saving?: Promise<void>) => void = () => {};
  export let notifyViewSave: ViewSaveNotice;
  export let tabName: (id: string) => string;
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
    bulkEditor,
    currentViewRow,
    tabName,
  );
  provideWorkspace(workspace);
  const {
    goBack, goForward, historyRestore, setHistoryProject, projectDetail: projectDetailStore, backend: backendStore,
    visibleColumns, columnLabels, isExporting,
    totalRows, totalFilteredRows, resultStatus, queryError, flaggedCount,
    expandedCell, memoEditor, scrollLeft, pendingJump,
    bodyScrollEl, currentProjectId,
    viewGeneration, invalidateViewRequests, rowSelection, selectedCount, appliedFilters, sortKey, sortDirection,
    ruleHistoryKey, filterInputs, pendingFilters,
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
  let gotoRowInput: number | undefined;
  let lastSummaryFlagged = -1;
  let appliedDateTimeFormats = 'null';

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
    restoreViewport: async (filteredRowCount, isCurrent, position) => {
      const { logicalRow: savedRow, scrollLeft: savedLeft, viewport: savedViewport } = position;
      // Restore only after the spacer and column grid have their new dimensions.
      await tick();
      if (!isCurrent() || destroyed) return;
      const row = clampRow(savedRow, filteredRowCount);
      const body = get(bodyScrollEl);
      if (body && savedViewport?.totalRows === filteredRowCount) {
        // The vertical scrollbar can change the width and bring back the
        // horizontal scrollbar. Settle both before restoring the saved top.
        workspace.tableWidth.set(body.clientWidth);
        await tick();
        if (!isCurrent() || destroyed || body !== get(bodyScrollEl)) return;
        restoreViewportPosition(workspace, body, savedViewport);
      } else {
        applyScrollOffset(row, filteredRowCount);
      }
      if (savedLeft !== undefined) {
        view.markRestoredRow(savedRow, rowOffset());
        setHorizontalPosition(workspace, savedLeft);
      }
    },
    scopeChanged: () => { lastSummaryFlagged = -1; },
    summary: (committedFlagged) => emitSummary(committedFlagged),
    notify: (message) => dispatch('notify', { message, tone: 'error' }),
  });
  const { ensureRangeLoaded } = queries;

  $: projectDetailStore.set(projectDetail);
  $: backendStore.set(backend);

  // During the debounce the view and history already belong to the new filters,
  // even though the table still displays the outgoing result.
  function currentViewRow(): number {
    if ($pendingFilters?.resetScroll) return 0;
    return $pendingFilters?.restoredRow ?? queries.pendingPosition?.logicalRow ?? rowOffset();
  }
  const view = createWorkspaceView(workspace, {
    backend,
    isReady: () => initialized && !destroyed,
    persist: !temporary,
    groupPanel: () => filterControls?.snapshotGrouping() ?? (groupSettings
      ? { ...groupSettings, filter: workspace.snapshotGroupFilter() } : undefined),
    logicalRow: currentViewRow,
    scrollLeft: () => {
      if ($pendingFilters?.resetScroll) return 0;
      if (queries.pendingPosition?.scrollLeft !== undefined) return queries.pendingPosition.scrollLeft;
      const body = get(bodyScrollEl);
      return body?.isConnected ? body.scrollLeft : get(scrollLeft);
    },
    signature: () => queries.signature,
    notify: (message) => dispatch('notify', { message, tone: 'error' }),
    notifySave: notifyViewSave,
  });
  const { flushPersist, schedulePersist } = view;
  export const canFlushView = view.canFlush;
  export const captureViewport = view.captureViewport;
  view.watch();

  export function snapshotSession(): WorkspaceSession | null {
    const snapshot = view.snapshotSession();
    if (snapshot) {
      const cached = session?.projectId === snapshot.projectId ? session : null;
      snapshot.extractPanel = filterControls?.snapshotExtraction() ?? cached?.extractPanel;
      snapshot.analysisInputs = filterControls?.snapshotAnalysisInputs() ?? cached?.analysisInputs;
    }
    return snapshot;
  }

  export function unsavedDraftMessage(): string | null {
    if (memoDialog?.hasUnsavedChanges()) return 'Save or cancel your note before closing.';
    if (dataTable?.hasUnsavedDateTimeFormat()) return 'Apply or cancel your date/time format before closing.';
    if (filterControls?.hasUnsavedPattern()) return 'Save or cancel your pattern before leaving this project.';
    if (workspace.iocEditor.hasUnsavedChanges() && !workspace.iocEditor.isBusy()) {
      return 'Save or discard your IOC rules before leaving this project.';
    }
    return null;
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
    else if (filterControls?.hasUnsavedPattern()) filterControls.focusUnsavedPattern();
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
    filterUpdates.pause();
  }

  export async function flushForClose(): Promise<void> {
    const message = unsavedDraftMessage();
    if (message) throw new Error(message);
    closePrepared = true;
    view.suspendPersistence(true);
    await flushPersist(projectDetail.project.meta.id, 'close');
  }

  export async function saveBeforeTabClose(): Promise<void> {
    window.dispatchEvent(new Event('trivium-pause-gestures'));
    view.cancelScheduled();
    await flushPersist(projectDetail.project.meta.id, 'close');
  }

  export function markTabViewSaved(): void {
    closePrepared = true;
  }

  const isActive = () => initialized && !destroyed && !closing;
  const navigation = createWorkspaceNavigation(workspace, queries, {
    backend,
    isReady: isActive,
    notify: (message) => dispatch('notify', { message, tone: 'error' }),
  });
  const { location: rowLocation, rowOffset, applyScrollOffset, jumpToFirstRow, jumpToLastRow, queueJump, cancelNavigation } = navigation;
  $: if (initialized && !closing && $resultStatus !== 'pending' && $pendingJump) {
    navigation.runQueuedJump();
  }
  const jumpToEnteredRow = (number: number | undefined) => queueJump(() => navigation.jumpToEnteredRow(number));
  const filterUpdates = createFilterUpdates(workspace, queries, { currentViewRow, cancelNavigation, isActive });
  const { clearAllFilters } = filterUpdates;
  const jumpToBookmark = (event: CustomEvent<number>) => navigation.jumpToBookmark(event.detail, filterUpdates.showBookmarkContext);

  $: if (closing !== persistenceWasClosing) {
    persistenceWasClosing = closing;
    if (closing) pauseForClose();
    else {
      closePrepared = false;
      view.suspendPersistence(false);
      if (initialized) {
        schedulePersist();
        filterUpdates.resume();
      }
    }
  }

  const applyProjectDetail = async (detail: LoadProjectResponse) => {
    appliedDateTimeFormats = JSON.stringify(detail.project.meta.datetime_formats ?? null);
    // Any response from the previous project or screen must be ignored from here on.
    invalidateViewRequests();
    const generation = get(viewGeneration);
    const projectId = detail.project.meta.id;
    queries.cancel();
    initialized = false;
    filterUpdates.reset();
    groupSettings = undefined;
    groupRestore = null;
    const cached = session?.projectId === projectId ? session : null;
    currentProjectId.set(projectId);
    workspace.iocEditor.initialize(projectId, detail.iocs);
    setHistoryProject(projectId);

    workspace.columnWidths.initialize(detail);
    view.restoreControls(null);
    appliedFilters.set(get(filterInputs));

    const restored = await view.loadSavedView(detail, cached, () =>
      !destroyed && generation === get(viewGeneration) && get(currentProjectId) === projectId, reloadView);
    if (!restored) return;
    const { saved, session: tabSession } = restored;
    if (saved || tabSession) view.restoreControls(saved, tabSession);
    const savedRow = saved?.logicalRow ?? 0;
    groupSettings = saved?.groupPanel;
    groupRestore = saved?.groupPanel ?? null;
    const filters = filterUpdates.initialize(savedRow, tabSession?.history);
    const savedResult = tabSession?.selectionSignature === workspace.querySignature(filters) ? tabSession : null;
    const savedLeft = tabSession?.scrollLeft ?? 0;
    const canLoadRows = queries.initialize(filters, savedResult?.cancelledSearchPage,
      { logicalRow: savedRow, viewport: savedResult?.viewport, scrollLeft: savedLeft });
    if (savedResult) {
      rowSelection.set(savedResult.rowSelection);
      if (get(selectedCount) > 0) queries.invalidateSelection();
    }
    expandedCell.set(null);
    memoEditor.set(null);
    flaggedCount.set(detail.project.meta.flagged_records);
    // The saved logical row is authoritative; the pixel offset derived from the
    // project total is only an estimate until the first page returns the
    // filtered count.
    setHorizontalPosition(workspace, 0);
    scrollLeft.set(savedLeft);
    applyScrollOffset(savedRow, detail.project.meta.total_records);
    initialized = true;
    if (pendingTimeline?.() && canOpenTimeline()) investigation = { mode: 'timeline' };
    pendingTimeline = null;
    await tick();
    if (destroyed || generation !== get(viewGeneration)) return;
    view.markRestored(tabSession);
    if (!tabSession && view.canFlush(projectId)) takePendingCloseWarnings(new Set([projectId]));
    schedulePersist();
    if (!closing && canLoadRows) queries.requestViewportPage().catch((error) => {
      console.error('[debug] applyProjectDetail first page failed:', error);
    });
  };

  $: if (projectDetail && projectDetail.project.meta.id !== $currentProjectId) {
    void applyProjectDetail(projectDetail);
  }

  $: if (initialized && !closing && projectDetail.project.meta.id === $currentProjectId) {
    const formats = JSON.stringify(projectDetail.project.meta.datetime_formats ?? null);
    if (formats !== appliedDateTimeFormats) {
      appliedDateTimeFormats = formats;
      cancelNavigation();
      filterUpdates.flush('formats');
    }
  }

  $: if (initialized) filterUpdates.observe($filterInputs, $ruleHistoryKey, $sortKey, $sortDirection, $historyRestore);

  const closeCell = () => expandedCell.set(null);

  const submitSearch = async (event?: CustomEvent<void>) => {
    const projectId = $currentProjectId;
    // Let bound inputs and the filter observer publish their latest snapshot.
    await tick();
    if (!initialized || destroyed || closing || projectId !== $currentProjectId) return;
    filterUpdates.flush();
    if (!get(queryError)?.cancelled && event?.type !== 'retry') return;
    const target = $rowLocation;
    const opener = document.activeElement;
    const missing = target && !target.bookmark && !get(workspace.rowsCache).has(target.rowIndex);
    await queries.retryFailedPage();
    if (!missing) return;
    await tick();
    if (!destroyed && !closing && $rowLocation === target) dataTable?.focusSourceRow(target.rowIndex, opener);
  };

  const addCellIoc = async (event: CustomEvent<import('../ipcValues').CellLiteral>) => {
    const { projectId, columnId } = event.detail;
    if (destroyed || closing || projectId !== $currentProjectId || !projectDetail.columns.includes(columnId)) return;
    if (workspace.iocEditor.isBusy()) {
      dispatch('notify', { message: 'Wait for the IOC operation to finish.', tone: 'error' });
      return;
    }
    try {
      const existingDraft = get(workspace.iocEditor.state).draftId;
      if (await filterControls?.openIocEditor(event.detail) && existingDraft) {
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
    filterUpdates.flush();
    const rows = workspace.captureRows(get(selectedCount) ? 'selection' : 'filtered');
    if (typeof rows === 'string') {
      dispatch('notify', { message: rows, tone: 'error' });
      return;
    }
    const labelsFor = (ids: string[] = []) => new Map(ids.map(id => [id, $columnLabels.get(id) ?? id]));
    exportSnapshot = {
      ...rows,
      totalRows: projectDetail.project.meta.total_records,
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
    const sourceName = workspace.sourceName(projectDetail.project.meta);
    const isCurrent = () => !destroyed && generation === get(viewGeneration)
      && projectId === get(currentProjectId);
    exportStage = 'destination';
    try {
      await saveProjectFile({
        kind: 'project', projectId, sourceName, isCurrent, suggestedName: exportFileName(projectName),
        write: destination => {
          exportStage = 'running';
          const args = buildExportArgs(projectId, snapshot, options, destination);
          return runProjectExport({ ...args, allowOverwrite: true }, sourceName);
        },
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
    if (isWorkspaceHistoryShortcut(event)) {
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
    const snapshot = snapshotSession();
    if (snapshot) {
      const saving = closePrepared || temporary ? undefined : flushPersist(snapshot.projectId, 'switch', snapshot.view);
      onSessionSnapshot(snapshot, saving);
    }
    destroyed = true;
    workspace.dispose();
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
  <FilterControls bind:this={filterControls}
    {extractPending} {extractError} {analysisBusy}
    extractSession={session?.projectId === projectDetail.project.meta.id ? session.extractPanel ?? null : null}
    analysisSession={session?.projectId === projectDetail.project.meta.id ? session.analysisInputs ?? null : null}
    groupSession={groupRestore}
    groupReady={initialized}
    resultReady={initialized && $resultStatus === 'ready'}
    on:extract={(event) => dispatch('extract', event.detail)}
    on:openResults={(event) => dispatch('openGroupResults', event.detail)}
    jumpToGroupOccurrence={navigation.jumpToResultRow}
    on:jump={jumpToBookmark}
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

  <MemoEditorDialog bind:this={memoDialog} on:close={event => dataTable?.focusNote(event.detail)}
    on:notify={(e) => dispatch('notify', e.detail)} />

  {#if exportSnapshot}
    <ExportDialog
      snapshot={exportSnapshot}
      on:close={() => (exportSnapshot = null)}
      on:export={(event) => void runExport(event.detail)}
    />
  {/if}

  {#if investigation && initialized}
    <InvestigationDialog {investigation} {projectDetail} {backend} {closing}
      logs={getOpenLogs().map(log => log.id === projectDetail.project.meta.id
        ? { ...log, view: view.buildViewState(0) } : log)}
      on:close={() => investigation = null}
      on:submit={event => dispatch('openLogResults', event.detail)}
      on:jump={event => jumpToSource(event.detail)} />
  {/if}
  <DataTable {analysisBusy} {canSearchLogs} bind:this={dataTable} on:investigate={event => investigation = event.detail} {closing} {ensureRangeLoaded} {saveDateTimeFormat} rowLocation={$rowLocation}
    on:nearby={(event) => dispatch('openNearbyResults', event.detail)}
    on:notify={(e) => dispatch('notify', e.detail)}
    on:iocRule={event => void addCellIoc(event)}
    on:retry={submitSearch}
    on:cancelSearch={queries.cancelResult}
    on:columnRule={(event) => void filterControls?.openRuleForColumn(event.detail.columnId)}
    on:columnGroup={(event) => void filterControls?.openGroupingForColumn(event.detail.columnId, event.detail.keyboard)} />
  <FilterStatus bind:height={filterStatusHeight} {temporary} on:clear={clearAllFilters} />
</section>
