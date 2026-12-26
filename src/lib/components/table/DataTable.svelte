<script lang="ts">
  import { formatCount } from '../../utils/formatCount';
  import Icon from '../Icon.svelte';
  import { createEventDispatcher, onMount, tick } from 'svelte';
  import { get } from 'svelte/store';
  import { tableColumnLayout, visibleTableColumns } from '../../columns/columnWindow';
  import type { TableColumn } from '../../columns/columnWindow';
  import { recycleSlots } from '../../table/renderSlots';
  import type { RenderSlot } from '../../table/renderSlots';
  import { trackColumnDrag, type ColumnDrop } from '../../columns/columnDrag';
  import { focusIfLost, isHistoryShortcut, isTabKey } from '../../utils/keyboard';
  import type { CellLiteral } from '../../ipcValues';
  import { protectRecycledActivation } from '../../table/recycledActivation';
  import { moveDisplayColumn } from '../../columns/columnLayoutActions';
  import { visibleColumnWidth, visibleColumnWidths } from '../../columns/columnAutoFit';
  import { errorMessage } from '../../errors';
  import { MAX_COMPARE_ROWS } from '../../generated/engine';
  import { columnBadge, type ColumnDisplayFormat } from '../../columns/columnDisplay';
  import TableRow from './TableRow.svelte';
  import ColumnResizeHandle from './ColumnResizeHandle.svelte';
  import { annotationColumnLayout, frozenColumnViewport, horizontalScrollForColumn } from '../../columns/frozenColumns';
  import {
    ROW_HEIGHT, SELECT_COL_WIDTH, INDEX_COL_WIDTH, FLAG_COL_WIDTH, MEMO_COL_WIDTH,
    MIN_MEMO_WIDTH, MIN_DATA_WIDTH, MAX_DATA_WIDTH, clampDataWidth, BUFFER,
  } from '../../table/state';
  import type { CachedRow, VirtualRow } from '../../table/state';
  import type { Cell } from '../../types';
  import type { SaveDateTimeFormat } from '../../backend';
  import { isRowSelected } from '../../table/selection';
  import CellContextMenu from './CellContextMenu.svelte';
  import NearbyEventsDialog from '../analysis/NearbyEventsDialog.svelte';
  import { deferredTimeColumns, nearbyTimeColumns } from '../../analysis/nearbyEvents';
  import type { NearbyIntent } from '../../analysis/nearbyEvents';
  import ColumnContextMenu from './ColumnContextMenu.svelte';
  import DecodeDialog from './DecodeDialog.svelte';
  import DateTimeFormatDialog from './DateTimeFormatDialog.svelte';
  import WallpaperLayer from '../app/WallpaperLayer.svelte';

  import {
    logicalRowAt,
    maxScrollTop,
    scrollTopForRow,
    scrollTopToRevealRow,
    virtualWindow
  } from '../../table/virtualScroll';
  import { useWorkspace } from "../../workspace/context";
  import { tableTextSize } from '../../appearance/tableTextSize';
  const {
    rowsCache, pendingPages, totalRows, totalFilteredRows, filteredFlaggedCount, visibleColumns,
    orderedColumns, columnOrder, columnKinds, columnFormats, columnWindow, pageColumns,
    sortKey, sortDirection, bodyScrollEl, headerScrollEl, viewportHeight, scrollTop, scrollLeft, rowHeight,
    tableWidth, projectDetail, columnLabels, toggleSort,
    positionToRowIndex, largePages, overflowPages, pageSize, rowSelection, selectedCount, selectionReady, captureRows,
    selectAllRows, pendingJump, interruptJump, searchColumns, hiddenColumns, frozenThrough, expandedCell,
    appliedResultLoading, appliedFilters, viewGeneration, queryCountKnown, queryError,
    backend, createReadScope, analysisQuery, resultStatus,
  } = useWorkspace();

  export let canSearchLogs = true;
  export let analysisBusy = false;
  export let closing = false;
  export let columnWidths: Map<string, number> = new Map();
  export let noteColumnWidth = MEMO_COL_WIDTH;
  export let rowLocation: import('../../workspace/navigation').RowLocation | null = null;
  export let ensureRangeLoaded: (start: number, end: number) => void = () => {};
  export let saveDateTimeFormat: SaveDateTimeFormat;
  const dispatch = createEventDispatcher<{
    investigate: import('../../analysis/logs').Investigation;
    notify: { message: string; tone: 'success' | 'error' };
    columnRule: { columnId: string };
    columnGroup: { columnId: string; keyboard: boolean };
    columnWidth: { columnId: string; width: number };
    columnWidths: Map<string, number>;
    noteWidth: { width: number };
    columnFormat: { columnId: string; format: 'original' | ColumnDisplayFormat };
    retry: void;
    cancelSearch: void;
    iocRule: CellLiteral;
    nearby: NearbyIntent;
  }>();

  type CellMenuState = {
    projectId: string;
    rowIndex: number;
    columnId: string;
    preview: Cell | undefined;
    timeColumns: string[];
    validTimeColumns: string[];
    unloadedTimeColumns: string[];
    x: number;
    y: number;
  };
  type ColumnOwner = { projectId: string; columnId: string; trigger: HTMLElement };

  let cellMenu: CellMenuState | null = null;
  let nearbyDialog: CellMenuState | null = null;
  let restoringTableFocus = false;
  let tabFocusPending = false;
  let columnMenu: (ColumnOwner & { x: number; y: number }) | null = null;
  let columnDialog: (ColumnOwner & { kind: 'datetime' | 'decode' }) | null = null;
  let dateTimeEditor: DateTimeFormatDialog | undefined;
  export function hasUnsavedDateTimeFormat(): boolean { return dateTimeEditor?.hasUnsavedChanges() ?? false; }
  export function focusDateTimeFormat(): void { dateTimeEditor?.focusDraft(); }
  let virtualRows: VirtualRow[] = [];
  let resizeObserver: ResizeObserver | null = null;
  let observedScrollEl: HTMLDivElement | null = null;
  let resizeFrame: number | null = null;
  let horizontalScrollEl: HTMLDivElement | null = null;
  let selectAllEl: HTMLInputElement | null = null;
  let renderedColumns: readonly TableColumn[] = [];
  let rowSlots: readonly RenderSlot<VirtualRow>[] = [];
  let focusedColumnId: string | null = null;
  let resizingColumnId: string | null = null;
  let scrollFrame: number | null = null;
  let pendingScrollEl: HTMLDivElement | null = null;
  let draggedColumnId: string | null = null;
  let dropTarget: ColumnDrop | null = null;
  let columnDrag: { projectId: string; generation: number; columnId: string; cancel(): void } | null = null;
  let suppressSortClick = false;
  let previousRowHeight = get(rowHeight);
  let resizingRows = false;
  let rowResizeRevision = 0;
  $: deferredTimes = deferredTimeColumns($visibleColumns, $pageColumns, $columnKinds);
  $: hasDatetimeColumn = Boolean(deferredTimes?.size) || Object.values($columnKinds).includes('datetime');

  const resizeRows = async (height: number) => {
    const previous = previousRowHeight;
    previousRowHeight = height;
    const ticket = ++rowResizeRevision;
    const body = get(bodyScrollEl), total = get(totalFilteredRows);
    if (!body?.isConnected || !total || get(appliedResultLoading)) {
      resizingRows = false;
      return;
    }
    const anchor = logicalRowAt(body.scrollTop, total, body.clientHeight, previous);
    const top = get(scrollTop), filters = get(appliedFilters), generation = get(viewGeneration);
    const sorting = [get(sortKey), get(sortDirection)].join(':');
    syncHeader(body.scrollLeft);
    if (scrollFrame !== null) cancelAnimationFrame(scrollFrame);
    scrollFrame = null;
    pendingScrollEl = null;
    resizingRows = true;
    try {
      // Commit the new spacer height before moving inside its scroll range.
      await tick();
      if (ticket !== rowResizeRevision || body !== get(bodyScrollEl) || !body.isConnected
        || total !== get(totalFilteredRows) || get(appliedResultLoading)
        || filters !== get(appliedFilters) || generation !== get(viewGeneration)
        || sorting !== [get(sortKey), get(sortDirection)].join(':') || top !== get(scrollTop)) return;
      body.scrollTop = scrollTopForRow(anchor, total, body.clientHeight, height);
      scrollTop.set(body.scrollTop);
    } finally {
      if (ticket === rowResizeRevision) resizingRows = false;
    }
  };
  $: if ($rowHeight !== previousRowHeight) void resizeRows($rowHeight);

  $: annotationLayout = annotationColumnLayout(noteColumnWidth, $tableWidth, $visibleColumns.length > 0);
  $: stickyWidth = annotationLayout.pinnedWidth;
  $: columnLayout = tableColumnLayout($orderedColumns, $visibleColumns,
    $visibleColumns.map(column => clampDataWidth(columnWidths.get(column) ?? MIN_DATA_WIDTH)), $frozenThrough, annotationLayout.dataStart);
  $: lastFrozen = columnLayout.columns[columnLayout.frozenCount - 1]?.id ?? null;
  $: focusedColumn = focusedColumnId ? columnLayout.byId.get(focusedColumnId) : undefined;
  $: frozenViewport = {
    ...frozenColumnViewport(columnLayout, stickyWidth, $tableWidth, $scrollLeft,
      focusedColumn?.frozen ? undefined : focusedColumn?.width),
    pinnedWidth: stickyWidth,
  };
  $: {
    const next = visibleTableColumns(columnLayout, $scrollLeft, $tableWidth, frozenViewport, renderedColumns, 2,
      [focusedColumnId, columnDrag?.columnId ?? null, resizingColumnId]);
    if (next !== renderedColumns) {
      renderedColumns = next;
      columnWindow.set(next);
    }
  }
  $: effectiveTableWidth = Math.max(columnLayout.width, $tableWidth);
  // Both mirrors need the body's usable width, excluding any vertical scrollbar.
  $: viewportWidth = $tableWidth > 0 ? `${$tableWidth}px` : undefined;
  $: horizontalMaximum = Math.max(0, effectiveTableWidth - $tableWidth);
  // Until rAF publishes the body's latest offset, the store is intentionally
  // older. Feeding it through the external scrollbar would undo that gesture.
  $: if (!pendingScrollEl && horizontalScrollEl && horizontalScrollEl.scrollLeft !== $scrollLeft) {
    const footer = horizontalScrollEl;
    footer.scrollLeft = $scrollLeft;
  }
  $: gridTemplate = [
    `${SELECT_COL_WIDTH}px`,
    `${INDEX_COL_WIDTH}px`,
    `${FLAG_COL_WIDTH}px`,
    `${annotationLayout.noteWidth}px`,
    ...columnLayout.columns.map(({ width }) => `${width}px`)
  ].join(' ');

  // Set CSS variables to specify sticky column positions
  $: if (typeof document !== 'undefined') {
    document.documentElement.style.setProperty('--sticky-index', `${SELECT_COL_WIDTH}px`);
    document.documentElement.style.setProperty('--sticky-flag', `${SELECT_COL_WIDTH + INDEX_COL_WIDTH}px`);
    document.documentElement.style.setProperty('--sticky-memo', `${SELECT_COL_WIDTH + INDEX_COL_WIDTH + FLAG_COL_WIDTH}px`);
    document.documentElement.style.setProperty('--sticky-data', `${stickyWidth}px`);
  }

  // The applied QuerySpec result is the only source for the table's row count.
  $: effectiveTotalRows = $totalFilteredRows;
  $: windowGeometry = virtualWindow(
    $scrollTop,
    effectiveTotalRows,
    $viewportHeight,
    BUFFER,
    $rowHeight,
  );
  $: startIndex = windowGeometry.start;
  $: endIndex = windowGeometry.end;
  $: offsetY = windowGeometry.innerTop;
  $: totalHeight = windowGeometry.height;
  $: visiblePage = Math.floor(windowGeometry.visibleStart / $pageSize);
  $: if (!resizingRows && $queryCountKnown) {
    // The explicit first query establishes the result count. Once known, a
    // settled edit can unblock an adjacent page without changing this range.
    $largePages;
    $pageSize;
    visiblePage;
    ensureRangeLoaded(startIndex, endIndex);
  }
  $: if (!resizingRows && !pendingScrollEl && $bodyScrollEl
    && maxScrollTop(effectiveTotalRows, $viewportHeight, $rowHeight) >= $scrollTop
    && Math.abs($bodyScrollEl.scrollTop - $scrollTop) > 1) {
    $bodyScrollEl.scrollTop = $scrollTop;
  }
  // A filter can shrink the result set while the viewport is near the old end.
  // Pull both the store and the scroll element back inside the new physical
  // range so the space below the last row is not left as a blank spacer. Wait
  // until pending page requests settle: on project load the count is briefly 0
  // while the saved scroll offset is being restored, and clamping then would
  // lose it.
  $: {
    const maxScroll = maxScrollTop(effectiveTotalRows, $viewportHeight, $rowHeight);
    if (!resizingRows && $queryCountKnown && !$appliedResultLoading && $pendingPages.size === 0 && $scrollTop > maxScroll) {
      scrollTop.set(maxScroll);
      if ($bodyScrollEl && $bodyScrollEl.scrollTop !== maxScroll) {
        $bodyScrollEl.scrollTop = maxScroll;
      }
    }
  }
  $: projectId = $projectDetail?.project.meta.id ?? '';
  $: if (columnDrag && (columnDrag.projectId !== projectId || columnDrag.generation !== $viewGeneration)) columnDrag.cancel();
  const headerActivationIdentity = (target: EventTarget | null) => ({
    projectId, rowIndex: null,
    columnId: target instanceof Element ? target.closest<HTMLElement>('[data-column-id]')?.dataset.columnId ?? null : null,
  });
  $: if (cellMenu && cellMenu.projectId !== projectId) {
    cellMenu = null;
  }
  $: if (nearbyDialog && nearbyDialog.projectId !== projectId) nearbyDialog = null;
  $: if (columnMenu && columnMenu.projectId !== projectId) columnMenu = null;
  $: if (columnDialog && columnDialog.projectId !== projectId) columnDialog = null;

  const openNearbyDialog = () => {
    if (closing || !cellMenu?.timeColumns.length || cellMenu.projectId !== projectId) return;
    nearbyDialog = cellMenu;
    cellMenu = null;
  };

  const columnElement = (root: HTMLElement | null, column: string | undefined, selector = '.column-heading') =>
    [...(root?.querySelectorAll<HTMLElement>(selector) ?? [])].find(element => element.dataset.columnId === column);

  const restoreTableFocus = (trigger: HTMLElement) => {
    // Both cells and headers reveal their column on ordinary keyboard focus.
    restoringTableFocus = true;
    try {
      trigger.focus({ preventScroll: true });
    } finally {
      restoringTableFocus = false;
    }
  };

  const renderedRow = (index: number) => $bodyScrollEl?.querySelector<HTMLElement>(`.data-row[data-row-index="${index}"]`);

  function visibleRow(rowIndex: number, fallbackPosition?: number) {
    const { visibleStart, visibleEnd } = windowGeometry;
    const row = renderedRow(rowIndex);
    const position = Number(row?.dataset.position);
    if (row && position >= visibleStart && position < visibleEnd) return row;
    if (fallbackPosition === undefined || visibleStart >= visibleEnd) return null;
    const nearest = Math.max(visibleStart, Math.min(fallbackPosition, visibleEnd - 1));
    return $bodyScrollEl?.querySelector<HTMLElement>(`.data-row[data-position="${nearest}"][data-row-index]`) ?? null;
  }

  export function focusNote(rowIndex: number) {
    focusIfLost(visibleRow(rowIndex)?.querySelector<HTMLElement>('.memo-button'), $bodyScrollEl);
  }

  function visibleRowControl(rowIndex: number, columnId?: string, fallbackPosition?: number) {
    const row = visibleRow(rowIndex, fallbackPosition);
    if (!row) return;
    const visible = visibleTableColumns(columnLayout, $scrollLeft, $tableWidth, frozenViewport, [], 0);
    const column = visible.find(item => item.id === columnId) ?? visible[0];
    return columnElement(row, column?.id, 'button.cell[data-column-id]') ?? row.querySelector('input');
  }

  export function focusSourceRow(rowIndex: number, opener: Element | null) {
    const active = document.activeElement;
    // Recycling blurs the old cell even when its DOM node stays connected.
    if (active !== opener && active !== document.body) return;
    const control = visibleRowControl(rowIndex, opener?.closest<HTMLElement>('[data-column-id]')?.dataset.columnId);
    if (control) restoreTableFocus(control);
  }

  // A delayed annotation refresh can remove the focused cell after the dialog closes.
  $: if (!$queryCountKnown && !$pendingJump && $bodyScrollEl && document.activeElement instanceof HTMLElement
    && $bodyScrollEl.contains(document.activeElement)) restoreTableFocus($bodyScrollEl);

  onMount(() => {
    let origin: { projectId: string; rowIndex: number; columnId: string; position?: number; opener: Element | null } | null = null;
    // Restore synchronously so a source jump can take over from this cell.
    return expandedCell.subscribe(detail => {
      if (detail && !origin) {
        const { projectId, rowIndex, columnId } = detail;
        const row = renderedRow(rowIndex);
        // A source link outside the filtered result opens details directly from the project tab.
        origin = { projectId, rowIndex, columnId, position: row ? Number(row.dataset.position) : undefined,
          opener: row ? null : document.activeElement };
      }
      if (detail || !origin) return;
      const from = origin;
      origin = null;
      if (from.projectId !== $projectDetail?.project.meta.id || !$bodyScrollEl) return;
      const active = document.activeElement;
      if (active && active !== document.body && !active.closest('.row-detail-dialog')) return;
      const { opener } = from;
      const control = opener instanceof HTMLElement && opener.isConnected && opener !== document.body && !$bodyScrollEl.contains(opener)
        ? opener : visibleRowControl(from.rowIndex, from.columnId, from.position);
      restoreTableFocus(control ?? $bodyScrollEl);
    });
  });

  const restoreRowControlFocus = (owner: CellMenuState | null) => {
    if (!owner || owner.projectId !== projectId || !$bodyScrollEl) return;
    // Row-number buttons have no column id.
    const control = columnElement(visibleRow(owner.rowIndex), owner.columnId || undefined, 'button.cell');
    restoreTableFocus(control ?? $bodyScrollEl);
  };

  const closeCellMenu = (restoreFocus: boolean) => {
    const owner = cellMenu;
    cellMenu = null;
    if (restoreFocus) restoreRowControlFocus(owner);
  };

  const closeNearbyDialog = () => {
    const owner = nearbyDialog;
    nearbyDialog = null;
    restoreRowControlFocus(owner);
  };

  const submitNearbyDialog = (intent: NearbyIntent) => {
    closeNearbyDialog();
    if (!closing && intent.projectId === projectId) {
      const pattern = $projectDetail?.project.meta.datetime_formats?.[intent.columnId] ?? null;
      dispatch('nearby', { ...intent, expectedDatetimeFormats: { [intent.columnId]: pattern } });
    }
  };

  const openCellMenu = (event: MouseEvent | KeyboardEvent, row: CachedRow, column = '') => {
    interruptJump();
    event.preventDefault();
    event.stopPropagation();
    if (!projectId) return;
    const cell = row.cells[column];
    if (column && !cell) return;
    const timeColumns = nearbyTimeColumns($projectDetail?.columns ?? [], $columnKinds, column, row.cells, $hiddenColumns, deferredTimes);
    focusedColumnId = column || null;
    columnMenu = null;
    if ((!cell || cell.kind === 'missing') && !timeColumns.length) {
      cellMenu = null;
      return;
    }
    const trigger = event.currentTarget as HTMLElement;
    const rect = trigger.getBoundingClientRect();
    cellMenu = {
      projectId,
      rowIndex: row.row_index,
      columnId: column,
      preview: cell,
      timeColumns,
      validTimeColumns: timeColumns.filter(candidate => row.cells[candidate]?.datetime_nanos != null),
      unloadedTimeColumns: timeColumns.filter(candidate => !Object.hasOwn(row.cells, candidate)),
      x: event instanceof MouseEvent && event.clientX ? event.clientX : rect.left,
      y: event instanceof MouseEvent && event.clientY ? event.clientY : rect.bottom,
    };
  };

  const openColumnMenu = (event: MouseEvent | KeyboardEvent, columnId: string) => {
    event.preventDefault();
    event.stopPropagation();
    if (!projectId) return;
    focusedColumnId = columnId;
    const trigger = event.currentTarget as HTMLElement;
    const rect = trigger.getBoundingClientRect();
    cellMenu = null;
    columnMenu = {
      projectId, columnId, trigger,
      x: event instanceof MouseEvent && event.clientX ? event.clientX : rect.left,
      y: event instanceof MouseEvent && event.clientY ? event.clientY : rect.bottom,
    };
  };

  const restoreColumnFocus = (owner: ColumnOwner | null) => {
    if (owner?.projectId === projectId && owner.trigger.isConnected
      && owner.trigger.closest<HTMLElement>('[data-column-id]')?.dataset.columnId === owner.columnId) {
      restoreTableFocus(owner.trigger);
    }
  };
  const closeColumnMenu = (restoreFocus: boolean) => {
    const owner = columnMenu;
    columnMenu = null;
    if (restoreFocus) restoreColumnFocus(owner);
  };

  function decodeSamples(id: string, rows: VirtualRow[], start: number, end: number) {
    const samples = new Map<string, Cell>();
    for (const { position, row } of rows) {
      if (position < start || position >= end) continue;
      const cell = row?.cells[id];
      if (cell?.text) samples.set(cell.text, cell);
    }
    return [...samples.values()];
  }

  const openColumnDialog = (kind: 'datetime' | 'decode') => {
    if (closing || columnMenu?.projectId !== projectId) return;
    columnDialog = { ...columnMenu, kind };
    columnMenu = null;
  };

  const closeColumnDialog = () => {
    const owner = columnDialog;
    columnDialog = null;
    restoreColumnFocus(owner);
  };

  const columnHeaderKey = (event: KeyboardEvent, columnId: string) => {
    if (event.key === 'F2' && !event.altKey && !event.ctrlKey && !event.metaKey && !event.shiftKey) {
      event.preventDefault(); event.stopPropagation(); void focusColumnResize(columnId); return;
    }
    if (event.key === 'ContextMenu' || event.key === 'ArrowDown' || (event.shiftKey && event.key === 'F10')) {
      openColumnMenu(event, columnId);
    }
  };

  const searchColumn = (columnId: string) => {
    searchColumns.set([columnId]);
    columnMenu = null;
    document.querySelector<HTMLTextAreaElement>('[aria-label="Search rows"]')?.focus();
  };

  const hideColumn = async (columnId: string) => {
    const detail = get(projectDetail);
    if (!detail?.columns.includes(columnId)) return;
    const previousIndex = get(visibleColumns).indexOf(columnId);
    const nextHidden = new Set(get(hiddenColumns));
    nextHidden.add(columnId);
    hiddenColumns.set(nextHidden);
    columnMenu = null;
    await tick();
    if (get(projectDetail)?.project.meta.id === detail.project.meta.id) {
      const remaining = get(visibleColumns);
      const next = remaining[Math.min(previousIndex, remaining.length - 1)];
      if (next) await focusHeaderColumn(next);
      else document.querySelector<HTMLButtonElement>('[aria-label="Choose visible columns"]')?.focus();
    }
  };
  const freezeColumn = async (columnId: string) => {
    if (!$projectDetail?.columns.includes(columnId)) return;
    frozenThrough.set(columnId);
    columnMenu = null;
    await tick();
    await focusHeaderColumn(columnId);
  };
  const unfreezeColumns = async () => {
    const columnId = columnMenu?.columnId;
    frozenThrough.set(''); columnMenu = null;
    await tick();
    if (columnId) await focusHeaderColumn(columnId);
  };

  const moveColumn = async (columnId: string, target: string, after = false) => {
    const order = get(orderedColumns);
    const next = moveDisplayColumn(order, columnId, target, after);
    columnMenu = null;
    if (next === order) return;
    columnOrder.set([...next]);
    await tick();
    await focusHeaderColumn(columnId);
  };
  const focusColumnResize = async (columnId: string) => {
    await focusHeaderColumn(columnId);
    const handle = columnElement(get(headerScrollEl), columnId)
      ?.querySelector<HTMLElement>('.column-resize-handle');
    if (!handle) return;
    revealResizeHandle(handle, columnId);
    handle.focus({ preventScroll: true });
  };
  const resizeKeydown = (event: KeyboardEvent, columnId: string, index: number) => {
    if (event.defaultPrevented) { void revealAfterResize(event, columnId); return; }
    if (event.key === 'Escape') {
      event.preventDefault(); event.stopPropagation(); void focusHeaderColumn(columnId);
    } else columnTab(event, index);
  };
  const trackColumnResize = (columnId: string, active: boolean) => {
    if (active || resizingColumnId === columnId) resizingColumnId = active ? columnId : null;
  };
  const fitColumn = (columnId: string | null) => {
    const body = get(bodyScrollEl), header = get(headerScrollEl);
    if (!body?.isConnected || !header || !get(queryCountKnown)) return;
    const heading = columnId === null ? header.querySelector<HTMLElement>('.note-heading')
      : columnElement(header, columnId);
    if (!heading) return;
    const width = visibleColumnWidth(body, heading, columnId,
      columnId === null ? MIN_MEMO_WIDTH : MIN_DATA_WIDTH, columnId === null ? annotationLayout.maxNoteWidth : MAX_DATA_WIDTH);
    if (columnId === null) dispatch('noteWidth', { width });
    else dispatch('columnWidth', { columnId, width });
  };
  const fitReads = createReadScope();
  let fittingColumns = false;
  $: canFitColumns = !!columnMenu && !closing && !fittingColumns && $resultStatus === 'ready'
    && windowGeometry.visibleStart < windowGeometry.visibleEnd && virtualRows.length > 0
    && virtualRows.every(({ position, row }) => row || position < windowGeometry.visibleStart || position >= windowGeometry.visibleEnd);
  const fitColumns = async () => {
    const body = $bodyScrollEl, header = $headerScrollEl, api = $backend;
    if (!canFitColumns || !body?.isConnected || !header || columnMenu?.projectId !== projectId) return;
    closeColumnMenu(true);
    const owner = projectId, generation = $viewGeneration, query = $analysisQuery;
    const layout = columnLayout, formats = $columnFormats, labels = $columnLabels;
    const top = body.scrollTop, height = body.clientHeight, scale = $tableTextSize;
    const current = () => !closing && body.isConnected && body === $bodyScrollEl && generation === $viewGeneration
      && owner === projectId && query === $analysisQuery && $resultStatus === 'ready'
      && layout === columnLayout && formats === $columnFormats && labels === $columnLabels
      && scale === $tableTextSize && top === body.scrollTop && height === body.clientHeight;
    fittingColumns = true;
    try {
      const widths = await visibleColumnWidths({
        viewport: body, header, columns: $visibleColumns, labels, formats, sortKey: $sortKey, cache: $rowsCache,
        read: async (offset, limit, pageColumns) => {
          if (!api || !current()) return;
          const page = await fitReads.runUntilCancelled('fit', api, requestId => api.queryProjectRows({
            ...query, projectId: owner, offset, limit, pageColumns, requestId,
          }));
          if (!page || !current()) return;
          if (page.offset !== offset || page.result_token !== query.expectedResultToken) {
            throw new Error('The visible rows changed. Try auto-fit again.');
          }
          return page.rows;
        },
      });
      if (widths?.size && current()) dispatch('columnWidths', widths);
    } catch (error) {
      if (current()) dispatch('notify', { message: errorMessage(error, 'Could not fit columns.'), tone: 'error' });
    } finally {
      fittingColumns = false;
    }
  };
  const beginColumnDrag = (event: PointerEvent, columnId: string) => {
    if (!event.isPrimary || event.button !== 0 || !projectId || event.altKey || event.ctrlKey || event.metaKey
      || !(event.target instanceof Element) || !event.target.closest('.column-sort')) return;
    columnDrag?.cancel();
    suppressSortClick = false;
    const owner = projectId, generation = $viewGeneration;
    const cancel = trackColumnDrag(event, {
      get header() { return get(headerScrollEl); },
      get body() { return get(bodyScrollEl); },
      get frozenEdge() { return frozenViewport.edge; },
      scroll: queueScroll,
      activate() {
        draggedColumnId = focusedColumnId = columnId;
        cellMenu = columnMenu = null;
      },
      highlight(target) { dropTarget = target; },
      finish(target, suppressClick) {
        columnDrag = draggedColumnId = dropTarget = null;
        suppressSortClick = suppressClick;
        if (target && owner === projectId && generation === $viewGeneration) {
          void moveColumn(columnId, target.id, target.after);
        }
      },
    });
    columnDrag = { projectId: owner, generation, columnId, cancel };
  };
  const sortColumn = (event: MouseEvent, columnId: string) => {
    if (suppressSortClick && event.detail > 0) {
      suppressSortClick = false;
      event.preventDefault(); event.stopPropagation(); return;
    }
    toggleSort(columnId);
  };
  const columnSortLabel = (label: string, format: ColumnDisplayFormat | undefined, direction: 'asc' | 'desc' | undefined) => {
    const formatTitle = columnBadge(format)?.title;
    return `${label}${formatTitle ? ` (${formatTitle})` : ''}${direction ? `, sorted ${direction === 'asc' ? 'ascending' : 'descending'}` : ''}`;
  };

  const buildVirtualRows = (
    start: number,
    end: number,
    cache: Map<number, CachedRow>,
    posMap: Map<number, number>,
    previous: VirtualRow[],
  ): VirtualRow[] => {
    if (end <= start) {
      return previous.length ? [] : previous;
    }
    const previousStart = previous[0]?.position ?? start;
    let result: VirtualRow[] | undefined;
    // Backend result positions identify the original rows, including after sorting.
    for (let position = start; position < end; position += 1) {
      const rowIndex = posMap.get(position) ?? null;
      const row = rowIndex !== null ? cache.get(rowIndex) ?? null : null;
      const retained = previous[position - previousStart];
      const item = retained?.position === position && retained.row === row ? retained : { position, row };
      const index = position - start;
      if (!result && item !== previous[index]) result = previous.slice(0, index);
      result?.push(item);
    }
    return result ?? (previous.length === end - start ? previous : previous.slice(0, end - start));
  };

  // A first response updates spacer geometry before its rows are published.
  // Keep that loading state free of evidence controls; normal paging stays live.
  $: {
    const next = $queryCountKnown
      ? buildVirtualRows(startIndex, endIndex, $rowsCache, $positionToRowIndex, virtualRows)
      : virtualRows.length ? [] : virtualRows;
    if (next !== virtualRows) virtualRows = next;
  }
  $: {
    const next = recycleSlots(virtualRows, (row) => row.position, rowSlots);
    if (next !== rowSlots) rowSlots = next;
  }
  $: overComparisonLimit = $selectedCount > MAX_COMPARE_ROWS;
  function compareRows() {
    if (!$selectionReady || $selectedCount < 2 || overComparisonLimit) return;
    const rows = captureRows('selection');
    if (typeof rows === 'string') {
      dispatch('notify', { message: rows, tone: 'error' });
      return;
    }
    dispatch('investigate', { mode: 'compare', rows });
  }
  $: if (selectAllEl) {
    selectAllEl.indeterminate = $selectedCount > 0 && $selectedCount < $totalFilteredRows;
  }

  const mirrorHorizontal = (left: number) => {
    const header = get(headerScrollEl), footer = horizontalScrollEl;
    if (header && header.scrollLeft !== left) header.scrollLeft = left;
    if (footer && footer.scrollLeft !== left) footer.scrollLeft = left;
  };

  const syncHeader = (left: number) => {
    mirrorHorizontal(left);
    if ($scrollLeft !== left) scrollLeft.set(left);
  };

  const flushScroll = () => {
    scrollFrame = null;
    const target = pendingScrollEl;
    pendingScrollEl = null;
    if (!target?.isConnected || target !== get(bodyScrollEl)) return;
    const top = target.scrollTop;
    if ($scrollTop !== top) scrollTop.set(top);
    syncHeader(target.scrollLeft);
  };

  const queueScroll = (target: HTMLDivElement) => {
    if (!target.isConnected || target !== get(bodyScrollEl)) return;
    mirrorHorizontal(target.scrollLeft);
    if (pendingScrollEl !== target) pendingScrollEl = target;
    if (scrollFrame === null) scrollFrame = requestAnimationFrame(flushScroll);
  };

  const handleScroll = (event: Event) => {
    const target = event.currentTarget as HTMLDivElement;
    // Native scrolling has already moved the viewport. Let Svelte update its
    // rows in this event's microtask instead of waiting for another frame.
    if (!resizingRows && target.isConnected && $scrollTop !== target.scrollTop) {
      if ($pendingJump && $queryCountKnown && Math.abs($scrollTop - target.scrollTop) > 1) interruptJump();
      scrollTop.set(target.scrollTop);
    }
    queueScroll(target);
  };

  // The body owns horizontal position. A delayed header event must never feed
  // an older offset back into it; only the body and external scrollbar publish.
  const handleHorizontalScroll = (event: Event) => {
    const target = event.currentTarget as HTMLDivElement;
    const body = get(bodyScrollEl);
    if (!body || !target.isConnected) return;
    body.scrollLeft = target.scrollLeft;
    queueScroll(body);
  };

  const handleHorizontalKey = (event: KeyboardEvent) => {
    if (!$bodyScrollEl || isHistoryShortcut(event)) return;
    const previous = $bodyScrollEl.scrollLeft;
    const next = event.key === 'ArrowLeft' ? previous - ROW_HEIGHT
      : event.key === 'ArrowRight' ? previous + ROW_HEIGHT
      : event.key === 'PageUp' ? previous - $bodyScrollEl.clientWidth
      : event.key === 'PageDown' ? previous + $bodyScrollEl.clientWidth
      : event.key === 'Home' ? 0 : event.key === 'End' ? horizontalMaximum : null;
    if (next === null) return;
    event.preventDefault();
    $bodyScrollEl.scrollLeft = next;
    syncHeader($bodyScrollEl.scrollLeft);
  };

  const focusColumn = (index: number) => {
    if (!$bodyScrollEl) return;
    focusedColumnId = $visibleColumns[index] ?? null;
    if (restoringTableFocus) return;
    $bodyScrollEl.scrollLeft = horizontalScrollForColumn(index, columnLayout,
      stickyWidth, $bodyScrollEl.scrollLeft, $bodyScrollEl.clientWidth);
    syncHeader($bodyScrollEl.scrollLeft);
  };

  const revealResizeHandle = (handle: HTMLElement, columnId: string | null) => {
    const body = get(bodyScrollEl), header = get(headerScrollEl);
    if ((columnId === null && annotationLayout.pinNote) || !body || !header) return;
    const frozen = columnId !== null && columnLayout.byId.get(columnId)?.frozen;
    const viewportStart = body.getBoundingClientRect().left + body.clientLeft;
    const pinned = columnId !== null && !frozen ? Math.max(stickyWidth, frozenViewport.edge) : stickyWidth;
    const left = viewportStart + pinned;
    const right = viewportStart + body.clientWidth;
    const rect = handle.getBoundingClientRect();
    const delta = rect.left < left ? Math.floor(rect.left - left)
      : rect.right > right ? Math.ceil(rect.right - right) : 0;
    // The browser can scroll the header independently when focusing its handle.
    body.scrollLeft = (frozen && delta ? frozenViewport.pan : header.scrollLeft) + delta;
    syncHeader(body.scrollLeft);
  };

  const revealAfterResize = async (event: KeyboardEvent, columnId: string | null) => {
    const handle = event.target as HTMLElement;
    await tick();
    if (document.activeElement === handle) revealResizeHandle(handle, columnId);
  };

  const noteResizeKeydown = (event: KeyboardEvent) => {
    if (event.defaultPrevented) void revealAfterResize(event, null);
    else if (isTabKey(event) && !event.shiftKey) columnTab(event, -1);
  };

  const revealRowNoteControl = (control: HTMLElement) => {
    const body = get(bodyScrollEl);
    if (annotationLayout.pinNote || !body?.contains(control) || document.activeElement !== control) return;
    const start = body.getBoundingClientRect().left + body.clientLeft;
    const left = start + stickyWidth;
    const right = start + body.clientWidth;
    if (right <= left) return;
    const rect = control.getBoundingClientRect();
    // A wide Note can only show its leading portion beside the fixed controls.
    const visibleWidth = Math.min(rect.width, right - left);
    const delta = rect.left < left ? Math.floor(rect.left - left)
      : rect.left + visibleWidth > right ? Math.ceil(rect.left + visibleWidth - right) : 0;
    if (delta === 0) return;
    body.scrollLeft += delta;
    syncHeader(body.scrollLeft);
  };

  const clearTabFocus = () => { tabFocusPending = false; };
  const trackTabPress = (event: KeyboardEvent) => {
    if (annotationLayout.pinNote || !isTabKey(event) || event.altKey || event.ctrlKey || event.metaKey) return;
    // WebKitGTK can focus a row button via Tab without applying :focus-visible.
    tabFocusPending = true;
    requestAnimationFrame(clearTabFocus);
  };

  const trackFocus = (event: FocusEvent) => {
    const target = event.target;
    if (!(target instanceof Element)) return;
    if (!annotationLayout.pinNote && !restoringTableFocus && target instanceof HTMLElement
      && target.matches('.memo-button, .row-tags-button') && (tabFocusPending || target.matches(':focus-visible'))) {
      // Wait for native focus scrolling, which can center the Note behind the fixed controls.
      requestAnimationFrame(() => revealRowNoteControl(target));
    }
    const cell = target.closest<HTMLElement>('[data-column-id]');
    if (cell && ($headerScrollEl?.contains(cell) || $bodyScrollEl?.contains(cell))) {
      focusedColumnId = cell.dataset.columnId ?? null;
    } else if (!cellMenu && !nearbyDialog && !columnMenu && !columnDialog && !target.closest('.cell-dialog')) {
      focusedColumnId = null;
    }
  };

  const focusHeaderColumn = async (column: string) => {
    const index = get(visibleColumns).indexOf(column);
    if (index < 0) return;
    focusColumn(index);
    await tick();
    columnElement($headerScrollEl, column)
      ?.querySelector<HTMLButtonElement>('.column-sort')?.focus({ preventScroll: true });
  };

  const columnTab = (event: KeyboardEvent, index: number, position?: number) => {
    if (!isTabKey(event) || event.altKey || event.ctrlKey || event.metaKey) return;
    const next = index + (event.shiftKey ? -1 : 1);
    if (next < 0 || next >= $visibleColumns.length) return;
    event.preventDefault();
    const column = $visibleColumns[next];
    let destination = position !== undefined && position < startIndex ? undefined : position;
    if (event.shiftKey && index === $visibleColumns.length && position !== undefined) {
      // Native Tab skips unloaded/oversized rows, whose data controls cannot
      // receive focus. Keep that behavior when their columns are virtualized.
      destination = undefined;
      for (let index = virtualRows.length - 1; index >= 0; index -= 1) {
        if (virtualRows[index].position <= position && virtualRows[index].row) {
          destination = virtualRows[index].position;
          break;
        }
      }
    }
    focusColumn(next);
    void tick().then(() => {
      const root = destination === undefined ? $headerScrollEl : $bodyScrollEl;
      const selector = destination === undefined ? '.column-heading' : `.data-row[data-position="${destination}"] > [data-column-id]`;
      const target = columnElement(root, column, selector);
      if (destination === undefined) {
        target?.querySelector<HTMLButtonElement>('.column-sort')?.focus({ preventScroll: true });
      } else if (root && target) {
        const top = scrollTopToRevealRow(destination, root.scrollTop, effectiveTotalRows, root.clientHeight, $rowHeight);
        if (top !== root.scrollTop) {
          root.scrollTop = top;
          queueScroll(root);
        }
        target.focus({ preventScroll: true });
      }
    });
  };

  const forwardWheel = (event: WheelEvent) => {
    const body = get(bodyScrollEl);
    if (!body) return;
    const deltaX = event.deltaX || (event.shiftKey ? event.deltaY : 0);
    const deltaY = event.shiftKey && !event.deltaX ? 0 : event.deltaY;
    if ($pendingJump && deltaY) interruptJump();
    if (event.currentTarget === body && !deltaX) return;
    let handled = false;
    if (deltaY !== 0) {
      const previousTop = body.scrollTop;
      body.scrollTop += deltaY;
      handled = handled || body.scrollTop !== previousTop;
    }
    if (deltaX !== 0) {
      const previousLeft = body.scrollLeft;
      body.scrollLeft += deltaX;
      handled = handled || body.scrollLeft !== previousLeft;
      queueScroll(body);
    }
    if (handled) {
      event.preventDefault();
    }
  };

  const measureBody = (body: HTMLDivElement) => {
    tableWidth.set(body.clientWidth);
    viewportHeight.set(body.clientHeight);
  };

  const observeBody = (body: HTMLDivElement | null, observer: ResizeObserver | null) => {
    if (!observer || body === observedScrollEl) return;
    if (observedScrollEl) observer.unobserve(observedScrollEl);
    observedScrollEl = body;
    if (pendingScrollEl && pendingScrollEl !== body) {
      if (scrollFrame !== null) cancelAnimationFrame(scrollFrame);
      scrollFrame = null;
      pendingScrollEl = null;
    }
    if (!body) return;
    measureBody(body);
    observer.observe(body);
    const left = get(scrollLeft), initialLeft = body.scrollLeft, generation = get(viewGeneration);
    void tick().then(() => {
      if (observer !== resizeObserver || body !== get(bodyScrollEl) || !body.isConnected
        || generation !== get(viewGeneration) || pendingScrollEl
        || get(scrollLeft) !== left || body.scrollLeft !== initialLeft) return;
      // The replacement grid must exist before the browser can clamp a saved
      // horizontal position to its current columns and viewport width.
      body.scrollLeft = left;
      syncHeader(body.scrollLeft);
    });
  };
  $: observeBody($bodyScrollEl, resizeObserver);

  onMount(() => {
    const unsubscribeScroll = scrollTop.subscribe((top) => {
      const target = $bodyScrollEl;
      if (resizingRows || !target?.isConnected || top > maxScrollTop($totalFilteredRows, $viewportHeight, $rowHeight)
        || Math.abs(target.scrollTop - top) <= 1) return;
      // The queued frame reads this live element, so a Go/history move wins
      // without discarding a horizontal gesture awaiting the same frame.
      target.scrollTop = top;
    });
    resizeObserver = new ResizeObserver(() => {
      if (resizeFrame !== null) return;
      // Measuring the width can change the horizontal scrollbar and thus the
      // observed height. Apply both measurements outside observer delivery.
      resizeFrame = requestAnimationFrame(() => {
        resizeFrame = null;
        const body = observedScrollEl;
        if (body?.isConnected && body === get(bodyScrollEl)) measureBody(body);
      });
    });

    return () => {
      columnDrag?.cancel();
      fitReads.dispose();
      rowResizeRevision += 1;
      unsubscribeScroll();
      if (scrollFrame !== null) cancelAnimationFrame(scrollFrame);
      scrollFrame = null;
      pendingScrollEl = null;
      if (resizeFrame !== null) cancelAnimationFrame(resizeFrame);
      resizeFrame = null;
      if (resizeObserver && observedScrollEl) {
        resizeObserver.unobserve(observedScrollEl);
      }
      resizeObserver?.disconnect();
      resizeObserver = null;
      observedScrollEl = null;
    };
  });

</script>

<svelte:window on:keydown|capture={trackTabPress} on:pointerdown|capture={clearTabFocus} on:focusin={trackFocus} />

<section class="table-wrapper" data-frozen-pan={frozenViewport.pan}
  data-frozen-max-pan={frozenViewport.maxPan} data-frozen-reserve={frozenViewport.reserve}>
  <div class="table-meta">
    <div class="table-meta-left">
      {#if $queryCountKnown}
        <strong>{$totalFilteredRows.toLocaleString()}</strong>
        <span class="result-total">of {formatCount($totalRows, 'row')}</span>
      {:else}
        <strong>{$queryError?.cancelled ? 'Search canceled' : $queryError ? 'Result unavailable' : 'Loading rows…'}</strong>
        <span>({formatCount($totalRows, 'source row')})</span>
      {/if}
      {#if frozenViewport.overflow}
        <span class="frozen-overflow-hint" title="Scroll horizontally or focus a column to reveal it.">Frozen columns clipped</span>
      {/if}
      {#if $selectedCount > 0}
        <span>(<strong>{$selectedCount.toLocaleString()}</strong> selected)</span>
      {/if}
      {#if $selectedCount >= 2 && $selectionReady}
        <a class="row-link" href="#investigation-title" aria-haspopup="dialog" aria-disabled={overComparisonLimit}
          title={`Compare up to ${MAX_COMPARE_ROWS} rows`}
          on:click|preventDefault={event => { event.currentTarget.focus({ preventScroll: true }); compareRows(); }}>Compare rows…</a>
      {/if}
      {#if fittingColumns}<span role="status">Fitting columns…</span>{/if}
    </div>
    <span class="table-meta-right">Flagged {$queryCountKnown ? $filteredFlaggedCount.toLocaleString() : '—'}</span>
  </div>
  {#if $queryError && $queryCountKnown}
    <div class="query-page-error" role="alert">
      <span>Some rows could not be loaded. {$queryError.message}</span>
      <button type="button" on:click={() => dispatch('retry')}>Retry</button>
    </div>
  {/if}
  <div class="table-scroll" style={`--table-text-scale: ${$tableTextSize / 100}; --row-height: ${$rowHeight}px;`}>
    <div
      class="table-header-scroll"
      style:width={viewportWidth}
      role="presentation"
      bind:this={$headerScrollEl}
      on:wheel={forwardWheel}
    >
      <div
        class="data-header"
        use:protectRecycledActivation={headerActivationIdentity}
        style={`grid-template-columns: ${gridTemplate}; width: ${effectiveTableWidth}px;`}
      >
        <div class="header-cell sticky-select" class:sticky={annotationLayout.pinControls}>
          <input
            type="checkbox"
            bind:this={selectAllEl}
            checked={$selectedCount > 0 && $selectedCount === $totalFilteredRows}
            disabled={!$selectionReady || !$totalFilteredRows}
            on:change={event => selectAllRows(event.currentTarget.checked)}
            aria-label="Select all matching rows"
            title="Select or clear all matching rows"
          />
        </div>
        <div class="header-cell sticky-index" class:sticky={annotationLayout.pinControls}>#</div>
        <div class="header-cell sticky-flag" class:sticky={annotationLayout.pinControls}>Flag</div>
        <div class="header-cell sticky-memo note-heading" class:sticky={annotationLayout.pinNote}
          class:frozenDataEdge={lastFrozen === null}>
          <span class="note-label">Note</span>
          <ColumnResizeHandle label="Note" width={annotationLayout.noteWidth} minWidth={MIN_MEMO_WIDTH} maxWidth={annotationLayout.maxNoteWidth}
            tabIndex={0} on:focusin={(event) => revealResizeHandle(event.target as HTMLElement, null)}
            on:resize={(event) => dispatch('noteWidth', event.detail)}
            on:fit={() => fitColumn(null)} on:keydown={noteResizeKeydown} />
        </div>
        {#each renderedColumns as column (column.id)}
          {@const direction = $sortKey === column.id ? $sortDirection : undefined}
          {@const badge = columnBadge($columnFormats[column.id])}
          <div
            class="header-cell column-heading"
            class:sticky={column.frozen}
            class:stickyData={column.frozen}
            class:lastFrozenData={lastFrozen === column.id}
            data-column-id={column.id}
            data-frozen={column.frozen}
            class:dragging={draggedColumnId === column.id}
            class:dropBefore={dropTarget?.id === column.id && !dropTarget.after}
            class:dropAfter={dropTarget?.id === column.id && dropTarget.after}
            style={`grid-column: ${column.index + 5};${column.frozen ? ` --sticky-data-left: ${column.left - frozenViewport.pan}px;` : ''}`}
            class:sorted={!!direction}
          >
            <button type="button" class="column-sort"
              on:pointerdown={(event) => beginColumnDrag(event, column.id)}
              on:click={(event) => sortColumn(event, column.id)}
              on:focus={() => focusColumn(column.index)}
              on:mousedown={(event) => { if (event.button === 2) event.preventDefault(); }}
              on:contextmenu={(event) => openColumnMenu(event, column.id)}
              on:keydown={(event) => { columnTab(event, column.index); if (!event.defaultPrevented) columnHeaderKey(event, column.id); }}
              aria-pressed={!!direction}
              aria-label={columnSortLabel($columnLabels.get(column.id) ?? column.id, $columnFormats[column.id], direction)}
              aria-keyshortcuts="F2"
              title={`Sort ${$columnLabels.get(column.id) ?? column.id}; drag to move; F2 to resize; right-click for actions`}>
              <span class="column-heading-title">
                <span class="header-label">{$columnLabels.get(column.id) ?? column.id}</span>
                {#if badge}
                  <span class="column-format-badge" title={badge.title} aria-hidden="true">{badge.text}</span>
                {/if}
              </span>
              {#if direction}
                <span class="sort-indicator" aria-hidden="true">{direction === 'asc' ? '▲' : '▼'}</span>
              {/if}
            </button>
            <button type="button" class="column-actions-trigger"
              tabindex="-1"
              aria-label={`Actions for column ${$columnLabels.get(column.id) ?? column.id}`}
              title={`Search or filter ${$columnLabels.get(column.id) ?? column.id}`}
              aria-haspopup="menu" aria-expanded={columnMenu?.columnId === column.id}
              on:click={(event) => openColumnMenu(event, column.id)}>
              <Icon name="more" size={12} />
            </button>
            <ColumnResizeHandle label={$columnLabels.get(column.id) ?? column.id} width={column.width}
              on:keydown={(event) => resizeKeydown(event, column.id, column.index)}
              on:fit={() => fitColumn(column.id)}
              on:resizing={(event) => trackColumnResize(column.id, event.detail)}
              on:resize={(event) => dispatch('columnWidth', { columnId: column.id, width: event.detail.width })} />
          </div>
        {/each}
      </div>
    </div>
    {#if !$queryCountKnown}
      <div class="table-query-state" role={$queryError && !$queryError.cancelled ? 'alert' : 'status'} aria-live="polite">
        {#if $queryError}
          <p>{$queryError.cancelled ? $queryError.message : 'Could not load rows.'}</p>
          {#if !$queryError.cancelled}<span>{$queryError.message}</span>{/if}
        {:else}
          <p>Loading rows…</p>
        {/if}
        {#if $queryError || $appliedResultLoading}
          <button type="button" on:click={() => $queryError ? dispatch('retry') : dispatch('cancelSearch')}>
            {$queryError ? 'Retry' : 'Cancel search'}
          </button>
        {/if}
      </div>
    {/if}
    <WallpaperLayer pinnedWidth={Math.max(stickyWidth, frozenViewport.edge)}>
      <div
        class="virtual-viewport"
        class:columns-fit={horizontalMaximum === 0}
        id="project-table-viewport"
        tabindex="-1"
        bind:this={$bodyScrollEl}
        on:scroll={handleScroll}
        on:wheel={forwardWheel}
      >
        <div class="virtual-spacer" style={`height: ${totalHeight}px; width: ${effectiveTableWidth}px;`}>
          <div class="virtual-inner" style={`top: ${offsetY}px;`}>
            {#each rowSlots as entry (entry.slot)}
              {@const item = entry.value}
              {@const page = Math.floor(item.position / $pageSize)}
              {@const largePage = !item.row && ($largePages.has(page)
                || (!$queryError && !$pendingPages.size && $overflowPages.has(page)))}
              <TableRow
                row={item.row} position={item.position} {projectId}
                jumpTarget={rowLocation !== null && item.row?.row_index === rowLocation.rowIndex && (!rowLocation.bookmark || item.row.bookmarked === true)}
                {hasDatetimeColumn} hiddenColumns={$hiddenColumns}
                selected={item.row ? isRowSelected($rowSelection, item.row.row_index) : false}
                selectionDisabled={!$selectionReady}
                {largePage} showLargeNotice={largePage && (item.position === startIndex || item.position % $pageSize === 0)}
                columns={renderedColumns} columnCount={$visibleColumns.length} {gridTemplate}
                pinControls={annotationLayout.pinControls} pinNote={annotationLayout.pinNote}
                frozenPan={frozenViewport.pan} {lastFrozen}
                {focusColumn} {openCellMenu} {columnTab}
              />
            {/each}
          </div>
        </div>
      </div>
      {#if $queryCountKnown && !$queryError && effectiveTotalRows === 0 && $pendingPages.size === 0}
        <div class="empty-rows" role="status">
          <Icon name="search" size={22} />
          <p>No rows match your filters.</p>
          <span>Adjust the search or clear a filter to see more rows.</span>
        </div>
      {/if}
    </WallpaperLayer>
    {#if $tableWidth > 0 && horizontalMaximum > 1}
      <div
        class="table-horizontal-scroll"
        bind:this={horizontalScrollEl}
        style:width={viewportWidth}
        role="scrollbar"
        aria-label="Scroll table horizontally"
        aria-controls="project-table-viewport"
        aria-orientation="horizontal"
        aria-valuemin="0"
        aria-valuemax={horizontalMaximum}
        aria-valuenow={Math.round($scrollLeft)}
        title="Scroll table horizontally (Shift+wheel or arrow keys)"
        tabindex="0"
        on:scroll={handleHorizontalScroll}
        on:keydown={handleHorizontalKey}
      >
        <div style={`width: ${effectiveTableWidth}px; height: 1px;`} aria-hidden="true"></div>
      </div>
    {/if}
  </div>
</section>

{#if cellMenu}
  {#key cellMenu}
    <CellContextMenu {analysisBusy} {canSearchLogs} on:investigate
      projectId={cellMenu.projectId} rowIndex={cellMenu.rowIndex}
      columnId={cellMenu.preview?.kind === 'missing' ? '' : cellMenu.columnId}
      preview={cellMenu.preview} timeColumns={cellMenu.timeColumns} x={cellMenu.x} y={cellMenu.y}
      on:close={(event) => closeCellMenu(event.detail.restoreFocus)}
      on:notify={(event) => dispatch('notify', event.detail)}
      on:iocRule={(event) => dispatch('iocRule', event.detail)}
      on:nearby={openNearbyDialog}
    />
  {/key}
{/if}

{#if nearbyDialog}
  <NearbyEventsDialog {closing} projectId={nearbyDialog.projectId} rowIndex={nearbyDialog.rowIndex}
    timeColumns={nearbyDialog.timeColumns} validTimeColumns={nearbyDialog.validTimeColumns}
    unloadedTimeColumns={nearbyDialog.unloadedTimeColumns} on:cancel={closeNearbyDialog}
    on:submit={(event) => submitNearbyDialog(event.detail)} />
{/if}

{#if columnDialog?.kind === 'decode'}
  <DecodeDialog {closing} columnId={columnDialog.columnId}
    label={$columnLabels.get(columnDialog.columnId) ?? columnDialog.columnId}
    initialFormat={$columnFormats[columnDialog.columnId]}
    samples={decodeSamples(columnDialog.columnId, virtualRows, windowGeometry.visibleStart, windowGeometry.visibleEnd)}
    on:close={closeColumnDialog}
    on:format={event => { closeColumnDialog(); dispatch('columnFormat', event.detail); }} />
{:else if columnDialog}
  <DateTimeFormatDialog bind:this={dateTimeEditor} {closing} projectId={columnDialog.projectId} columnId={columnDialog.columnId}
    label={$columnLabels.get(columnDialog.columnId) ?? columnDialog.columnId}
    initialPattern={$projectDetail?.project.meta.datetime_formats?.[columnDialog.columnId] ?? null}
    {saveDateTimeFormat} on:close={closeColumnDialog} />
{/if}

{#if columnMenu}
  {#key columnMenu}
    <ColumnContextMenu columnId={columnMenu.columnId}
      {canFitColumns} on:fitColumns={fitColumns}
      label={$columnLabels.get(columnMenu.columnId) ?? columnMenu.columnId}
      frozen={columnLayout.byId.get(columnMenu.columnId)?.frozen ?? false}
      displayFormat={$columnFormats[columnMenu.columnId] ?? 'original'}
      columnKind={$columnKinds[columnMenu.columnId]}
      x={columnMenu.x} y={columnMenu.y}
      on:search={(event) => searchColumn(event.detail.columnId)}
      on:hide={(event) => void hideColumn(event.detail.columnId)}
      on:freeze={(event) => freezeColumn(event.detail.columnId)}
      on:unfreeze={unfreezeColumns}
      on:editFormat={event => openColumnDialog(event.detail)}
      on:format={(event) => {
        closeColumnMenu(true);
        dispatch('columnFormat', event.detail);
      }}
      on:rule={(event) => { columnMenu = null; dispatch('columnRule', event.detail); }}
      on:group={(event) => { columnMenu = null; dispatch('columnGroup', event.detail); }}
      on:close={(event) => closeColumnMenu(event.detail.restoreFocus)} />
  {/key}
{/if}

<style>
  .column-heading { gap: 0; }
  .column-sort { user-select: none; -webkit-user-select: none; touch-action: none; padding-left: 8px; padding-right: 0; }
  .column-heading-title { display: inline-flex; min-width: 0; align-items: baseline; gap: 5px; }
  .column-format-badge { flex-shrink: 0; color: var(--muted); font-size: 0.85em; white-space: nowrap; }
  .column-actions-trigger { flex-basis: 16px; width: 16px; }
  .column-heading.dragging .column-sort { cursor: grabbing; }
  .table-query-state { position: absolute; inset: 38px 0 0; z-index: 20; display: flex; flex-direction: column; align-items: center; justify-content: center; gap: 8px; padding: 18px; background: var(--surface); text-align: center; }
  .table-query-state p { margin: 0; color: var(--fg); font-size: 13px; }
  .table-query-state span { max-width: 100%; white-space: pre-wrap; overflow-wrap: anywhere; color: var(--muted); font-size: 11px; }
  .query-page-error { display: flex; align-items: center; justify-content: space-between; gap: 10px; padding: 5px 8px; color: var(--fg); background: var(--surface-weak); border: 1px solid var(--border); font-size: 11px; }
  .query-page-error span { min-width: 0; overflow-wrap: anywhere; }
  .query-page-error button, .table-query-state button { flex-shrink: 0; padding: 4px 9px; border: 1px solid var(--border); border-radius: 4px; background: var(--surface); color: var(--fg); font-size: 11px; }
</style>
