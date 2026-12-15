<script lang="ts">
  import { createEventDispatcher, onMount, tick } from 'svelte';
  import { get } from 'svelte/store';
  import { tableColumnLayout, visibleTableColumns } from '../../columns/columnWindow';
  import type { TableColumn } from '../../columns/columnWindow';
  import { recycleSlots } from '../../table/renderSlots';
  import type { RenderSlot } from '../../table/renderSlots';
  import { isHistoryShortcut, isTabKey } from '../../utils/keyboard';
  import { copyText } from '../../ipcValues';
  import { protectRecycledActivation } from '../../table/recycledActivation';
  import { moveDisplayColumn } from '../../columns/columnLayoutActions';
  import { visibleColumnWidth } from '../../columns/columnAutoFit';
  import type { ColumnDisplayFormat } from '../../analysis/dateDisplay';
  import TableRow from './TableRow.svelte';
  import ColumnResizeHandle from './ColumnResizeHandle.svelte';
  import { annotationColumnLayout, frozenColumnViewport, horizontalScrollForColumn } from '../../columns/frozenColumns';
  import {
    ROW_HEIGHT, SELECT_COL_WIDTH, INDEX_COL_WIDTH, FLAG_COL_WIDTH, MEMO_COL_WIDTH,
    MIN_MEMO_WIDTH, MIN_DATA_WIDTH, MAX_DATA_WIDTH, BUFFER,
  } from '../../table/state';
  import type { CachedRow, VirtualRow } from '../../table/state';
  import type { CellKind, ColumnKind } from '../../types';
  import { headerSelectionState } from '../../table/selection';
  import CellContextMenu from './CellContextMenu.svelte';
  import NearbyEventsDialog from './NearbyEventsDialog.svelte';
  import { deferredTimeColumns, nearbyTimeColumns } from '../../analysis/nearbyEvents';
  import type { NearbyIntent } from '../../analysis/nearbyEvents';
  import ColumnContextMenu from './ColumnContextMenu.svelte';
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
    orderedColumns, columnOrder, columnFormats, columnWindow, pageColumns,
    sortKey, sortDirection, bodyScrollEl, headerScrollEl, viewportHeight, scrollTop, scrollLeft, rowHeight,
    tableWidth, projectDetail, columnLabels, toggleSort,
    positionToRowIndex, largePages, overflowPages, pageSize, selectedRowIds, selectedCount, selectionNeedsValidation,
    selectVisibleRows, rememberOffset, searchColumns, hiddenColumns, frozenThrough,
    appliedResultLoading, appliedFilters, viewGeneration, queryCountKnown, queryError,
  } = useWorkspace();

  export let closing = false;
  export let columnWidths: Map<string, number> = new Map();
  export let noteColumnWidth = MEMO_COL_WIDTH;
  export let bookmarkRowIndex: number | null = null;
  export let ensureRangeLoaded: (start: number, end: number) => void = () => {};
  export let saveDateTimeFormat: (projectId: string, columnId: string, pattern: string | null) => Promise<void>;
  const dispatch = createEventDispatcher<{
    notify: { message: string; tone: 'success' | 'error' };
    columnRule: { columnId: string };
    columnGroup: { columnId: string; keyboard: boolean };
    columnWidth: { columnId: string; width: number };
    noteWidth: { width: number };
    columnFormat: { columnId: string; format: 'original' | ColumnDisplayFormat };
    retry: void;
    cancelSearch: void;
    iocRule: { projectId: string; columnId: string; value: string };
    nearby: NearbyIntent;
  }>();

  type CellMenuState = {
    projectId: string;
    rowIndex: number;
    columnId: string;
    preview: string;
    truncated: boolean;
    kind: CellKind;
    timeColumns: string[];
    validTimeColumns: string[];
    unloadedTimeColumns: string[];
    trigger: HTMLElement;
    x: number;
    y: number;
  };
  type ColumnOwner = { projectId: string; columnId: string; trigger: HTMLElement };

  let cellMenu: CellMenuState | null = null;
  let nearbyDialog: Pick<CellMenuState, 'projectId' | 'rowIndex' | 'timeColumns' | 'validTimeColumns' | 'unloadedTimeColumns' | 'trigger'> | null = null;
  let restoringTableFocus = false;
  let tabFocusPending = false;
  let columnMenu: (ColumnOwner & { x: number; y: number }) | null = null;
  let dateTimeDialog: ColumnOwner | null = null;
  let dateTimeEditor: DateTimeFormatDialog | undefined;
  export function hasDateTimeFormatDialog(): boolean { return dateTimeDialog !== null; }
  export function hasUnsavedDateTimeFormat(): boolean { return dateTimeEditor?.hasUnsavedChanges() ?? false; }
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
  let dropTarget: { id: string; after: boolean } | null = null;
  let columnDrag: { pointerId: number; projectId: string; generation: number; columnId: string;
    startX: number; startY: number; x: number; y: number; element: HTMLElement; active: boolean } | null = null;
  let columnDragFrame: number | null = null;
  let suppressSortClick = false;
  let previousRowHeight = get(rowHeight);
  let resizingRows = false;
  let rowResizeRevision = 0;
  const emptyColumnKinds: Readonly<Record<string, ColumnKind>> = {};
  let columnKinds = emptyColumnKinds;
  $: {
    const next = $projectDetail?.column_kinds ?? emptyColumnKinds;
    if (next !== columnKinds) columnKinds = next;
  }
  $: deferredTimes = deferredTimeColumns($visibleColumns, $pageColumns, columnKinds);
  $: hasDatetimeColumn = Boolean(deferredTimes?.size) || Object.values(columnKinds).includes('datetime');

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
      rememberOffset(logicalRowAt(body.scrollTop, total, body.clientHeight, height));
    } finally {
      if (ticket === rowResizeRevision) resizingRows = false;
    }
  };
  $: if ($rowHeight !== previousRowHeight) void resizeRows($rowHeight);

  const resolveColumnWidth = (column: string, widths: ReadonlyMap<string, number>) => {
    const width = widths.get(column) ?? MIN_DATA_WIDTH;
    return Math.round(Math.min(MAX_DATA_WIDTH, Math.max(MIN_DATA_WIDTH, width)));
  };

  $: annotationLayout = annotationColumnLayout(noteColumnWidth, $tableWidth, $visibleColumns.length > 0);
  $: stickyWidth = annotationLayout.pinnedWidth;
  $: columnLayout = tableColumnLayout($orderedColumns, $visibleColumns,
    $visibleColumns.map((column) => resolveColumnWidth(column, columnWidths)), $frozenThrough, annotationLayout.dataStart);
  $: lastFrozen = columnLayout.columns[columnLayout.frozenCount - 1]?.id ?? null;
  $: focusedColumn = focusedColumnId ? columnLayout.columns.find(column => column.id === focusedColumnId) : undefined;
  $: frozenViewport = frozenColumnViewport(columnLayout, stickyWidth, $tableWidth, $scrollLeft,
    focusedColumn?.frozen ? undefined : focusedColumn?.width);
  $: {
    const next = visibleTableColumns(columnLayout, $scrollLeft, $tableWidth,
      { ...frozenViewport, pinnedWidth: stickyWidth }, renderedColumns, 2,
      [focusedColumnId, columnDrag?.columnId ?? null, resizingColumnId]);
    if (next !== renderedColumns) {
      renderedColumns = next;
      columnWindow.set(next);
    }
  }
  $: effectiveTableWidth = Math.max(columnLayout.width, $tableWidth);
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
  $: if (columnDrag && (columnDrag.projectId !== projectId || columnDrag.generation !== $viewGeneration)) cancelColumnDrag();
  const headerActivationIdentity = (target: EventTarget | null) => ({
    projectId, rowIndex: null,
    columnId: target instanceof Element ? target.closest<HTMLElement>('[data-column-id]')?.dataset.columnId ?? null : null,
  });
  $: if (cellMenu && cellMenu.projectId !== projectId) {
    cellMenu = null;
  }
  $: if (nearbyDialog && (closing || nearbyDialog.projectId !== projectId)) nearbyDialog = null;
  $: if (columnMenu && columnMenu.projectId !== projectId) columnMenu = null;
  $: if (dateTimeDialog && dateTimeDialog.projectId !== projectId) dateTimeDialog = null;

  const openNearbyDialog = () => {
    if (closing || !cellMenu?.timeColumns.length || cellMenu.projectId !== projectId) return;
    nearbyDialog = cellMenu;
    cellMenu = null;
  };

  const restoreTableFocus = (trigger: HTMLElement) => {
    // Both cells and headers reveal their column on ordinary keyboard focus.
    restoringTableFocus = true;
    try {
      trigger.focus({ preventScroll: true });
    } finally {
      restoringTableFocus = false;
    }
  };

  const restoreRowControlFocus = (owner: Pick<CellMenuState, 'projectId' | 'rowIndex' | 'trigger'> | null) => {
    if (owner?.projectId === projectId && owner.trigger.isConnected
      && owner.trigger.closest<HTMLElement>('[data-row-index]')?.dataset.rowIndex === String(owner.rowIndex)) {
      restoreTableFocus(owner.trigger);
    }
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
    event.preventDefault();
    event.stopPropagation();
    if (!projectId) return;
    const cell = row.cells[column];
    if (column && !cell) return;
    const timeColumns = nearbyTimeColumns($projectDetail?.columns ?? [], columnKinds, column, row.cells, $hiddenColumns, deferredTimes);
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
      columnId: cell?.kind === 'missing' ? '' : column,
      preview: copyText(cell),
      truncated: cell?.truncated ?? false,
      kind: cell?.kind ?? 'missing',
      timeColumns,
      validTimeColumns: timeColumns.filter(candidate => row.cells[candidate]?.datetime_nanos != null),
      unloadedTimeColumns: timeColumns.filter(candidate => !Object.hasOwn(row.cells, candidate)),
      trigger,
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

  const openDateTimeFormat = () => {
    if (closing || columnMenu?.projectId !== projectId) return;
    dateTimeDialog = columnMenu;
    columnMenu = null;
  };

  const closeDateTimeFormat = () => {
    const owner = dateTimeDialog;
    dateTimeDialog = null;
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
    const handle = [...(get(headerScrollEl)?.querySelectorAll<HTMLElement>('.column-heading') ?? [])]
      .find((element) => element.dataset.columnId === columnId)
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
      : [...header.querySelectorAll<HTMLElement>('.column-heading')].find(element => element.dataset.columnId === columnId);
    if (!heading) return;
    const width = visibleColumnWidth(body, heading, columnId,
      columnId === null ? MIN_MEMO_WIDTH : MIN_DATA_WIDTH, columnId === null ? annotationLayout.maxNoteWidth : MAX_DATA_WIDTH);
    if (columnId === null) dispatch('noteWidth', { width });
    else dispatch('columnWidth', { columnId, width });
  };
  const endColumnDrag = () => {
    const gesture = columnDrag;
    columnDrag = null;
    draggedColumnId = null;
    dropTarget = null;
    if (columnDragFrame !== null) cancelAnimationFrame(columnDragFrame);
    columnDragFrame = null;
    window.removeEventListener('pointermove', moveColumnPointer);
    window.removeEventListener('pointerup', dropColumnPointer);
    window.removeEventListener('pointercancel', cancelColumnPointer);
    window.removeEventListener('lostpointercapture', cancelColumnPointer);
    window.removeEventListener('keydown', columnDragKey, true);
    window.removeEventListener('blur', cancelColumnDrag);
    window.removeEventListener('trivium-pause-gestures', cancelColumnDrag);
    if (gesture?.element.hasPointerCapture(gesture.pointerId)) {
      gesture.element.releasePointerCapture(gesture.pointerId);
    }
  };
  const cancelColumnDrag = () => {
    if (!columnDrag) return;
    suppressSortClick = true;
    endColumnDrag();
  };
  const cancelColumnPointer = (event: PointerEvent) => {
    if (!columnDrag || columnDrag.pointerId !== event.pointerId) return;
    // Touch/pen implicitly captures the pressed button. Moving capture to its
    // heading is expected; only losing the active heading's capture cancels.
    if (event.type === 'lostpointercapture' && columnDrag.active && event.target !== columnDrag.element) return;
    cancelColumnDrag();
  };
  const columnDragKey = (event: KeyboardEvent) => {
    if (event.key !== 'Escape' && !isTabKey(event)) return;
    cancelColumnDrag();
    if (event.key === 'Escape') { event.preventDefault(); event.stopPropagation(); }
  };
  const updateColumnDropTarget = () => {
    const gesture = columnDrag, header = get(headerScrollEl);
    if (!gesture?.active || !header) return;
    // Pointer capture keeps events on the source. Hit-test the actual pointer
    // position so virtualized/frozen headings remain valid drop targets.
    const heading = document.elementFromPoint(gesture.x, gesture.y)?.closest<HTMLElement>('.column-heading[data-column-id]');
    if (!heading || !header.contains(heading)) { dropTarget = null; return; }
    const rect = heading.getBoundingClientRect();
    const id = heading.dataset.columnId!, after = gesture.x >= rect.left + rect.width / 2;
    if (dropTarget?.id !== id || dropTarget.after !== after) dropTarget = { id, after };
  };
  const panColumnDrag = () => {
    columnDragFrame = null;
    const gesture = columnDrag, body = get(bodyScrollEl), header = get(headerScrollEl);
    if (!gesture?.active || !body || !header) return;
    const rect = header.getBoundingClientRect();
    const direction = gesture.y < rect.top || gesture.y > rect.bottom ? 0
      : gesture.x > rect.right - 40 ? 1
      : gesture.x < rect.left + Math.min(frozenViewport.edge, rect.width - 40) + 20 ? -1 : 0;
    const previousLeft = body.scrollLeft;
    if (direction) {
      body.scrollLeft += direction * 14;
      if (body.scrollLeft !== previousLeft) queueScroll(body);
    }
    updateColumnDropTarget();
    if (body.scrollLeft !== previousLeft) columnDragFrame = requestAnimationFrame(panColumnDrag);
  };
  const moveColumnPointer = (event: PointerEvent) => {
    const gesture = columnDrag;
    if (!gesture || event.pointerId !== gesture.pointerId) return;
    gesture.x = event.clientX;
    gesture.y = event.clientY;
    if (!gesture.active) {
      if (Math.hypot(gesture.x - gesture.startX, gesture.y - gesture.startY) < 5) return;
      gesture.active = true;
      draggedColumnId = focusedColumnId = gesture.columnId;
      cellMenu = columnMenu = null;
      gesture.element.setPointerCapture(gesture.pointerId);
    }
    event.preventDefault();
    updateColumnDropTarget();
    if (columnDragFrame === null) columnDragFrame = requestAnimationFrame(panColumnDrag);
  };
  const dropColumnPointer = (event: PointerEvent) => {
    const gesture = columnDrag;
    if (!gesture || event.pointerId !== gesture.pointerId) return;
    gesture.x = event.clientX;
    gesture.y = event.clientY;
    updateColumnDropTarget();
    const target = dropTarget;
    if (gesture.active) { event.preventDefault(); suppressSortClick = true; }
    endColumnDrag();
    if (gesture.active && target && gesture.projectId === projectId && gesture.generation === $viewGeneration) {
      void moveColumn(gesture.columnId, target.id, target.after);
    }
  };
  const beginColumnDrag = (event: PointerEvent, columnId: string) => {
    if (!event.isPrimary || event.button !== 0 || !projectId || event.altKey || event.ctrlKey || event.metaKey
      || !(event.target instanceof Element) || !event.target.closest('.column-sort')) return;
    endColumnDrag();
    suppressSortClick = false;
    columnDrag = { pointerId: event.pointerId, projectId, generation: $viewGeneration, columnId,
      startX: event.clientX, startY: event.clientY, x: event.clientX, y: event.clientY,
      element: event.currentTarget as HTMLElement, active: false };
    window.addEventListener('pointermove', moveColumnPointer, { passive: false });
    window.addEventListener('pointerup', dropColumnPointer);
    window.addEventListener('pointercancel', cancelColumnPointer);
    window.addEventListener('lostpointercapture', cancelColumnPointer);
    window.addEventListener('keydown', columnDragKey, true);
    window.addEventListener('blur', cancelColumnDrag);
    window.addEventListener('trivium-pause-gestures', cancelColumnDrag);
  };
  const sortColumn = (event: MouseEvent, columnId: string) => {
    if (suppressSortClick && event.detail > 0) {
      suppressSortClick = false;
      event.preventDefault(); event.stopPropagation(); return;
    }
    toggleSort(columnId);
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
  // The header must never select just the loaded part of the viewport.
  function selectionIds(rows: VirtualRow[], start: number, end: number): number[] {
    const ids: number[] = [];
    for (let i = start; i < end; i++) {
      const row = rows[i]?.row;
      if (!row) return [];
      ids.push(row.row_index);
    }
    return ids;
  }
  $: selectionStart = windowGeometry.visibleStart - startIndex;
  $: selectionEnd = windowGeometry.visibleEnd - startIndex;
  $: visibleRowIds = selectionIds(virtualRows, selectionStart, selectionEnd);
  $: headerState = headerSelectionState(visibleRowIds, $selectedRowIds);
  $: if (selectAllEl) {
    selectAllEl.indeterminate = headerState === 'some';
  }

  const toggleVisibleRows = () => {
    if (visibleRowIds.length === 0) return;
    selectVisibleRows(visibleRowIds, headerState !== 'all');
  };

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
    rememberOffset(logicalRowAt(top, $totalFilteredRows, $viewportHeight, $rowHeight));
    syncHeader(target.scrollLeft);
  };

  const queueScroll = (target: HTMLDivElement) => {
    if (!target.isConnected || target !== get(bodyScrollEl)) return;
    rememberOffset(logicalRowAt(target.scrollTop, $totalFilteredRows, $viewportHeight, $rowHeight));
    mirrorHorizontal(target.scrollLeft);
    if (pendingScrollEl !== target) pendingScrollEl = target;
    if (scrollFrame === null) scrollFrame = requestAnimationFrame(flushScroll);
  };

  const handleScroll = (event: Event) => {
    const target = event.currentTarget as HTMLDivElement;
    // Native scrolling has already moved the viewport. Let Svelte update its
    // rows in this event's microtask instead of waiting for another frame.
    if (!resizingRows && target.isConnected && $scrollTop !== target.scrollTop) {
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
    const frozen = columnLayout.columns.some(column => column.id === columnId && column.frozen);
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
    } else if (!cellMenu && !nearbyDialog && !columnMenu && !dateTimeDialog && !target.closest('.cell-dialog')) {
      focusedColumnId = null;
    }
  };

  const focusHeaderColumn = async (column: string) => {
    const index = get(visibleColumns).indexOf(column);
    if (index < 0) return;
    focusColumn(index);
    await tick();
    [...($headerScrollEl?.querySelectorAll<HTMLElement>('.column-heading') ?? [])]
      .find((element) => element.dataset.columnId === column)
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
      const target = [...(root?.querySelectorAll<HTMLElement>(selector) ?? [])]
        .find((element) => element.dataset.columnId === column);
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
      endColumnDrag();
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
        <span>of {$totalRows.toLocaleString()} rows</span>
      {:else}
        <strong>{$queryError?.cancelled ? 'Search canceled' : $queryError ? 'Result unavailable' : 'Loading rows…'}</strong>
        <span>· {$totalRows.toLocaleString()} source rows</span>
      {/if}
      {#if frozenViewport.overflow}
        <span class="meta-dot">·</span>
        <span class="frozen-overflow-hint" title="Scroll horizontally or focus a column to reveal it.">Wide frozen columns · scroll horizontally</span>
      {/if}
      {#if $selectedCount > 0}
        <span class="meta-dot">·</span>
        <span><strong>{$selectedCount}</strong> selected</span>
      {/if}
    </div>
    <span class="table-meta-right">Flagged {$queryCountKnown ? $filteredFlaggedCount.toLocaleString() : '—'}</span>
  </div>
  {#if $queryError && $queryCountKnown}
    <div class="query-page-error" role="alert">
      <span>Some rows could not be loaded. {$queryError.message}</span>
      <button type="button" on:click={() => dispatch('retry')}>Retry</button>
    </div>
  {/if}
  {#if $queryCountKnown && !$queryError && effectiveTotalRows === 0 && $pendingPages.size === 0}
    <WallpaperLayer>
    <div class="empty-rows">
      <svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round">
        <circle cx="11" cy="11" r="7" />
        <path d="m20 20-3.5-3.5" />
      </svg>
      <p>No rows match your filters.</p>
      <span>Adjust the search or clear a filter to see more rows.</span>
    </div>
    </WallpaperLayer>
  {:else}
    <div class="table-scroll" style={`--table-text-scale: ${$tableTextSize / 100}; --row-height: ${$rowHeight}px;`}>
      <div
        class="table-header-scroll"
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
              checked={headerState === 'all'}
              disabled={visibleRowIds.length === 0 || $selectionNeedsValidation}
              on:change={toggleVisibleRows}
              aria-label="Select visible rows"
              title="Select or clear the rows currently on screen"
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
            {@const utcOffset = columnKinds[column.id] === 'datetime' && $columnFormats[column.id] !== 'iso'
              ? $columnFormats[column.id] : undefined}
            <div
              class="header-cell column-heading" role="group"
              aria-label={`Column ${$columnLabels.get(column.id) ?? column.id}`}
              class:sticky={column.frozen}
              class:stickyData={column.frozen}
              class:lastFrozenData={lastFrozen === column.id}
              data-column-id={column.id}
              data-frozen={column.frozen}
              class:dragging={draggedColumnId === column.id}
              class:dropBefore={dropTarget?.id === column.id && !dropTarget.after}
              class:dropAfter={dropTarget?.id === column.id && dropTarget.after}
              on:pointerdown={(event) => beginColumnDrag(event, column.id)}
              style={`grid-column: ${column.index + 5};${column.frozen ? ` --sticky-data-left: ${column.left - frozenViewport.pan}px;` : ''}`}
              class:sorted={$sortKey === column.id}
            >
              <button type="button" class="column-sort"
                on:click={(event) => sortColumn(event, column.id)}
                on:focus={() => focusColumn(column.index)}
                on:mousedown={(event) => { if (event.button === 2) event.preventDefault(); }}
                on:contextmenu={(event) => openColumnMenu(event, column.id)}
                on:keydown={(event) => { columnTab(event, column.index); if (!event.defaultPrevented) columnHeaderKey(event, column.id); }}
                aria-pressed={$sortKey === column.id}
                aria-label={`${$columnLabels.get(column.id) ?? column.id}${utcOffset ? ` (UTC${utcOffset})` : ''}`}
                aria-keyshortcuts="F2"
                title={`Sort ${$columnLabels.get(column.id) ?? column.id}; drag to move; F2 to resize; right-click for actions`}>
                <span class="column-heading-title">
                  <span class="header-label">{$columnLabels.get(column.id) ?? column.id}</span>
                  {#if utcOffset}
                    <span class="column-utc-offset" title={`UTC${utcOffset}`} aria-hidden="true">{utcOffset}</span>
                  {/if}
                </span>
                {#if $sortKey === column.id}
                  <span class="sort-indicator" aria-hidden="true">{$sortDirection === 'asc' ? '▲' : '▼'}</span>
                {/if}
              </button>
              <button type="button" class="column-actions-trigger"
                tabindex="-1"
                aria-label={`Actions for column ${$columnLabels.get(column.id) ?? column.id}`}
                title={`Search or filter ${$columnLabels.get(column.id) ?? column.id}`}
                aria-haspopup="menu" aria-expanded={columnMenu?.columnId === column.id}
                on:click={(event) => openColumnMenu(event, column.id)}
                on:focus={() => focusColumn(column.index)}>
                <svg width="12" height="12" viewBox="0 0 24 24" fill="currentColor" aria-hidden="true"><circle cx="12" cy="5" r="2"/><circle cx="12" cy="12" r="2"/><circle cx="12" cy="19" r="2"/></svg>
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
          {#if !$queryError?.blocked && ($queryError || $appliedResultLoading)}
            <button type="button" on:click={() => $queryError ? dispatch('retry') : dispatch('cancelSearch')}>
              {$queryError ? 'Retry' : 'Cancel search'}
            </button>
          {/if}
        </div>
      {/if}
      <WallpaperLayer pinnedWidth={Math.max(stickyWidth, frozenViewport.edge)}>
      <div
        class="virtual-viewport"
        id="project-table-viewport"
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
                bookmarkTarget={item.row?.row_index === bookmarkRowIndex && item.row.bookmarked === true}
                {hasDatetimeColumn} hiddenColumns={$hiddenColumns}
                selected={item.row ? $selectedRowIds.has(item.row.row_index) : false}
                selectionDisabled={$selectionNeedsValidation}
                {largePage} showLargeNotice={largePage && (item.position === startIndex || item.position % $pageSize === 0)}
                columns={renderedColumns} columnCount={$visibleColumns.length} {gridTemplate} {columnKinds}
                pinControls={annotationLayout.pinControls} pinNote={annotationLayout.pinNote}
                frozenPan={frozenViewport.pan} {lastFrozen}
                {focusColumn} {openCellMenu} {columnTab}
              />
            {/each}
          </div>
        </div>
      </div>
      </WallpaperLayer>
      {#if $tableWidth > 0 && horizontalMaximum > 1}
        <div
          class="table-horizontal-scroll"
          bind:this={horizontalScrollEl}
          style={`width: ${$tableWidth}px;`}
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
  {/if}
</section>

{#if cellMenu}
  {#key cellMenu}
    {@const { trigger, validTimeColumns, unloadedTimeColumns, ...menuProps } = cellMenu}
    <CellContextMenu
      {...menuProps}
      on:close={(event) => closeCellMenu(event.detail.restoreFocus)}
      on:notify={(event) => dispatch('notify', event.detail)}
      on:iocRule={(event) => dispatch('iocRule', event.detail)}
      on:nearby={openNearbyDialog}
    />
  {/key}
{/if}

{#if nearbyDialog}
  <NearbyEventsDialog projectId={nearbyDialog.projectId} rowIndex={nearbyDialog.rowIndex}
    timeColumns={nearbyDialog.timeColumns} validTimeColumns={nearbyDialog.validTimeColumns}
    unloadedTimeColumns={nearbyDialog.unloadedTimeColumns} on:cancel={closeNearbyDialog}
    on:submit={(event) => submitNearbyDialog(event.detail)} />
{/if}

{#if dateTimeDialog}
  <DateTimeFormatDialog bind:this={dateTimeEditor} {closing} projectId={dateTimeDialog.projectId} columnId={dateTimeDialog.columnId}
    label={$columnLabels.get(dateTimeDialog.columnId) ?? dateTimeDialog.columnId}
    initialPattern={$projectDetail?.project.meta.datetime_formats?.[dateTimeDialog.columnId] ?? null}
    {saveDateTimeFormat} on:close={closeDateTimeFormat} />
{/if}

{#if columnMenu}
  {#key columnMenu}
    <ColumnContextMenu columnId={columnMenu.columnId}
      label={$columnLabels.get(columnMenu.columnId) ?? columnMenu.columnId}
      frozen={columnLayout.columns.some(column => column.id === columnMenu?.columnId && column.frozen)}
      displayFormat={$columnFormats[columnMenu.columnId] ?? 'original'}
      columnKind={columnKinds[columnMenu.columnId]}
      x={columnMenu.x} y={columnMenu.y}
      on:search={(event) => searchColumn(event.detail.columnId)}
      on:hide={(event) => void hideColumn(event.detail.columnId)}
      on:freeze={(event) => freezeColumn(event.detail.columnId)}
      on:unfreeze={unfreezeColumns}
      on:dateTimeFormat={openDateTimeFormat}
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
  .column-utc-offset { flex-shrink: 0; color: var(--muted); font-size: 0.85em; white-space: nowrap; }
  .column-actions-trigger { flex-basis: 16px; width: 16px; }
  .column-heading.dragging .column-sort { cursor: grabbing; }
  .table-query-state { position: absolute; inset: 38px 0 0; z-index: 20; display: flex; flex-direction: column; align-items: center; justify-content: center; gap: 8px; padding: 18px; background: var(--surface); text-align: center; }
  .table-query-state p { margin: 0; color: var(--fg); font-size: 13px; }
  .table-query-state span { max-width: 100%; white-space: pre-wrap; overflow-wrap: anywhere; color: var(--muted); font-size: 11px; }
  .query-page-error { display: flex; align-items: center; justify-content: space-between; gap: 10px; padding: 5px 8px; color: var(--fg); background: var(--surface-weak); border: 1px solid var(--border); font-size: 11px; }
  .query-page-error span { min-width: 0; overflow-wrap: anywhere; }
  .query-page-error button, .table-query-state button { flex-shrink: 0; padding: 4px 9px; border: 1px solid var(--border); border-radius: 4px; background: var(--surface); color: var(--fg); font-size: 11px; }
</style>
