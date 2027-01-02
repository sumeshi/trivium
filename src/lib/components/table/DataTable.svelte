<script lang="ts">
  import { formatCount } from '../../utils/formatCount';
  import Icon from '../Icon.svelte';
  import { createEventDispatcher, onDestroy, onMount, tick } from 'svelte';
  import { get } from 'svelte/store';
  import { FULL_COLUMN_LIMIT, tableColumnLayout, tableColumnStyle, visibleTableColumns } from '../../columns/columnWindow';
  import type { TableColumn } from '../../columns/columnWindow';
  import { createTableViewport, readScrollTop, writeScrollTop } from '../../table/tableViewport';
  import { buildVirtualRows, recycleSlots } from '../../table/renderSlots';
  import type { RenderSlot } from '../../table/renderSlots';
  import { trackColumnDrag, type ColumnDrop } from '../../columns/columnDrag';
  import { focusIfLost, isTabKey } from '../../utils/keyboard';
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
    SELECT_COL_WIDTH, INDEX_COL_WIDTH, FLAG_COL_WIDTH,
    MIN_MEMO_WIDTH, MIN_DATA_WIDTH, MAX_DATA_WIDTH, BUFFER,
  } from '../../table/state';
  import type { CachedRow, VirtualRow } from '../../table/state';
  import type { Cell } from '../../types';
  import type { SaveDateTimeFormat } from '../../backend';
  import { isRowSelected } from '../../table/selection';
  import CellContextMenu from './CellContextMenu.svelte';
  import NearbyEventsDialog from '../analysis/NearbyEventsDialog.svelte';
  import { nearbyTimeColumns } from '../../analysis/nearbyEvents';
  import type { NearbyIntent } from '../../analysis/nearbyEvents';
  import ColumnContextMenu from './ColumnContextMenu.svelte';
  import DecodeDialog from './DecodeDialog.svelte';
  import DateTimeFormatDialog from './DateTimeFormatDialog.svelte';
  import WallpaperLayer from '../app/WallpaperLayer.svelte';

  import {
    maxScrollTop,
    scrollTopToRevealRow,
    virtualWindow
  } from '../../table/virtualScroll';
  import { useWorkspace } from "../../workspace/context";
  import { tableTextSize } from '../../appearance/tableTextSize';
  const workspace = useWorkspace();
  const {
    rowsCache, pendingPageCount, totalRows, totalFilteredRows, filteredFlaggedCount, visibleColumns,
    orderedColumns, columnOrder, columnKinds, columnFormats, setColumnFormat, columnWidths, columnWindow,
    sortKey, sortDirection, bodyScrollEl, headerScrollEl, viewportHeight, scrollTop, scrollLeft, rowHeight,
    tableWidth, projectDetail, columnLabels, toggleSort,
    positionToRowIndex, largePages, overflowPages, pageSize, rowSelection, selectedCount, selectionReady, captureRows,
    selectAllRows, searchColumns, hiddenColumns, frozenThrough, expandedCell,
    appliedResultStatus, viewGeneration, queryError,
    backend, createReadScope, analysisQuery, resultStatus,
  } = workspace;
  const noteColumnWidth = columnWidths.note;

  export let canSearchLogs = true;
  export let analysisBusy = false;
  export let closing = false;
  export let rowLocation: import('../../workspace/navigation').RowLocation | null = null;
  export let ensureRangeLoaded: (start: number, end: number) => void = () => {};
  export let saveDateTimeFormat: SaveDateTimeFormat;
  const dispatch = createEventDispatcher<{
    investigate: import('../../analysis/logs').Investigation;
    notify: { message: string; tone: 'success' | 'error' };
    columnRule: { columnId: string };
    columnGroup: { columnId: string; keyboard: boolean };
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
  let pendingTab: { event: KeyboardEvent; top: number; entering: boolean } | null = null;
  let columnMenu: (ColumnOwner & { x: number; y: number }) | null = null;
  let columnDialog: (ColumnOwner & { kind: 'datetime' | 'decode' }) | null = null;
  let dateTimeEditor: DateTimeFormatDialog | undefined;
  export function hasUnsavedDateTimeFormat(): boolean { return dateTimeEditor?.hasUnsavedChanges() ?? false; }
  export function focusDateTimeFormat(): void { dateTimeEditor?.focusDraft(); }
  let virtualRows: VirtualRow[] = [];
  let horizontalScrollEl: HTMLDivElement | null = null;
  let selectAllEl: HTMLInputElement | null = null;
  let renderedColumns: readonly TableColumn[] = [];
  let rowSlots: readonly RenderSlot<VirtualRow>[] = [];
  let focusedColumnId: string | null = null;
  let resizingColumnId: string | null = null;
  let draggedColumnId: string | null = null;
  let dropTarget: ColumnDrop | null = null;
  let columnDrag: { projectId: string; generation: number; columnId: string; cancel(): void } | null = null;
  let suppressSortClick = false;
  $: hasDatetimeColumn = Object.values($columnKinds).includes('datetime');
  // During horizontal reads, retained rows can still contain the previous window's cells.
  $: mixedTimeColumns = $visibleColumns.length > FULL_COLUMN_LIMIT
    ? new Set($visibleColumns.filter(id => $columnKinds[id] === 'string')) : undefined;

  const viewport = createTableViewport(workspace);
  const { resizingRows, queueScroll, syncHorizontal, handleScroll, handleHorizontalScroll, forwardWheel } = viewport;
  onMount(viewport.mount);
  $: viewport.resizeRows($rowHeight);

  const restoreTableFocus = (trigger: HTMLElement) => {
    // Both cells and headers reveal their column on ordinary keyboard focus.
    restoringTableFocus = true;
    try {
      trigger.focus({ preventScroll: true });
    } finally {
      restoringTableFocus = false;
    }
  };

  async function keepRowFocus(row: HTMLElement, control: HTMLElement) {
    const owner = projectId, generation = $viewGeneration, index = row.dataset.rowIndex;
    await tick();
    // Moving a retained DOM node can blur it even when its row hasn't changed.
    if (owner === projectId && generation === $viewGeneration && index === row.dataset.rowIndex
      && document.activeElement === document.body && control.isConnected) restoreTableFocus(control);
  }

  $: projectId = $projectDetail?.project.meta.id ?? '';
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
  $: offsetY = windowGeometry.innerTop + viewport.roundingOffset($scrollTop);
  $: totalHeight = windowGeometry.height;
  $: ({ visibleStart, visibleEnd } = windowGeometry);
  $: visiblePage = Math.floor(visibleStart / $pageSize);
  $: queryCountKnown = $appliedResultStatus === 'ready';
  $: {
    const next = queryCountKnown
      ? buildVirtualRows(startIndex, endIndex, $rowsCache, $positionToRowIndex, virtualRows)
      : virtualRows.length ? [] : virtualRows;
    if (next !== virtualRows) virtualRows = next;
  }
  // Release focus before choosing columns so diagonal scrolls request only the new window.
  let renderedProjectId = '';
  $: {
    const active = $bodyScrollEl && document.activeElement;
    if (active instanceof HTMLElement && $bodyScrollEl?.contains(active)) {
      const row = active.closest<HTMLElement>('.data-row');
      if (row) {
        const position = Number(row.dataset.position);
        if (renderedProjectId !== projectId || position < visibleStart || position >= visibleEnd
          || virtualRows[position - startIndex]?.row?.row_index !== Number(row.dataset.rowIndex)) {
          restoreTableFocus($bodyScrollEl);
        } else void keepRowFocus(row, active);
      }
    }
    renderedProjectId = projectId;
  }

  $: annotationLayout = annotationColumnLayout($noteColumnWidth, $tableWidth, $visibleColumns.length > 0);
  $: stickyWidth = annotationLayout.pinnedWidth;
  $: dataStart = annotationLayout.dataStart;
  $: columnLayout = tableColumnLayout($orderedColumns, $visibleColumns,
    $visibleColumns.map(column => $columnWidths.get(column) ?? MIN_DATA_WIDTH), $frozenThrough, dataStart);
  $: lastFrozen = columnLayout.columns[columnLayout.frozenCount - 1]?.id ?? null;
  $: focusedColumn = focusedColumnId ? columnLayout.byId.get(focusedColumnId) : undefined;
  $: measureFrozen = (width: number, left: number) =>
    frozenColumnViewport(columnLayout, stickyWidth, width, left, focusedColumn?.frozen ? undefined : focusedColumn?.width);
  $: frozenViewport = measureFrozen($tableWidth, $scrollLeft);
  $: {
    const next = visibleTableColumns(columnLayout, $scrollLeft, $tableWidth, frozenViewport, renderedColumns, 2,
      [focusedColumnId, columnDrag?.columnId ?? null, resizingColumnId]);
    if (next !== renderedColumns) {
      renderedColumns = next;
      columnWindow.set({ rendered: next, fixedCount: frozenViewport.overflow ? 0 : columnLayout.frozenCount });
    }
  }
  $: effectiveTableWidth = Math.max(columnLayout.width, $tableWidth);
  // Both mirrors need the body's usable width, excluding any vertical scrollbar.
  $: viewportWidth = $tableWidth > 0 ? `${$tableWidth}px` : undefined;
  $: horizontalMaximum = Math.max(0, effectiveTableWidth - $tableWidth);
  $: viewport.syncFooter(horizontalScrollEl, $scrollLeft);
  $: dataTracks = columnLayout.gridTracks(renderedColumns);
  $: gridTemplate = [
    `${SELECT_COL_WIDTH}px`,
    `${INDEX_COL_WIDTH}px`,
    `${FLAG_COL_WIDTH}px`,
    `${annotationLayout.noteWidth}px`,
    dataTracks
  ].join(' ');

  // Set CSS variables to specify sticky column positions
  $: if (typeof document !== 'undefined') {
    document.documentElement.style.setProperty('--sticky-index', `${SELECT_COL_WIDTH}px`);
    document.documentElement.style.setProperty('--sticky-flag', `${SELECT_COL_WIDTH + INDEX_COL_WIDTH}px`);
    document.documentElement.style.setProperty('--sticky-memo', `${SELECT_COL_WIDTH + INDEX_COL_WIDTH + FLAG_COL_WIDTH}px`);
    document.documentElement.style.setProperty('--sticky-data', `${stickyWidth}px`);
  }

  $: if (!$resizingRows && queryCountKnown) {
    // The explicit first query establishes the result count. Once known, a
    // settled edit can unblock an adjacent page without changing this range.
    $largePages;
    $pageSize;
    visiblePage;
    ensureRangeLoaded(startIndex, endIndex);
  }
  $: if (!$resizingRows) viewport.reconcile(
    $bodyScrollEl, $scrollTop, maxScrollTop(effectiveTotalRows, $viewportHeight, $rowHeight),
    queryCountKnown && !$pendingPageCount,
  );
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

  const renderedRow = (index: number) => $bodyScrollEl?.querySelector<HTMLElement>(`.data-row[data-row-index="${index}"]`);

  // A menu can close on scroll before the virtual window catches up.
  function columnsInView() {
    if (!$bodyScrollEl) return [];
    const { scrollLeft: left, clientWidth: width } = $bodyScrollEl;
    return visibleTableColumns(columnLayout, left, width, measureFrozen(width, left), [], 0);
  }

  function visibleRow(rowIndex: number, fallbackPosition?: number) {
    const body = $bodyScrollEl;
    if (!body) return null;
    const { visibleStart, visibleEnd } = virtualWindow(readScrollTop(body), effectiveTotalRows, body.clientHeight, 0, $rowHeight);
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
    const visible = columnsInView();
    const column = visible.find(item => item.id === columnId) ?? visible[0];
    return columnElement(row, column?.id, 'button.cell[data-column-id]') ?? row.querySelector('input');
  }

  export function focusSourceRow(rowIndex: number, opener: Element | null) {
    const active = document.activeElement;
    // Recycling can move focus to the viewport while a source jump is pending.
    if (active !== opener && active !== document.body && active !== $bodyScrollEl) return;
    const control = visibleRowControl(rowIndex, opener?.closest<HTMLElement>('[data-column-id]')?.dataset.columnId);
    if (control) restoreTableFocus(control);
  }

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

  function restoreMenuFocus(control: HTMLElement | undefined, columnId: string) {
    const body = $bodyScrollEl;
    if (!body) return;
    const visible = control && (!columnId || columnsInView().some(column => column.id === columnId));
    restoreTableFocus(visible ? control : body);
  }

  const restoreRowControlFocus = (owner: CellMenuState | null) => {
    if (!owner || owner.projectId !== projectId || !$bodyScrollEl) return;
    // Row-number buttons have no column id.
    const control = columnElement(visibleRow(owner.rowIndex), owner.columnId || undefined, 'button.cell');
    restoreMenuFocus(control, owner.columnId);
  };

  // Dismissing a menu on scroll can remove the focused item without a focusin event.
  const syncColumnFocus = (target: Element | null = document.activeElement) => {
    const cell = target?.closest<HTMLElement>('[data-column-id]');
    if (cell && ($headerScrollEl?.contains(cell) || $bodyScrollEl?.contains(cell))) {
      focusedColumnId = cell.dataset.columnId ?? null;
    } else if (!cellMenu && !nearbyDialog && !columnMenu && !columnDialog && !target?.closest('.cell-dialog')) {
      focusedColumnId = null;
    }
  };

  const closeCellMenu = (restoreFocus: boolean) => {
    const owner = cellMenu;
    cellMenu = null;
    if (restoreFocus) restoreRowControlFocus(owner);
    else syncColumnFocus();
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
    workspace.interruptJump();
    event.preventDefault();
    event.stopPropagation();
    if (!projectId) return;
    const cell = row.cells[column];
    if (column && !cell) return;
    const timeColumns = nearbyTimeColumns($projectDetail?.columns ?? [], $columnKinds, column, row.cells, $hiddenColumns, mixedTimeColumns);
    columnMenu = null;
    if ((!cell || cell.kind === 'missing') && !timeColumns.length) return closeCellMenu(false);
    focusedColumnId = column || null;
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
      restoreMenuFocus(owner.trigger, owner.columnId);
    }
  };
  const closeColumnMenu = (restoreFocus: boolean) => {
    const owner = columnMenu;
    columnMenu = null;
    if (restoreFocus) restoreColumnFocus(owner);
    else syncColumnFocus();
  };

  function decodeSamples(id: string, rows: VirtualRow[], start: number, end: number) {
    const samples = new Map<string, Cell>();
    for (const { position, row } of rows) {
      if (position < start || position >= end) continue;
      const cell = row?.cells[id];
      if (cell?.text) samples.set(JSON.stringify([cell.kind, cell.truncated, !!cell.jsonString, !!cell.quoted, cell.text]), cell);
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
      event.preventDefault(); event.stopPropagation(); void focusColumnControl(columnId, 'resize'); return;
    }
    if (event.key === 'ContextMenu' || event.key === 'ArrowDown' || (event.shiftKey && event.key === 'F10')) {
      openColumnMenu(event, columnId);
    }
  };

  const searchColumn = (columnId: string) => {
    searchColumns.set([columnId]);
    closeColumnMenu(false);
    document.querySelector<HTMLTextAreaElement>('[aria-label="Search rows"]')?.focus();
  };

  const finishColumnChange = async (columnId: string, hiddenIndex?: number) => {
    const owner = projectId, generation = $viewGeneration;
    columnMenu = null;
    await tick();
    if (owner !== projectId || generation !== $viewGeneration) return;
    const next = hiddenIndex === undefined ? columnId : $visibleColumns[Math.min(hiddenIndex, $visibleColumns.length - 1)];
    if (next) await focusColumnControl(next);
    else document.querySelector<HTMLButtonElement>('[aria-label="Choose visible columns"]')?.focus();
  };

  const hideColumn = (columnId: string) => {
    const column = columnLayout.byId.get(columnId);
    if (!column) return;
    hiddenColumns.set(new Set($hiddenColumns).add(columnId));
    return finishColumnChange(columnId, column.index);
  };

  const setFrozenThrough = (columnId: string) => {
    const target = columnId || columnMenu?.columnId;
    if (!target || !columnLayout.byId.has(target)) return;
    frozenThrough.set(columnId);
    return finishColumnChange(target);
  };

  const moveColumn = (columnId: string, target: string, after = false) => {
    const order = get(orderedColumns);
    const next = moveDisplayColumn(order, columnId, target, after);
    if (next === order) return closeColumnMenu(false);
    columnOrder.set([...next]);
    return finishColumnChange(columnId);
  };
  const resizeKeydown = (event: KeyboardEvent, columnId: string, index: number) => {
    if (event.defaultPrevented) { void revealAfterResize(event.target as HTMLElement, columnId); return; }
    if (event.key === 'Escape') {
      event.preventDefault(); event.stopPropagation(); void focusColumnControl(columnId);
    } else columnTab(event, index);
  };
  const trackColumnResize = (columnId: string, active: boolean) => {
    if (active || resizingColumnId === columnId) resizingColumnId = active ? columnId : null;
  };
  const fitColumn = (columnId: string | null) => {
    const body = get(bodyScrollEl), header = get(headerScrollEl);
    if (!body?.isConnected || !header || get(appliedResultStatus) !== 'ready') return;
    const heading = columnId === null ? header.querySelector<HTMLElement>('.note-heading')
      : columnElement(header, columnId);
    if (!heading) return;
    const width = visibleColumnWidth(body, heading, columnId,
      columnId === null ? MIN_MEMO_WIDTH : MIN_DATA_WIDTH, columnId === null ? annotationLayout.maxNoteWidth : MAX_DATA_WIDTH);
    if (width === undefined) return;
    if (columnId === null) noteColumnWidth.set(width);
    else columnWidths.resize([[columnId, width]]);
  };
  const fitReads = createReadScope();
  let fittingColumns = false;
  $: canFitColumns = !!columnMenu && !closing && !fittingColumns && $resultStatus === 'ready'
    && windowGeometry.visibleStart < windowGeometry.visibleEnd && virtualRows.length > 0
    && virtualRows.every(({ position, row }) => row || position < windowGeometry.visibleStart || position >= windowGeometry.visibleEnd);
  const fitColumns = async () => {
    const body = $bodyScrollEl, header = $headerScrollEl, api = $backend;
    if (!canFitColumns || !body?.isConnected || !header || columnMenu?.projectId !== projectId) return;
    const { trigger, columnId } = columnMenu;
    closeColumnMenu(true);
    const owner = projectId, generation = $viewGeneration, query = $analysisQuery;
    const layout = columnLayout, formats = $columnFormats, labels = $columnLabels;
    const top = readScrollTop(body), left = body.scrollLeft, height = body.clientHeight, scale = $tableTextSize;
    const current = () => !closing && body.isConnected && body === $bodyScrollEl && generation === $viewGeneration
      && owner === projectId && query === $analysisQuery && $resultStatus === 'ready'
      && layout === columnLayout && formats === $columnFormats && labels === $columnLabels
      && scale === $tableTextSize && top === readScrollTop(body) && height === body.clientHeight;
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
      if (!widths?.size || !current()) return;
      const follow = body.scrollLeft === left;
      columnWidths.resize(widths);
      if (follow) await revealAfterResize(trigger, columnId);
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

  const focusColumn = (index: number) => {
    if (!$bodyScrollEl) return;
    focusedColumnId = $visibleColumns[index] ?? null;
    if (restoringTableFocus) return;
    syncHorizontal(horizontalScrollForColumn(index, columnLayout,
      stickyWidth, $bodyScrollEl.scrollLeft, $bodyScrollEl.clientWidth));
  };

  const revealHeaderControl = (control: HTMLElement, columnId: string | null) => {
    const body = get(bodyScrollEl), header = get(headerScrollEl);
    if ((columnId === null && annotationLayout.pinNote) || !body || !header) return;
    const frozen = columnId !== null && columnLayout.byId.get(columnId)?.frozen;
    const viewportStart = body.getBoundingClientRect().left + body.clientLeft;
    const pinned = columnId !== null && !frozen ? Math.max(stickyWidth, frozenViewport.edge) : stickyWidth;
    const left = viewportStart + pinned;
    const right = viewportStart + body.clientWidth;
    const heading = columnId ? control.closest<HTMLElement>('.column-heading') : null;
    const target = heading && heading.offsetWidth <= right - left ? heading : control;
    const rect = target.getBoundingClientRect();
    const delta = rect.left < left ? Math.floor(rect.left - left)
      : rect.right > right ? Math.ceil(rect.right - right) : 0;
    // The browser can scroll the header independently when focusing its handle.
    syncHorizontal((frozen && delta ? frozenViewport.pan : header.scrollLeft) + delta);
  };

  const revealAfterResize = async (control: HTMLElement, columnId: string | null) => {
    await tick();
    if (document.activeElement === control) revealHeaderControl(control, columnId);
  };

  const noteResizeKeydown = (event: KeyboardEvent) => {
    if (event.defaultPrevented) void revealAfterResize(event.target as HTMLElement, null);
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
    syncHorizontal(body.scrollLeft + delta);
  };

  function revealFocusedRow(body: HTMLDivElement, position: number, from = readScrollTop(body)) {
    const top = scrollTopToRevealRow(position, from, effectiveTotalRows, body.clientHeight, $rowHeight);
    if (top !== readScrollTop(body)) {
      writeScrollTop(body, top);
      queueScroll(body);
    }
  }

  const clearTabFocus = () => { pendingTab = null; };
  const trackTabPress = (event: KeyboardEvent) => {
    const body = $bodyScrollEl;
    if (!body || !isTabKey(event) || event.altKey || event.ctrlKey || event.metaKey) return;
    // WebKitGTK can focus a row button via Tab without applying :focus-visible.
    const entering = event.target === body || !(event.target instanceof Element && body.contains(event.target));
    pendingTab = { event, top: readScrollTop(body), entering };
    requestAnimationFrame(clearTabFocus);
  };

  const trackFocus = (event: FocusEvent) => {
    const target = event.target;
    if (!(target instanceof Element)) return;
    const pending = pendingTab;
    pendingTab = null;
    const body = $bodyScrollEl;
    if (pending && !pending.event.defaultPrevented && !restoringTableFocus && body?.contains(target)) {
      // Native Tab scrolls in physical pixels before focusin, even on a compressed viewport.
      const row = target.closest<HTMLElement>('.data-row');
      if (row && pending.entering) {
        writeScrollTop(body, pending.top);
        if (enterRows(pending.event.shiftKey, target)) return;
      } else if (row) revealFocusedRow(body, Number(row.dataset.position), pending.top);
    }
    if (!annotationLayout.pinNote && !restoringTableFocus && target instanceof HTMLElement
      && target.matches('.memo-button, .row-tags-button') && (pending || target.matches(':focus-visible'))) {
      // Wait for native focus scrolling, which can center the Note behind the fixed controls.
      requestAnimationFrame(() => revealRowNoteControl(target));
    }
    syncColumnFocus(target);
  };

  const focusColumnControl = async (id: string, destination: 'header' | 'resize' | number = 'header') => {
    const column = columnLayout.byId.get(id);
    if (!column) return;
    const owner = projectId, generation = $viewGeneration;
    focusColumn(column.index);
    await tick();
    if (owner !== projectId || generation !== $viewGeneration) return;
    if (typeof destination === 'number') {
      const body = $bodyScrollEl;
      const cell = columnElement(body, id, `.data-row[data-position="${destination}"] > [data-column-id]`);
      if (!body || !cell) return;
      revealFocusedRow(body, destination);
      restoreTableFocus(cell);
      return;
    }
    const selector = destination === 'resize' ? '.column-resize-handle' : '.column-sort';
    const control = columnElement($headerScrollEl, id)?.querySelector<HTMLElement>(selector);
    if (!control) return;
    if (destination === 'resize') revealHeaderControl(control, id);
    restoreTableFocus(control);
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
    void focusColumnControl(column, destination);
  };

  function enterRows(back: boolean, target: Element) {
    const { focusStart, focusEnd } = windowGeometry;
    const rows = virtualRows.filter(({ row, position }) => row && position >= focusStart && position < focusEnd);
    const item = back ? rows.at(-1) : rows[0];
    if (!item?.row) return false;
    const last = back && $visibleColumns.at(-1);
    if (last) {
      void focusColumnControl(last, item.position);
      return true;
    }
    const row = renderedRow(item.row.row_index);
    const control = back
      ? row?.querySelector('.row-tags-button') ?? row?.querySelector('.memo-button')
      : row?.querySelector('input:enabled, button:enabled');
    if (!(control instanceof HTMLElement) || control === target) return false;
    control.focus();
    return true;
  }

  onDestroy(() => {
    columnDrag?.cancel();
    fitReads.dispose();
  });
</script>

<svelte:window on:keydown|capture={trackTabPress} on:pointerdown|capture={clearTabFocus} on:focusin={trackFocus} />

<section class="table-wrapper" data-frozen-pan={frozenViewport.pan}
  data-frozen-max-pan={frozenViewport.maxPan} data-frozen-reserve={frozenViewport.reserve}>
  <div class="table-meta">
    <div class="table-meta-left">
      {#if queryCountKnown}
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
    <span class="table-meta-right">Flagged {queryCountKnown ? $filteredFlaggedCount.toLocaleString() : '—'}</span>
  </div>
  {#if $queryError && queryCountKnown}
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
          <ColumnResizeHandle label="Note" width={$noteColumnWidth} minWidth={MIN_MEMO_WIDTH} maxWidth={annotationLayout.maxNoteWidth}
            tabIndex={0} on:focusin={(event) => revealHeaderControl(event.target as HTMLElement, null)}
            on:resize={(event) => noteColumnWidth.set(event.detail.width)}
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
            style={tableColumnStyle(column, frozenViewport.pan)}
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
              on:resize={(event) => columnWidths.resize([[column.id, event.detail.width]])} />
          </div>
        {/each}
      </div>
    </div>
    {#if !queryCountKnown}
      <div class="table-query-state" role={$queryError && !$queryError.cancelled ? 'alert' : 'status'} aria-live="polite">
        {#if $queryError}
          <p>{$queryError.cancelled ? $queryError.message : 'Could not load rows.'}</p>
          {#if !$queryError.cancelled}<span>{$queryError.message}</span>{/if}
        {:else}
          <p>Loading rows…</p>
        {/if}
        {#if $queryError || $appliedResultStatus === 'pending'}
          <button type="button" on:click={() => $queryError ? dispatch('retry') : dispatch('cancelSearch')}>
            {$queryError?.reload ? 'Reload saved project' : $queryError ? 'Retry' : 'Cancel search'}
          </button>
        {/if}
      </div>
    {/if}
    <WallpaperLayer pinnedWidth={Math.max(stickyWidth, frozenViewport.edge)}>
      <!-- svelte-ignore a11y_no_noninteractive_element_interactions (Page keys scroll the region at the logical row scale.) -->
      <div
        class="virtual-viewport"
        class:columns-fit={horizontalMaximum === 0}
        id="project-table-viewport"
        role="region" aria-label="Log rows"
        tabindex="-1"
        bind:this={$bodyScrollEl}
        on:scroll={handleScroll}
        on:keydown={viewport.handleVerticalKey}
        on:wheel={forwardWheel}
      >
        <div class="virtual-spacer" style={`height: ${totalHeight}px; width: ${effectiveTableWidth}px;`}>
          <div class="virtual-inner" style={`top: ${offsetY}px;`}>
            {#each rowSlots as entry (entry.slot)}
              {@const item = entry.value}
              {@const page = Math.floor(item.position / $pageSize)}
              {@const largePage = !item.row && ($largePages.has(page)
                || (!$queryError && !$pendingPageCount && $overflowPages.has(page)))}
              <TableRow
                row={item.row} position={item.position} {projectId}
                jumpTarget={rowLocation !== null && item.row?.row_index === rowLocation.rowIndex && (!rowLocation.bookmark || item.row.bookmarked === true)}
                {hasDatetimeColumn} {mixedTimeColumns} hiddenColumns={$hiddenColumns}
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
      {#if queryCountKnown && !$queryError && effectiveTotalRows === 0 && $pendingPageCount === 0}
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
        on:keydown={event => viewport.handleHorizontalKey(event, horizontalMaximum, frozenViewport)}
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
    on:format={event => { closeColumnDialog(); setColumnFormat(event.detail); }} />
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
      on:freeze={(event) => setFrozenThrough(event.detail.columnId)}
      on:unfreeze={() => setFrozenThrough('')}
      on:editFormat={event => openColumnDialog(event.detail)}
      on:format={(event) => {
        closeColumnMenu(true);
        setColumnFormat(event.detail);
      }}
      on:rule={(event) => { closeColumnMenu(false); dispatch('columnRule', event.detail); }}
      on:group={(event) => { closeColumnMenu(false); dispatch('columnGroup', event.detail); }}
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
