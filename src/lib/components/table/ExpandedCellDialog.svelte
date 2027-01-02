<script lang="ts">
  import Icon from '../Icon.svelte';
  import PanelAction from '../PanelAction.svelte';
  import { createEventDispatcher, onDestroy, tick } from 'svelte';
  import { derived, get } from 'svelte/store';
  import { errorMessage } from '../../errors';
  import { emptyFilters } from '../../filters/searchScope';
  import { focusIfLost, isHistoryShortcut, isTabKey, releaseOffscreenFocus } from '../../utils/keyboard';
  import { formatColumnCell } from '../../columns/columnDisplay';
  import { isDecodeFormat } from '../../columns/decode';
  import { cellLiteral, displayName, displayText, exactKind, type CellLiteral } from '../../ipcValues';
  import { createLatestRequest } from '../../utils/latestRequest';
  import { beginCopy } from '../../utils/clipboard';
  import { dialogControls, dismissOnBackdrop } from '../../utils/dialogBackdrop';
  import { createRowDetails, detailCopyRow, detailCopyValue, detailFilterValue } from '../../table/rowDetails';
  import { createRowDetailsNavigation } from '../../table/rowDetailsNavigation';
  import type { DetailNavigationState, DetailResultScope } from '../../table/rowDetailsNavigation';
  import type { DetailField, DetailTarget } from '../../table/rowDetails';
  import type { GetCellResult } from '../../backend';
  import { tableFormats } from '../../table/state';
  import { useWorkspace } from '../../workspace/context';
  import BookmarkIcon from '../annotations/BookmarkIcon.svelte';
  import CellObservations from './CellObservations.svelte';

  const {
    backend, columnFormats, columnLabels, expandedCell, hiddenColumns, orderedColumns, visibleColumns, projectDetail,
    addFilterCondition, createReadScope, appliedFilters, resultStatus, sortKey, sortDirection,
    viewGeneration, externalAnnotationRevision, resultAnnotationVersion, saveAnnotation, prepareDetailRead,
  } = useWorkspace();
  let observationColumn: string | null = null;
  let showHiddenColumns = false;
  const reads = createReadScope();
  const navigationReads = createReadScope();
  const dispatch = createEventDispatcher<{
    jump: import('../../analysis/logs').RowTarget;
    notify: { message: string; tone: 'success' | 'error' };
    iocRule: CellLiteral;
  }>();
  let alive = true;
  let fields: ReadonlyMap<string, DetailField> = new Map();
  let loadedKey = '';
  let copyingTarget: DetailTarget | null = null;
  let closeButton: HTMLButtonElement | undefined;
  let dialogEl: HTMLDivElement | null = null;
  let scrollEl: HTMLDivElement | null = null;
  let nearbyFields = new Set<string>();
  let focusedField: string | undefined;
  let tabTarget: string | undefined;
  const fieldTabs = createLatestRequest();
  let fieldObserver: IntersectionObserver | null = null;
  let anchor: { field: HTMLElement; top: number } | 'end' | null = null;
  let navigationState: DetailNavigationState = { busy: false, position: null, total: 0, error: '' };
  let navigationScope: DetailResultScope | null = null;
  $: detailFileName = displayName($projectDetail?.project.meta.source_file_name || $projectDetail?.project.meta.name || 'Row details');
  const resultScopeKey = derived(
    [viewGeneration, appliedFilters, sortKey, sortDirection, resultAnnotationVersion, externalAnnotationRevision],
    values => JSON.stringify(values),
  );

  const navigation = createRowDetailsNavigation({
    current: () => $expandedCell && navigationScope ? {
      scope: $resultScopeKey, projectId: $expandedCell.projectId, rowIndex: $expandedCell.rowIndex, ...$expandedCell.annotationSnapshot,
    } : null,
    locate: (scope, rowIndex) => {
      const api = $backend;
      if (!api) return Promise.reject(new Error('Row is unavailable.'));
      return navigationReads.run('locate', api, (requestId) => api.locateProjectRow({
        projectId: scope.projectId, ...scope.query, rowIndex, requestId, tableFormats: tableFormats($projectDetail),
      }));
    },
    prepareDetailRead: (projectId, columnId) => prepareDetailRead(projectId, columnId, visibleFocus),
    read: (scope, offset, limit, pageColumns) => {
      const api = $backend;
      if (!api) return Promise.reject(new Error('Row is unavailable.'));
      return navigationReads.run('adjacent', api, (requestId) => api.queryProjectRows({
        projectId: scope.projectId, ...scope.query, offset, limit, pageColumns, requestId, tableFormats: tableFormats($projectDetail),
      }));
    },
    cancel: () => navigationReads.cancelAll(),
    changed: (next) => { navigationState = next; },
  });

  const readFields = ({ projectId, rowIndex }: DetailTarget, columnIds?: readonly string[]) => {
    const api = get(backend);
    if (!api) return Promise.reject(new Error('Field value is unavailable.'));
    return reads.run(columnIds ? 'fields' : 'copy-row', api, requestId =>
      api.getRowCells({ projectId, rowIndex, requestId, tableFormats: tableFormats($projectDetail), ...(columnIds && { columnIds }) }));
  };

  const details = createRowDetails({
    read: readFields,
    cancel: () => reads.cancelAll(),
    changed: (next) => {
      if (anchor === 'end' && !atEnd()) anchor = null;
      fields = next;
      if (anchor) void tick().then(keepAnchorVisible);
    },
  });

  onDestroy(() => {
    alive = false;
    fieldTabs.dispose();
    fieldObserver?.disconnect();
    details.dispose(); reads.dispose(); navigation.dispose(); navigationReads.dispose();
  });

  async function jumpToRow() {
    const target = $expandedCell;
    if (!target) return;
    const { projectId, rowIndex, row: { origin } } = target;
    if (origin) {
      try {
        const api = $backend;
        if (!api) throw new Error('Source row unavailable.');
        // A fresh result page checks whether the original log has been replaced.
        const page = await navigationReads.runUntilCancelled('origin', api, requestId => api.queryProjectRows({
          ...emptyFilters(), projectId, requestId, sortKey: null, sortDirection: 'asc',
          offset: rowIndex, limit: 1, pageColumns: [], tableFormats: tableFormats($projectDetail),
        }));
        if (!page || !isCurrentTarget(target)) return;
        const row = page.rows[0];
        if (row?.row_index !== rowIndex || row.origin?.projectId !== origin.projectId || row.origin.rowIndex !== origin.rowIndex) {
          throw new Error('The source row is no longer available.');
        }
      } catch (error) {
        if (isCurrentTarget(target)) dispatch('notify', { message: errorMessage(error), tone: 'error' });
        return;
      }
    }
    closeCell();
    dispatch('jump', origin ?? { projectId, rowIndex });
  }

  const closeCell = () => {
    expandedCell.set(null);
  };
  async function toggleBookmark() {
    const target = $expandedCell;
    if (!target) return;
    try {
      await saveAnnotation(target.projectId, target.row, { bookmarked: !target.row.bookmarked }, {
        detachedFailure: (error, source) => `Could not save bookmark for ${source}. ${errorMessage(error)}`,
        isAttached: () => alive && get(expandedCell) === target,
      });
    } catch (error) {
      dispatch('notify', { message: errorMessage(error, 'Failed to save bookmark.'), tone: 'error' });
    }
  }
  const moveRow = async (destination: Parameters<typeof navigation.move>[0], trigger?: HTMLButtonElement) => {
    const pane = scrollEl;
    // Loading disables the navigation buttons and the next row can remove a focused field.
    if (!trigger || document.activeElement === trigger) pane?.focus({ preventScroll: true });
    await navigation.move(destination);
    await tick();
    if (document.activeElement === pane && trigger?.isConnected && !trigger.disabled) {
      trigger.focus({ preventScroll: true });
    } else focusIfLost(pane);
  };
  const blockHistoryShortcut = (event: KeyboardEvent) => {
    if (!$expandedCell || !isHistoryShortcut(event)) return false;
    event.preventDefault();
    event.stopPropagation();
    return true;
  };
  function firstVisibleField(pane: HTMLElement) {
    if (!pane.scrollTop) return 0;
    const top = pane.getBoundingClientRect().top + pane.clientTop;
    const rows = pane.querySelectorAll('.row-detail-field');
    return [...rows].findIndex(row => row.getBoundingClientRect().bottom > top);
  }

  async function tabToField(backwards: boolean, first: HTMLElement) {
    if (!scrollEl) return;
    const ticket = fieldTabs.next();
    const fallback = backwards ? scrollEl : first;
    const row = $expandedCell;
    const columns = shownColumns;
    const step = backwards || (!focusedField && anchor === 'end') ? -1 : 1;
    const index = focusedField ? columns.indexOf(focusedField) + step
      : step < 0 ? columns.length - 1 : firstVisibleField(scrollEl);
    const current = () => fieldTabs.isCurrent(ticket) && row === $expandedCell && columns === shownColumns;
    const column = await details.nextAction(columns, index, step, copyingTarget !== row, current);
    if (!current()) return;
    if (!column) return fallback.focus();
    tabTarget = column;
    await tick();
    tabTarget = undefined;
    if (!current()) return;
    const field = scrollEl?.querySelector<HTMLElement>(`[data-column-id="${CSS.escape(column)}"]`);
    const actions = field && dialogControls(field);
    (actions?.at(backwards ? -1 : 0) ?? fallback).focus();
  }

  const handleDialogKey = (event: KeyboardEvent) => {
    if (!$expandedCell || blockHistoryShortcut(event)) return;
    event.stopPropagation();
    fieldTabs.invalidate();
    if (event.key === 'Escape') {
      event.preventDefault();
      closeCell();
    } else if (scrollEl && dialogEl?.contains(document.activeElement) && document.activeElement?.tagName !== 'SELECT'
      && ['PageDown', 'PageUp', 'Home', 'End'].includes(event.key)) {
      event.preventDefault();
      const page = Math.max(1, scrollEl.clientHeight * 0.9);
      scrollEl.scrollTop = event.key === 'Home' ? 0 : event.key === 'End' ? scrollEl.scrollHeight
        : scrollEl.scrollTop + (event.key === 'PageDown' ? page : -page);
      anchor = event.key === 'End' ? 'end' : null;
      scrollEl.focus({ preventScroll: true });
    } else if (isTabKey(event) && dialogEl && scrollEl) {
      const items = dialogControls(dialogEl);
      const active = document.activeElement as HTMLElement;
      const position = items.indexOf(active);
      const back = event.shiftKey;
      const first = items[0] ?? dialogEl;
      if (focusedField) {
        const next = items[position + (back ? -1 : 1)];
        if (next && active.closest('.row-detail-field')?.contains(next)) return;
      } else if (position < 0 && !back) {
        event.preventDefault();
        first.focus();
        return;
      } else if (back ? position > 0 : active !== scrollEl) return;
      event.preventDefault();
      void tabToField(back, first);
    }
  };

  async function keepDialogFocus(field?: HTMLElement | null) {
    if (!$expandedCell) return;
    // Clipboard fallback briefly selects a textarea outside the dialog.
    await tick();
    if (!alive || !$expandedCell || !dialogEl?.isConnected || dialogEl.contains(document.activeElement)) return;
    const retry = field?.querySelector<HTMLButtonElement>('button');
    const target = retry?.isConnected ? retry : scrollEl?.isConnected ? scrollEl : dialogEl;
    target.focus({ preventScroll: true });
  }

  function trackDialogFocus(event: FocusEvent) {
    fieldTabs.invalidate();
    focusedField = event.target instanceof Element
      ? event.target.closest<HTMLElement>('.row-detail-field')?.dataset.columnId : undefined;
    void keepDialogFocus();
  }

  function retryField(column: string, field: HTMLElement | null) {
    details.retry(column);
    return keepDialogFocus(field);
  }

  function setVisible(columns: Set<string>) {
    nearbyFields = columns;
    details.setVisible([...columns]);
  }
  const visibleFields = () => {
    if (!scrollEl) return;
    const box = scrollEl.getBoundingClientRect();
    const visible = new Set<string>();
    for (const field of scrollEl.querySelectorAll<HTMLElement>('[data-column-id]')) {
      const bounds = field.getBoundingClientRect();
      if (bounds.bottom >= box.top - 48 && bounds.top <= box.bottom + 48) visible.add(field.dataset.columnId!);
    }
    setVisible(visible);
  };
  // Keep the jump target or end in view while late values change the field heights.
  const atEnd = () => scrollEl && scrollEl.scrollHeight - scrollEl.clientHeight - scrollEl.scrollTop <= 1;
  function keepAnchorVisible() {
    if (!anchor || !scrollEl) return;
    if (anchor === 'end') {
      scrollEl.scrollTop = scrollEl.scrollHeight;
    } else if (scrollEl.scrollTop === anchor.top && anchor.field.isConnected) {
      anchor.field.scrollIntoView({ block: 'nearest' });
      anchor.top = scrollEl.scrollTop;
    }
  }
  const revealFocus = async (key: string, mode: 'open' | 'jump' | 'toggle') => {
    const follow = mode !== 'toggle' || (!!anchor && anchor !== 'end');
    anchor = null;
    await tick();
    if (!alive || !$expandedCell || key !== loadedKey) return;
    if (mode === 'open') closeButton?.focus({ preventScroll: true });
    fieldObserver?.disconnect();
    fieldObserver = null;
    if (!scrollEl) return;
    const field = scrollEl.querySelector<HTMLElement>('.row-detail-field.is-focus');
    if (follow && field) {
      anchor = { field, top: scrollEl.scrollTop };
      keepAnchorVisible();
    }
    if (typeof IntersectionObserver === 'undefined') {
      visibleFields();
    } else {
      const visible = new Set<string>();
      fieldObserver = new IntersectionObserver((entries, observer) => {
        if (key !== loadedKey || observer !== fieldObserver) return;
        for (const entry of entries) {
          const column = (entry.target as HTMLElement).dataset.columnId!;
          if (entry.isIntersecting) visible.add(column);
          else visible.delete(column);
        }
        setVisible(visible);
      }, { root: scrollEl, rootMargin: '48px 0px' });
      for (const item of scrollEl.querySelectorAll<HTMLElement>('[data-column-id]')) fieldObserver.observe(item);
    }
  };

  const handleFieldScroll = () => {
    if (anchor && anchor !== 'end' && scrollEl?.scrollTop !== anchor.top) anchor = null;
    if (!anchor && scrollEl && scrollEl.scrollTop > 0 && atEnd()) anchor = 'end';
    if (anchor === 'end' && !atEnd()) anchor = null;
    if (!fieldObserver) visibleFields();
  };

  $: shownColumns = showHiddenColumns ? $orderedColumns : $visibleColumns;
  $: actionColumns = new Set([...nearbyFields, observationColumn, $expandedCell?.columnId, focusedField, tabTarget]);
  $: visibilityLabel = showHiddenColumns ? 'Show visible columns only' : 'Show hidden columns';
  function visibleFocus(column: string) {
    if (showHiddenColumns || !$hiddenColumns.has(column)) return column;
    const index = $orderedColumns.indexOf(column);
    return $orderedColumns.find((id, i) => i > index && !$hiddenColumns.has(id)) ?? $visibleColumns.at(-1) ?? column;
  }

  function toggleHiddenColumns() {
    showHiddenColumns = !showHiddenColumns;
    if (observationColumn && $hiddenColumns.has(observationColumn)) observationColumn = null;
    const next = $expandedCell && visibleFocus($expandedCell.columnId);
    if ($expandedCell && next && next !== $expandedCell.columnId) {
      $expandedCell.columnId = next;
      return;
    }
    void revealFocus(loadedKey, 'toggle');
  }
  $: sourceKey = $expandedCell
    ? `${$expandedCell.projectId}\u0000${$expandedCell.rowIndex}\u0000${$expandedCell.columnId}` : '';
  $: detailProject = $expandedCell && $projectDetail?.project.meta.id === $expandedCell.projectId ? $expandedCell.projectId : null;
  $: navigationScope = detailProject && $resultStatus === 'ready' ? {
    projectId: detailProject,
    key: $resultScopeKey,
    query: { ...$appliedFilters, sortKey: $sortKey, sortDirection: $sortDirection },
  } : null;
  $: if ($expandedCell && navigationScope) void navigation.load($expandedCell, navigationScope);
  else navigation.clear();
  $: if (sourceKey && $backend && $expandedCell && sourceKey !== loadedKey) {
    const focusClose = !loadedKey;
    observationColumn = null;
    loadedKey = sourceKey;
    details.load($expandedCell, $expandedCell.row.cells);
    void revealFocus(sourceKey, focusClose ? 'open' : 'jump');
  } else if (!sourceKey && loadedKey) {
    anchor = null;
    showHiddenColumns = false;
    fieldObserver?.disconnect();
    fieldObserver = null;
    loadedKey = '';
    details.clear();
  }

  const loadedValue = (column: string) => {
    const field = fields.get(column);
    return field?.state === 'loaded' ? field.value : undefined;
  };
  const labelFor = (column: string) => $columnLabels.get(column) ?? column;
  const detailText = (value: GetCellResult, decoded?: string) =>
    displayText(value, 'detail', decoded).replace(/\r\n?/g, '\n');
  const filterTip = (value: GetCellResult) => {
    if (value.kind === 'null') return 'Null cannot be used as an exact text filter.';
    if (value.kind === 'missing') return 'This field is missing; it has no filter value.';
    return 'Filter by the original value.';
  };
  const copyTip = (value: GetCellResult) => {
    if (value.kind === 'missing') return 'This field is missing; there is no value to copy.';
    return value.kind === 'null' ? 'Copy null as the text null.' : 'Copy the original value.';
  };

  const isCurrentTarget = (target: DetailTarget) => alive && get(expandedCell) === target
    && get(projectDetail)?.project.meta.id === target.projectId;

  export function isCopyingAllFields(): boolean {
    return copyingTarget !== null && isCurrentTarget(copyingTarget);
  }

  const copyField = async (column: string) => {
    const target = get(expandedCell);
    if (!target || !isCurrentTarget(target) || copyingTarget === target) return;
    const text = detailCopyValue(loadedValue(column));
    if (text === null) return;
    const copy = beginCopy();
    const current = () => isCurrentTarget(target);
    const label = labelFor(column);
    try {
      if (!await copy(text, current) || !current()) return;
      dispatch('notify', { message: text === '' ? `Copied empty string from ${label}.` : `Copied ${label}.`, tone: 'success' });
    } catch (error) {
      if (!current()) return;
      dispatch('notify', { message: errorMessage(error, 'Failed to copy field value.'), tone: 'error' });
    }
  };

  const copyAllFields = async () => {
    const target = get(expandedCell);
    if (!target || !isCurrentTarget(target) || copyingTarget === target) return;
    const copy = beginCopy();
    const current = () => isCurrentTarget(target);
    const labels = get(columnLabels);
    const columns = get(orderedColumns);
    copyingTarget = target;
    try {
      const cells = await readFields(target);
      if (!current()) return;
      const text = detailCopyRow(columns, labels, cells);
      if (text === null) {
        dispatch('notify', { message: 'This row has no field values to copy.', tone: 'error' });
        return;
      }
      if (!await copy(text, current) || !current()) return;
      dispatch('notify', { message: 'Copied all fields.', tone: 'success' });
    } catch (error) {
      if (!current()) return;
      dispatch('notify', { message: errorMessage(error, 'Failed to copy row fields.'), tone: 'error' });
    } finally {
      if (copyingTarget === target) copyingTarget = null;
    }
  };
  const filterField = (column: string) => {
    const target = $expandedCell;
    const cell = loadedValue(column);
    const value = detailFilterValue(cell);
    if (!target || value === null || target.projectId !== $projectDetail?.project.meta.id) return;
    addFilterCondition(column, 'eq', value, exactKind(cell));
    closeCell();
  };
  const createIocField = (column: string) => {
    const target = $expandedCell;
    const cell = loadedValue(column);
    const value = detailFilterValue(cell);
    if (!alive || !target || value === null || target.projectId !== $projectDetail?.project.meta.id
      || loadedKey !== `${target.projectId}\u0000${target.rowIndex}\u0000${target.columnId}`) return;
    const payload = cellLiteral(target.projectId, column, value, exactKind(cell));
    closeCell();
    dispatch('iocRule', payload);
  };
</script>

<svelte:window on:keydown|capture={blockHistoryShortcut} on:focusin|capture={trackDialogFocus} />

{#if $expandedCell}
  <div class="dialog-backdrop cell-dialog-backdrop" role="presentation" use:dismissOnBackdrop={closeCell}>
    <div class="dialog-surface cell-dialog row-detail-dialog" role="dialog" aria-modal="true"
      aria-labelledby="row-detail-title" tabindex="-1" bind:this={dialogEl} on:keydown={handleDialogKey}>
      <div class="cell-dialog-header">
        <h3 id="row-detail-title" class="row-detail-title">
          <span class="row-detail-filename" title={detailFileName}>{detailFileName}</span>
          <span class="separator" aria-hidden="true">-</span>
          {#if $expandedCell.row.origin || navigationState.position !== null}
            <a class="row-detail-number row-link" href={`#project-panel-${$expandedCell.row.origin?.projectId ?? $expandedCell.projectId}`}
              title="Go to source row" on:click|preventDefault={jumpToRow}>#{$expandedCell.rowIndex + 1}</a>
          {:else}
            <span class="row-detail-number">#{$expandedCell.rowIndex + 1}</span>
          {/if}
        </h3>
        <div class="row-detail-navigation">
          <button type="button" class="ghost row-action" aria-label="Previous row" title="Previous row in current results"
            disabled={navigationState.busy || navigationState.position === null || navigationState.position <= 0}
            on:click={(event) => moveRow(-1, event.currentTarget)}>
            <Icon name="previous" />
          </button>
          <span class="row-detail-position" role="status" aria-label="Position in current results" title="Position in current results">
            {navigationState.position === null ? '—' : `${navigationState.position + 1}/${navigationState.total}`}
          </span>
          <button type="button" class="ghost row-action" aria-label="Next row" title="Next row in current results"
            disabled={navigationState.busy || navigationState.position === null || navigationState.position >= navigationState.total - 1}
            on:click={(event) => moveRow(1, event.currentTarget)}>
            <Icon name="next" />
          </button>
          <button type="button" class="ghost row-action" aria-label="Bookmark row"
            aria-pressed={$expandedCell.row.bookmarked} title={$expandedCell.row.bookmarked ? 'Remove bookmark' : 'Bookmark row'}
            disabled={!$backend} on:click={toggleBookmark}>
            <BookmarkIcon filled={$expandedCell.row.bookmarked} />
          </button>
          <button type="button" class="ghost row-action" aria-label="Copy all fields"
            title={shownColumns.length < $orderedColumns.length ? 'Copy all fields, including hidden columns' : 'Copy all fields'}
            aria-busy={copyingTarget === $expandedCell} aria-disabled={copyingTarget === $expandedCell}
            disabled={!$backend || !$orderedColumns.length} on:click={copyAllFields}>
            <Icon name="copy" />
          </button>
          {#if $visibleColumns.length < $orderedColumns.length}
            <button type="button" class="ghost row-action" aria-label={visibilityLabel} title={visibilityLabel}
              aria-expanded={showHiddenColumns} on:click={toggleHiddenColumns}>
              <Icon name={showHiddenColumns ? 'visible' : 'hidden'} />
            </button>
          {/if}
          <PanelAction icon="close" label="Close" title="Close row details" bind:element={closeButton} on:click={closeCell} />
        </div>
      </div>
      {#if navigationState.error}<p class="memo-error" role="alert">{navigationState.error}</p>{/if}
      <!-- Scrollable content needs a tab stop for keyboard navigation. -->
      <!-- svelte-ignore a11y-no-noninteractive-tabindex -->
      <div class="row-detail-scroll" bind:this={scrollEl} tabindex="0" role="region" aria-label="Row fields"
        on:scroll={releaseOffscreenFocus} on:scroll={handleFieldScroll}
        on:wheel|passive={fieldTabs.invalidate} on:pointerdown={fieldTabs.invalidate}>
        <dl class="row-fields">
          {#each shownColumns as column (column)}
            {@const field = fields.get(column)}
            {@const value = field?.state === 'loaded' ? field.value : undefined}
            {@const label = labelFor(column)}
            {@const hidden = $hiddenColumns.has(column)}
            <div class="row-detail-field" class:is-focus={column === $expandedCell.columnId} data-column-id={column}>
              <dt class="row-field-label" class:muted={hidden} title={hidden ? 'Hidden column' : undefined}>{label}</dt>
              {#if value?.kind === 'missing'}
                <dd class="row-field-body row-field-value row-field-empty" data-value-kind="missing">Missing field</dd>
              {:else if value?.kind === 'null'}
                <dd class="row-field-body row-field-value row-field-empty" data-value-kind="null">null</dd>
              {:else if value?.text === ''}
                <dd class="row-field-body row-field-value row-field-empty" data-value-kind="empty">Empty string</dd>
              {:else if field || actionColumns.has(column)}
                <dd class="row-field-body">
                  {#if field?.state === 'error'}
                    <p class="memo-error">Failed to load the full field value: {field.error}</p>
                    <button type="button" class="ghost compact-action" aria-label={`Retry ${label}`} on:click={event => retryField(column, event.currentTarget.parentElement)}>Retry</button>
                  {:else if value}
                    {@const format = $columnFormats[column]}
                    {@const decoded = isDecodeFormat(format) ? formatColumnCell(value, format).decoded : undefined}
                    <pre class="row-field-value">{detailText(value, decoded)}</pre>
                    {#if decoded !== undefined}
                      <details>
                        <summary>Original value</summary>
                        <pre class="row-field-value">{detailText(value)}</pre>
                      </details>
                    {/if}
                  {:else}
                    <span class="row-field-empty">Loading full value…</span>
                  {/if}
                </dd>
              {/if}
              {#if value && actionColumns.has(column)}
                {@const text = detailFilterValue(value)}
                <dd class="row-field-actions">
                  <button type="button" class="ghost" aria-label={`Copy ${label}`} title={copyTip(value)}
                    disabled={copyingTarget === $expandedCell || detailCopyValue(value) === null} on:click={() => copyField(column)}>
                    <Icon name="copy" size={13} />
                  </button>
                  <button type="button" class="ghost" aria-label={`Filter in ${label}`} title={filterTip(value)}
                    disabled={text === null} on:click={() => filterField(column)}>
                    <Icon name="filter" size={13} />
                  </button>
                  <button type="button" class="ghost" aria-label={`Create IOC rule for ${label}`}
                    title="Create a Critical IOC rule from this exact value."
                    disabled={text === null} on:click={() => createIocField(column)}>
                    <Icon name="flag" size={13} />
                  </button>
                  <button type="button" class="ghost" title="First / Last Seen"
                    aria-label={column === $expandedCell.columnId ? 'First / Last Seen' : `First / Last Seen for ${label}`}
                    aria-expanded={observationColumn === column} disabled={!navigationScope || text === null}
                    on:click={() => observationColumn = observationColumn === column ? null : column}>
                    <Icon name="clock" size={13} />
                  </button>
                </dd>
                {#if column === observationColumn && navigationScope && text !== null}
                  <dd class="observations">
                    <CellObservations projectId={$expandedCell.projectId} {column} value={text} kind={exactKind(value)}
                      resultKey={navigationScope.key}
                      on:select={event => moveRow({ ...event.detail, columnId: column })} />
                  </dd>
                {/if}
              {/if}
            </div>
          {:else}
            <dt class="row-field-empty">All columns are hidden.</dt>
          {/each}
        </dl>
      </div>
    </div>
  </div>
{/if}

<style>
  .cell-dialog-header { flex-wrap: wrap; gap: 6px 12px; padding: 4px 0 0 12px; }
  .cell-dialog-header .row-detail-title { display: flex; align-items: baseline; gap: 6px; flex: 1 1 150px; min-width: 0; font-size: 14px; font-weight: 600; }
  .separator { color: var(--muted); font-weight: 400; }
  .row-detail-filename { min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .row-detail-number { flex: none; white-space: nowrap; }
  .row-detail-navigation { display: flex; align-items: center; gap: 3px; flex: none; margin-inline-start: auto; }
  .row-detail-navigation button[aria-pressed="true"] { color: var(--bookmark); }
  .row-detail-position { min-width: 3ch; color: var(--muted); font-size: 11px; font-variant-numeric: tabular-nums; text-align: center; white-space: nowrap; }
  .row-fields { --field-label: minmax(110px, 20%); display: block; margin: 0; border: 1px solid var(--border); border-radius: 4px; }
  .row-detail-field { display: grid; grid-template-columns: var(--field-label) minmax(0, 1fr) 99px; min-height: 29px; border-bottom: 1px solid var(--border); border-left: 3px solid transparent; min-width: 0; }
  .row-detail-field:last-child { border-bottom: 0; }
  .row-detail-field.is-focus, .row-detail-field:has(.observations) { border-left-color: var(--accent); background: var(--surface-weak); }
  dt { padding: 4px 8px; color: var(--fg); line-height: 20px; }
  .row-field-label { font-size: 11.5px; font-weight: 600; overflow-wrap: anywhere; }
  .row-field-label.muted { color: var(--muted); font-weight: 400; }
  dd { margin: 0; min-width: 0; }
  .observations { grid-column: 1 / -1; padding-bottom: 5px; }
  .row-field-body { padding: 5px 8px; }
  .row-field-body summary { color: var(--muted); cursor: pointer; width: fit-content; }
  .row-field-actions { display: flex; align-items: flex-start; justify-content: flex-end; gap: 2px; padding: 3px 3px 3px 0; }
  .row-field-actions button { display: inline-flex; align-items: center; justify-content: center; flex: 0 0 22px; width: 22px; height: 22px; padding: 0; border: 0; border-radius: 3px; background: transparent; color: var(--muted); opacity: .85; }
  .row-detail-field:hover .row-field-actions button:not(:disabled),
  .row-detail-field:focus-within .row-field-actions button:not(:disabled) { color: var(--fg); opacity: 1; }
  .row-field-actions button:hover:not(:disabled), .row-field-actions button:focus-visible:not(:disabled) { background: var(--surface-weak); }
  .row-field-actions button:disabled { opacity: .4; }
  .row-field-value { margin: 0; color: var(--fg); font: 11.5px/18px var(--font-mono); white-space: pre-wrap; overflow-wrap: anywhere; word-break: break-word; }
  .row-field-empty { display: block; color: var(--muted); font-size: 11.5px; line-height: 18px; }
  .memo-error { margin: 0 0 6px; }
  @media (hover: none), (pointer: coarse), (prefers-contrast: more), (forced-colors: active) {
    .row-field-actions button:not(:disabled) { color: var(--fg); opacity: 1; }
  }
  @media (max-width: 620px) {
    .cell-dialog-header .row-detail-title { flex-basis: 100%; }
    .row-detail-field { grid-template-columns: minmax(0, 1fr) 99px; grid-template-rows: auto minmax(23px, auto); }
    .row-field-actions { grid-area: 1 / 2; }
    .row-field-body { grid-column: 1 / -1; padding-top: 0; }
    .row-fields { --field-label: 95px; }
  }
  @media (max-width: 460px) {
    .cell-dialog-header { gap: 4px; }
    .row-detail-navigation { gap: 1px; }
  }
</style>
