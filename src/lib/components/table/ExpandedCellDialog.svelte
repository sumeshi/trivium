<script lang="ts">
  import PanelAction from '../PanelAction.svelte';
  import { createEventDispatcher, onDestroy, tick } from 'svelte';
  import { get } from 'svelte/store';
  import { errorMessage } from '../../errors';
  import { isHistoryShortcut, isTabKey } from '../../utils/keyboard';
  import { displayText } from '../../ipcValues';
  import { writeClipboard } from '../../utils/clipboard';
  import { dismissOnBackdrop } from '../../utils/dialogBackdrop';
  import { createRowDetails, detailCopyRow, detailCopyValue, detailFilterValue } from '../../table/rowDetails';
  import { createRowDetailsNavigation } from '../../table/rowDetailsNavigation';
  import type { DetailNavigationState, DetailResultScope } from '../../table/rowDetailsNavigation';
  import type { DetailField, DetailTarget } from '../../table/rowDetails';
  import type { GetCellResult } from '../../backend';
  import { useWorkspace } from '../../workspace/context';
  import { readOrigin, type LogOrigins } from '../../analysis/logs';
  import BookmarkIcon from '../annotations/BookmarkIcon.svelte';
  import CellObservations from './CellObservations.svelte';
  import { normalizeRow } from '../../table/state';
  import { annotationVersions } from '../../annotations/annotationVersions';

  const {
    backend, columnLabels, expandedCell, hiddenColumns, orderedColumns, visibleColumns, projectDetail,
    addFilterCondition, createReadScope, appliedFilters, sortKey, sortDirection,
    viewGeneration, totalFilteredRows, saveAnnotation,
  } = useWorkspace();
  export let logOrigins: LogOrigins | undefined = undefined;
  let observationColumn: string | null = null;
  let showHiddenColumns = false;
  const reads = createReadScope();
  const navigationReads = createReadScope();
  const dispatch = createEventDispatcher<{
    jump: import('../../analysis/logs').RowTarget;
    notify: { message: string; tone: 'success' | 'error' };
    iocRule: { projectId: string; columnId: string; value: string };
  }>();
  let alive = true;
  let fields: ReadonlyMap<string, DetailField> = new Map();
  let loadedKey = '';
  let copyingTarget: DetailTarget | null = null;
  let closeButton: HTMLButtonElement | undefined;
  let dialogEl: HTMLDivElement | null = null;
  let scrollEl: HTMLDivElement | null = null;
  let previousFocus: HTMLElement | null = null;
  let focusProject = '';
  let focusRow: string | undefined;
  let focusColumn: string | undefined;
  let fieldObserver: IntersectionObserver | null = null;
  let navigationState: DetailNavigationState = { busy: false, position: null, total: 0, error: '' };
  let navigationScope: DetailResultScope | null = null;
  $: detailFileName = $projectDetail?.project.meta.source_file_name || $projectDetail?.project.meta.name || 'Row details';
  const resultScopeKey = (projectId: string) => JSON.stringify([
    projectId, $viewGeneration, $appliedFilters, $sortKey, $sortDirection,
    $annotationVersions[projectId] ?? 0,
  ]);

  const navigation = createRowDetailsNavigation({
    current: () => $expandedCell && navigationScope ? {
      scope: resultScopeKey($expandedCell.projectId), projectId: $expandedCell.projectId, rowIndex: $expandedCell.rowIndex,
    } : null,
    locate: (scope, rowIndex) => {
      const api = $backend;
      if (!api) return Promise.reject(new Error('Row is unavailable.'));
      return navigationReads.run('locate', api, (requestId) => api.locateProjectRow({
        projectId: scope.projectId, ...scope.query, rowIndex, requestId,
      }));
    },
    read: (scope, offset, limit) => {
      const api = $backend;
      if (!api) return Promise.reject(new Error('Row is unavailable.'));
      return navigationReads.run('adjacent', api, (requestId) => api.queryProjectRows({
        projectId: scope.projectId, ...scope.query, offset, limit, requestId,
      }));
    },
    cancel: () => navigationReads.cancelAll(),
    changed: (next) => { navigationState = next; },
    open: (row) => expandedCell.update((current) => current ? {
      ...current, rowIndex: row.row_index, row: normalizeRow(row),
      preview: row.cells[current.columnId]?.text ?? '',
    } : current),
  });

  const details = createRowDetails({
    read: (target, columnId) => {
      const api = $backend;
      if (!api) return Promise.reject(new Error('Field value is unavailable.'));
      return reads.run(`field:${columnId}`, api, (requestId) => api.getCell({
        projectId: target.projectId, rowIndex: target.rowIndex, columnId, requestId,
      }));
    },
    cancel: () => reads.cancelAll(),
    changed: (next) => { fields = next; },
  });

  onDestroy(() => {
    alive = false;
    fieldObserver?.disconnect();
    details.dispose(); reads.dispose(); navigation.dispose(); navigationReads.dispose();
  });

  const restoreFocus = () => {
    if (previousFocus?.isConnected && focusProject === $projectDetail?.project.meta.id
      && previousFocus.closest<HTMLElement>('.data-row')?.dataset.rowIndex === focusRow
      && previousFocus.closest<HTMLElement>('[data-column-id]')?.dataset.columnId === focusColumn) {
      previousFocus.focus({ preventScroll: true });
    }
    previousFocus = null;
    focusProject = '';
    focusRow = undefined;
    focusColumn = undefined;
  };
  async function jumpToRow() {
    const target = $expandedCell;
    if (!target || !$backend) return;
    const api = $backend, origins = logOrigins;
    let destination = { projectId: target.projectId, rowIndex: target.rowIndex };
    if (origins && $projectDetail) {
      const columns = $projectDetail.columns;
      try {
        destination = await reads.run('origin', api, id => readOrigin(api, origins, columns, target, id));
        if (!isCurrentTarget(target)) return;
      } catch (error) {
        if (isCurrentTarget(target)) dispatch('notify', { message: errorMessage(error), tone: 'error' });
        return;
      }
    }
    closeCell();
    dispatch('jump', destination);
  }

  const closeCell = () => { expandedCell.set(null); restoreFocus(); };
  async function toggleBookmark() {
    const target = $expandedCell;
    if (!target) return;
    try {
      await saveAnnotation(target.projectId, target.row, { bookmarked: !target.row.bookmarked });
    } catch (error) {
      if (alive) dispatch('notify', { message: errorMessage(error, 'Failed to save bookmark.'), tone: 'error' });
    }
  }
  const moveRow = async (direction: -1 | 1, event: MouseEvent) => {
    const trigger = event.currentTarget as HTMLButtonElement;
    const fallback = document.activeElement === trigger ? scrollEl : null;
    // Loading disables both navigation buttons, which can otherwise drop focus to the page.
    fallback?.focus({ preventScroll: true });
    await navigation.move(direction);
    await tick();
    if (fallback?.isConnected && document.activeElement === fallback && trigger.isConnected && !trigger.disabled) {
      trigger.focus({ preventScroll: true });
    }
  };
  const blockHistoryShortcut = (event: KeyboardEvent) => {
    if (!$expandedCell || !isHistoryShortcut(event)) return false;
    event.preventDefault();
    event.stopPropagation();
    return true;
  };
  const handleDialogKey = (event: KeyboardEvent) => {
    if (!$expandedCell || blockHistoryShortcut(event)) return;
    event.stopPropagation();
    if (event.key === 'Escape') {
      event.preventDefault();
      closeCell();
    } else if (scrollEl && dialogEl?.contains(document.activeElement) && document.activeElement?.tagName !== 'SELECT'
      && ['PageDown', 'PageUp', 'Home', 'End'].includes(event.key)) {
      event.preventDefault();
      const page = Math.max(1, scrollEl.clientHeight * 0.9);
      scrollEl.scrollTop = event.key === 'Home' ? 0 : event.key === 'End' ? scrollEl.scrollHeight
        : scrollEl.scrollTop + (event.key === 'PageDown' ? page : -page);
      scrollEl.focus({ preventScroll: true });
    } else if (isTabKey(event) && dialogEl) {
      const items = [...dialogEl.querySelectorAll<HTMLElement>('a[href], button:not(:disabled), select:not(:disabled), [tabindex="0"]')];
      const first = items[0], last = items.at(-1);
      if (event.shiftKey && document.activeElement === first && last) {
        event.preventDefault(); last.focus();
      } else if (!event.shiftKey && document.activeElement === last && first) {
        event.preventDefault(); first.focus();
      }
    }
  };

  const visibleFields = () => {
    if (!scrollEl) return;
    const box = scrollEl.getBoundingClientRect();
    details.setVisible([...(scrollEl.querySelectorAll<HTMLElement>('[data-column-id]'))]
      .filter((field) => {
        const bounds = field.getBoundingClientRect();
        return bounds.bottom >= box.top - 48 && bounds.top <= box.bottom + 48;
      }).map((field) => field.dataset.columnId!));
  };
  const revealFocus = async (key: string, columnId?: string, focusClose = false) => {
    await tick();
    if (key !== loadedKey) return;
    if (focusClose) closeButton?.focus({ preventScroll: true });
    if (columnId) {
      const field = [...(scrollEl?.querySelectorAll<HTMLElement>('[data-column-id]') ?? [])]
        .find((item) => item.dataset.columnId === columnId);
      field?.scrollIntoView({ block: 'nearest' });
    }
    fieldObserver?.disconnect();
    fieldObserver = null;
    if (!scrollEl) return;
    // Seed the viewport after revealing the clicked field, avoiding IO for the
    // top of a long record when a field near its bottom was clicked.
    visibleFields();
    if (typeof IntersectionObserver !== 'undefined') {
      const visible = new Set<string>();
      fieldObserver = new IntersectionObserver((entries) => {
        if (key !== loadedKey) return;
        for (const entry of entries) {
          const column = (entry.target as HTMLElement).dataset.columnId!;
          if (entry.isIntersecting) visible.add(column);
          else visible.delete(column);
        }
        details.setVisible([...visible]);
      }, { root: scrollEl, rootMargin: '48px 0px' });
      for (const item of scrollEl.querySelectorAll<HTMLElement>('[data-column-id]')) fieldObserver.observe(item);
    }
  };

  const handleFieldScroll = () => { if (!fieldObserver) visibleFields(); };

  $: shownColumns = showHiddenColumns ? $orderedColumns : $visibleColumns;
  $: visibilityLabel = showHiddenColumns ? 'Show visible columns only' : 'Show hidden columns';
  function toggleHiddenColumns() {
    showHiddenColumns = !showHiddenColumns;
    if (observationColumn && $hiddenColumns.has(observationColumn)) observationColumn = null;
    void revealFocus(loadedKey);
  }
  $: sourceKey = $expandedCell
    ? `${$expandedCell.projectId}\u0000${$expandedCell.rowIndex}\u0000${$expandedCell.columnId}` : '';
  $: navigationScope = $expandedCell && $projectDetail?.project.meta.id === $expandedCell.projectId ? {
    projectId: $expandedCell.projectId,
    key: JSON.stringify([$expandedCell.projectId, $viewGeneration, $appliedFilters, $sortKey, $sortDirection,
      $annotationVersions[$expandedCell.projectId] ?? 0]),
    total: $totalFilteredRows,
    query: { ...structuredClone($appliedFilters), sortKey: $sortKey, sortDirection: $sortDirection },
  } : null;
  $: if ($expandedCell && navigationScope) void navigation.load($expandedCell, navigationScope);
  else navigation.clear();
  $: if (sourceKey && $backend && $expandedCell && sourceKey !== loadedKey) {
    const focusClose = !loadedKey;
    if (!loadedKey && typeof document !== 'undefined') {
      previousFocus = document.activeElement instanceof HTMLElement ? document.activeElement : null;
      focusProject = $expandedCell.projectId;
      focusRow = previousFocus?.closest<HTMLElement>('.data-row')?.dataset.rowIndex;
      focusColumn = previousFocus?.closest<HTMLElement>('[data-column-id]')?.dataset.columnId;
    }
    observationColumn = null;
    loadedKey = sourceKey;
    details.load($expandedCell, $orderedColumns, $expandedCell.row.cells);
    void revealFocus(sourceKey, $expandedCell.columnId, focusClose);
  } else if (!sourceKey && loadedKey) {
    showHiddenColumns = false;
    fieldObserver?.disconnect();
    fieldObserver = null;
    loadedKey = '';
    details.clear();
    restoreFocus();
  }

  const loadedValue = (column: string) => {
    const field = fields.get(column);
    return field?.state === 'loaded' ? field.value : undefined;
  };
  const labelFor = (column: string) => $columnLabels.get(column) ?? column;
  const filterTip = (value: GetCellResult | undefined) => {
    if (!value) return 'Wait for the full field value.';
    if (value.kind === 'null') return 'Null cannot be used as an exact text filter.';
    if (value.kind === 'missing') return 'This field is missing; it has no filter value.';
    return 'Add this exact value to the current filters.';
  };
  const copyTip = (value: GetCellResult | undefined) => {
    if (!value) return 'Wait for the full field value.';
    if (value.kind === 'missing') return 'This field is missing; there is no value to copy.';
    return value.kind === 'null' ? 'Copy null as the text null.' : 'Copy the full field value.';
  };

  const isCurrentTarget = (target: DetailTarget) => alive && get(expandedCell) === target
    && get(projectDetail)?.project.meta.id === target.projectId;

  export function isCopyingAllFields(): boolean {
    return copyingTarget !== null && isCurrentTarget(copyingTarget);
  }

  const copyField = async (column: string) => {
    if (isCopyingAllFields()) return;
    const text = detailCopyValue(loadedValue(column));
    if (text === null) return;
    const key = sourceKey;
    const label = labelFor(column);
    try {
      await writeClipboard(text);
      if (key !== sourceKey || !$expandedCell) return;
      dispatch('notify', { message: text === '' ? `Copied empty string from ${label}.` : `Copied ${label}.`, tone: 'success' });
    } catch (error) {
      if (key !== sourceKey || !$expandedCell) return;
      dispatch('notify', { message: errorMessage(error, 'Failed to copy field value.'), tone: 'error' });
    }
  };

  const copyAllFields = async () => {
    const api = get(backend);
    const target = get(expandedCell);
    const project = get(projectDetail);
    if (!alive || !api || !target || copyingTarget === target || target.projectId !== project?.project.meta.id) return;
    const labels = get(columnLabels);
    const columns = get(orderedColumns);
    copyingTarget = target;
    try {
      const cells = await reads.run('copy-row', api, requestId => api.getRowCells({
        projectId: target.projectId, rowIndex: target.rowIndex, requestId,
      }));
      if (!isCurrentTarget(target)) return;
      const text = detailCopyRow(columns, labels, cells);
      if (text === null) {
        dispatch('notify', { message: 'This row has no field values to copy.', tone: 'error' });
        return;
      }
      await writeClipboard(text);
      if (!isCurrentTarget(target)) return;
      dispatch('notify', { message: 'Copied all fields.', tone: 'success' });
    } catch (error) {
      if (!isCurrentTarget(target)) return;
      dispatch('notify', { message: errorMessage(error, 'Failed to copy row fields.'), tone: 'error' });
    } finally {
      if (copyingTarget === target) copyingTarget = null;
    }
  };
  const filterField = (column: string) => {
    const target = $expandedCell;
    const value = detailFilterValue(loadedValue(column));
    if (!target || value === null || target.projectId !== $projectDetail?.project.meta.id) return;
    addFilterCondition(column, 'eq', value);
    closeCell();
  };
  const createIocField = (column: string) => {
    const target = $expandedCell;
    const value = detailFilterValue(loadedValue(column));
    if (!alive || !target || value === null || target.projectId !== $projectDetail?.project.meta.id
      || loadedKey !== `${target.projectId}\u0000${target.rowIndex}\u0000${target.columnId}`) return;
    const payload = { projectId: target.projectId, columnId: column, value };
    closeCell();
    dispatch('iocRule', payload);
  };
</script>

<svelte:window on:keydown|capture={blockHistoryShortcut} />

{#if $expandedCell}
  <div class="dialog-backdrop cell-dialog-backdrop" role="presentation" use:dismissOnBackdrop={closeCell}>
    <div class="dialog-surface cell-dialog row-detail-dialog" role="dialog" aria-modal="true"
      aria-labelledby="row-detail-title" tabindex="-1" bind:this={dialogEl} on:keydown={handleDialogKey}>
      <div class="cell-dialog-header">
        <h3 id="row-detail-title" class="row-detail-title">
          <span class="row-detail-filename" title={detailFileName}>{detailFileName}</span>
          <span class="separator" aria-hidden="true">-</span>
          {#if logOrigins || navigationState.position !== null}
            <a class="row-detail-number row-link" href={`#project-panel-${$expandedCell.projectId}`}
              title="Go to source row" on:click|preventDefault={jumpToRow}>#{$expandedCell.rowIndex + 1}</a>
          {:else}
            <span class="row-detail-number">#{$expandedCell.rowIndex + 1}</span>
          {/if}
        </h3>
        <div class="row-detail-navigation">
          <button type="button" class="ghost row-action" aria-label="Previous row" title="Previous row in current results"
            disabled={navigationState.busy || navigationState.position === null || navigationState.position <= 0}
            on:click={(event) => moveRow(-1, event)}>
            <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><path d="m14 6-6 6 6 6" /></svg>
          </button>
          <span class="row-detail-position" role="status" aria-label="Position in current results" title="Position in current results">
            {navigationState.position === null ? '—' : `${navigationState.position + 1}/${navigationState.total}`}
          </span>
          <button type="button" class="ghost row-action" aria-label="Next row" title="Next row in current results"
            disabled={navigationState.busy || navigationState.position === null || navigationState.position >= navigationState.total - 1}
            on:click={(event) => moveRow(1, event)}>
            <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><path d="m10 6 6 6-6 6" /></svg>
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
            <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><rect x="8" y="8" width="12" height="13" rx="2" /><path d="M16 8V3H3v13h5" /></svg>
          </button>
          {#if $visibleColumns.length < $orderedColumns.length}
            <button type="button" class="ghost row-action" aria-label={visibilityLabel} title={visibilityLabel}
              aria-expanded={showHiddenColumns} on:click={toggleHiddenColumns}>
              <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"
                stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
                {#if showHiddenColumns}
                  <path d="M2 12s3.5-7 10-7 10 7 10 7-3.5 7-10 7S2 12 2 12Z" />
                  <circle cx="12" cy="12" r="3" />
                {:else}
                  <path d="M3 3l18 18M9.5 5.3A10 10 0 0 1 12 5c6.5 0 10 7 10 7s-1 2-3.1 3.9M6.2 6.9C3.5 9 2 12 2 12s3.5 7 10 7a10 10 0 0 0 5.8-1.9M10 10a3 3 0 0 0 4 4" />
                {/if}
              </svg>
            </button>
          {/if}
          <PanelAction icon="close" label="Close" title="Close row details" bind:element={closeButton} on:click={closeCell} />
        </div>
      </div>
      {#if navigationState.error}<p class="memo-error" role="alert">{navigationState.error}</p>{/if}
      <!-- Scrollable content needs a tab stop for keyboard navigation. -->
      <!-- svelte-ignore a11y-no-noninteractive-tabindex -->
      <div class="row-detail-scroll" bind:this={scrollEl} tabindex="0" role="region" aria-label="Row fields" on:scroll={handleFieldScroll}>
        <dl class="row-fields">
          {#each shownColumns as column (column)}
            {@const field = fields.get(column)}
            {@const value = field?.state === 'loaded' ? field.value : undefined}
            {@const label = labelFor(column)}
            {@const hidden = $hiddenColumns.has(column)}
            <div class="row-detail-field" class:is-focus={column === $expandedCell.columnId} data-column-id={column}>
              <dt title={hidden ? 'Hidden column' : undefined}>
                <span class="row-field-label" class:muted={hidden}>{label}</span>
              </dt>
              <dd class="row-field-body">
                {#if field?.state === 'error'}
                  <p class="memo-error">Failed to load the full field value: {field.error}</p>
                  <button type="button" class="ghost compact-action" aria-label={`Retry ${label}`} on:click={() => details.retry(column)}>Retry</button>
                {:else if value}
                  {#if value.kind === 'missing'}
                    <span class="row-field-value row-field-empty" data-value-kind="missing">Missing field</span>
                  {:else if value.kind === 'null'}
                    <span class="row-field-value row-field-empty" data-value-kind="null">null</span>
                  {:else if value.text === ''}
                    <span class="row-field-value row-field-empty" data-value-kind="empty">Empty string</span>
                  {:else}
                    <pre class="row-field-value">{displayText(value).replace(/\r\n?/g, '\n')}</pre>
                  {/if}
                {:else}
                  <span class="row-field-empty">Loading full value…</span>
                {/if}
              </dd>
              <dd class="row-field-actions">
                <button type="button" class="ghost" aria-label={`Copy ${label}`} title={copyTip(value)}
                  disabled={copyingTarget === $expandedCell || detailCopyValue(value) === null} on:click={() => copyField(column)}>
                  <svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><rect x="8" y="8" width="12" height="13" rx="2" /><path d="M16 8V3H3v13h5" /></svg>
                </button>
                <button type="button" class="ghost" aria-label={`Filter in ${label}`} title={filterTip(value)}
                  disabled={detailFilterValue(value) === null} on:click={() => filterField(column)}>
                  <svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M4 5h16l-6 7v6l-4 2v-8Z" /><path d="M18 15v6m-3-3h6" /></svg>
                </button>
                <button type="button" class="ghost" aria-label={`Create IOC rule for ${label}`}
                  title="Create a Critical IOC rule from this exact value."
                  disabled={detailFilterValue(value) === null} on:click={() => createIocField(column)}>
                  <svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M5 21V4m0 1c4-4 9 4 14 0v10c-5 4-10-4-14 0" /></svg>
                </button>
                <button type="button" class="ghost" title="First / Last Seen"
                  aria-label={column === $expandedCell.columnId ? 'First / Last Seen' : `First / Last Seen for ${label}`}
                  aria-expanded={observationColumn === column} disabled={detailFilterValue(value) === null}
                  on:click={() => observationColumn = observationColumn === column ? null : column}>
                  <svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" aria-hidden="true"><circle cx="12" cy="12" r="9"/><path d="M12 6v6l4 2"/></svg>
                </button>
              </dd>
              {#if column === observationColumn && navigationScope}
                {@const text = detailFilterValue(value)}
                {#if text !== null}
                  <dd class="observations">
                    {#key sourceKey + navigationScope.key}
                      <CellObservations projectId={$expandedCell.projectId} {column} value={text}
                        on:select={event => { scrollEl?.focus({ preventScroll: true }); void navigation.move({ rowIndex: event.detail }); }} />
                    {/key}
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
  .row-field-actions { display: flex; align-items: flex-start; justify-content: flex-end; gap: 2px; padding: 3px 3px 3px 0; }
  .row-field-actions button { display: inline-flex; align-items: center; justify-content: center; flex: 0 0 22px; width: 22px; height: 22px; padding: 0; border: 0; border-radius: 3px; background: transparent; color: var(--muted); opacity: .85; }
  .row-detail-field:hover .row-field-actions button:not(:disabled),
  .row-detail-field:focus-within .row-field-actions button:not(:disabled) { color: var(--fg); opacity: 1; }
  .row-field-actions button:hover:not(:disabled), .row-field-actions button:focus-visible:not(:disabled) { background: var(--surface-weak); }
  .row-field-actions button:disabled { opacity: .4; }
  .row-field-value { margin: 0; color: var(--fg); font: 11.5px/18px var(--font-mono); white-space: pre-wrap; overflow-wrap: anywhere; word-break: break-word; }
  .row-field-empty { color: var(--muted); font-size: 11.5px; line-height: 18px; }
  .memo-error { margin: 0 0 6px; }
  @media (hover: none), (pointer: coarse), (prefers-contrast: more), (forced-colors: active) {
    .row-field-actions button:not(:disabled) { color: var(--fg); opacity: 1; }
  }
  @media (max-width: 620px) {
    .cell-dialog-header .row-detail-title { flex-basis: 100%; }
    .row-detail-field { grid-template-columns: minmax(0, 1fr) 99px; }
    .row-field-actions { grid-area: 1 / 2; }
    .row-field-body { grid-column: 1 / -1; padding-top: 0; }
    .row-fields { --field-label: 95px; }
  }
  @media (max-width: 460px) {
    .cell-dialog-header { gap: 4px; }
    .row-detail-navigation { gap: 1px; }
  }
</style>
