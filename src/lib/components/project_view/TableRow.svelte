<svelte:options immutable={true} />

<script lang="ts">
  import { beforeUpdate } from 'svelte';
  import type { CachedRow } from './state';
  import type { ColumnKind } from '../../types';
  import { FLAG_OPTIONS, normalizeFlag } from './state';
  import type { TableColumn } from '../../columnWindow';
  import { isTabKey } from '../../keyboard';
  import { protectRecycledActivation } from '../../recycledActivation';
  import { formatIsoCell } from '../../dateDisplay';
  import { isVisibleNearbyTimestamp } from '../../nearbyEvents';
  import { copyText } from '../../ipcValues';
  import { tagSearch } from '../../tagSearch';
  import RowTagsMenu from './RowTagsMenu.svelte';
  import { displayRowColor } from '../../skin';
  import { useWorkspace } from '../../workspaceContext';

  // Functions are stable. This row never subscribes to scroll or page stores.
  const { setFlag, editMemo, openCell, handleCellKeydown, toggleRowSelection, columnFormats, search, addTagFilter } = useWorkspace();
  export let row: CachedRow | null;
  export let position: number;
  export let projectId: string;
  export let selected = false;
  export let selectionDisabled = false;
  export let bookmarkTarget = false;
  export let hasDatetimeColumn = false;
  export let hiddenColumns: ReadonlySet<string> | undefined = undefined;
  export let largePage = false;
  export let showLargeNotice = false;
  export let columns: readonly TableColumn[];
  export let columnKinds: Readonly<Record<string, ColumnKind>> = {};
  export let columnCount: number;
  export let gridTemplate: string;
  export let pinControls = true;
  export let pinNote = true;
  export let frozenPan: number;
  export let lastFrozen: string | null;
  export let focusColumn: (index: number) => void;
  export let openCellMenu: (event: MouseEvent | KeyboardEvent, row: CachedRow, column?: string) => void;
  export let columnTab: (event: KeyboardEvent, index: number, position: number) => void;
  const rowHasNearbyTimestamp = (cells: CachedRow['cells'], hidden: ReadonlySet<string> | undefined) => {
    for (const column in cells) {
      if (Object.hasOwn(cells, column) && isVisibleNearbyTimestamp(column, cells[column], hidden)) return true;
    }
    return false;
  };
  $: hasNearbyTime = row && (hasDatetimeColumn || rowHasNearbyTimestamp(row.cells, hiddenColumns));
  const activationIdentity = (target: EventTarget | null) => ({
    projectId, rowIndex: row?.row_index ?? null,
    columnId: target instanceof Element ? target.closest<HTMLElement>('[data-column-id]')?.dataset.columnId ?? null : null,
  });

  let rowElement: HTMLDivElement | null = null;
  let memoButton: HTMLButtonElement | null = null;
  let tagButton: HTMLButtonElement | null = null;
  let tagMenu: { projectId: string; rowIndex: number; tags: string[]; trigger: HTMLButtonElement } | null = null;
  const ownsTagMenu = (owner: NonNullable<typeof tagMenu>) =>
    owner.projectId === projectId && owner.rowIndex === row?.row_index;
  const toggleTags = () => {
    if (tagMenu) { tagMenu = null; return; }
    if (!row?.tags.length || !tagButton) return;
    tagMenu = { projectId, rowIndex: row.row_index, tags: [...row.tags], trigger: tagButton };
  };
  const closeTags = (detail: { restoreFocus: boolean; tab?: KeyboardEvent }) => {
    const owner = tagMenu;
    tagMenu = null;
    if (!owner || !ownsTagMenu(owner)) return;
    if (detail.tab) {
      if (detail.tab.shiftKey) memoButton?.focus({ preventScroll: true });
      else if (columnCount === 0) owner.trigger.focus({ preventScroll: true });
      else columnTab(detail.tab, -1, position);
    } else if (detail.restoreFocus && owner.trigger.isConnected) owner.trigger.focus({ preventScroll: true });
  };
  const chooseTag = (tag: string) => {
    const owner = tagMenu;
    tagMenu = null;
    if (!owner || !ownsTagMenu(owner) || !row?.tags.includes(tag)) return;
    if (tag === '') {
      // Text search requires an operand. A structured rule can match an empty label.
      addTagFilter(tag);
      owner.trigger.focus({ preventScroll: true });
      return;
    }
    search.set(tagSearch(tag));
    document.querySelector<HTMLTextAreaElement>('[aria-label="Search rows"]')?.focus();
  };
  let renderedRowIndex = row?.row_index ?? null;
  let renderedProjectId = projectId;
  beforeUpdate(() => {
    const nextRowIndex = row?.row_index ?? null;
    if (tagMenu && (!ownsTagMenu(tagMenu) || tagMenu.tags.length !== row?.tags.length
      || tagMenu.tags.some((tag, index) => tag !== row?.tags[index]))) tagMenu = null;
    if ((nextRowIndex !== renderedRowIndex || projectId !== renderedProjectId)
      && document.activeElement instanceof HTMLElement && rowElement?.contains(document.activeElement)) {
      // A recycled control must never apply an annotation to a new evidence row.
      document.activeElement.blur();
    }
    renderedRowIndex = nextRowIndex;
    renderedProjectId = projectId;
  });
</script>

<div
  class="data-row"
  bind:this={rowElement}
  use:protectRecycledActivation={activationIdentity}
  data-position={position}
  data-row-index={row?.row_index}
  class:alt-row={position % 2 === 1}
  class:loading={!row && !largePage}
  class:bookmarked={row?.bookmarked === true}
  style:grid-template-columns={gridTemplate}
  style:--row-color={displayRowColor(row?.color)}
>
  {#if largePage}
    <div class="cell select-cell sticky-select" class:sticky={pinControls} aria-hidden="true"></div>
    <div class="cell index sticky-index" class:sticky={pinControls} aria-label="Original row not loaded">…</div>
    {#if showLargeNotice}
      <div
        class="cell large-page-notice"
        title="The visible rows exceed the table cache limit."
      >
        Cache limit reached. Hide columns or narrow the results.
      </div>
    {:else}
      <div class="large-page-blank" aria-hidden="true"></div>
    {/if}
  {:else}
    <div class="cell select-cell sticky-select" class:sticky={pinControls}>
      {#if row}
        <input
          type="checkbox"
          checked={selected}
          disabled={selectionDisabled}
          on:keydown={(event) => {
            if (isTabKey(event) && event.shiftKey) columnTab(event, columnCount, position - 1);
          }}
          on:change={() => row && toggleRowSelection(row.row_index)}
          aria-label={`Select row ${row.row_index + 1}`}
        />
      {/if}
    </div>
    {#if row && hasNearbyTime}
      <button type="button" class="cell index sticky-index" class:sticky={pinControls}
        aria-current={bookmarkTarget ? 'location' : undefined}
        aria-label={`Nearby events for row ${row.row_index + 1}`} aria-haspopup="menu"
        title="Show nearby events"
        on:mousedown={(event) => { if (event.button === 2) event.preventDefault(); }}
        on:contextmenu={(event) => row && openCellMenu(event, row)}
        on:click={(event) => row && openCellMenu(event, row)}
        on:keydown={(event) => {
          if (row && (event.key === 'ContextMenu' || (event.shiftKey && event.key === 'F10'))) openCellMenu(event, row);
        }}>{row.row_index + 1}</button>
    {:else}
      <div class="cell index sticky-index" class:sticky={pinControls} aria-current={bookmarkTarget ? 'location' : undefined}
        title={bookmarkTarget ? 'Current bookmark' : row?.bookmarked ? 'Bookmarked row' : undefined}>{row ? row.row_index + 1 : '…'}</div>
    {/if}
    <div class="cell flag sticky-flag" class:sticky={pinControls}>
      {#if row}
        <div class="flag-buttons">
          {#each FLAG_OPTIONS as option}
            <button
              type="button"
              class:selected={row ? normalizeFlag(row.flag) === option.value : false}
              class:flag-safe={option.value === 'safe'}
              class:flag-suspicious={option.value === 'suspicious'}
              class:flag-critical={option.value === 'critical'}
              title={option.label}
              aria-label={option.label}
              on:click={() => row && setFlag(row, option.value)}
            >
              {option.hint}
            </button>
          {/each}
        </div>
      {:else}
        <div class="flag-buttons loading-placeholder">…</div>
      {/if}
    </div>
    <div class="cell memo-cell sticky-memo" class:sticky={pinNote}
      class:frozenDataEdge={lastFrozen === null}
    >
    <button
      class="memo-button"
      bind:this={memoButton}
      class:has-memo={Boolean(row?.memo.length)}
      aria-label={row?.memo.length ? `Edit note for row ${row.row_index + 1}: ${row.memo}` : row ? `Add note for row ${row.row_index + 1}` : 'Loading note'}
      on:click={(event) =>
        row &&
        projectId &&
        editMemo(row, projectId, event.currentTarget)}
      title={
        row
          ? row.memo.length > 0
            ? row.memo
            : 'Add note'
          : 'Loading…'
      }
      disabled={!row}
      on:keydown={(event) => {
        if (isTabKey(event) && !event.shiftKey && !row?.tags.length) columnTab(event, -1, position);
      }}
    >
      {#if row && row.memo.length > 0}
        <svg class="memo-icon" width="12" height="12" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="m16 3 5 5-12 12-6 1 1-6Z"/><path d="m14 5 5 5"/></svg>
        <span class="memo-text">{row.memo}</span>
      {:else if row}
        <svg class="memo-icon" width="12" height="12" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="m16 3 5 5-12 12-6 1 1-6Z"/><path d="m14 5 5 5"/></svg>
        <span class="memo-placeholder">Add note</span>
      {:else}
        <span class="memo-placeholder">Loading…</span>
      {/if}
    </button>
    {#if row && row.tags.length > 0}
      <button type="button" class="row-tags-button" bind:this={tagButton}
        aria-label={`Tags for row ${row.row_index + 1} (${row.tags.length})`}
        aria-haspopup="menu" aria-expanded={Boolean(tagMenu)}
        aria-controls={tagMenu ? `row-tags-${projectId}-${row.row_index}` : undefined}
        title="Show tags"
        on:click={toggleTags}
        on:keydown={(event) => { if (isTabKey(event) && !event.shiftKey) columnTab(event, -1, position); }}>
        <svg width="11" height="11" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linejoin="round" aria-hidden="true"><path d="M20 13 11 22 2 13V2h11l9 9Z" /><circle cx="7.5" cy="7.5" r="1" /></svg>
        <span>{row.tags.length}</span>
      </button>
    {/if}
    </div>
    {#each columns as column (column.id)}
      {@const cellValue =
        row && column.id in row.displayCache
          ? row.displayCache[column.id]
          : null}
      {@const displayFormat = columnKinds[column.id] === 'datetime' ? $columnFormats[column.id] : undefined}
      {@const formatted = row && displayFormat ? formatIsoCell(row.cells[column.id], displayFormat) : null}
      <button
        type="button"
        class="cell"
        class:sticky={column.frozen}
        class:stickyData={column.frozen}
        class:lastFrozenData={lastFrozen === column.id}
        class:datetime-error={Boolean(formatted?.error)}
        data-column-id={column.id}
        data-frozen={column.frozen}
        style={`grid-column: ${column.index + 5};${column.frozen ? ` --sticky-data-left: ${column.left - frozenPan}px;` : ''}`}
        on:focus={() => focusColumn(column.index)}
        on:mousedown={(event) => {
          // A right-click must not pan a partly visible column;
          // its queued scroll event would dismiss the new menu.
          if (event.button === 2) event.preventDefault();
        }}
        title={
          !row || cellValue === null
            ? 'Loading…'
            : formatted?.error ? `${cellValue}\n${formatted.error}` : cellValue
        }
        on:click={() => {
          if (!row || !projectId || cellValue === null) return;
          openCell(projectId, column.id, copyText(row.cells[column.id]), row);
        }}
        on:contextmenu={(event) => {
          if (!row) return;
          openCellMenu(event, row, column.id);
        }}
        on:keydown={(event) => {
          columnTab(event, column.index, position);
          if (event.defaultPrevented || !row || !projectId || cellValue === null) return;
          if (event.key === 'ContextMenu' || (event.shiftKey && event.key === 'F10')) {
            openCellMenu(event, row, column.id);
            return;
          }
          handleCellKeydown(
            event,
            projectId,
            column.id,
            copyText(row.cells[column.id]),
            row
          );
        }}
        disabled={!row} aria-disabled={cellValue === null}
      >
        <span class="cell-text">
          {#if !row || cellValue === null}
            Loading…
          {:else}
            {formatted?.text ?? cellValue}
          {/if}
        </span>
      </button>
    {/each}
  {/if}
</div>

{#if tagMenu}
  {#key `${tagMenu.projectId}:${tagMenu.rowIndex}`}
    <RowTagsMenu projectId={tagMenu.projectId} rowIndex={tagMenu.rowIndex} tags={tagMenu.tags}
      trigger={tagMenu.trigger} menuId={`row-tags-${tagMenu.projectId}-${tagMenu.rowIndex}`}
      on:close={(event) => closeTags(event.detail)} on:choose={(event) => chooseTag(event.detail.tag)} />
  {/key}
{/if}
