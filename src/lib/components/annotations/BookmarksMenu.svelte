<script lang="ts">
  import Icon from '../Icon.svelte';
  import { createEventDispatcher, onDestroy } from 'svelte';
  import { get } from 'svelte/store';
  import { annotationVersions, readSnapshot } from '../../annotations/annotationVersions';
  import { awaitAnnotationWritesChecked } from '../../annotations/annotationWrites';
  import type { Backend, QueryProjectRowsArgs } from '../../backend';
  import { errorMessage } from '../../errors';
  import { keepNavigationFocus } from '../../utils/keyboard';
  import { useWorkspace } from '../../workspace/context';

  export let jumpReady = true;

  const workspace = useWorkspace();
  const { appliedFilters, backend, bookmarkedOnly, currentProjectId, sortKey, sortDirection } = workspace;
  const reads = workspace.createReadScope();
  const dispatch = createEventDispatcher<{ close: void; jump: number }>();
  const pageSize = 50;
  let pageStart = 0;
  let current: { query: QueryProjectRowsArgs; offset: number; version: number } | null = null;
  let pending = true;
  let error = '';
  let bookmarks: { rowIndex: number; note: string }[] = [];
  let total = 0;
  let filter: HTMLInputElement;
  let retryButton: HTMLButtonElement;
  let pageControls: HTMLDivElement;

  $: spec = $currentProjectId ? {
    projectId: $currentProjectId,
    ...$appliedFilters,
    bookmarkedOnly: true,
    sortKey: $sortKey,
    sortDirection: $sortDirection,
    pageColumns: [],
  } satisfies QueryProjectRowsArgs : null;
  $: version = $currentProjectId ? $annotationVersions[$currentProjectId]?.all ?? 0 : 0;
  $: if (spec) pageStart = 0;
  $: if ($backend && spec) void loadPage($backend, spec, pageStart, version);

  async function loadPage(api: Backend, query: QueryProjectRowsArgs, offset: number, version: number) {
    if (!error && current?.query === query && current.offset === offset && current.version === version) return;
    const request = current = { query, offset, version };
    const latestVersion = () => get(annotationVersions)[query.projectId]?.all ?? 0;
    const isCurrent = () => request === current && spec === query && pageStart === offset
      && get(currentProjectId) === query.projectId && latestVersion() === request.version;
    reads.cancel('bookmarks');
    pending = true;
    error = '';
    void keepNavigationFocus(retryButton, filter);
    try {
      await awaitAnnotationWritesChecked([query.projectId], 'Bookmarks', undefined, isCurrent);
      if (!isCurrent()) return;
      const observe = workspace.beginPanelRead(query.projectId);
      const page = await reads.run('bookmarks', api, requestId => api.queryProjectRows({
        ...query, offset, limit: pageSize, requestId,
      }));
      if (!isCurrent()) return;
      if (!observe(readSnapshot(page))) throw new Error('Bookmarks changed while loading. Please retry.');
      // The page already includes any revision it just published.
      request.version = latestVersion();
      if (offset > 0 && offset >= page.total_filtered_rows) {
        pageStart = Math.max(0, Math.ceil(page.total_filtered_rows / pageSize) - 1) * pageSize;
        return;
      }
      bookmarks = page.rows.map(row => ({ rowIndex: row.row_index, note: row.memo?.slice(0, 160).replace(/\s+/g, ' ').trim() ?? '' }));
      total = page.total_filtered_rows;
      if (total <= pageSize) void keepNavigationFocus(pageControls, filter);
    } catch (err) {
      if (isCurrent()) error = errorMessage(err, 'Could not read bookmarks.');
    } finally {
      if (isCurrent()) pending = false;
    }
  }

  function toggleFilter() {
    bookmarkedOnly.update(value => !value);
    dispatch('close');
  }

  function movePage(direction: -1 | 1) {
    const offset = pageStart + direction * pageSize;
    if (!pending && offset >= 0 && offset < total) pageStart = offset;
  }

  onDestroy(() => { current = null; reads.dispose(); });
</script>

<div class="popover bookmark-menu" id="bookmark-menu" role="group" aria-label="Bookmark options">
  <label class="bookmark-filter">
    <input type="checkbox" bind:this={filter} checked={$bookmarkedOnly} on:change={toggleFilter} />
    Show bookmarked rows only
  </label>

  <div class="bookmark-list" aria-busy={pending}>
    {#if pending}
      <p role="status">Loading bookmarks…</p>
    {:else if error}
      <p role="alert">{error}</p>
      {#if $backend && spec}
        <button type="button" bind:this={retryButton} on:click={() => $backend && spec && loadPage($backend, spec, pageStart, version)}>Retry</button>
      {/if}
    {:else if bookmarks.length === 0}
      <p>No bookmarks in the current result.</p>
    {:else}
      {#each bookmarks as bookmark (bookmark.rowIndex)}
        <button type="button" class="bookmark-row"
          aria-label={`Go to bookmarked row ${bookmark.rowIndex + 1}`} disabled={!jumpReady}
          aria-describedby={bookmark.note ? `bookmark-note-${bookmark.rowIndex}` : undefined}
          on:click={() => dispatch('jump', bookmark.rowIndex)}>
          <span class="bookmark-number">#{(bookmark.rowIndex + 1).toLocaleString()}</span>
          {#if bookmark.note}<span class="bookmark-note" id={`bookmark-note-${bookmark.rowIndex}`} title={bookmark.note}>{bookmark.note}</span>{/if}
        </button>
      {/each}
    {/if}
  </div>

  {#if total > pageSize}
    <div class="bookmark-pages" role="group" aria-label="Bookmark pages" bind:this={pageControls}>
      <button type="button" aria-disabled={pending || pageStart === 0} aria-label="Previous bookmark page" title="Previous bookmark page"
        on:click={() => movePage(-1)}><Icon name="previous" size={14} /></button>
      <button type="button" aria-disabled={pending || pageStart + pageSize >= total} aria-label="Next bookmark page" title="Next bookmark page"
        on:click={() => movePage(1)}><Icon name="next" size={14} /></button>
    </div>
  {/if}
</div>

<style>
  .bookmark-menu {
    position: absolute;
    inset-block-start: calc(100% + 6px);
    inset-inline-start: 0;
    z-index: 28;
    display: flex;
    flex-direction: column;
    /* Leave room for the history controls before the trigger on narrow windows. */
    width: min(256px, calc(100vw - 110px));
    padding: 5px;
    font-size: 12px;
  }

  .bookmark-filter {
    display: flex;
    align-items: center;
    gap: 8px;
    padding: 6px;
    border-radius: 6px;
    cursor: pointer;
  }

  .bookmark-filter:hover,
  .bookmark-row:hover:not(:disabled) {
    background: var(--hover);
  }

  .bookmark-list {
    margin-top: 4px;
    padding-top: 4px;
    max-height: min(256px, 52vh);
    overflow: auto;
    overscroll-behavior: contain;
    border-top: 1px solid var(--border);
  }

  .bookmark-list p {
    margin: 0;
    padding: 5px 6px;
    color: var(--muted);
    overflow-wrap: anywhere;
  }

  .bookmark-row {
    display: flex;
    align-items: center;
    gap: 9px;
    width: 100%;
    min-height: 27px;
    padding: 3px 6px;
    text-align: left;
    border: 0;
    border-radius: 6px;
    background: transparent;
  }

  .bookmark-row:disabled {
    opacity: 0.5;
  }

  .bookmark-number {
    font-family: var(--font-mono);
    color: var(--accent);
  }

  .bookmark-note {
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    color: var(--muted);
  }

  .bookmark-pages {
    display: flex;
    align-items: center;
    justify-content: flex-end;
    gap: 4px;
    margin-top: 4px;
    padding-top: 4px;
    border-top: 1px solid var(--border);
    color: var(--muted);
    font-size: 11px;
  }

  .bookmark-pages button {
    width: 24px;
    height: 24px;
    padding: 0;
    display: grid;
    place-items: center;
  }

  .bookmark-pages button[aria-disabled='true'] {
    opacity: 0.5;
    cursor: default;
  }
</style>
