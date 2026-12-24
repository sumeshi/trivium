<script lang="ts">
  import Icon from '../Icon.svelte';
  import { createEventDispatcher, onDestroy, tick } from 'svelte';
  import { get } from 'svelte/store';
  import { annotationVersions } from '../../annotations/annotationVersions';
  import type { Backend } from '../../backend';
  import { errorMessage } from '../../errors';
  import type { TagInventory } from '../../generated/engine';
  import { createLatestRequest } from '../../utils/latestRequest';
  import { tagLabel, tagSearch } from '../../filters/tagSearch';
  import { useWorkspace } from '../../workspace/context';

  const { backend, currentProjectId, createReadScope } = useWorkspace();
  const dispatch = createEventDispatcher<{ search: { query: string }; filter: { tag: string } }>();
  const reads = createReadScope();
  const requests = createLatestRequest();
  let inventory: TagInventory | null = null;
  let offset = 0;
  let loading = false;
  let error = '';
  let previousPage: HTMLButtonElement;
  let nextPage: HTMLButtonElement;
  let retryButton: HTMLButtonElement;
  let panelEl: HTMLElement;

  $: if ($backend && $currentProjectId) {
    void reload($backend, $currentProjectId, offset, $annotationVersions[$currentProjectId]?.tags ?? 0);
  }

  const pageKey = (projectId: string, offset: number, revision: number) => `${projectId}:${offset}:${revision}`;
  let lastKey = '';
  async function reload(api: Backend, projectId: string, requestedOffset: number, revision: number, retrying = false) {
    const key = pageKey(projectId, requestedOffset, revision);
    if (!retrying && key === lastKey) return;
    lastKey = key;
    const retryTarget = retrying ? document.activeElement : null;
    reads.cancel('tags');
    const ticket = requests.next();
    const isCurrent = () => requests.isCurrent(ticket) && offset === requestedOffset
      && get(currentProjectId) === projectId && (get(annotationVersions)[projectId]?.tags ?? 0) === revision;
    loading = true;
    error = '';
    try {
      const result = await reads.run('tags', api, requestId =>
        api.listProjectTags({ projectId, offset: requestedOffset, requestId }));
      if (!isCurrent()) return;
      inventory = result;
      loading = false;
      // The response already contains the page the engine clamped to.
      lastKey = pageKey(projectId, result.offset, revision);
      offset = result.offset;
      void keepPageFocus(result);
      if (retryTarget) void restoreRetryFocus(retryTarget, result);
    } catch (cause) {
      if (isCurrent()) {
        error = errorMessage(cause, 'Could not load tags.');
        if (retryTarget) void restoreRetryFailureFocus(retryTarget, isCurrent);
      }
    } finally {
      if (requests.isCurrent(ticket)) loading = false;
    }
  }

  function movePage(direction: -1 | 1) {
    if (loading || error || !inventory) return;
    const next = inventory.offset + direction * inventory.pageSize;
    if (next >= 0 && next < inventory.total) offset = next;
  }

  function retry() {
    const api = get(backend);
    const projectId = get(currentProjectId);
    if (!api || !projectId || loading) return;
    void reload(api, projectId, offset, get(annotationVersions)[projectId]?.tags ?? 0, true);
  }

  const connected = (node: Element | null | undefined): node is Element =>
    Boolean(node && node.isConnected !== false);

  function ownsFocus(trigger: Element): boolean {
    if (trigger !== document.body && connected(trigger) && document.activeElement === trigger) return true;
    return Boolean(document.activeElement && document.activeElement !== document.body
      && document.activeElement !== trigger);
  }

  async function restoreRetryFocus(trigger: Element, page: TagInventory) {
    await tick();
    if (inventory !== page || ownsFocus(trigger)) return;
    const previousAvailable = page.offset > 0 && connected(previousPage);
    const nextAvailable = page.offset + page.tags.length < page.total && connected(nextPage);
    const target = previousAvailable ? previousPage
      : nextAvailable ? nextPage
      : panelEl ?? null;
    target?.focus({ preventScroll: true });
  }

  async function restoreRetryFailureFocus(trigger: Element, isCurrent: () => boolean) {
    await tick();
    if (!isCurrent() || !error || ownsFocus(trigger)) return;
    const target = connected(retryButton) ? retryButton : panelEl ?? null;
    target?.focus({ preventScroll: true });
  }

  async function keepPageFocus(page: TagInventory) {
    if (!previousPage || !nextPage) return;
    const active = document.activeElement;
    if (active !== previousPage && active !== nextPage) return;
    await tick();
    if (inventory !== page || document.activeElement !== active || !active.isConnected) return;
    const target = active === previousPage ? (page.offset === 0 ? nextPage : previousPage)
      : page.offset + page.tags.length >= page.total ? previousPage : nextPage;
    if (target !== active) target.focus({ preventScroll: true });
    target.scrollIntoView({ block: 'nearest', inline: 'nearest' });
  }

  onDestroy(() => {
    reads.dispose();
    requests.dispose();
  });
</script>

<section class="tags-panel" aria-label="Case tags" aria-busy={loading} bind:this={panelEl} tabindex="-1">
  {#if loading && !inventory}
    <p role="status">Loading tags…</p>
  {:else if inventory && inventory.tags.length > 0}
    <table aria-label="Tags in this case">
      <thead><tr><th scope="col">Tag</th><th scope="col" aria-sort="descending">Rows</th></tr></thead>
      <tbody>
        {#each inventory.tags as entry (entry.tag)}
          {@const label = tagLabel(entry.tag)}
          {@const query = tagSearch(entry.tag)}
          <tr class="tag-count-row">
            <td class="tag-label">
              {#if query}
                <button type="button" class="tag-search" aria-label={`Search tag ${label}`}
                  title={`Search rows tagged ${label}`} on:click={() => dispatch('search', { query })}>
                  <Icon name="search" size={12} className="tag-icon" />
                  <span class="tag-name">{label}</span>
                </button>
              {:else}
                <span class="tag-name filter-only" title={entry.tag ? 'Too long for search. Use the tag filter.' : undefined}>{label}</span>
              {/if}
            </td>
            <td class="tag-count">
              <div class="tag-actions">
                <span>{entry.count.toLocaleString()}</span>
                <button type="button" class="tag-filter" aria-label={`Add tag filter ${label}`}
                  title={`Add ${label} to Filter rules`} on:click={() => dispatch('filter', { tag: entry.tag })}>
                  <Icon name="filter" size={13} />
                </button>
              </div>
            </td>
          </tr>
        {/each}
      </tbody>
    </table>
    {#if inventory.total > inventory.pageSize}
      <nav aria-label="Tag pages">
        <button type="button" class="ghost compact-action" bind:this={previousPage}
          aria-disabled={loading || Boolean(error) || inventory.offset === 0} on:click={() => movePage(-1)}>Previous</button>
        <span>{(inventory.offset + 1).toLocaleString()}–{(inventory.offset + inventory.tags.length).toLocaleString()} of {inventory.total.toLocaleString()}</span>
        <button type="button" class="ghost compact-action" bind:this={nextPage}
          aria-disabled={loading || Boolean(error) || inventory.offset + inventory.tags.length >= inventory.total} on:click={() => movePage(1)}>Next</button>
      </nav>
    {/if}
    {#if error}
      <div class="tag-error" role="group" aria-label="Tag loading error">
        <p class="panel-error" role="alert">{error}</p>
        <button type="button" class="ghost compact-action" bind:this={retryButton} on:click={retry} disabled={loading}>Retry</button>
      </div>
    {/if}
  {:else if error}
    <div class="tag-error" role="group" aria-label="Tag loading error">
      <p class="panel-error" role="alert">{error}</p>
      <button type="button" class="ghost compact-action" bind:this={retryButton} on:click={retry} disabled={loading}>Retry</button>
    </div>
  {:else}
    <p>No tags in this case.</p>
  {/if}
</section>

<style>
  .tags-panel { min-width: 0; font-size: 11px; }
  p { margin: 0; color: var(--muted); }
  p.panel-error { color: var(--danger); }
  table { width: 100%; table-layout: fixed; border-collapse: separate; border-spacing: 0 3px; }
  th, td { padding: 3px 6px; text-align: left; }
  th { color: var(--muted); }
  th:last-child, .tag-count { width: 8rem; text-align: right; font-variant-numeric: tabular-nums; }
  th:last-child { padding-inline-end: 35px; }
  .tag-label { overflow: hidden; }
  .tag-search { box-sizing: border-box; display: inline-flex; align-items: center; gap: 6px; min-width: 0; max-width: 100%; padding: 3px 7px; border: 1px solid transparent; border-radius: 4px; background: var(--surface-weak); color: var(--fg); font: inherit; text-align: left; }
  .tag-search :global(.tag-icon) { flex: 0 0 12px; color: var(--muted); }
  .tag-name { min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: pre; }
  .filter-only { display: block; color: var(--muted); }
  .tag-actions { display: flex; align-items: center; justify-content: flex-end; gap: 6px; min-width: 0; }
  .tag-filter { display: inline-flex; align-items: center; justify-content: center; flex: 0 0 23px; width: 23px; height: 23px; padding: 0; border: 1px solid transparent; border-radius: 3px; background: transparent; color: var(--muted); }
  .tag-search, .tag-filter { cursor: pointer; }
  .tag-search:hover, .tag-filter:hover { border-color: var(--accent-border); background: var(--accent-soft); color: var(--fg); }
  .tag-search:focus-visible, .tag-filter:focus-visible { outline: var(--focus-ring); outline-offset: 1px; }
  nav { display: flex; justify-content: flex-end; align-items: center; gap: 8px; padding-top: 7px; color: var(--muted); }
  nav button[aria-disabled='true'] { opacity: .5; cursor: default; }
  .tag-error { display: flex; align-items: flex-start; justify-content: space-between; gap: 8px; margin-top: 5px; }
  .tag-error .panel-error { flex: 1; min-width: 0; overflow-wrap: anywhere; }
</style>
