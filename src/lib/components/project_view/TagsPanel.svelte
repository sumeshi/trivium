<script lang="ts">
  import { onDestroy } from 'svelte';
  import { annotationVersions } from '../../annotationVersions';
  import type { Backend } from '../../backend';
  import { errorMessage } from '../../errors';
  import type { TagInventory } from '../../generated/engine';
  import { createLatestRequest } from '../../latestRequest';
  import { useWorkspace } from '../../workspaceContext';

  const { backend, currentProjectId, createReadScope } = useWorkspace();
  const reads = createReadScope();
  const requests = createLatestRequest();
  let inventory: TagInventory | null = null;
  let offset = 0;
  let loading = false;
  let error = '';

  $: if ($backend && $currentProjectId) {
    reload($backend, $currentProjectId, offset, $annotationVersions[$currentProjectId] ?? 0);
  }

  let lastKey = '';
  function reload(api: Backend, projectId: string, offset: number, revision: number) {
    const key = `${projectId}:${offset}:${revision}`;
    if (key === lastKey) return;
    lastKey = key;
    void load(api, projectId, offset);
  }

  async function load(api: Backend, projectId: string, offset: number) {
    reads.cancel('tags');
    const ticket = requests.next();
    loading = true;
    error = '';
    try {
      const result = await reads.run('tags', api, requestId => api.listProjectTags({ projectId, offset, requestId }));
      if (requests.isCurrent(ticket)) inventory = result;
    } catch (cause) {
      if (requests.isCurrent(ticket)) error = errorMessage(cause, 'Could not load tags.');
    } finally {
      if (requests.isCurrent(ticket)) loading = false;
    }
  }

  onDestroy(() => {
    reads.dispose();
    requests.dispose();
  });
</script>

<section class="tags-panel" aria-label="Case tags">
  {#if loading}
    <p role="status">Loading tags…</p>
  {:else if error}
    <p class="panel-error" role="alert">{error}</p>
  {:else if inventory && inventory.tags.length > 0}
    <table aria-label="Tags in this case">
      <thead><tr><th scope="col">Tag</th><th scope="col" aria-sort="descending">Rows</th></tr></thead>
      <tbody>
        {#each inventory.tags as entry (entry.tag)}
          <tr class="tag-count-row">
            <td class="tag-label" title={entry.tag}>{entry.tag || '(empty tag)'}</td>
            <td class="tag-count">{entry.count.toLocaleString()}</td>
          </tr>
        {/each}
      </tbody>
    </table>
    {#if inventory.total > inventory.pageSize}
      <nav aria-label="Tag pages">
        <button type="button" class="ghost" disabled={inventory.offset === 0}
          on:click={() => { if (inventory) offset = Math.max(0, inventory.offset - inventory.pageSize); }}>Previous</button>
        <span>{(inventory.offset + 1).toLocaleString()}–{(inventory.offset + inventory.tags.length).toLocaleString()} of {inventory.total.toLocaleString()}</span>
        <button type="button" class="ghost" disabled={inventory.offset + inventory.tags.length >= inventory.total}
          on:click={() => { if (inventory) offset = inventory.offset + inventory.pageSize; }}>Next</button>
      </nav>
    {/if}
  {:else}
    <p>No tags in this case.</p>
  {/if}
</section>

<style>
  .tags-panel { min-width: 0; font-size: 11px; }
  p { margin: 0; color: var(--muted); }
  p.panel-error { color: var(--critical); }
  table { width: 100%; table-layout: fixed; border-collapse: collapse; }
  th, td { padding: 5px 6px; text-align: left; border-bottom: 1px solid var(--border); }
  th { color: var(--muted); }
  th:last-child, .tag-count { width: 6rem; text-align: right; font-variant-numeric: tabular-nums; }
  .tag-label { overflow: hidden; text-overflow: ellipsis; white-space: pre; }
  nav { display: flex; justify-content: flex-end; align-items: center; gap: 8px; padding-top: 7px; color: var(--muted); }
  nav button { height: 26px; font-size: 11px; }
</style>
