<script lang="ts">
  import { onDestroy } from 'svelte';
  import { get } from 'svelte/store';
  import { formatDateTimeInColumn } from '../../analysis/dateDisplay';
  import { createPanelRequest } from '../../panelRequest';
  import type { GroupTreeNode } from '../../types';
  import { useWorkspace } from '../../workspace/context';
  import TimeColumnSelect from '../analysis/TimeColumnSelect.svelte';

  export let projectId: string;
  export let column: string;
  export let value: string;

  const { backend, appliedFilters, columnFormats, createReadScope } = useWorkspace();
  const reads = createReadScope();
  let open = false;
  let timeColumn: string | null = null;
  let result: GroupTreeNode | undefined;
  let loading = false;
  let error = '';
  const requests = createPanelRequest((busy, message) => {
    loading = busy;
    error = message;
  });
  onDestroy(() => { requests.dispose(); reads.dispose(); });

  function lookup(time: string | null) {
    requests.invalidate();
    reads.cancelAll();
    result = undefined;
    loading = false;
    error = '';
    const api = get(backend);
    if (!api || !time) return;
    const filters = get(appliedFilters);
    const match = { column, op: 'eq' as const, values: [value], negated: false };
    void requests.run(
      () => reads.run('observations', api, requestId => api.groupTree({
        ...filters, projectId, requestId, groupColumns: [column], timeColumn: time,
        condition: filters.condition ? { kind: 'and', children: [filters.condition, match] } : match,
      })),
      tree => { result = tree.nodes[0]; },
    );
  }

  $: lookup(open ? timeColumn : null);
</script>

<div class="observations">
  <button type="button" class="ghost" aria-label="First / Last Seen" aria-expanded={open} on:click={() => open = !open}>
    First / Last Seen <span aria-hidden="true">{open ? '▴' : '▾'}</span>
  </button>
  {#if open}
    <TimeColumnSelect bind:column={timeColumn} label="Observation time column" />
    <span>Exact value in current results</span>
  {/if}
</div>
{#if open && timeColumn}
  <div class="bounds" role="status">
    {#if loading}
      Looking up timestamps…
    {:else if error}
      {error}
    {:else if result?.first && result.last}
      {#each [result.first, result.last] as event, index}
        <span>{index ? 'Last seen' : 'First seen'}
          <time datetime={event.timestamp}>{formatDateTimeInColumn(event.timestamp, $columnFormats[timeColumn])}</time>
          · #{event.rowIndex + 1}
        </span>
      {/each}
    {:else}
      No matching rows with a valid timestamp.
    {/if}
  </div>
{/if}

<style>
  .observations, .bounds { display: flex; flex-wrap: wrap; align-items: center; gap: 4px 14px; color: var(--muted); font-size: 11px; }
  button { padding: 3px 6px; font-size: inherit; }
  .bounds { padding: 5px 6px; overflow-wrap: anywhere; }
  time { color: var(--fg); font-family: var(--font-mono); }
</style>
