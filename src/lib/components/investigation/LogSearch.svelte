<script lang="ts">
  import { createEventDispatcher, onDestroy, onMount } from 'svelte';
  import type { Backend } from '../../backend';
  import type { LogInput, OpenLogsPayload } from '../../generated/engine';
  import { countLog, type OpenLog } from '../../analysis/logs';
  import { useWorkspace } from '../../workspace/context';
  import { errorMessage } from '../../errors';

  export let backend: Backend;
  export let projectId: string;
  export let logs: OpenLog[];
  export let literal: string;
  const dispatch = createEventDispatcher<{ submit: OpenLogsPayload; merge: OpenLog[] }>();
  const reads = useWorkspace().createReadScope();
  let alive = true;
  let results = new Map<string, LogInput>();
  let errors = new Map<string, string>();
  $: matched = logs.filter(log => results.get(log.id)?.expectedCount);
  $: total = [...results.values()].reduce((sum, input) => sum + input.expectedCount, 0);
  $: checked = results.size + errors.size;
  $: ordered = [...matched, ...logs.filter(log => !results.get(log.id)?.expectedCount)];

  async function scan() {
    for (const log of logs) {
      if (!alive) return;
      try {
        const input = await reads.run('search', backend, id => countLog(backend, log, literal, id));
        if (alive) results = results.set(log.id, input);
      } catch (error) {
        if (alive) errors = errors.set(log.id, errorMessage(error));
      }
    }
  }
  onMount(() => { void scan(); });
  onDestroy(() => { alive = false; reads.dispose(); });
</script>

<strong title={literal}>{literal}</strong>
<div class="scroll">
  <table>
    <thead><tr><th>Log</th><th>Matches</th></tr></thead>
    <tbody>
      {#each ordered as log (log.id)}
        {@const result = results.get(log.id)}
        <tr>
          <td>{log.name}</td>
          <td>
            {#if result?.expectedCount}
              <button class="ghost compact-action" title="Open matching rows in a new tab"
                on:click={() => dispatch('submit', { projectId, logs: [result] })}>{result.expectedCount.toLocaleString()} ↗</button>
            {:else if errors.has(log.id)}
              <span role="alert" title={errors.get(log.id)}>Unavailable</span>
            {:else}
              {result ? '0' : '…'}
            {/if}
          </td>
        </tr>
      {/each}
    </tbody>
  </table>
</div>
<div class="controls">
  <span role="status">{total.toLocaleString()} matches in {matched.length} logs · {checked}/{logs.length} checked</span>
  <button class="primary" disabled={!total || checked < logs.length} on:click={() => dispatch('merge', matched)}>Unified timeline…</button>
</div>

<style>
  strong { white-space: pre-wrap; overflow-wrap: anywhere; max-height: 12vh; overflow: auto; user-select: text; font-family: var(--font-mono); }
  td { overflow-wrap: anywhere; }
  th:last-child, td:last-child { width: 110px; text-align: right; font-variant-numeric: tabular-nums; }
  .primary { margin-left: auto; }
</style>
