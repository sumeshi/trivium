<script lang="ts">
  import { createEventDispatcher, onDestroy, onMount } from 'svelte';
  import type { Backend } from '../../backend';
  import type { LogInput, OpenLogsPayload } from '../../generated/engine';
  import { countLog, scanLogs, type OpenLog } from '../../analysis/logs';
  import { useWorkspace } from '../../workspace/context';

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
  $: ordered = [...matched, ...logs.filter(log => errors.has(log.id)),
    ...logs.filter(log => !errors.has(log.id) && !results.get(log.id)?.expectedCount)];

  onMount(() => {
    void scanLogs(logs, () => alive,
      log => reads.run('search', backend, id => countLog(backend, log, literal, id)),
      (log, input) => results = results.set(log.id, input),
      (log, error) => errors = errors.set(log.id, error));
  });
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
<div class="controls dialog-actions">
  <span role="status">
    {total.toLocaleString()} {total === 1 ? 'match' : 'matches'} in {matched.length} {matched.length === 1 ? 'log' : 'logs'} ·
    {checked}/{logs.length} checked{#if errors.size} · {errors.size} unavailable{/if}
  </span>
  <button class="primary" disabled={!total || checked < logs.length} on:click={() => dispatch('merge', matched)}>Unified timeline…</button>
</div>

<style>
  strong { white-space: pre-wrap; overflow-wrap: anywhere; max-height: 12vh; overflow: auto; user-select: text; font-family: var(--font-mono); }
  td { overflow-wrap: anywhere; }
  th:last-child, td:last-child { width: 110px; text-align: right; font-variant-numeric: tabular-nums; }
  .primary { margin-left: auto; }
</style>
