<script lang="ts">
  import { createEventDispatcher, onDestroy, onMount } from 'svelte';
  import type { Backend } from '../../backend';
  import type { OpenLogsPayload } from '../../generated/engine';
  import { countLog, isSourceLog, logResults, scanLogs, type LogResult, type OpenLog } from '../../analysis/logs';
  import { useWorkspace } from '../../workspace/context';
  import LogResultRow from './LogResultRow.svelte';
  import PanelAction from '../PanelAction.svelte';

  export let backend: Backend;
  export let projectId: string;
  export let logs: OpenLog[];
  export let literal: string;
  const dispatch = createEventDispatcher<{ submit: OpenLogsPayload; merge: OpenLog[] }>();
  const reads = useWorkspace().createReadScope();
  let alive = true;
  const targets = logs.filter(isSourceLog);
  const results = logResults(targets);
  const matched: OpenLog[] = [], failed: OpenLog[] = [], empty: OpenLog[] = [];
  let ordered = targets;
  let total = 0, checked = 0, hits = 0, unavailable = 0;

  function record(log: OpenLog, result: LogResult) {
    results.get(log.id)!.set(result);
    const count = result.input?.expectedCount ?? 0;
    if (count) hits = matched.push({ ...log, matchCount: count });
    else if (result.error) unavailable = failed.push(log);
    else empty.push(log);
    total += count;
    checked++;
    if (checked === targets.length) ordered = [...matched, ...failed, ...empty];
  }

  function merge() {
    dispatch('merge', matched);
  }

  function search() {
    return scanLogs(targets, () => alive,
      log => reads.run('search', backend, id => countLog(backend, log, literal, id)),
      (log, input) => record(log, { input }),
      (log, error) => record(log, { error }));
  }
  onMount(() => { void search(); });
  onDestroy(() => { alive = false; reads.dispose(); });
</script>

<strong title={literal}>{literal}</strong>
<div class="scroll">
  <table>
    <thead><tr><th>Log</th><th class="matches">Matches</th><th class="open" aria-label="Open results"></th></tr></thead>
    <tbody>
      {#each ordered as log (log.id)}
        <LogResultRow result={results.get(log.id)} let:input let:error>
          <td>{log.name}</td>
          <td class="matches">
            {#if error}
              <span role="alert" title={error}>Unavailable</span>
            {:else}
              {input?.expectedCount.toLocaleString() ?? '…'}
            {/if}
          </td>
          <td class="open">
            {#if input?.expectedCount}
              <PanelAction icon="open" label={`Open matches from ${log.name} in a new tab`}
                on:click={() => dispatch('submit', { projectId, logs: [input] })} />
            {/if}
          </td>
        </LogResultRow>
      {/each}
    </tbody>
  </table>
</div>
<div class="controls dialog-actions">
  <span role="status">
    {total.toLocaleString()} {total === 1 ? 'match' : 'matches'} in {hits} {hits === 1 ? 'log' : 'logs'}
    ({checked}/{targets.length} checked{#if unavailable}, {unavailable} unavailable{/if})
  </span>
  <button class="primary" disabled={!total || checked < targets.length} on:click={merge}>Unified timeline…</button>
</div>

<style>
  strong { white-space: pre-wrap; overflow-wrap: anywhere; max-height: 12vh; overflow: auto; user-select: text; font-family: var(--font-mono); }
  .matches { width: 1%; white-space: nowrap; text-align: right; font-variant-numeric: tabular-nums; }
  .open { width: 1%; padding: 2px 0; }
  .primary { margin-left: auto; }
</style>
