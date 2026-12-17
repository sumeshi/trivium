<script lang="ts">
  import { createEventDispatcher, onDestroy, onMount } from 'svelte';
  import type { Backend } from '../../backend';
  import type { LoadProjectResponse } from '../../types';
  import type { LogInput, OpenLogsPayload } from '../../generated/engine';
  import { configureLog, countLog, type LogSource, type OpenLog } from '../../analysis/logs';
  import { createPanelRequest } from '../../panelRequest';
  import { useWorkspace } from '../../workspace/context';

  export let backend: Backend;
  export let projectDetail: LoadProjectResponse;
  export let logs: OpenLog[];
  export let literal = '';
  export let columnId: string | undefined;
  const dispatch = createEventDispatcher<{ submit: OpenLogsPayload }>();
  const reads = useWorkspace().createReadScope();
  let loading = false, error = '', within = !literal;
  const request = createPanelRequest((busy, message) => { loading = busy; error = message; });
  let sources: LogSource[] = [];
  let preview = new Map<string, LogInput>();
  let timer: ReturnType<typeof setTimeout>;
  let editing = '';
  $: total = [...preview.values()].reduce((n, item) => n + item.expectedCount, 0);

  onMount(() => {
    void request.run(async current => {
      const result = [];
      for (const log of logs) {
        if (!current()) break;
        const active = log.id === projectDetail.project.meta.id;
        const data = active ? projectDetail : await reads.run('schema', backend, id => backend.loadProject(log.id, id));
        result.push(configureLog(log, data, active ? columnId : undefined));
      }
      return result;
    }, result => sources = result);
  });
  onDestroy(() => { clearTimeout(timer); request.dispose(); reads.dispose(); });

  $: scope = JSON.stringify([literal, within, sources.map(s => [s.enabled, s.time])]);
  $: if (scope && sources.length) schedule(scope);

  let previous = '';
  function schedule(key: string) {
    if (previous === key) return;
    previous = key;
    clearTimeout(timer);
    reads.cancelAll();
    request.invalidate();
    preview = new Map();
    error = '';
    loading = false;
    const selected = sources.filter(s => s.enabled && s.time);
    if (!selected.length) return;
    loading = true;
    timer = setTimeout(() => {
      void request.run(async current => {
        const counts = new Map<string, LogInput>();
        for (const log of selected) {
          if (!current()) break;
          counts.set(log.id, await reads.run('count', backend,
            requestId => countLog(backend, log, literal, requestId, within, log.time)));
        }
        return counts;
      }, counts => preview = counts);
    }, 200);
  }

  function submit() {
    const inputs = sources.flatMap(log => {
      const input = preview.get(log.id);
      return input?.expectedCount ? [{ ...input, fields: log.fields.filter(id => id !== log.time) }] : [];
    });
    if (!loading && inputs.length) dispatch('submit', { projectId: projectDetail.project.meta.id, logs: inputs });
  }
</script>

{#if sources.length}
  <div class="controls">
    {#if literal}<strong class="literal" title={literal}>{literal}</strong>{/if}
    <label><input type="checkbox" bind:checked={within}/>Use current tab filters</label>
  </div>
  <div class="scroll">
    <table>
      <thead><tr><th>Log</th><th>Time column</th><th>Events</th><th>Fields</th></tr></thead>
      <tbody>
        {#each sources as log}
          <tr>
            <td><label title={log.name}><input type="checkbox" disabled={!log.time} bind:checked={log.enabled}/><span>{log.name}</span></label></td>
            <td><select aria-label={`Time column for ${log.name}`} bind:value={log.time} on:change={event => log.enabled = !!event.currentTarget.value}>
              <option value="">Choose column…</option>
              {#each log.columns as id}<option value={id}>{log.labels.get(id)}</option>{/each}
            </select></td>
            <td class="count">{preview.get(log.id)?.expectedCount.toLocaleString() ?? '—'}</td>
            <td><button class="ghost compact-action" aria-expanded={editing === log.id} aria-label={`Event fields for ${log.name}`}
              on:click={() => editing = editing === log.id ? '' : log.id}>{log.fields.filter(id => id !== log.time).length} {editing === log.id ? '▴' : '▾'}</button></td>
          </tr>
          {#if editing === log.id}
            <tr><td colspan="4"><div class="fields">
              {#each log.columns as id}
                {#if id !== log.time}
                  <label><input type="checkbox" value={id} bind:group={log.fields}/>{log.labels.get(id)}</label>
                {/if}
              {/each}
            </div></td></tr>
          {/if}
        {/each}
      </tbody>
    </table>
  </div>
  <div class="controls">
    <span role="status">{loading ? 'Counting…' : `${total.toLocaleString()} events with timestamps`}</span>
    <button class="primary" disabled={loading || !total} on:click={submit}>Open in new tab</button>
  </div>
{:else if !error}
  {loading ? 'Loading logs…' : 'Open a source log to begin.'}
{/if}
{#if error}<span role="alert">{error}</span>{/if}

<style>
  .literal { max-width: 50%; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  table { table-layout: fixed; }
  th:nth-child(3), .count { width: 78px; text-align: right; font-variant-numeric: tabular-nums; }
  th:last-child { width: 65px; }
  td { vertical-align: middle; }
  td label, select { max-width: 100%; }
  select { width: 100%; }
  label span { overflow: hidden; white-space: nowrap; text-overflow: ellipsis; }
  .primary { margin-left: auto; }
</style>
