<script lang="ts">
  import { createEventDispatcher, onDestroy, onMount } from 'svelte';
  import { get } from 'svelte/store';
  import LogResultRow from './LogResultRow.svelte';
  import SearchLiteral from './SearchLiteral.svelte';
  import type { Backend } from '../../backend';
  import type { LoadProjectResponse } from '../../types';
  import type { LogInput, LogLiteral, OpenLogsPayload } from '../../generated/engine';
  import { configureLog, countLog, eventColumns, logResults, scanLogs, type LogSource, type OpenLog } from '../../analysis/logs';
  import { describeAppliedFilters } from '../../filters/appliedFilterSummary';
  import { createLatestRequest } from '../../utils/latestRequest';
  import Icon from '../Icon.svelte';
  import TemporaryIcon from '../TemporaryIcon.svelte';
  import TimeColumnOptions from '../analysis/TimeColumnOptions.svelte';
  import ColumnPicker from '../filters/ColumnPicker.svelte';
  import { useWorkspace } from '../../workspace/context';

  export let backend: Backend;
  export let projectDetail: LoadProjectResponse;
  export let logs: OpenLog[];
  export let literal: LogLiteral = '';
  const dispatch = createEventDispatcher<{ submit: OpenLogsPayload }>();
  const reads = useWorkspace().createReadScope();
  const request = createLatestRequest();
  let loading = true, within = true;
  let sources: LogSource[] = [];
  let choosingTime = '';
  let unavailable: { name: string; error: string }[] = [];
  let preview = logResults([]);
  let countFailed = false;
  let timer: ReturnType<typeof setTimeout>;
  $: total = loading ? 0 : [...preview.values()].reduce((n, row) => n + (get(row).input?.expectedCount ?? 0), 0);

  async function loadSources() {
    const ticket = request.next();
    const current = () => request.isCurrent(ticket);
    const result: LogSource[] = [];
    const failed: typeof unavailable = [];
    await scanLogs(logs, current, async log => {
      const active = log.id === projectDetail.project.meta.id;
      const kinds = active ? projectDetail.column_kinds : await reads.run('schema', backend, id => backend.loadColumnKinds(log.id, id));
      return configureLog(backend, log, kinds);
    }, (_, source) => result.push(source), (log, error) => failed.push({ name: log.name, error }));
    if (!current()) return;
    sources = result;
    unavailable = failed;
    loading = false;
  }
  onMount(() => { void loadSources(); });
  onDestroy(() => { clearTimeout(timer); request.dispose(); reads.dispose(); });

  function useTabFilters(log: LogSource, checked: boolean) {
    return checked && log.filterSummary.active;
  }

  let lastWithin = within;
  let counting: { id: string; time: string; result: Promise<LogInput> } | undefined;
  $: scope = sources.length ? JSON.stringify(sources.map(s => s.enabled ? [s.time, useTabFilters(s, within)] : null)) : '';
  $: if (scope) schedule();

  function count(log: LogSource) {
    if (counting?.id === log.id) return counting.result;
    const filters = useTabFilters(log, within) ? log.filters : undefined;
    const result = reads.run('count', backend, id => countLog(backend, log, literal, id, filters, log.time));
    counting = { id: log.id, time: log.time, result };
    return result;
  }

  function schedule() {
    clearTimeout(timer);
    const ticket = request.next();
    const current = () => request.isCurrent(ticket);
    const selected = sources.filter(s => s.enabled && s.time);
    const previous = preview;
    preview = logResults(selected);
    countFailed = false;
    const pending: LogSource[] = [];
    let reuseCount = false;
    for (const log of selected) {
      const cached = previous.get(log.id);
      const input = cached && get(cached).input;
      const sameFilters = useTabFilters(log, lastWithin) === useTabFilters(log, within);
      if (sameFilters && input?.time === log.time) {
        preview.get(log.id)!.set({ input });
      } else if (sameFilters && counting?.id === log.id && counting.time === log.time) {
        // Finish the unchanged scan before starting any newly selected logs.
        reuseCount = true;
        pending.unshift(log);
      } else pending.push(log);
    }
    if (counting && !reuseCount) {
      reads.cancel('count');
      counting = undefined;
    }
    lastWithin = within;
    loading = pending.length > 0;
    if (!loading) return;
    timer = setTimeout(async () => {
      await scanLogs(pending, current, count,
        (log, input) => preview.get(log.id)!.set({ input }),
        (log, error) => { preview.get(log.id)!.set({ error }); countFailed = true; });
      if (current()) { counting = undefined; loading = false; }
    }, previous.size ? 200 : 0);
  }

  function submit() {
    if (loading || countFailed || !total) return;
    const inputs = sources.flatMap(log => {
      const row = preview.get(log.id);
      const input = row && get(row).input;
      if (!input) return [];
      const fields = input.expectedCount ? eventColumns(log).filter(id => !log.hidden.has(id)) : [];
      return [{ ...input, fields }];
    });
    dispatch('submit', { projectId: projectDetail.project.meta.id, logs: inputs });
  }
</script>

{#if sources.length || unavailable.length}
  <div class="controls">
    {#if literal}<SearchLiteral {literal} compact />{/if}
    <label><input type="checkbox" bind:checked={within}/>Apply each tab's filters</label>
  </div>
  <div class="scroll">
    <table class:search={!!literal}>
      <thead><tr>
        <th>Log</th><th>Time column</th>
        {#if literal}<th class="count" title="Search matches in the entire log">Matches</th>{/if}
        <th class="count" title="Timestamped events to include in the timeline">Events</th>
        <th>Event fields</th>
      </tr></thead>
      <tbody>
        {#each sources as log (log.id)}
          <LogResultRow result={preview.get(log.id)} errorLabel={log.name} columns={literal ? 5 : 4} let:input>
            <td>
              <label title={log.temporary ? `${log.name} (temporary view)` : log.name}>
                <input type="checkbox" disabled={!log.time} bind:checked={log.enabled} />
                {#if log.temporary}<TemporaryIcon />{/if}
                <span>{log.name}</span>
                {#if within && log.enabled && log.filterSummary.active}
                  {@const summary = input?.qualifiedSearch ? describeAppliedFilters(log.filters, log.labels, true) : log.filterSummary}
                  <span class="applied" role="img" title={summary.text} aria-label={summary.text}>
                    <Icon name="filter" size={13} />
                  </span>
                {/if}
              </label>
            </td>
            <td>
              <select aria-label={`Time column for ${log.name}`} value={log.time} title={log.labels.get(log.time)}
                on:pointerdown={() => choosingTime = log.id} on:focus={() => choosingTime = log.id}
                on:change={event => {
                  const next = event.currentTarget.value;
                  if (!next || !log.time) log.enabled = !!next;
                  log.time = next;
                }}>
                <TimeColumnOptions choices={log.times} labels={log.labels}
                  showOther={choosingTime === log.id || (!!log.time && !log.times.inferred.includes(log.time))} />
              </select>
            </td>
            {#if literal}<td class="count">{log.matchCount?.toLocaleString() ?? '—'}</td>{/if}
            <td class="count events">{input?.expectedCount.toLocaleString() ?? '—'}</td>
            <td>
              {#if log.time}
                <ColumnPicker compact id={`event-columns-${log.id}`} heading={log.name}
                  title={'Event fields for ' + log.name} closeLabel="Close event fields"
                  columns={eventColumns(log)} labels={log.labels} selection={log.hidden} inverted
                  on:change={event => log.hidden = event.detail} />
              {/if}
            </td>
          </LogResultRow>
        {/each}
        {#each unavailable as item}
          <tr><td>{item.name}</td><td colspan={literal ? 4 : 3}><span role="alert" title={item.error}>Unavailable</span></td></tr>
        {/each}
      </tbody>
    </table>
  </div>
  <div class="controls dialog-actions">
    <span role="status">
      {#if loading}Counting…
      {:else if total === 1}1 event with a timestamp
      {:else}{total.toLocaleString()} events with timestamps{/if}
    </span>
    <button class="primary" disabled={loading || countFailed || !total} on:click={submit}>Open in new tab</button>
  </div>
{:else}
  {loading ? 'Loading logs…' : 'No source logs open.'}
{/if}

<style>
  table { table-layout: fixed; min-width: 440px; }
  table.search { min-width: 520px; }
  .count { width: 78px; text-align: right; font-variant-numeric: tabular-nums; }
  th:last-child { width: 126px; }
  td label, select { max-width: 100%; }
  select { width: 100%; height: 28px; border: 1px solid var(--border); border-radius: 5px; background: var(--surface); color: var(--fg); padding: 0 5px; }
  label span { overflow: hidden; white-space: nowrap; text-overflow: ellipsis; }
  .applied { display: inline-flex; flex: none; color: var(--accent); }
  .primary { margin-left: auto; }
</style>
