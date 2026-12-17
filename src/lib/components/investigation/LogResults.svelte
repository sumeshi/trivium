<script lang="ts">
  import { createEventDispatcher, onDestroy, onMount } from 'svelte';
  import type { Backend, GetRowCellsResult } from '../../backend';
  import type { LoadProjectResponse } from '../../types';
  import { configureLog, logPage, type LogSource, type OpenLog, type RowTarget } from '../../analysis/logs';
  import { cellText } from '../../analysis/compare';
  import { formatTimelineNanos } from '../../analysis/timelineRange';
  import { fitsSearchLimit, normalizeSearchText } from '../../filters/searchScope';
  import { createPanelRequest } from '../../panelRequest';
  import { useWorkspace } from '../../workspace/context';

  export let backend: Backend;
  export let projectDetail: LoadProjectResponse;
  export let logs: OpenLog[];
  export let literal: string;
  export let timeline: boolean;
  export let readRow: (target: RowTarget) => Promise<GetRowCellsResult>;
  const dispatch = createEventDispatcher<{ jump: RowTarget }>();
  const reads = useWorkspace().createReadScope();
  let loading = false, error = '', within = false;
  const request = createPanelRequest((busy, message) => { loading = busy; error = message; });
  type Page = Awaited<ReturnType<typeof logPage>>;
  let sources: LogSource[] = [];
  let page: Page | null = null;
  let focusLog: LogSource | null = null;
  let counts: Page['cursors'] = [];
  let history: Page['cursors'][] = [];
  let detail: { target: RowTarget; cells: GetRowCellsResult; log: LogSource } | null = null;
  $: enabled = sources.filter(log => log.enabled);
  $: valid = enabled.length && (!timeline || enabled.every(log => log.time))
    && (timeline && !literal || normalizeSearchText(literal)) && fitsSearchLimit(literal);

  onMount(() => {
    void request.run(async current => {
      const result = [];
      for (const log of logs) {
        if (!current()) break;
        const data = log.id === projectDetail.project.meta.id ? projectDetail :
          await reads.run('schema', backend, id => backend.loadProject(log.id, id));
        result.push(configureLog(log, data));
      }
      return result;
    }, result => sources = result);
  });
  onDestroy(() => { request.dispose(); reads.dispose(); });

  function show(next: Page['cursors'][] = [[]], focus = focusLog) {
    void request.run(() => logPage(args => reads.run('logs', backend,
      requestId => backend.queryProjectRows({ ...args, requestId })),
      focus ? [focus] : enabled, literal, within, timeline, next[next.length - 1]),
    result => {
      if (!focus) counts = result.cursors;
      focusLog = focus;
      page = result;
      history = next;
    });
  }

  function inspect(log: LogSource, rowIndex: number) {
    const target = { projectId: log.id, rowIndex };
    void request.run(() => readRow(target), cells => detail = { log, target, cells });
  }
</script>

{#if detail}
  {@const { log, target, cells } = detail}
  <div class="controls">
    <button on:click={() => detail = null}>Back to results</button>
    <strong>{log.name} · Row {target.rowIndex + 1}</strong>
    <button class="primary" on:click={() => dispatch('jump', target)}>Go to source row</button>
  </div>
  <div class="scroll">
    <table><tbody>
      {#each log.columns as id}
        <tr><td>{log.labels.get(id)}</td><td class="value">{cellText(cells[id])}</td></tr>
      {/each}
    </tbody></table>
  </div>
{:else if page}
  {@const results = page}
  <div class="controls">
    <button disabled={loading} on:click={() => { page = null; focusLog = null; error = ''; }}>Edit query</button>
    {#if literal}<strong class="query" title={literal}>{literal}</strong>{/if}
    {#if within}Within current filters{/if}
    {#if timeline}Only rows with valid timestamps{/if}
  </div>
  <div class="controls counts">
    <button aria-pressed={!focusLog} disabled={loading} on:click={() => show([[]], null)}>All logs</button>
    {#each enabled as log, i}
      <button aria-pressed={focusLog === log} disabled={loading || !counts[i].total}
        on:click={() => show([[]], log)}>{log.name} · {counts[i].total?.toLocaleString()}</button>
    {/each}
  </div>
  {#key results}
    <div class="scroll">
      <table>
        <thead><tr>{#if timeline}<th>Timestamp (UTC)</th>{/if}<th>Source</th><th>Row</th><th>Event</th></tr></thead>
        <tbody>
          {#each results.events as event}
            {@const { log, row, time } = event}
            <tr>
              {#if time !== undefined}<td class="stamp">{formatTimelineNanos(time)}Z</td>{/if}
              <td>{log.name}</td>
              <td><button title="Go to source row" disabled={loading} on:click={() => dispatch('jump', { projectId: log.id, rowIndex: row.row_index })}>{row.row_index + 1}</button></td>
              <td><button class="event" disabled={loading} on:click={() => inspect(log, row.row_index)}>
                {#each log.fields as id}
                  {#if !timeline || id !== log.time}
                    <span><b>{log.labels.get(id)}</b>={cellText(row.cells[id])}{row.cells[id]?.truncated ? '…' : ''}</span>
                  {/if}
                {/each}
                <small>Details…</small>
              </button></td>
            </tr>
          {:else}
            <tr><td colspan={timeline ? 4 : 3}>No matching events.</td></tr>
          {/each}
        </tbody>
      </table>
    </div>
  {/key}
  <div class="controls">
    <button disabled={loading || history.length <= 1} on:click={() => show(history.slice(0, -1))}>Previous</button>
    Page {history.length}
    <button disabled={loading || !results.more} on:click={() => show([...history, results.cursors])}>Next</button>
  </div>
{:else if sources.length}
  <div class="controls">
    <textarea rows="1" aria-label="Literal text" placeholder={timeline ? 'Literal text (optional)' : 'Literal text'} bind:value={literal} disabled={loading}></textarea>
    <label><input type="checkbox" bind:checked={within} disabled={loading}/>Search within current filters</label>
    <label><input type="checkbox" bind:checked={timeline} disabled={loading}/>Unified timeline</label>
  </div>
  <div class="scroll">
    {#each sources as log}
      <section>
        <div class="controls">
          <label><input type="checkbox" bind:checked={log.enabled} disabled={loading}/><strong>{log.name}</strong></label>
          {#if timeline && log.enabled}
            <label>Time column
              <select bind:value={log.time} disabled={loading}>
                <option value="">Choose column…</option>
                {#each log.columns as id}<option value={id}>{log.labels.get(id)}</option>{/each}
              </select>
            </label>
          {/if}
        </div>
        {#if log.enabled}
          <details>
            <summary>Event fields ({log.fields.length})</summary>
            <div class="fields">
              {#each log.columns as id}
                <label><input type="checkbox" value={id} bind:group={log.fields} disabled={loading}/>{log.labels.get(id)}</label>
              {/each}
            </div>
          </details>
        {/if}
      </section>
    {/each}
  </div>
  {#if !fitsSearchLimit(literal)}<span role="alert">Search text exceeds 64 KiB.</span>{/if}
  <button class="primary" disabled={loading || !valid} on:click={() => show()}>{timeline ? 'Show timeline' : 'Search'}</button>
{:else if !loading && !error}
  Open a source log to begin.
{/if}
{#if loading}<span role="status">Loading…</span>{/if}
{#if error}<span role="alert">{error}</span>{/if}

<style>
  textarea { flex: 1; resize: vertical; min-width: 180px; }
  section { padding: 10px 0; border-bottom: 1px solid var(--border); }
  details { margin-top: 6px; }
  select { max-width: 36vw; }
  .counts { max-height: 16vh; overflow: auto; }
  .counts button[aria-pressed=true] { border-color: var(--accent); color: var(--accent); }
  .stamp, .query { white-space: nowrap; font-family: var(--font-mono); }
  .query { max-width: 42vw; overflow: hidden; text-overflow: ellipsis; }
  .event { display: flex; flex-wrap: wrap; gap: 4px 12px; width: 100%; padding: 2px; text-align: left; border: none; background: transparent; white-space: normal; }
  .event span { overflow-wrap: anywhere; min-width: 0; }
  .event b { color: var(--muted); }
  .event small { color: var(--accent); }
  .event:hover { background: var(--surface-weak); }
</style>
