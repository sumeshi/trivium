<script lang="ts">
  import { createEventDispatcher, onDestroy } from 'svelte';
  import { get } from 'svelte/store';
  import { initialDatetimeColumn } from '../../analysis/analysisColumns';
  import { createObservationLinks, type RowJump } from '../../analysis/observationLinks';
  import { formatDateTimeInColumn } from '../../columns/columnDisplay';
  import { createPanelRequest } from '../../panelRequest';
  import { exactMatch } from '../../filters/conditionFilters';
  import type { AnalysisQuery } from '../../backend';
  import type { CellKind, ConditionNode, GroupTreeNode } from '../../types';
  import { useWorkspace } from '../../workspace/context';
  import TimeColumnSelect from '../analysis/TimeColumnSelect.svelte';

  export let projectId: string;
  export let resultKey: string;
  export let column: string;
  export let value: string;
  export let kind: CellKind | undefined = undefined;

  const { backend, projectDetail, analysisQuery, requestAnnotationRefresh, columnFormats, createReadScope } = useWorkspace();
  const reads = createReadScope();
  const links = createObservationLinks();
  const dispatch = createEventDispatcher<{ select: RowJump }>();
  let timeColumn: string | null = null;
  let result: GroupTreeNode | undefined;
  let loading = false;
  let error = '';
  const requests = createPanelRequest((busy, message) => {
    loading = busy;
    error = message;
  }, requestAnnotationRefresh);
  onDestroy(() => { links.invalidate(); requests.dispose(); reads.dispose(); });

  function lookup(query: AnalysisQuery, time: string | null, projectId: string, column: string, match: ConditionNode) {
    links.invalidate();
    requests.invalidate();
    reads.cancelAll();
    result = undefined;
    loading = false;
    error = '';
    const api = get(backend);
    if (!api || !time) return;
    void requests.run(
      () => reads.run('observations', api, requestId => api.groupTree({
        ...query, projectId, requestId, groupColumns: [column], timeColumn: time, exactMatch: match,
      })),
      tree => { result = tree.nodes[0]; },
    );
  }

  $: if ($projectDetail) timeColumn = initialDatetimeColumn($projectDetail.columns, $projectDetail.column_kinds, timeColumn);
  $: if (resultKey) lookup($analysisQuery, timeColumn, projectId, column, exactMatch(column, value, kind));
</script>

<div class="time-source">
  <TimeColumnSelect bind:column={timeColumn} label="Observation time column" caption="Time column" />
</div>
{#if timeColumn}
  <div class="bounds" role="status">
    {#if loading}
      Looking up timestamps…
    {:else if error}
      {error}
    {:else if result?.first && result.last}
      {#each [result.first, result.last] as event, index}
        <div class="bound">
          <span>{index ? 'Last seen' : 'First seen'}</span>
          <span class="occurrence">
            <time datetime={event.timestamp}>{formatDateTimeInColumn(event.timestamp, $columnFormats[timeColumn])}</time>
            <a class="row-link" href="#row-detail-title" title="Open row details"
              on:click|preventDefault={() => dispatch('select', links.to(event.rowIndex))}>#{event.rowIndex + 1}</a>
          </span>
        </div>
      {/each}
    {:else}
      No matching rows with a valid timestamp.
    {/if}
  </div>
{/if}

<style>
  .bounds, .time-source :global(label) { color: var(--muted); font-size: 11.5px; line-height: 20px; }
  .bounds { padding: 2px 8px; }
  .bound, .time-source :global(label) {
    display: grid; grid-template-columns: var(--field-label) minmax(0, 1fr); gap: 0; align-items: baseline;
  }
  .bound { margin-inline: -8px; }
  .bound > span, .time-source :global(label span) { padding: 1px 8px; }
  .time-source :global(label) { grid-template-columns: var(--field-label) minmax(0, 241px); }
  .time-source :global(label)::after {
    content: ''; grid-area: 1 / 2; align-self: center; pointer-events: none;
    justify-self: end; margin-right: 18px; width: 6px; height: 6px; margin-top: -3px;
    border: solid currentColor; border-width: 0 1.5px 1.5px 0; transform: rotate(45deg);
  }
  .time-source :global(select) {
    grid-area: 1 / 2; appearance: none;
    width: min(225px, calc(100% - 16px)); height: 25px; margin-inline: 8px; padding: 0 24px 0 6px;
    color: var(--fg); background: var(--surface); border: 1px solid var(--border); border-radius: 4px;
  }
  .occurrence { display: flex; flex-wrap: wrap; gap: 0 10px; color: var(--fg); font-family: var(--font-mono); overflow-wrap: anywhere; }
  @media (max-width: 410px) {
    .bound { display: block; }
    .bound > span:first-child { display: block; padding-bottom: 0; }
  }
</style>
