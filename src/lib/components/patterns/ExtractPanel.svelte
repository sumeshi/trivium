<script lang="ts">
  import { formatCount } from '../../utils/formatCount';
  import PanelAction from '../PanelAction.svelte';
  import ColumnPicker from '../filters/ColumnPicker.svelte';
  import { createEventDispatcher } from 'svelte';
  import { get } from 'svelte/store';
  import { useWorkspace } from '../../workspace/context';
  import { showToast } from '../../utils/toast';
  import { formats, formatCatalogError, formatCatalogWarnings, formatCatalogLoaded, formatCatalogLoading, ensureFormatsLoaded } from '../../patterns/patternCatalog';
  import type { FormatDefinition } from '../../patterns/formats';
  import type { ExtractIntent, ExtractPending } from '../../patterns/extractTypes';
  import { emptyFilters } from '../../filters/searchScope';
  import PatternLabel from './PatternLabel.svelte';
  const { backend, projectDetail, columnLabels, appliedFilters, resultStatus, totalFilteredRows,
    sortKey, sortDirection, resultToken, filterByFormat, annotationResultPending } = useWorkspace();
  export let pending: ExtractPending | null = null;
  export let error: string | null = null;
  export let selectedColumns: string[] | null = null;
  export let scope: 'all' | 'filtered' = 'filtered';
  const dispatch = createEventDispatcher<{ extract: ExtractIntent }>();
  let patternSearch = '';
  let columnMenuOpen = false;
  $: columns = $projectDetail?.columns ?? [];
  $: selection = new Set(selectedColumns ?? columns);
  $: selected = selectedColumns === null ? columns : columns.filter(column => selection.has(column));
  $: patterns = $formats.filter(entry => entry.definition.name.toLocaleLowerCase().includes(patternSearch.trim().toLocaleLowerCase()));
  $: if ($backend) void ensureFormatsLoaded($backend).catch(() => {});
  $: blocked = !selected.length ? 'No columns selected.'
    : scope === 'filtered' && $resultStatus !== 'ready' ? 'Current results are not ready.' : '';
  $: cannotRun = Boolean(pending || blocked);
  $: if (pending) columnMenuOpen = false;

  const filter = (format: FormatDefinition) => {
    if (pending || !selected.length) return;
    columnMenuOpen = false;
    if (!filterByFormat(selected, format)) showToast('Pattern filter already applied.');
  };
  const run = (format: FormatDefinition) => {
    const detail = get(projectDetail);
    if (!detail || cannotRun) return;
    if (scope === 'filtered' && annotationResultPending()) {
      showToast('Wait for annotation changes to finish before extracting current results.', 'error');
      return;
    }
    const filters = scope === 'all' ? emptyFilters() : get(appliedFilters);
    columnMenuOpen = false;
    dispatch('extract', structuredClone({
      sourceName: detail.project.meta.source_file_name || detail.project.meta.name,
      request: { projectId: detail.project.meta.id, columns: selected, format, scope,
        ...filters, ...(scope === 'filtered' ? {
          sortKey: get(sortKey), sortDirection: get(sortDirection), expectedResultToken: get(resultToken),
        } : {}) },
    }));
  };
</script>

<section class="extract-panel" aria-label="Extract values">
  <div class="extract-source">
    <label class="scope-setting" title="Rows to extract into a new tab">From
      <select aria-label="Extraction rows" bind:value={scope} disabled={Boolean(pending)}
        title={scope === 'filtered' ? `Current results${$resultStatus === 'ready' ? `: ${formatCount($totalFilteredRows, 'row')}` : ''}` : `All rows: ${($projectDetail?.project.meta.total_records ?? 0).toLocaleString()}`}>
        <option value="filtered">{$resultStatus === 'ready' ? 'Current results' : $resultStatus === 'pending' ? 'Current results…' : 'Unavailable'}</option>
        <option value="all">All rows</option>
      </select>
    </label>
    <ColumnPicker compact label="Columns" {columns} {selection} labels={$columnLabels} id="extraction-column-list"
      heading="Extraction columns" disabled={Boolean(pending)} bind:open={columnMenuOpen}
      on:change={({ detail }) => selectedColumns = detail.size === columns.length ? null : [...detail]} />
  </div>
  <input type="search" aria-label="Find an extraction pattern" placeholder="Find pattern" bind:value={patternSearch} />
  <ul class="pattern-list" aria-busy={$formatCatalogLoading}>
    {#each patterns as entry (entry.definition.id)}
      {@const descriptionId = 'extract-pattern-' + entry.definition.id}
      <li class="pattern-row">
        <PatternLabel {entry} showExample {descriptionId} />
        <PanelAction icon="filter" label={'Filter by ' + entry.definition.name} {descriptionId}
          title="Filter current results" disabled={!selected.length || Boolean(pending)} on:click={() => filter(entry.definition)} />
        <PanelAction icon="open" label={'Extract ' + entry.definition.name + ' in a new tab'} {descriptionId}
          title={blocked || 'Extract matching values in a new tab'} disabled={cannotRun} on:click={() => run(entry.definition)} />
      </li>
    {:else}
      {#if $formatCatalogLoading || (!$formatCatalogLoaded && !$formatCatalogError)}
        <li class="extract-help" role="status">Loading patterns…</li>
      {:else if !$formatCatalogError}
        <li class="extract-help">No matching patterns.</li>
      {/if}
    {/each}
  </ul>
  {#if error}<p class="extract-error" role="alert">{error}</p>{/if}
  {#if $formatCatalogError}
    <p class="extract-error" role="alert">{$formatCatalogError}</p>
    <button type="button" on:click={() => $backend && void ensureFormatsLoaded($backend, true).catch(() => {})}>Retry loading patterns</button>
  {/if}
  {#if $formatCatalogWarnings.length}
    <p class="extract-warning" role="status" title={$formatCatalogWarnings.join('\n')}>{$formatCatalogWarnings[0]}{#if $formatCatalogWarnings.length > 1} (+{$formatCatalogWarnings.length - 1} more){/if}</p>
  {/if}
</section>

<style>
  .extract-panel { display: flex; flex: 1; min-height: 0; flex-direction: column; gap: 9px; color: var(--fg); font-size: 11px; }
  .extract-panel > :not(.pattern-list) { flex-shrink: 0; }
  .extract-help { margin: 0; color: var(--muted); line-height: 1.5; }
  .extract-error { margin: 0; color: var(--danger); white-space: pre-wrap; overflow-wrap: anywhere; }
  .extract-warning { margin: 0; color: var(--warning); white-space: pre-wrap; overflow-wrap: anywhere; }
  .extract-source { display: flex; flex-wrap: wrap; align-items: center; gap: 6px 10px; min-width: 0; }
  .scope-setting { display: flex; align-items: center; gap: 7px; flex: 0 1 auto; min-width: 0; }
  .scope-setting select { width: 140px; min-width: 0; height: 29px; }
  button, input, select { min-height: 27px; border: 1px solid var(--border); border-radius: 4px; background: var(--surface); color: var(--fg); padding: 4px 7px; font: inherit; }
  button { cursor: pointer; }
  button:hover:not(:disabled) { background: var(--surface-weak); border-color: var(--accent-border); }
  button:disabled { cursor: default; opacity: .5; }
  input[type=search] { width: 100%; min-width: 0; }
  .extract-source :global(.column-picker) { flex: 1 1 152px; min-width: 0; }
  .pattern-list { flex: 1; min-height: 0; overflow: auto; overscroll-behavior: contain; }
  .pattern-row { display: flex; align-items: center; gap: 4px; padding: 5px 4px 5px 7px; border-bottom: 1px solid var(--border); }
  .pattern-row:hover { background: var(--surface-weak); }
  button:focus-visible, input:focus-visible, select:focus-visible { outline: var(--focus-ring); outline-offset: 1px; }
</style>
