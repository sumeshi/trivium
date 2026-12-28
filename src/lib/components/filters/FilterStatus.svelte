<script lang="ts">
  import { createEventDispatcher } from 'svelte';
  import { temporaryHint } from '../../analysis/logs';
  import { describeAppliedFilters } from '../../filters/appliedFilterSummary';
  import { isUnrestrictedFlagFilter } from '../../filters/flagFilters';
  import { useWorkspace } from '../../workspace/context';
  const { appliedFilters, inputConditionKey, qualifiedSearch, resultStatus, queryError, columnLabels,
    search, searchColumns, flagFilter, bookmarkedOnly, conditionTree, conditionPayload } = useWorkspace();
  const dispatch = createEventDispatcher<{ clear: void }>();
  export let height = 26;
  export let temporary = false;
  let expanded = false;
  $: displayed = $appliedFilters;
  // Keep the last equivalent rule order while a new edit is pending.
  $: if ($appliedFilters.condition && $inputConditionKey === appliedFilters.identity.condition) {
    displayed = { ...$appliedFilters, condition: $conditionPayload };
  }
  $: qualified = displayed.search === $qualifiedSearch;
  $: description = describeAppliedFilters(displayed, $columnLabels, qualified, 'preview');
  $: details = expanded && description.active ? describeAppliedFilters(displayed, $columnLabels, qualified).filters : [];
  $: canClear = description.active || $search !== '' || $searchColumns.length > 0 ||
    !isUnrestrictedFlagFilter($flagFilter) || $bookmarkedOnly || $conditionTree.children.length > 0 || ($conditionTree.snippets?.length ?? 0) > 0;
</script>

<footer class="applied-filter-status" bind:offsetHeight={height} class:has-filters={description.active} aria-label="Applied filters">
  <div class="filter-status-line">
    <span class="filter-status-state">{$resultStatus === 'pending' ? 'Applying…' : $queryError ? ($resultStatus === 'ready' ? 'Rows unavailable' : 'Query failed') : description.active ? 'Filtered' : 'All rows'}</span>
    {#if description.active}
      <button type="button" class="filter-summary" title={description.text}
        aria-label="Show applied filter details" aria-expanded={expanded} aria-controls="applied-filter-details"
        on:click={() => (expanded = !expanded)}>
        <span>{description.text.replace(/\r\n?|\n/g, ' ')}</span><span class="detail-toggle" aria-hidden="true">{expanded ? '▾' : '▸'}</span>
      </button>
    {:else}
      <span class="filter-summary-empty">No filters applied</span>
    {/if}
    {#if temporary}<span class="temporary-result" title={temporaryHint}>Temporary view (discarded on close)</span>{/if}
    <button type="button" class="clear-filters" aria-label="Clear all filters"
      title="Clear search, search columns, rules, flags and bookmark filters"
      disabled={!canClear} on:click={() => { expanded = false; dispatch('clear'); }}>Clear filters</button>
  </div>
  {#if details.length}
    <dl id="applied-filter-details">
      {#each details as filter}
        <dt>{filter.label}</dt><dd>{filter.value}</dd>
      {/each}
    </dl>
  {/if}
</footer>

<style>
  .applied-filter-status { flex: 0 0 auto; min-width: 0; border-top: 1px solid var(--border); color: var(--muted); font-size: 10.5px; }
  .filter-status-line { display: flex; align-items: center; gap: 8px; min-height: 25px; padding: 2px 3px; }
  .filter-status-state { flex: 0 0 auto; font-weight: 600; }
  .has-filters .filter-status-state { color: var(--accent); }
  .filter-summary { display: flex; align-items: center; gap: 5px; min-width: 0; flex: 1; border: 0; padding: 0; background: transparent; color: var(--fg); text-align: left; font-size: inherit; }
  .filter-summary > span:first-child { overflow: hidden; text-overflow: ellipsis; white-space: pre; }
  .detail-toggle { flex-shrink: 0; color: var(--muted); }
  .filter-summary-empty { flex: 1; }
  .temporary-result { flex: 0 1 auto; min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .clear-filters { flex-shrink: 0; padding: 2px 5px; border: 1px solid transparent; border-radius: 4px; background: transparent; color: var(--fg); font-size: inherit; }
  .clear-filters:hover:not(:disabled), .filter-summary:hover { color: var(--accent); }
  .clear-filters:disabled { opacity: .45; cursor: default; }
  button:focus-visible { outline: var(--focus-ring); outline-offset: 1px; }
  dl { display: grid; grid-template-columns: max-content minmax(0, 1fr); gap: 4px 10px; margin: 0; max-height: min(160px, 25vh); overflow: auto; padding: 5px 4px 8px; border-top: 1px solid var(--border); }
  dt { color: var(--muted); }
  dd { margin: 0; color: var(--fg); white-space: pre-wrap; overflow-wrap: anywhere; font-family: var(--font-mono); }
</style>
