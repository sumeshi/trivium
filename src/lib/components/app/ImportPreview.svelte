<script lang="ts">
  import { createEventDispatcher, onDestroy } from 'svelte';
  import type { Backend } from '../../backend';
  import type { ImportOptions } from '../../types';
  import { importFileName, isCsvSource, withImportColumns, type ImportColumns } from '../../imports/importOptions';
  import { createImportPreview } from '../../imports/importPreview';
  import { columnDisplayNames } from '../../columns/columnLabelFilter';
  import ColumnPicker from '../filters/ColumnPicker.svelte';

  export let backend: Backend;
  export let path: string | null = null;
  export let selectionRevision = 0;
  export let delimiter = '';
  export let options: ImportOptions;
  export let selection: ImportColumns | undefined = undefined;
  export let restoreAnnotations = false;
  export let disabled = false;
  const dispatch = createEventDispatcher<{ delimiter: string; columnsChange: { path: string; selection: ImportColumns } }>();
  const preview = createImportPreview(backend);
  const { state } = preview;
  let expanded = false;
  let choosing = false;
  let pickerOwner = '';
  $: sourceKey = selectionRevision + ':' + path;
  $: if (!expanded || disabled || pickerOwner !== sourceKey) choosing = false;
  $: if (!choosing) {
    preview.configure(expanded && !disabled && path
      ? { path, delimiter, importOptions: withImportColumns(options, selection), restoreAnnotations }
      : null, selectionRevision);
  }
  $: sources = $state.result?.columnSources ?? [];
  $: columns = sources.map((_, index) => String(index));
  $: names = columnDisplayNames(sources.map(source => isCsvSource(path ?? '') ? source : source.slice(1)));
  $: labels = new Map(columns.map((id, index) => [id, names[index]]));
  $: excluded = new Set(selection?.excluded.map(([index]) => String(index)));
  function chooseColumns(ids: Set<string>) {
    if (!path) return;
    dispatch('columnsChange', { path, selection: {
      total: sources.length,
      excluded: Array.from(ids, id => [Number(id), sources[Number(id)]]),
    } });
  }
  $: headings = columnDisplayNames($state.result?.columns ?? []);
  $: fileName = importFileName(path ?? '');
  $: suggestion = $state.result?.suggestedDelimiter;
  const delimiterNames: Record<string, string> = { ',': 'comma', '\t': 'tab', ';': 'semicolon', '|': 'pipe' };
  const delimiterName = (value: string) => delimiterNames[value] ?? value;
  const cellText = (value: string | null, missing: number[] | undefined, column: number) =>
    value ?? (missing?.includes(column) ? 'missing' : 'null');
  const applySuggestion = () => { if (suggestion !== null && suggestion !== undefined) dispatch('delimiter', suggestion); };
  onDestroy(() => preview.dispose());
</script>

<details class="import-preview" bind:open={expanded}>
  <summary aria-label="Preview import" aria-disabled={disabled || !path}
    on:click={(event) => { if (disabled || !path) event.preventDefault(); }}>Preview{#if !expanded && selection} ({selection.total - selection.excluded.length}/{selection.total} columns){/if}</summary>
  {#if expanded && path}
    <section aria-label="Import preview" aria-busy={$state.loading}>
      <div class="preview-heading">
        <span title={path}>{fileName}</span>
        {#if sources.length}
          <ColumnPicker compact inverted id="import-columns" label="Columns" heading="Columns to import"
            {columns} {labels} selection={excluded} bind:open={choosing} {disabled}
            on:open={() => pickerOwner = sourceKey}
            on:change={event => chooseColumns(event.detail)} />
        {/if}
        {#if $state.loading}<span role="status">Loading…</span>{/if}
      </div>
      {#if $state.error}
        <p class="preview-error" role="status">{$state.error}</p>
        {#if selection}<button type="button" class="delimiter-suggestion" on:click={() => chooseColumns(new Set())}>Reset columns</button>{/if}
      {/if}
      {#if $state.result}
        {#if suggestion !== null && suggestion !== undefined && suggestion !== (delimiter || ',')}
          <button type="button" class="delimiter-suggestion" disabled={disabled}
            on:click={applySuggestion}>
            Use {delimiterName(suggestion)} delimiter
          </button>
        {/if}
        {#if !choosing && selection && excluded.size === sources.length}
          <p class="preview-warning" role="status">No columns selected.</p>
        {:else}
          <!-- svelte-ignore a11y-no-noninteractive-tabindex -->
          <div class="preview-table" class:choosing tabindex="0" role="region" aria-label="Preview rows">
            <table>
              <thead><tr>{#each headings as column}<th>{column}</th>{/each}</tr></thead>
              <tbody>
                {#each $state.result.rows as row, rowIndex}
                  <tr>
                    {#each row as value, column}
                      <td class:placeholder={value === null}>{cellText(value, $state.result.missingColumns?.[rowIndex], column)}</td>
                    {/each}
                  </tr>
                {/each}
              </tbody>
            </table>
          </div>
        {/if}
        <div class="preview-caption">
          <span>{$state.result.encoding}{$state.result.bom ? ' (BOM)' : ''}</span>
          {#if $state.result.truncated}<span>Limited sample</span>{/if}
        </div>
        {#each $state.result.warnings as warning}<p class="preview-warning">{warning}</p>{/each}
      {/if}
    </section>
  {/if}
</details>

<style>
  section { margin-top: 7px; min-width: 0; }
  .preview-heading, .preview-caption { display: flex; align-items: center; justify-content: space-between; gap: 8px; color: var(--muted); font-size: 10px; }
  .preview-heading { margin-bottom: 5px; }
  .preview-heading > span:first-child { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .preview-table { max-height: 180px; overflow: auto; border: 1px solid var(--border); border-radius: 4px; }
  .preview-table.choosing { overflow: hidden; }
  table { border-collapse: collapse; width: max-content; min-width: 100%; text-align: left; }
  th, td { padding: 4px 6px; max-width: 240px; white-space: pre-wrap; overflow-wrap: anywhere; border-bottom: 1px solid var(--border); vertical-align: top; }
  th { position: sticky; top: 0; z-index: 1; background: var(--surface); color: var(--muted); font-size: 10px; font-weight: 500; }
  tr:last-child td { border-bottom: 0; }
  .placeholder { color: var(--muted); font-style: italic; }
  .preview-caption { margin-top: 4px; }
  .preview-error, .preview-warning { margin: 5px 0; font-size: 10px; line-height: 1.4; overflow-wrap: anywhere; }
  .preview-error { color: var(--critical); }
  .preview-warning { color: var(--muted); }
  .delimiter-suggestion { margin-bottom: 5px; border: 1px solid var(--border); border-radius: 4px; background: var(--surface); color: var(--fg); padding: 4px 7px; font-size: 10px; }
</style>
