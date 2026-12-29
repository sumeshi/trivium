<script lang="ts">
  import { createEventDispatcher, onDestroy, tick } from 'svelte';
  import type { ImportOptions } from '../../types';
  import { columnLayout, delimiterLabel, importColumnCount, importFileName, isCsvSource, recheckedSelection, withImportColumns, type ImportColumns } from '../../imports/importOptions';
  import type { ColumnMatch, createImportPreview } from '../../imports/importPreview';
  import { formatCount } from '../../utils/formatCount';
  import { focusIfLost } from '../../utils/keyboard';
  import { columnPickerLabels } from '../../columns/columnLabelFilter';
  import { displayName, displayString, escapeControls, jsonLiteralKind, quoteValue } from '../../ipcValues';
  import ColumnPicker from '../filters/ColumnPicker.svelte';

  export let preview: ReturnType<typeof createImportPreview>;
  export let path: string | null = null;
  export let selectionRevision = 0;
  export let delimiter = '';
  export let options: ImportOptions;
  export let selection: ImportColumns | undefined = undefined;
  export let hasColumnChoices = false;
  export let restoreAnnotations = false;
  export let disabled = false;
  const dispatch = createEventDispatcher<{ applyColumns: void; delimiter: string; columnsChange: { paths: string[]; selection: ImportColumns } }>();
  const { state, match } = preview;
  $: matching = $match?.checking;
  let expanded = false;
  let choosing = false;
  let pickerOwner = '';
  let summary: HTMLElement;
  let sample: HTMLElement;
  $: sourceKey = selectionRevision + ':' + path;
  $: if (!expanded || disabled || pickerOwner !== sourceKey) choosing = false;
  $: if (!choosing && !matching) {
    preview.configure(expanded && !disabled && path
      ? { path, delimiter, importOptions: withImportColumns(options, selection), restoreAnnotations }
      : null, selectionRevision);
  }
  $: if ($state.loading && sample?.contains(document.activeElement)) {
    void tick().then(() => {
      if (expanded && !disabled && summary?.isConnected) focusIfLost(summary);
    });
  }
  $: layout = $state.result ? columnLayout($state.result) : { columnSchema: '', sources: [] };
  $: sources = layout.sources;
  $: checked = selection && $state.result && recheckedSelection(selection, layout);
  $: mismatch = selection && $state.result && !checked;
  $: if (path && !choosing && !matching && selection && $state.result) {
    if (mismatch && !selection.check) {
      dispatch('columnsChange', { paths: [path], selection: { ...selection, check: 'schema' } });
    } else if (checked && selection.check) {
      dispatch('columnsChange', { paths: [path], selection: checked });
    }
  }
  $: columns = sources.map((_, index) => String(index));
  $: sourceNames = isCsvSource(path ?? '') ? sources : sources.map(source => source.slice(1));
  $: labels = columnPickerLabels(columns.map((id, index) => ({
    id, label: $state.result?.columnLabels?.[index] ?? sourceNames[index],
  })));
  $: excluded = new Set(selection?.excluded.map(([index]) => String(index)));
  function chooseColumns(ids: Set<string>) {
    if (!path) return;
    dispatch('columnsChange', { paths: [path], selection: {
      ...layout,
      excluded: Array.from(ids, id => [Number(id), sources[Number(id)]]),
    } });
  }
  function matchMessage({ path: source, applied, changed, failed }: ColumnMatch, visible: string | null) {
    let message = applied ? 'Applied to ' + formatCount(applied, 'other file') + '.' : 'No other matches.';
    if (changed.length) {
      const skipped = changed.length === 1 ? importFileName(changed[0]) : formatCount(changed.length, 'file');
      message += ' Skipped ' + skipped + '. Preview changed files again.';
    }
    if (failed) message += ' Could not check ' + formatCount(failed, 'file') + '.';
    return visible === source ? message : importFileName(source) + ': ' + message;
  }
  let headings: string[] = [];
  $: if (!choosing) {
    const shown = $state.result?.columns ?? [];
    headings = columns.filter(id => !excluded.has(id)).slice(0, shown.length).map((id, position) => {
      const index = Number(id);
      const heading = shown[position];
      return sourceNames[index].length > heading.length ? `${displayName(heading)} (column ${index + 1})` : labels.get(id)!;
    });
  }
  $: fileName = importFileName(path ?? '');
  $: suggestion = $state.result?.suggestedDelimiter;
  $: columnCountLabel = selection ? importColumnCount(selection) : null;
  $: previewLabel = columnCountLabel ? `Preview import (${columnCountLabel})` : 'Preview import';
  const cellText = (value: string | null, column: number, missing?: number[], quoted?: number[]) => {
    if (value === null) return missing?.includes(column) ? 'missing' : 'null';
    if (quoted?.includes(column)) return quoteValue(value);
    if (path && !isCsvSource(path) && jsonLiteralKind(value)) return escapeControls(value);
    return displayString(value, 'missing');
  };
  const applySuggestion = () => { if (suggestion !== null && suggestion !== undefined) dispatch('delimiter', suggestion); };
  onDestroy(() => preview.configure(null));
</script>

<details class="import-preview" bind:open={expanded}>
  <summary bind:this={summary} aria-label={previewLabel} aria-disabled={disabled || !path}
    on:click={(event) => { if (disabled || !path) event.preventDefault(); }}>Preview{#if !expanded && columnCountLabel}{` (${columnCountLabel})`}{/if}</summary>
  {#if expanded && path}
    <section bind:this={sample} aria-label="Import preview" aria-busy={$state.loading || matching}>
      <div class="preview-heading">
        <span title={displayName(path)}>{fileName}</span>
        {#if sources.length && !mismatch}
          <ColumnPicker compact inverted id="import-columns" label="Columns" heading="Columns to import"
            {columns} {labels} selection={excluded} bind:open={choosing} disabled={disabled || matching}
            on:open={() => pickerOwner = sourceKey}
            on:change={event => chooseColumns(event.detail)} />
        {/if}
        {#if $state.loading}<span role="status">Loading…</span>{/if}
      </div>
      {#if $state.error || mismatch}
        <p class="preview-error" role="status">{$state.error || 'Columns changed. Review the import settings or reset the column selection.'}</p>
        {#if selection}<button type="button" class="delimiter-suggestion" disabled={disabled || matching} on:click={() => chooseColumns(new Set())}>Reset columns</button>{/if}
      {/if}
      {#if $state.result && !mismatch}
        {#if suggestion !== null && suggestion !== undefined && suggestion !== (delimiter || ',')}
          <button type="button" class="delimiter-suggestion" disabled={disabled || matching}
            on:click={applySuggestion}>
            Use {delimiterLabel(suggestion)} delimiter
          </button>
        {/if}
        {#if !choosing && selection && excluded.size === sources.length}
          <p class="preview-warning" role="status">No columns selected.</p>
        {:else if !$state.result.rows.length && !$state.result.columns.length}
          <p class="preview-warning" role="status">No readable rows in sample.</p>
        {:else}
          <!-- svelte-ignore a11y-no-noninteractive-tabindex -->
          <div class="preview-table" class:choosing tabindex="0" role="region" aria-label="Preview rows">
            <table>
              <thead><tr>{#each headings as column}<th>{column}</th>{/each}</tr></thead>
              <tbody>
                {#each $state.result.rows as row, rowIndex}
                  <tr>
                    {#each row as value, column}
                      <td class:placeholder={value === null}>{cellText(value, column, $state.result.missingColumns?.[rowIndex], $state.result.quotedColumns?.[rowIndex])}</td>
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
        {#if hasColumnChoices && excluded.size < sources.length && !choosing}
          <button type="button" class="apply-columns" {disabled} aria-disabled={matching || undefined}
            on:click={() => { if (!matching) dispatch('applyColumns'); }}>
            {matching ? 'Checking files…' : 'Apply to matching files'}
          </button>
        {/if}
        {#each $state.result.warnings as warning}<p class="preview-warning">{warning}</p>{/each}
      {/if}
    </section>
  {/if}
</details>
{#if $match?.checking}
  {#if !expanded || !$state.result}<p class="preview-warning" role="status">Checking files…</p>{/if}
{:else if $match && !choosing}
  <p class="preview-warning" role="status" title={$match.changed.map(displayName).join('\n') || undefined}>{matchMessage($match, path)}</p>
{/if}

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
  .preview-error { color: var(--danger); }
  .preview-warning { color: var(--muted); }
  .delimiter-suggestion, .apply-columns { border: 1px solid var(--border); border-radius: 4px; background: var(--surface); color: var(--fg); padding: 4px 7px; font-size: 10px; }
  .delimiter-suggestion { margin-bottom: 5px; }
  .apply-columns { width: 100%; margin-top: 6px; font-size: 11px; }
  button:hover:not(:disabled, [aria-disabled="true"]) { border-color: var(--accent-border); }
</style>
