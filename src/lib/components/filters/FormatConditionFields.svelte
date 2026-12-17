<script lang="ts">
  import type { EditorFormatCondition } from '../../stores/condition';
  import { useWorkspace } from '../../workspace/context';
  import { formats, formatCatalogError, ensureFormatsLoaded } from '../../patterns/patternCatalog';
  import { formatDefinitionKey } from '../../patterns/formats';
  import ColumnPicker from './ColumnPicker.svelte';
  export let node: EditorFormatCondition;
  export let columns: string[] = [];
  const { backend, patchFormatCondition, columnLabels } = useWorkspace();
  $: if ($backend) void ensureFormatsLoaded($backend).catch(() => {});
  $: snapshot = formatDefinitionKey(node.format);
  $: selected = $formats.find(entry => formatDefinitionKey(entry.definition) === snapshot)?.definition.id ?? '__saved';
  const choose = (id: string) => {
    const entry = $formats.find(entry => entry.definition.id === id);
    if (entry) patchFormatCondition(node.id, { format: entry.definition, equals: undefined });
  };
</script>

<div class="format-fields">
  <select class="format-choice" value={selected} aria-label="Format" title={node.format.pattern} on:change={event => choose(event.currentTarget.value)}>
    {#if selected === '__saved'}<option value="__saved">{node.format.name} (saved)</option>{/if}
    {#each $formats as entry (entry.definition.id)}<option value={entry.definition.id}>{entry.definition.name}</option>{/each}
  </select>
  <div class="format-options">
    <ColumnPicker compact label="Columns" {columns} labels={$columnLabels} selection={new Set(node.columns)}
      id={'format-columns-' + node.id} heading="Format columns"
      on:change={({ detail }) => patchFormatCondition(node.id, { columns: [...detail] })} />
    <label class="format-not"><input type="checkbox" checked={node.negated} on:change={event => patchFormatCondition(node.id, { negated: event.currentTarget.checked })} />Not</label>
  </div>
  {#if node.equals !== undefined}
    <label class="format-equals">Value<input value={node.equals} aria-label="Exact extracted value" on:input={event => patchFormatCondition(node.id, { equals: event.currentTarget.value })} /></label>
  {/if}
  {#if !node.columns.length}<span class="format-error">No columns selected.</span>{/if}
  {#if $formatCatalogError}<span class="format-error" role="alert">{$formatCatalogError}</span>{/if}
</div>

<style>
  .format-fields { display: flex; flex-wrap: wrap; align-items: center; gap: 4px; }
  .format-fields select { flex: 1 1 165px; min-width: 0; height: 29px; padding: 0 6px; font-size: 11px; }
  .format-options { display: flex; flex: 1 1 160px; align-items: center; gap: 6px; min-width: 0; }
  .format-options :global(.column-picker) { flex: 1; min-width: 0; }
  .format-not { display: inline-flex; align-items: center; gap: 4px; color: var(--muted); font-size: 10px; }
  .format-equals { flex-basis: 100%; display: grid; grid-template-columns: auto 1fr; align-items: center; gap: 5px; color: var(--muted); font-size: 10px; }
  .format-equals input { min-width: 0; width: 100%; min-height: 27px; padding: 4px 6px; border: 1px solid var(--border); border-radius: 4px; background: var(--surface); color: var(--fg); font-size: 11px; }
  .format-error { flex-basis: 100%; color: var(--danger); font-size: 10px; overflow-wrap: anywhere; }
  select:focus-visible, input:focus-visible { outline: var(--focus-ring); outline-offset: 1px; }
</style>
