<script lang="ts">
  import type { EditorFormatCondition } from '../../stores/condition';
  import { useWorkspace } from '../../workspace/context';
  import { formats } from '../../patterns/patternCatalog';
  import { formatDefinitionKey } from '../../patterns/formats';
  import ColumnPicker from './ColumnPicker.svelte';
  export let node: EditorFormatCondition;
  export let columns: string[] = [];
  const { patchFormatCondition, columnLabels } = useWorkspace();
  $: snapshot = formatDefinitionKey(node.format);
  $: selected = $formats.find(entry => formatDefinitionKey(entry.definition) === snapshot)?.definition.id ?? '__saved';
  const choose = (id: string) => {
    const entry = $formats.find(entry => entry.definition.id === id);
    if (entry) patchFormatCondition(node.id, { format: entry.definition, equals: undefined });
  };
</script>

<div class="format-fields">
  <ColumnPicker compact {columns} labels={$columnLabels} selection={new Set(node.columns)}
    id={'format-columns-' + node.id} heading="Format columns"
    on:change={({ detail }) => patchFormatCondition(node.id, { columns: [...detail] })} />
  <select class="format-choice" value={selected} aria-label="Format" title={node.format.pattern} on:change={event => choose(event.currentTarget.value)}>
    {#if selected === '__saved'}<option value="__saved">{node.format.name} (saved)</option>{/if}
    {#each $formats as entry (entry.definition.id)}<option value={entry.definition.id}>{entry.definition.name}</option>{/each}
  </select>
  <label class="format-not"><input type="checkbox" checked={node.negated} on:change={event => patchFormatCondition(node.id, { negated: event.currentTarget.checked })} />Not</label>
  {#if node.equals !== undefined}
    <label class="format-equals">Value<input value={node.equals} aria-label="Exact extracted value" on:input={event => patchFormatCondition(node.id, { equals: event.currentTarget.value })} /></label>
  {/if}
  {#if !node.columns.length}<span class="format-error">No columns selected.</span>{/if}
</div>

<style>
  .format-fields { display: grid; grid-template-columns: minmax(95px, 1fr) minmax(85px, 1fr) auto; align-items: start; gap: 5px; min-width: 0; flex: 1; }
  select, .format-equals input { min-width: 0; width: 100%; min-height: 27px; padding: 4px 6px; border: 1px solid var(--border); border-radius: 4px; background: var(--surface); color: var(--fg); font-size: 11px; }
  .format-not { display: inline-flex; align-items: center; gap: 4px; padding-top: 5px; color: var(--muted); font-size: 10px; }
  .format-equals { grid-column: 1 / -1; display: grid; grid-template-columns: auto 1fr; align-items: center; gap: 5px; color: var(--muted); font-size: 10px; }
  .format-error { grid-column: 1 / -1; color: var(--danger); font-size: 10px; }
  select:focus-visible, input:focus-visible { outline: var(--focus-ring); outline-offset: 1px; }
</style>
