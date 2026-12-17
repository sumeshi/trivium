<script lang="ts">
  import { formatCount } from '../../utils/formatCount';
  import { createEventDispatcher, onDestroy, onMount } from 'svelte';
  import type { GetRowCellsResult } from '../../backend';
  import type { LoadProjectResponse } from '../../types';
  import type { RowTarget } from '../../analysis/logs';
  import { groupRows, difference, differs, type ComparedRow } from '../../analysis/compare';
  import { columnPickerLabels } from '../../columns/columnLabelFilter';
  import { createPanelRequest } from '../../panelRequest';

  export let projectDetail: LoadProjectResponse;
  export let selected: number[];
  export let readRow: (target: RowTarget) => Promise<GetRowCellsResult>;
  const dispatch = createEventDispatcher<{ jump: RowTarget }>();
  const { columns, columns_meta, project } = projectDetail;
  const labels = columnPickerLabels(columns, new Map(columns_meta.map(c => [c.id, c.label])));
  const projectId = project.meta.id;
  const pageSize = 8;
  let rows: ComparedRow[] = [];
  let ignored: string[] = [];
  let onlyChanges = true, loading = false, error = '';
  let loaded = 0, baseline = 0, offset = 0;
  const request = createPanelRequest((busy, message) => { loading = busy; error = message; });
  onMount(() => {
    void request.run(async current => {
      const result = [];
      let size = 0;
      for (const index of selected) {
        if (!current()) break;
        const cells = await readRow({ projectId, rowIndex: index });
        for (const cell of Object.values(cells)) size += 64 + (cell.text?.length ?? 0);
        if (size > 16 * 1024 * 1024) throw new Error('Selection too large to compare. Select fewer rows.');
        result.push({ index, cells });
        loaded = result.length;
      }
      return result;
    }, result => rows = result);
  });
  onDestroy(request.dispose);

  $: fields = columns.filter(id => !ignored.includes(id));
  $: patterns = groupRows(rows, fields);
  $: if (patterns.length) { baseline = 0; offset = 0; }
  $: base = patterns[baseline];
  $: others = patterns.filter(pattern => pattern !== base);
  $: shown = onlyChanges ? fields.filter(id => others.some(p => differs(base.cells[id], p.cells[id]))) : fields;
</script>

{#if loading}
  <span role="status">Reading rows… {loaded} / {selected.length}</span>
{:else if error}
  <span role="alert">{error}</span>
{:else if base}
  <div class="controls">
    <strong>{formatCount(rows.length, 'row')}, {formatCount(patterns.length, 'pattern')}</strong>
    <label>Baseline
      <select bind:value={baseline} on:change={() => offset = 0}>
        {#each patterns as pattern, i}
          <option value={i}>Row {pattern.indices[0] + 1} ({pattern.indices.length})</option>
        {/each}
      </select>
    </label>
    <label><input type="checkbox" bind:checked={onlyChanges}/>Differences only</label>
    {#if others.length > pageSize}
      <button disabled={!offset} on:click={() => offset -= pageSize}>Previous</button>
      <button disabled={offset + pageSize >= others.length} on:click={() => offset += pageSize}>Next</button>
    {/if}
  </div>
  <details>
    <summary>Ignore fields ({ignored.length})</summary>
    <div class="fields">
      {#each columns as id}
        <label><input type="checkbox" value={id} bind:group={ignored}/>{labels.get(id)}</label>
      {/each}
    </div>
  </details>
  {@const visible = [base, ...others.slice(offset, offset + pageSize)]}
  <div class="scroll">
    <table>
      <thead><tr><th>Field</th>
        {#each visible as pattern}
          <th>
            {pattern === base ? 'Baseline' : 'Pattern'} ({formatCount(pattern.indices.length, 'row')})
            <div class="indices">
              {#each pattern.indices as index}
                <button on:click={() => dispatch('jump', { projectId, rowIndex: index })}>#{index + 1}</button>
              {/each}
            </div>
          </th>
        {/each}
      </tr></thead>
      <tbody>
        {#each shown as id}
          <tr><td>{labels.get(id)}</td>
            {#each visible as pattern}
              {@const cell = pattern.cells[id]}
              {@const diff = difference(base.cells[id], cell)}
              <td class="value" title={cell?.kind}>{diff.prefix}{#if diff.change}<mark>{diff.change}</mark>{/if}{diff.suffix}</td>
            {/each}
          </tr>
        {:else}
          <tr><td colspan={visible.length + 1}>No differences in the included fields.</td></tr>
        {/each}
      </tbody>
    </table>
  </div>
{/if}

<style>
  details { max-height: 25vh; overflow: auto; }
  .indices { display: flex; flex-wrap: wrap; gap: 3px; max-height: 75px; overflow: auto; margin-top: 4px; }
  .value { min-width: 180px; max-width: 420px; }
  mark { background: var(--danger-soft); color: var(--danger); font-weight: 600; }
</style>
