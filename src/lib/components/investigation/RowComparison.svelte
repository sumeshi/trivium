<script lang="ts">
  import { formatCount } from '../../utils/formatCount';
  import { createEventDispatcher, onDestroy, onMount, tick } from 'svelte';
  import { get } from 'svelte/store';
  import type { Backend } from '../../backend';
  import { useWorkspace } from '../../workspace/context';
  import { selectionCount, selectionTarget } from '../../table/selection';
  import type { LoadProjectResponse } from '../../types';
  import type { RowTarget } from '../../analysis/logs';
  import { groupRows, difference, differs, type ComparedRow } from '../../analysis/compare';
  import { incompleteParents } from '../../columns/jsonParents';
  import { columnPickerLabels } from '../../columns/columnLabelFilter';
  import { createPanelRequest } from '../../panelRequest';
  import ColumnPicker from '../filters/ColumnPicker.svelte';

  export let projectDetail: LoadProjectResponse;
  export let backend: Backend;
  const workspace = useWorkspace();
  const reads = workspace.createReadScope();
  const selection = get(workspace.rowSelection);
  const total = selectionCount(selection);
  const dispatch = createEventDispatcher<{ jump: RowTarget }>();
  const { columns, columns_meta, project } = projectDetail;
  const parents = project.meta.json_parents;
  const labels = columnPickerLabels(columns, columns_meta);
  const projectId = project.meta.id;
  const pageSize = 8;
  let rows: ComparedRow[] = [];
  let ignored = new Set<string>();
  let pendingIgnored = ignored;
  let choosingFields = false;
  let onlyChanges = true, loading = false, error = '';
  let baselineRow = 0, offset = 0;
  const request = createPanelRequest((busy, message) => { loading = busy; error = message; });
  function loadRows(maskedParents: string[]) {
    const target = rows.length
      ? { scope: 'selected' as const, rowIndices: rows.map(row => row.index) }
      : { ...selectionTarget('selected', selection),
          ...(selection.all && { total: selection.all.total, ...get(workspace.appliedFilters),
            sortKey: get(workspace.sortKey), sortDirection: get(workspace.sortDirection) }) };
    void request.run(() => reads.run('rows', backend, requestId => backend.getComparisonRows({
      projectId, requestId, ...target, maskedParents,
    })), result => {
      if (!rows.length) baselineRow = result[0]?.index ?? 0;
      rows = result;
    });
  }
  onMount(() => loadRows([]));

  function masks(excluded: Set<string>) {
    if (!parents?.length || !excluded.size) return [];
    return incompleteParents(parents, columns.filter(id => !excluded.has(id)), "compare").map(p => p.id);
  }
  function applyIgnored(next: Set<string>) {
    const before = masks(ignored);
    const after = masks(next);
    ignored = next;
    if (before.length !== after.length || after.some((id, i) => id !== before[i])) loadRows(after);
  }
  let observer: IntersectionObserver | undefined;
  let inView = new Set<string>();
  function observeField(row: HTMLTableRowElement) {
    if (typeof IntersectionObserver === 'undefined') return;
    const scroll = row.closest<HTMLElement>('.scroll')!;
    if (observer?.root !== scroll) {
      observer?.disconnect();
      observer = observeScroll(scroll);
    }
    observer.observe(row);
    return { destroy() { observer?.unobserve(row); inView.delete(row.dataset.columnId!); } };
  }
  function observeScroll(scroll: HTMLElement) {
    return new IntersectionObserver(async entries => {
      const viewport = scroll.getBoundingClientRect();
      const anchor = document.elementFromPoint(viewport.left + 8, viewport.top + (scroll.querySelector('thead')?.offsetHeight ?? 0) + 1)
        ?.closest('tbody tr');
      const top = anchor?.getBoundingClientRect().top;
      for (const entry of entries) {
        if (!scroll.contains(entry.target)) continue;
        const element = entry.target as HTMLTableRowElement;
        const id = element.dataset.columnId!;
        if (entry.isIntersecting) {
          element.style.height = '';
          inView.add(id);
        } else if (inView.delete(id)) {
          // Keep the measured height when unmounting long values above the viewport.
          element.style.height = entry.boundingClientRect.height + 'px';
        }
      }
      inView = inView;
      if (anchor && top !== undefined) {
        await tick();
        if (scroll.contains(anchor)) scroll.scrollTop += anchor.getBoundingClientRect().top - top;
      }
    }, { root: scroll, rootMargin: '120px 0px' });
  }
  onDestroy(() => { observer?.disconnect(); request.dispose(); reads.dispose(); });

  // Regroup on close so the dialog stays under the picker while choosing fields.
  $: if (!choosingFields && pendingIgnored !== ignored) applyIgnored(pendingIgnored);
  $: fields = columns.filter(id => !ignored.has(id));
  $: patterns = groupRows(rows, fields);
  $: if (patterns.length) offset = 0;
  $: base = patterns.find(pattern => pattern.indices.includes(baselineRow));
  $: others = patterns.filter(pattern => pattern !== base);
  $: page = others.slice(offset, offset + pageSize);
  $: shown = onlyChanges && base ? fields.filter(id => page.some(p => differs(base.cells[id], p.cells[id]))) : fields;
</script>

{#if loading}
  <span role="status">Reading {formatCount(total, 'row')}…</span>
{:else if error}
  <span role="alert">{error}</span>
{:else if base}
  <div class="controls">
    <strong>{formatCount(rows.length, 'row')}, {formatCount(patterns.length, 'pattern')}</strong>
    <label>Baseline
      <select bind:value={baselineRow} on:change={() => offset = 0}>
        {#each patterns as pattern}
          {@const row = pattern === base ? baselineRow : pattern.indices[0]}
          <option value={row}>Row {row + 1} ({pattern.indices.length})</option>
        {/each}
      </select>
    </label>
    <label><input type="checkbox" bind:checked={onlyChanges}/>Differences only</label>
    <ColumnPicker compact label="Ignore fields" heading="Fields to ignore" id="ignored-fields"
      {columns} {labels} bind:open={choosingFields} selection={pendingIgnored} on:change={event => pendingIgnored = event.detail} />
    {#if others.length > pageSize}
      <button disabled={!offset} on:click={() => offset -= pageSize}>Previous</button>
      <button disabled={offset + pageSize >= others.length} on:click={() => offset += pageSize}>Next</button>
    {/if}
  </div>
  {@const visible = [base, ...page]}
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
        {#each shown as id (id)}
          <tr data-column-id={id} use:observeField>
            <td>{labels.get(id)}</td>
            {#if inView.has(id) || typeof IntersectionObserver === 'undefined'}
              {@const mixed = visible.some(p => p.cells[id]?.text != null && p.cells[id].kind !== 'string')}
              {#each visible as pattern}
                {@const cell = pattern.cells[id]}
                <td class="value" title={cell?.kind}>{#each difference(base.cells[id], cell, mixed) as part}{#if part.changed}<mark
                  class:removed={!part.text} title={part.text ? undefined : 'Text removed'}>{part.text}</mark>{:else}{part.text}{/if}{/each}</td>
              {/each}
            {:else}
              <td colspan={visible.length} class:long={visible.some(p => (p.cells[id]?.text?.length ?? 0) > 4096)}></td>
            {/if}
          </tr>
        {:else}
          <tr><td colspan={visible.length + 1}>No differences in the included fields.</td></tr>
        {/each}
      </tbody>
    </table>
  </div>
{/if}

<style>
  .indices { display: flex; flex-wrap: wrap; gap: 3px; max-height: 75px; overflow: auto; margin-top: 4px; }
  .long { height: 70vh; }
  .value { min-width: 180px; max-width: 420px; }
  mark { background: var(--danger-soft); color: var(--danger); font-weight: 600; }
  mark.removed { border-left: 2px solid currentColor; margin: 0 1px; }
</style>
