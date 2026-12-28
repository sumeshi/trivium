<script lang="ts">
  import { formatCount } from '../../utils/formatCount';
  import { unmodifiedKey } from '../../utils/keyboard';
  import { createEventDispatcher, onDestroy, onMount, tick } from 'svelte';
  import type { Backend } from '../../backend';
  import { useWorkspace } from '../../workspace/context';
  import { selectionTarget, type RowSnapshot } from '../../table/selection';
  import type { LoadProjectResponse } from '../../types';
  import type { RowTarget } from '../../analysis/logs';
  import { changeMarker, groupRows, difference, differs, type ComparedRow } from '../../analysis/compare';
  import { columnPickerLabels } from '../../columns/columnLabelFilter';
  import { createPanelRequest } from '../../panelRequest';
  import PanelError from '../analysis/PanelError.svelte';
  import ColumnPicker from '../filters/ColumnPicker.svelte';

  export let projectDetail: LoadProjectResponse;
  export let backend: Backend;
  export let snapshot: RowSnapshot;
  const reads = useWorkspace().createReadScope();
  const total = snapshot.selectedCount;
  const target = { ...selectionTarget('selected', snapshot), total: snapshot.selection.all?.total };
  const dispatch = createEventDispatcher<{ jump: RowTarget }>();
  const { columns, project } = projectDetail;
  const children = project.meta.json_parents?.flatMap(parent => parent.children) ?? [];
  const labels = columnPickerLabels(project.meta.columns);
  const projectId = project.meta.id;
  const pageSize = 8;
  let rows: ComparedRow[] = [];
  let fields: string[] = [];
  let ignored = new Set<string>();
  let pendingIgnored = ignored;
  let choosingFields = false;
  let onlyChanges = true, loading = false, error = '';
  let expired = false;
  let baselineRow = 0, offset = 0;
  let controls: HTMLDivElement;
  const request = createPanelRequest((busy, message) => {
    loading = busy;
    error = message;
  }, () => {
    expired = true;
    if (controls?.contains(document.activeElement)) focusControls();
  });
  function applyIgnored(next: Set<string>) {
    if (expired) return;
    if (next !== ignored && !error && next.size === ignored.size && [...next].every(id => ignored.has(id))) return;
    const needsMask = children.some(id => ignored.has(id) !== next.has(id));
    ignored = next;
    const requested = columns.filter(id => !next.has(id));
    if (!loading && !error && rows.length && !needsMask && requested.every(id => Object.hasOwn(rows[0].cells, id))) {
      fields = requested;
      return;
    }
    // Keep the previous projection intact until its replacement is ready.
    void request.run(() => reads.run('rows', backend, requestId => backend.getComparisonRows({
      projectId, requestId, ...target, ignoredColumns: [...next],
    })), result => {
      if (!rows.length) baselineRow = result[0]?.index ?? 0;
      rows = result;
      fields = requested;
    });
  }
  const focusControls = () => controls.focus({ preventScroll: true });
  function retry() {
    focusControls();
    applyIgnored(ignored);
  }
  function movePage(step: number) {
    offset += step * pageSize;
    if (!offset || offset + pageSize >= others.length) focusControls();
  }
  function revealPattern(event: FocusEvent) {
    const header = event.currentTarget as HTMLTableCellElement;
    if (!header.matches(':active')) header.scrollIntoView({ block: 'nearest', inline: 'nearest' });
  }
  function scrollToEdge(event: KeyboardEvent & { currentTarget: HTMLDivElement }) {
    const key = unmodifiedKey(event);
    if (key !== 'Home' && key !== 'End') return;
    const indices = event.target instanceof Element && event.target.closest('.indices');
    if (indices && indices.scrollHeight > indices.clientHeight) return;
    // Native animated scrolling can stop short as rows expand during the jump.
    event.preventDefault();
    const scroll = event.currentTarget;
    scroll.scrollTop = key === 'Home' ? 0 : scroll.scrollHeight;
  }
  onMount(() => applyIgnored(ignored));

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
      if (observer?.root !== scroll || !scroll.isConnected) return;
      const atEnd = scroll.scrollTop > 0 && scroll.scrollHeight - scroll.clientHeight - scroll.scrollTop <= 1;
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
      await tick();
      if (atEnd) scroll.scrollTop = scroll.scrollHeight;
      else if (anchor && top !== undefined && scroll.contains(anchor)) scroll.scrollTop += anchor.getBoundingClientRect().top - top;
    }, { root: scroll, rootMargin: '120px 0px' });
  }
  onDestroy(() => { observer?.disconnect(); request.dispose(); reads.dispose(); });

  // Regroup on close so the dialog stays under the picker while choosing fields.
  $: if (!choosingFields && pendingIgnored !== ignored) applyIgnored(pendingIgnored);
  $: patterns = groupRows(rows, fields);
  $: if (patterns.length) offset = 0;
  $: base = patterns.find(pattern => pattern.indices.includes(baselineRow));
  $: others = patterns.filter(pattern => pattern !== base);
  $: page = others.slice(offset, offset + pageSize);
  $: shown = onlyChanges && base ? fields.filter(id => page.some(p => differs(base.cells[id], p.cells[id]))) : fields;
</script>

<div class="controls" bind:this={controls} tabindex="-1" aria-busy={loading}>
  {#if loading}<span role="status">Reading {formatCount(total, 'row')}…</span>{/if}
  {#if expired}
    <PanelError message="Results changed. Close this dialog and select the rows again." />
  {:else if error}
    <PanelError message={error} {retry} />
  {:else if base}
    {#if !loading}<strong>{formatCount(rows.length, 'row')}, {formatCount(patterns.length, 'pattern')}</strong>{/if}
    <label>Baseline
      <select bind:value={baselineRow} on:change={() => offset = 0} disabled={loading}>
        {#each patterns as pattern}
          {@const row = pattern === base ? baselineRow : pattern.indices[0]}
          <option value={row}>Row {row + 1} ({pattern.indices.length})</option>
        {/each}
      </select>
    </label>
    <label><input type="checkbox" bind:checked={onlyChanges} disabled={loading}/>Differences only</label>
  {/if}
  {#if !expired}
    <ColumnPicker compact label="Ignore fields" heading="Fields to ignore" id="ignored-fields"
      {columns} {labels} bind:open={choosingFields} selection={pendingIgnored} on:change={event => pendingIgnored = event.detail} />
  {/if}
  {#if !error && others.length > pageSize}
    <button disabled={loading || !offset} on:click={() => movePage(-1)}>Previous</button>
    <button disabled={loading || offset + pageSize >= others.length} on:click={() => movePage(1)}>Next</button>
  {/if}
</div>
{#if !error && base}
  {@const visible = [base, ...page]}
  {#key page}
    <!-- svelte-ignore a11y-no-noninteractive-tabindex a11y-no-noninteractive-element-interactions -->
    <div class="scroll" tabindex="0" role="region" aria-label="Compared values" aria-busy={loading} on:keydown={scrollToEdge}>
      <table style:--value-count={visible.length}>
        <thead><tr><th class="field">Field</th>
          {#each visible as pattern}
            <th class:baseline={pattern === base} on:focusin={revealPattern}>
              {pattern === base ? 'Baseline' : 'Pattern'} ({formatCount(pattern.indices.length, 'row')})
              <div class="indices">
                {#each pattern.indices as index}
                  <button disabled={loading} on:click={() => dispatch('jump', { projectId, rowIndex: index })}>#{index + 1}</button>
                {/each}
              </div>
            </th>
          {/each}
        </tr></thead>
        <tbody>
          {#each shown as id (id)}
            {@const render = inView.has(id) || typeof IntersectionObserver === 'undefined'}
            <tr data-column-id={id} use:observeField
              class:long={!render && visible.some(p => (p.cells[id]?.text?.length ?? 0) > 1024)}>
              <td class="field" class:pending={!render}>{labels.get(id)}</td>
              {#if render}
                {@const mixed = visible.some(p => p.cells[id]?.text != null && p.cells[id].kind !== 'string')}
                {#each visible as pattern}
                  {@const cell = pattern.cells[id]}
                  <td class="value" class:baseline={pattern === base} title={cell?.kind}>{#each difference(base.cells[id], cell, mixed) as part}{#if part.changed}
                    {@const marker = changeMarker(part.text)}
                    <mark class:marker={Boolean(marker)} title={marker}>{part.text}</mark>
                  {:else}{part.text}{/if}{/each}</td>
                {/each}
              {:else}
                <td colspan={visible.length}></td>
              {/if}
            </tr>
          {:else}
            {#if !loading}<tr><td colspan={visible.length + 1}>No differences in the included fields.</td></tr>{/if}
          {/each}
        </tbody>
      </table>
    </div>
  {/key}
{/if}

<style>
  .scroll {
    --field-width: clamp(76px, 15vw, 150px);
    --value-width: min(180px, 100% - var(--field-width));
    scroll-padding-left: var(--field-width);
  }
  table { table-layout: fixed; min-width: calc(var(--field-width) + var(--value-count) * var(--value-width)); }
  th { z-index: 2; }
  .field { position: sticky; left: 0; width: var(--field-width); background: var(--surface); overflow-wrap: anywhere; }
  .field.pending { position: static; opacity: 0; }
  th.field { z-index: 3; }
  @media (min-width: 580px) {
    .scroll { scroll-padding-left: calc(var(--field-width) + var(--value-width)); }
    .baseline { position: sticky; left: var(--field-width); background: var(--surface); border-right: 1px solid var(--border); }
    th.baseline { z-index: 3; }
  }
  .indices { display: flex; flex-wrap: wrap; gap: 3px; max-height: 75px; overflow: auto; margin-top: 4px; }
  .long { height: 70vh; }
  mark { background: var(--danger-soft); color: var(--danger); font-weight: 600; }
  mark.marker { border-left: 2px solid currentColor; margin: 0 1px; }
  mark.marker:not(:empty) { border-left-style: dashed; }
</style>
