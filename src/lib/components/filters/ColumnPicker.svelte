<script lang="ts">
  import { createEventDispatcher } from 'svelte';
  import { filterColumnLabels } from '../../columns/columnLabelFilter';
  import { virtualWindow } from '../../table/virtualScroll';

  export let columns: readonly string[];
  export let labels: ReadonlyMap<string, string>;
  export let hidden: ReadonlySet<string>;
  export let open = false;
  export let id = 'visible-column-menu';
  export let heading = 'Visible columns';
  export let compact = false;

  const dispatch = createEventDispatcher<{ open: void; change: Set<string> }>();
  const rowHeight = 26;
  let picker: HTMLDivElement;
  let trigger: HTMLButtonElement;
  let list: HTMLUListElement;
  let search = '';
  let scrollTop = 0;

  $: count = hidden.size ? columns.reduce((n, col) => n + Number(!hidden.has(col)), 0) : columns.length;
  $: matching = open && search ? filterColumnLabels(columns, labels, search) : columns;
  $: rows = virtualWindow(scrollTop, matching.length, 440, 32, rowHeight);
  $: title = compact ? `Event fields for ${heading}` : 'Choose visible columns';

  function toggleColumn(column: string) {
    const next = new Set(hidden);
    if (next.has(column)) next.delete(column);
    else next.add(column);
    dispatch('change', next);
  }

  function setAllColumns(visible: boolean) {
    dispatch('change', new Set(visible ? [] : columns));
  }

  function done() {
    open = false;
    trigger.focus({ preventScroll: true });
  }

  function showPanel(panel: HTMLDivElement) {
    if (compact) {
      const anchor = trigger.getBoundingClientRect();
      const below = window.innerHeight - anchor.bottom;
      const above = below < 340 && anchor.top > below;
      panel.style.position = 'fixed';
      panel.style.right = Math.max(8, Math.min(window.innerWidth - panel.offsetWidth - 8, window.innerWidth - anchor.right)) + 'px';
      panel.style.top = above ? 'auto' : anchor.bottom + 4 + 'px';
      if (above) panel.style.bottom = window.innerHeight - anchor.top + 4 + 'px';
      panel.style.maxHeight = Math.min(440, (above ? anchor.top : below) - 12) + 'px';
      panel.querySelector('input')?.focus({ preventScroll: true });
    }
    const outside = (event: Event) => {
      const target = event.target;
      if (!(target instanceof Node) || picker.contains(target)) return;
      // WebKit focuses the containing dialog before forwarding a label click.
      if (event.type === 'focusin' && target.contains(picker)) return;
      open = false;
    };
    const escape = (event: KeyboardEvent) => {
      if (event.key !== 'Escape' || event.defaultPrevented) return;
      event.preventDefault();
      event.stopPropagation();
      done();
    };
    const controller = new AbortController();
    const { signal } = controller;
    document.addEventListener('click', outside, { signal });
    document.addEventListener('focusin', outside, { signal });
    document.addEventListener('keydown', escape, { capture: true, signal });
    if (compact) {
      document.addEventListener('scroll', outside, { capture: true, signal });
      window.addEventListener('resize', () => open = false, { signal });
    }
    return { destroy: () => controller.abort() };
  }
</script>

<div class="column-picker" bind:this={picker}>
  <button type="button" class="tool-button" class:compact bind:this={trigger}
    aria-expanded={open} aria-controls={id} aria-label={title} {title}
    on:click={() => {
      open = !open;
      if (open) { search = ''; scrollTop = 0; dispatch('open'); }
    }}>
    <svg aria-hidden="true" width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round">
      <rect x="3" y="4" width="18" height="16" rx="2" />
      <path d="M9 4v16m6-16v16" />
    </svg>
    {#if !compact}<span class="tool-label">Columns</span>{/if}
    <span class="count-chip">{count}/{columns.length}</span>
  </button>
  {#if open}
    <div class="column-panel" {id} use:showPanel role="group" aria-label={heading}>
      <div class="column-panel-head">
        <span title={heading}>{heading}</span>
        <button type="button" class="column-close" on:click={done}>Done</button>
      </div>
      <div class="column-actions">
        <button type="button" on:click={() => setAllColumns(true)}>Select all</button>
        <button type="button" on:click={() => setAllColumns(false)}>Deselect all</button>
      </div>
      <input class="column-search" type="search" aria-label="Find a column" placeholder="Find column"
        bind:value={search} on:input={() => { list.scrollTop = scrollTop = 0; }} />
      <ul bind:this={list} on:scroll={() => scrollTop = list.scrollTop}
        style:--before={rows.start * rowHeight + 'px'} style:--after={(matching.length - rows.end) * rowHeight + 'px'}>
        {#each matching.slice(rows.start, rows.end) as column, index (column)}
          {@const key = compact ? `${id}-${column}` : `column-${column}`}
          <li aria-posinset={rows.start + index + 1} aria-setsize={matching.length}>
            <input type="checkbox" id={key} checked={!hidden.has(column)} on:change={() => toggleColumn(column)} />
            <label for={key} title={labels.get(column)}>{labels.get(column) ?? column}</label>
          </li>
        {/each}
      </ul>
      {#if !matching.length}<p class="column-empty">No matching columns</p>{/if}
    </div>
  {/if}
</div>

<style>
  .compact { height: 28px; width: 100%; padding: 0 6px; gap: 4px; border-radius: 5px; }
  .compact .count-chip { padding: 0 4px; }
  .column-panel { max-height: min(440px, 65vh); max-width: calc(100vw - 16px); text-align: left; }
  .column-panel-head span { white-space: nowrap; overflow: hidden; text-overflow: ellipsis; margin-right: 6px; }
  .column-close { flex: none; white-space: nowrap; }
  .column-actions { display: flex; gap: 6px; padding: 0 6px 7px; }
  .column-actions button {
    flex: 1; padding: 4px 5px; border: 1px solid var(--border); border-radius: 4px;
    background: var(--surface-weak); color: var(--fg); font-size: 11px;
  }
  .column-actions button:hover { border-color: var(--accent-border); }
  .column-search { width: 100%; margin-bottom: 5px; min-height: 27px; }
  .column-panel ul { display: block; min-height: 0; overscroll-behavior: contain; }
  ul::before, ul::after { display: block; content: ''; height: var(--before); }
  ul::after { height: var(--after); }
  .column-panel li { padding: 3px 6px; height: 26px; }
  .column-panel li label { display: block; min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .column-empty { margin: 6px; color: var(--muted); font-size: 11px; }
  button:focus-visible { outline: 2px solid var(--accent-border); outline-offset: 1px; }
</style>
