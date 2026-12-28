<script lang="ts">
  import { tick } from 'svelte';
  import { filterColumnLabels } from '../../columns/columnLabelFilter';
  import { clampRow, scrollTopToRevealRow, virtualWindow } from '../../table/virtualScroll';
  import { focusIfLost, unmodifiedKey } from '../../utils/keyboard';

  export let columns: readonly string[];
  export let labels: ReadonlyMap<string, string>;
  export let selection: ReadonlySet<string>;
  export let inverted = false;
  export let prefix: string;
  export let searchLabel = 'Find a column';
  export let toggle: (column: string) => void;

  const rowHeight = 26;
  let list: HTMLUListElement;
  let searchInput: HTMLInputElement;
  let search = '';
  let scrollTop = 0;
  $: matching = search ? filterColumnLabels(columns, labels, search) : columns;
  $: rows = virtualWindow(scrollTop, matching.length, 440, 32, rowHeight);

  async function handleScroll() {
    if (!list?.isConnected) return;
    scrollTop = list.scrollTop;
    if (!list.contains(document.activeElement)) return;
    await tick();
    focusIfLost(searchInput);
  }

  async function navigate(event: KeyboardEvent, index: number) {
    const key = unmodifiedKey(event);
    const page = Math.max(1, Math.floor(list.clientHeight / rowHeight));
    const target = key === 'Home' ? 0 : key === 'End' ? matching.length - 1
      : key === 'PageDown' ? index + page : key === 'PageUp' ? index - page
      : key === 'ArrowDown' ? index + 1 : key === 'ArrowUp' ? index - 1 : null;
    if (target === null) return;
    event.preventDefault();
    const next = clampRow(target, matching.length);
    list.scrollTop = scrollTop = scrollTopToRevealRow(next, list.scrollTop, matching.length, list.clientHeight, rowHeight);
    await tick();
    list?.children[next - rows.start]?.querySelector('input')?.focus({ preventScroll: true });
  }
</script>

<input class="column-search" type="search" aria-label={searchLabel} placeholder="Find column"
  bind:this={searchInput} bind:value={search} on:input={() => { list.scrollTop = scrollTop = 0; }} />
<ul class="column-list" style:--row-height={rowHeight + 'px'} bind:this={list} on:scroll={handleScroll}
  style:--before={rows.start * rowHeight + 'px'} style:--after={(matching.length - rows.end) * rowHeight + 'px'}>
  {#each matching.slice(rows.start, rows.end) as column, index (column)}
    {@const key = prefix + '-' + column}
    <li aria-posinset={rows.start + index + 1} aria-setsize={matching.length}>
      <label for={key} title={labels.get(column)}>
        <input type="checkbox" id={key} checked={selection.has(column) !== inverted}
          on:keydown={(event) => navigate(event, rows.start + index)} on:change={() => toggle(column)} />
        <span>{labels.get(column) ?? column}</span>
      </label>
    </li>
  {/each}
</ul>
{#if !matching.length}<p>No matching columns</p>{/if}

<style>
  .column-search { width: 100%; min-width: 0; margin-bottom: 5px; min-height: 27px; }
  ul { min-height: 0; overflow-y: auto; overscroll-behavior: contain; overflow-anchor: none; }
  ul::before, ul::after { display: block; content: ''; height: var(--before); }
  ul::after { height: var(--after); }
  li { height: var(--row-height); border-radius: 5px; }
  li:hover { background: var(--hover); }
  li label {
    display: flex; align-items: center; gap: 8px; padding: 3px 6px; height: 100%;
    color: var(--fg); font-size: 11.5px; cursor: pointer; text-transform: none; letter-spacing: normal;
  }
  span { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  p { margin: 6px; color: var(--muted); font-size: 11px; }
</style>
