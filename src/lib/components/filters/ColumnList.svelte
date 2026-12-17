<script lang="ts">
  import { filterColumnLabels } from '../../columns/columnLabelFilter';
  import { virtualWindow } from '../../table/virtualScroll';

  export let columns: readonly string[];
  export let labels: ReadonlyMap<string, string>;
  export let selection: ReadonlySet<string>;
  export let inverted = false;
  export let prefix: string;
  export let searchLabel = 'Find a column';
  export let toggle: (column: string) => void;

  const rowHeight = 26;
  let list: HTMLUListElement;
  let search = '';
  let scrollTop = 0;
  $: matching = search ? filterColumnLabels(columns, labels, search) : columns;
  $: rows = virtualWindow(scrollTop, matching.length, 440, 32, rowHeight);
</script>

<input class="column-search" type="search" aria-label={searchLabel} placeholder="Find column"
  bind:value={search} on:input={() => { list.scrollTop = scrollTop = 0; }} />
<ul class="column-list" style:--row-height={rowHeight + 'px'} bind:this={list} on:scroll={(event) => scrollTop = event.currentTarget.scrollTop}
  style:--before={rows.start * rowHeight + 'px'} style:--after={(matching.length - rows.end) * rowHeight + 'px'}>
  {#each matching.slice(rows.start, rows.end) as column, index (column)}
    {@const key = prefix + '-' + column}
    <li aria-posinset={rows.start + index + 1} aria-setsize={matching.length}>
      <label for={key} title={labels.get(column)}>
        <input type="checkbox" id={key} checked={selection.has(column) !== inverted} on:change={() => toggle(column)} />
        <span>{labels.get(column) ?? column}</span>
      </label>
    </li>
  {/each}
</ul>
{#if !matching.length}<p>No matching columns</p>{/if}

<style>
  .column-search { width: 100%; min-width: 0; margin-bottom: 5px; min-height: 27px; }
  ul { min-height: 0; overflow-y: auto; overscroll-behavior: contain; }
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
