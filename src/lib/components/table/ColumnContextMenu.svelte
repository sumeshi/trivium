<script lang="ts">
  import { isHistoryShortcut, menuItemIndex } from '../../utils/keyboard';
  import { createEventDispatcher, onMount, tick } from 'svelte';
  import type { ColumnKind } from '../../types';
  import { columnKindLabel } from '../../columns/columnTypes';
  import { isDecodeFormat } from '../../columns/decode';
  import { UTC_OFFSETS, type ColumnDisplayFormat, type UtcOffset } from '../../columns/columnDisplay';

  export let columnId: string;
  export let label: string;
  export let x: number;
  export let y: number;
  export let frozen = false;
  export let canFitColumns = true;
  export let displayFormat: 'original' | ColumnDisplayFormat = 'original';
  export let columnKind: ColumnKind | undefined = undefined;

  const dispatch = createEventDispatcher<{
    close: { restoreFocus: boolean };
    search: { columnId: string };
    rule: { columnId: string };
    group: { columnId: string; keyboard: boolean };
    hide: { columnId: string };
    freeze: { columnId: string };
    unfreeze: void;
    fitColumns: void;
    format: { columnId: string; format: 'original' | ColumnDisplayFormat };
    editFormat: 'datetime' | 'decode';
  }>();
  let menu: HTMLDivElement;
  let left = x;
  let top = y;
  let showingOffsets = false;
  let closed = false;
  const offsetGridColumns = 4;
  $: displayedOffset = displayFormat === 'original' || displayFormat === 'iso' || isDecodeFormat(displayFormat)
    ? null : displayFormat;
  $: offsets = displayedOffset && !UTC_OFFSETS.includes(displayedOffset)
    ? [...UTC_OFFSETS, displayedOffset] : UTC_OFFSETS;
  const close = (restoreFocus = false) => {
    if (closed) return;
    closed = true;
    dispatch('close', { restoreFocus });
  };
  const toggleDisplayFormat = () => {
    if (columnKind !== 'datetime' && !isDecodeFormat(displayFormat)) return;
    dispatch('format', { columnId, format: displayFormat === 'original' ? 'iso' : 'original' });
  };
  const chooseOffset = (format: UtcOffset) => {
    if (columnKind === 'datetime') dispatch('format', { columnId, format });
  };
  const placeMenu = (focus: string) => {
    if (closed || !menu?.isConnected) return;
    const rect = menu.getBoundingClientRect();
    left = Math.max(8, Math.min(x, innerWidth - rect.width - 8));
    top = Math.max(8, Math.min(y, innerHeight - rect.height - 8));
    menu.querySelector<HTMLButtonElement>(focus)?.focus();
  };
  const showOffsets = async (show: boolean) => {
    if (show && columnKind !== 'datetime') return;
    showingOffsets = show;
    await tick();
    placeMenu(show ? '[role=menuitemradio][aria-checked=true], .offset-default' : '.show-utc-offsets');
  };
  const outside = (event: Event) => {
    if (menu && event.target instanceof Node && !menu.contains(event.target)) close();
  };
  const scrolling = (event: Event) => {
    if (!(event.target instanceof Node) || !menu?.contains(event.target)) close();
  };
  const keydown = (event: KeyboardEvent) => {
    if (isHistoryShortcut(event)) return;
    if (event.key === 'Escape') {
      event.preventDefault();
      event.stopPropagation();
      if (showingOffsets) void showOffsets(false);
      else close(true);
      return;
    }
    const buttons = [...menu.querySelectorAll<HTMLButtonElement>('button:not(:disabled)')];
    const at = buttons.indexOf(document.activeElement as HTMLButtonElement);
    let next: number | null;
    if (showingOffsets && at > 0 && event.key.startsWith('Arrow')) {
      // Back is the first button. Grid navigation stays in the offset list.
      const column = (at - 1) % offsetGridColumns;
      next = event.key === 'ArrowDown' ? at + offsetGridColumns
        : event.key === 'ArrowUp' ? at - offsetGridColumns
        : event.key === 'ArrowRight' ? at + (column < offsetGridColumns - 1 ? 1 : 0)
        : event.key === 'ArrowLeft' ? at - (column > 0 ? 1 : 0) : null;
      if (next !== null && (next < 1 || next >= buttons.length)) next = at;
    } else {
      const key = showingOffsets && event.key === 'ArrowRight' ? 'ArrowDown'
        : showingOffsets && event.key === 'ArrowLeft' ? 'ArrowUp' : event.key;
      next = menuItemIndex(key, at, buttons.length);
    }
    if (next === null) return;
    event.preventDefault();
    buttons[next]?.focus();
  };
  onMount(async () => {
    await tick();
    placeMenu('button:not(:disabled)');
  });
</script>

<svelte:window on:mousedown={outside} on:focusin={outside} on:scroll|capture={scrolling} on:resize={() => close()} />

<div class="popover cell-context-menu column-context-menu" bind:this={menu}
  style={`left: ${left}px; top: ${top}px;`} role="menu" aria-label={`${showingOffsets ? 'UTC offset' : 'Column actions'}: ${label}`}
  data-column-kind={columnKind ?? 'unknown'}
  on:keydown={keydown} tabindex="-1">
  <span class="column-menu-label" title={label}>
    <span class="column-menu-name">{label}</span>
    <span class="column-menu-type" data-column-kind={columnKind ?? 'unknown'}
      title={`Inferred type: ${columnKindLabel(columnKind)}`}>[{columnKindLabel(columnKind)}]</span>
  </span>
  {#if showingOffsets && columnKind === 'datetime'}
    <button type="button" role="menuitem" on:click={() => showOffsets(false)}>Back to column actions</button>
    <div class="utc-offset-list" role="group" aria-label="UTC offsets" style:--offset-columns={offsetGridColumns}>
      {#each offsets as offset (offset)}
        <button type="button" role="menuitemradio" aria-checked={offset === displayedOffset}
          aria-label={`UTC${offset}`} class:offset-default={offset === '+00:00' && !displayedOffset}
          on:click={() => chooseOffset(offset)}>{offset}</button>
      {/each}
    </div>
  {:else}
    <button type="button" role="menuitem" on:click={() => dispatch('search', { columnId })}>
      Search this column
    </button>
    <button type="button" role="menuitem" on:click={() => dispatch('rule', { columnId })}>
      Add rule for this column…
    </button>
    <button type="button" role="menuitem" on:click={(event) => dispatch('group', { columnId, keyboard: event.detail === 0 })}>
      Group by this column
    </button>
    <div class="context-menu-separator" role="separator"></div>
    <button type="button" role="menuitem" on:click={() => dispatch('hide', { columnId })}>
      Hide this column
    </button>
    <button type="button" role="menuitem"
      on:click={() => frozen ? dispatch('unfreeze') : dispatch('freeze', { columnId })}>
      {frozen ? 'Unfreeze data columns' : 'Freeze columns through this column'}
    </button>
    <button type="button" role="menuitem" disabled={!canFitColumns}
      title="Fit headers and rows currently on screen" on:click={() => dispatch('fitColumns')}>
      Auto-fit all visible columns
    </button>
    <div class="context-menu-separator" role="separator"></div>
    <button type="button" role="menuitem" aria-haspopup="dialog" on:click={() => dispatch('editFormat', 'datetime')}>
      Parse date/time…
    </button>
    <button type="button" role="menuitem" aria-haspopup="dialog" on:click={() => dispatch('editFormat', 'decode')}>
      Decode values…
    </button>
    {#if columnKind === 'datetime'}
      <button type="button" role="menuitem" class="show-utc-offsets" aria-haspopup="menu"
        title="Changes display only; source values stay unchanged"
        on:click={() => showOffsets(true)}>
        UTC offset…
      </button>
    {/if}
    {#if columnKind === 'datetime' || isDecodeFormat(displayFormat)}
      <button type="button" role="menuitem"
        title="Changes display only; source values stay unchanged"
        on:click={toggleDisplayFormat}>
        {displayFormat === 'original' ? 'Show ISO datetime' : 'Show original values'}
      </button>
    {/if}
  {/if}
</div>

<style>
  .column-context-menu { min-width: 190px; max-width: min(300px, calc(100vw - 16px)); max-height: calc(100vh - 16px); overflow-y: auto; overscroll-behavior: contain; }
  .column-menu-label { display: flex; align-items: baseline; gap: 7px; padding: 4px 7px 5px; border-bottom: 1px solid var(--border); color: var(--muted); font-size: 10.5px; white-space: nowrap; }
  .column-menu-name { min-width: 0; overflow: hidden; text-overflow: ellipsis; }
  .column-menu-type { flex-shrink: 0; font-weight: 400; }
  .utc-offset-list { display: grid; grid-template-columns: repeat(var(--offset-columns), minmax(0, 1fr)); gap: 2px; padding: 2px; }
  .utc-offset-list button { text-align: center; padding: 4px 5px; font-variant-numeric: tabular-nums; }
  .utc-offset-list button[aria-checked="true"] { background: var(--accent-soft); color: var(--accent); }
</style>
