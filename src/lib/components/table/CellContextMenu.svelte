<script lang="ts">
  import { createEventDispatcher, onDestroy, onMount } from 'svelte';
  import type { CellKind } from '../../types';

  import { copyText } from '../../ipcValues';
  import { writeClipboard } from '../../utils/clipboard';
  import { fitsSearchLimit, normalizeSearchText } from '../../filters/searchScope';
  import { useWorkspace } from "../../workspace/context";
  const { backend, projectDetail, addFilterCondition, createReadScope } = useWorkspace();

  const reads = createReadScope();
  const NO_SEARCH_TEXT = 'This cell has no text to search.';

  export let projectId: string;
  export let rowIndex: number;
  export let columnId: string;
  export let preview: string;
  export let truncated: boolean;
  export let kind: CellKind;
  export let x: number;
  export let y: number;
  export let timeColumns: readonly string[] = [];

  const dispatch = createEventDispatcher<{
    investigate: import('../../analysis/logs').Investigation;
    close: { restoreFocus: boolean };
    notify: { message: string; tone: 'success' | 'error' };
    iocRule: { projectId: string; columnId: string; value: string };
    nearby: void;
  }>();

  let menuEl: HTMLDivElement | null = null;
  let left = x;
  let top = y;
  let busy = false;
  let alive = true;
  let closed = false;
  // A null/missing cell has no string value for an eq/ne condition, and the
  // evaluator intentionally treats null as non-matching. Do not offer a filter
  // that would silently match a literal "null" or empty string instead.
  $: filterable = kind !== 'null' && kind !== 'missing';
  $: searchable = filterable && (truncated || Boolean(normalizeSearchText(preview)));

  onDestroy(() => {
    alive = false;
    reads.dispose();
  });

  const close = (restoreFocus = false) => {
    if (closed) return;
    closed = true;
    dispatch('close', { restoreFocus });
  };

  const placeMenu = () => {
    if (!menuEl) return;
    const margin = 8;
    const rect = menuEl.getBoundingClientRect();
    const maxLeft = window.innerWidth - rect.width - margin;
    const maxTop = window.innerHeight - rect.height - margin;
    left = Math.max(margin, Math.min(maxLeft, x > maxLeft ? x - rect.width : x));
    top = Math.max(margin, Math.min(maxTop, y > maxTop ? y - rect.height : y));
  };

  onMount(() => {
    if (!alive || closed) return;
    placeMenu();
    menuEl?.querySelector<HTMLButtonElement>('button:not(:disabled)')?.focus({ preventScroll: true });
  });

  const handleWindowMouseDown = (event: MouseEvent) => {
    const target = event.target as Node | null;
    if (menuEl && target && menuEl.contains(target)) return;
    close();
  };

  const handleWindowKeydown = (event: KeyboardEvent) => {
    if (!menuEl || event.defaultPrevented) return;
    const inside = event.target instanceof Node && menuEl.contains(event.target);
    if (event.key === 'Escape') {
      if (inside) {
        // Handle the top menu before document listeners can close the drawer underneath it.
        event.preventDefault();
        event.stopPropagation();
      }
      close(inside);
      return;
    }
    if (!inside || event.altKey || event.ctrlKey || event.metaKey) return;
    const buttons = [...menuEl.querySelectorAll<HTMLButtonElement>('button:not(:disabled)')];
    if (!buttons.length) return;
    const index = buttons.indexOf(document.activeElement as HTMLButtonElement);
    const next = event.key === 'ArrowDown' ? (index + 1) % buttons.length
      : event.key === 'ArrowUp' ? (index > 0 ? index - 1 : buttons.length - 1)
      : event.key === 'Home' ? 0 : event.key === 'End' ? buttons.length - 1 : null;
    if (next === null) return;
    event.preventDefault();
    buttons[next].focus();
  };

  const handleWindowFocus = (event: FocusEvent) => {
    if (!busy && menuEl && event.target instanceof Node && !menuEl.contains(event.target)) close();
  };

  const handleWindowScroll = (event: Event) => {
    if (!(event.target instanceof Node) || !menuEl?.contains(event.target)) close();
  };
  const handleWindowResize = () => close();

  /**
   * Returns the text used by Copy/Filter actions. A truncated list preview is
   * never promoted to the full value: the full cell is fetched instead, and a
   * failed fetch closes the menu with an error rather than falling back.
   */
  const resolveValue = async (): Promise<string | null> => {
    if (!truncated) {
      return preview;
    }
    const api = $backend;
    if (!api) {
      dispatch('notify', { message: 'Failed to load the full cell value.', tone: 'error' });
      return null;
    }
    try {
      const result = await reads.run("cell", api, (requestId) =>
        api.getCell({ projectId, rowIndex, columnId, requestId }));
      if (!alive) return null;
      return copyText(result);
    } catch (error) {
      console.error(error);
      if (!alive) return null;
      dispatch('notify', { message: 'Failed to load the full cell value.', tone: 'error' });
      return null;
    }
  };

  const applyFilter = async (op: 'eq' | 'ne') => {
    if (busy) return;
    busy = true;
    const value = await resolveValue();
    if (!alive || closed) return;
    if (value === null) { close(); return; }
    // The menu belongs to the project and row it was opened for. A project
    // switch must not add a condition built from another project's cell.
    if ($projectDetail?.project.meta.id !== projectId) {
      close();
      return;
    }
    addFilterCondition(columnId, op, value);
    close();
  };

  const copyValue = async (event: MouseEvent) => {
    if (busy || kind === 'missing') return;
    const keyboard = event.detail === 0;
    busy = true;
    const value = await resolveValue();
    if (!alive || closed) return;
    if (value !== null) {
      try {
        await writeClipboard(value);
        if (!alive || closed) return;
        dispatch('notify', { message: 'Copied cell value.', tone: 'success' });
      } catch (error) {
        console.error(error);
        if (!alive || closed) return;
        dispatch('notify', { message: 'Failed to copy cell value.', tone: 'error' });
      }
    }
    const focused = document.activeElement;
    close(keyboard && (focused === document.body || Boolean(menuEl?.contains(focused))));
  };

  const withFullValue = async (use: (value: string, owner: { projectId: string; columnId: string }) => void) => {
    if (busy || !filterable || closed) return;
    const owner = { projectId, rowIndex, columnId };
    const current = () => alive && !closed && projectId === owner.projectId
      && rowIndex === owner.rowIndex && columnId === owner.columnId
      && $projectDetail?.project.meta.id === owner.projectId;
    if (!current()) return;
    busy = true;
    try {
      let value = preview;
      if (truncated) {
        const api = $backend;
        if (!api) throw new Error('The full cell value is unavailable.');
        const full = await reads.run('cell', api, requestId => api.getCell({ ...owner, requestId }));
        if (!current()) return;
        if (full.truncated || full.kind === 'null' || full.kind === 'missing' || typeof full.text !== 'string') {
          throw new Error('The full cell value is unavailable.');
        }
        value = full.text;
      }
      if (!current()) return;
      close();
      use(value, owner);
    } catch (error) {
      if (!current()) return;
      console.error(error);
      dispatch('notify', { message: 'Failed to load the full cell value.', tone: 'error' });
      close();
    }
  };

  const searchValue = (across = false) => {
    if (!searchable) return;
    return withFullValue((value, { columnId }) => {
      if (!normalizeSearchText(value)) {
        dispatch('notify', { message: NO_SEARCH_TEXT, tone: 'error' });
        return;
      }
      if (!fitsSearchLimit(value)) {
        dispatch('notify', { message: 'This cell exceeds the 64 KiB search query limit.', tone: 'error' });
        return;
      }
      if (across) dispatch('investigate', { mode: 'search', value, columnId });
      else addFilterCondition('', 'contains', value);
    });
  };

  const createIocRule = () => withFullValue((value, { projectId, columnId }) => {
    dispatch('iocRule', { projectId, columnId, value });
  });
</script>

<svelte:window
  on:mousedown={handleWindowMouseDown}
  on:keydown|capture={handleWindowKeydown}
  on:focusin={handleWindowFocus}
  on:scroll|capture={handleWindowScroll}
  on:resize={handleWindowResize}
/>

<div
  class="cell-context-menu"
  bind:this={menuEl}
  style={`left: ${left}px; top: ${top}px;`}
  role="menu"
  aria-label={columnId ? 'Cell actions' : 'Row actions'}
>
  {#if columnId}
    <button type="button" role="menuitem" disabled={busy || kind === 'missing'}
      title={kind === 'missing' ? 'This field is missing; there is no value to copy.' : ''} on:click={copyValue}>
      Copy value
    </button>
    <button type="button" role="menuitem" disabled={busy || !searchable}
      title={searchable ? 'Add a contains rule for this literal value in the search columns' : NO_SEARCH_TEXT} on:click={() => searchValue()}>
      Search
    </button>
    <button type="button" role="menuitem" aria-haspopup="dialog" disabled={busy || !searchable}
      on:click={() => searchValue(true)}>Search across logs…</button>
    <div class="context-menu-separator" role="separator"></div>
    <button type="button" role="menuitem" disabled={busy || !filterable}
      title={filterable ? '' : 'Null and missing cells have no filter value.'} on:click={() => applyFilter('eq')}>
      Filter in
    </button>
    <button type="button" role="menuitem" disabled={busy || !filterable}
      title={filterable ? '' : 'Null and missing cells have no filter value.'} on:click={() => applyFilter('ne')}>
      Filter out
    </button>
    <div class="context-menu-separator" role="separator"></div>
    <button type="button" role="menuitem" disabled={busy || !filterable}
      title={filterable ? 'Create a Critical IOC rule from this exact value.' : 'Null and missing cells have no IOC rule value.'}
      on:click={createIocRule}>
      Create IOC rule…
    </button>
  {/if}
  {#if timeColumns.length}
    <button type="button" role="menuitem" aria-haspopup="dialog" disabled={busy} on:click={() => dispatch('nearby')}>
      Show nearby events…
    </button>
  {/if}
</div>

<style>
  .cell-context-menu { max-height: calc(100vh - 16px); overflow-y: auto; overscroll-behavior: contain; }
</style>
