<script lang="ts">
  import { dismissOnLayoutChange } from '../../utils/popoverPosition';
  import { createEventDispatcher, onDestroy, onMount } from 'svelte';
  import type { Cell } from '../../types';

  import { cellLiteral, copyText, exactKind, type CellLiteral } from '../../ipcValues';
  import { menuItemIndex } from '../../utils/keyboard';
  import { beginCopy } from '../../utils/clipboard';
  import { fitsSearchLimit, normalizeSearchText } from '../../filters/searchScope';
  import { tableFormats } from '../../table/state';
  import { ERROR_MESSAGES, errorMessage } from '../../errors';
  import { useWorkspace } from "../../workspace/context";
  const { backend, projectDetail, addFilterCondition, createReadScope } = useWorkspace();

  const reads = createReadScope();
  const NO_SEARCH_TEXT = 'This cell has no text to search.';

  export let canSearchLogs = true;
  export let analysisBusy = false;
  export let projectId: string;
  export let rowIndex: number;
  export let columnId: string;
  export let preview: Cell | undefined;
  export let x: number;
  export let y: number;
  export let timeColumns: readonly string[] = [];

  const dispatch = createEventDispatcher<{
    investigate: import('../../analysis/logs').Investigation;
    close: { restoreFocus: boolean };
    notify: { message: string; tone: 'success' | 'error' };
    iocRule: CellLiteral;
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
  $: kind = preview?.kind ?? 'missing';
  $: filterable = kind !== 'null' && kind !== 'missing';
  $: searchable = filterable && (preview?.truncated || Boolean(normalizeSearchText(copyText(preview))));

  onDestroy(() => {
    alive = false;
    reads.dispose();
  });

  const close = (restoreFocus = false) => {
    if (closed) return;
    closed = true;
    dispatch('close', { restoreFocus });
  };
  const shouldRestoreFocus = (requested: boolean) => {
    const focused = document.activeElement;
    return requested && (focused === document.body || Boolean(menuEl?.contains(focused)));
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
      // Disabling the active menu item during a read can move focus to the body.
      const restoreFocus = inside || (busy && event.target === document.body && document.activeElement === document.body);
      if (restoreFocus) {
        event.preventDefault();
        event.stopPropagation();
      }
      close(restoreFocus);
      return;
    }
    if (!inside || event.altKey || event.ctrlKey || event.metaKey) return;
    const buttons = [...menuEl.querySelectorAll<HTMLButtonElement>('button:not(:disabled)')];
    const index = buttons.indexOf(document.activeElement as HTMLButtonElement);
    const next = menuItemIndex(event.key, index, buttons.length);
    if (next === null) return;
    event.preventDefault();
    buttons[next].focus();
  };

  const handleWindowFocus = (event: FocusEvent) => {
    if (!busy && menuEl && event.target instanceof Node && !menuEl.contains(event.target)) close();
  };

  const readValue = async (keyboard: boolean) => {
    const owner = { projectId, rowIndex, columnId };
    const current = () => alive && !closed && projectId === owner.projectId
      && rowIndex === owner.rowIndex && columnId === owner.columnId
      && $projectDetail?.project.meta.id === owner.projectId;
    if (busy || !current()) return;
    busy = true;
    try {
      if (!preview?.truncated) return { value: copyText(preview), kind: exactKind(preview), current };
      const api = $backend;
      if (!api) throw new Error('The full cell value is unavailable.');
      const full = await reads.run('cell', api, requestId => api.getCell({ ...owner, requestId, tableFormats: tableFormats($projectDetail) }));
      if (!current()) return;
      if (full.truncated || full.kind === 'null' || full.kind === 'missing' || typeof full.text !== 'string') {
        throw new Error('The full cell value is unavailable.');
      }
      return { value: full.text, kind: exactKind(full), current };
    } catch (error) {
      if (!current()) return;
      console.error(error);
      const message = errorMessage(error) === ERROR_MESSAGES.datetimeFormatsChanged
        ? ERROR_MESSAGES.datetimeFormatsChanged : 'Failed to load the full cell value.';
      dispatch('notify', { message, tone: 'error' });
      close(shouldRestoreFocus(keyboard));
    }
  };

  const copyValue = async (event: MouseEvent) => {
    if (busy || kind === 'missing') return;
    const copy = beginCopy();
    const keyboard = event.detail === 0;
    const cell = await readValue(keyboard);
    if (!cell?.current()) return;
    try {
      const copied = await copy(cell.value, cell.current);
      if (!cell.current()) return;
      if (copied) dispatch('notify', { message: 'Copied cell value.', tone: 'success' });
    } catch (error) {
      console.error(error);
      if (!cell.current()) return;
      dispatch('notify', { message: 'Failed to copy cell value.', tone: 'error' });
    }
    close(shouldRestoreFocus(keyboard));
  };

  const withFullValue = async (event: MouseEvent | undefined, use: (literal: CellLiteral) => void, opensDialog = false) => {
    if (!filterable) return;
    const keyboard = event?.detail === 0;
    const cell = await readValue(keyboard);
    if (!cell?.current()) return;
    const literal = cellLiteral(projectId, columnId, cell.value, cell.kind);
    close(shouldRestoreFocus(keyboard || opensDialog));
    use(literal);
  };

  const applyFilter = (op: 'eq' | 'ne', event?: MouseEvent) => withFullValue(event, cell =>
    addFilterCondition(cell.columnId, op, cell.value, cell.kind));

  const searchValue = (across = false, event?: MouseEvent) => {
    if (!searchable) return;
    return withFullValue(event, ({ value, kind }) => {
      if (across && (analysisBusy || !canSearchLogs)) return;
      if (!normalizeSearchText(value)) {
        dispatch('notify', { message: NO_SEARCH_TEXT, tone: 'error' });
        return;
      }
      if (!fitsSearchLimit(value)) {
        dispatch('notify', { message: 'This cell exceeds the 64 KiB search query limit.', tone: 'error' });
        return;
      }
      if (across) {
        dispatch('investigate', { mode: 'search', value: kind === 'array' || kind === 'object' ? { cell: value } : value });
      } else addFilterCondition('', 'contains', value);
    }, across);
  };

  const createIocRule = (event?: MouseEvent) => withFullValue(event, cell => dispatch('iocRule', cell));
</script>

<svelte:window
  on:mousedown={handleWindowMouseDown}
  on:keydown|capture={handleWindowKeydown}
  on:focusin={handleWindowFocus}
/>

<div
  class="popover cell-context-menu"
  bind:this={menuEl} use:dismissOnLayoutChange={inside => close(shouldRestoreFocus(inside || busy))}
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
      title={searchable ? 'Add a contains rule for this literal value in the search columns' : NO_SEARCH_TEXT} on:click={(event) => searchValue(false, event)}>
      Search
    </button>
    <button type="button" role="menuitem" aria-haspopup="dialog" disabled={busy || analysisBusy || !searchable || !canSearchLogs}
      title={canSearchLogs ? '' : 'No source logs are open.'} on:click={(event) => searchValue(true, event)}>Search across logs…</button>
    <div class="context-menu-separator" role="separator"></div>
    <button type="button" role="menuitem" disabled={busy || !filterable}
      title={filterable ? '' : 'Null and missing cells have no filter value.'} on:click={(event) => applyFilter('eq', event)}>
      Filter in
    </button>
    <button type="button" role="menuitem" disabled={busy || !filterable}
      title={filterable ? '' : 'Null and missing cells have no filter value.'} on:click={(event) => applyFilter('ne', event)}>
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
    <button type="button" role="menuitem" aria-haspopup="dialog" disabled={busy || analysisBusy} on:click={() => dispatch('nearby')}>
      Show nearby events…
    </button>
  {/if}
</div>

<style>
  .cell-context-menu { max-height: calc(100vh - 16px); overflow-y: auto; overscroll-behavior: contain; }
</style>
