<script lang="ts">
  import { createEventDispatcher, onDestroy, onMount } from 'svelte';
  import type { CellKind } from '../../types';

  import { copyText } from '../../ipcValues';
  import { writeClipboard } from '../../clipboard';
  import { normalizeSearchText } from '../../searchScope';
  import { useWorkspace } from "../../workspaceContext";
  import { NEARBY_DURATIONS, nearbyScopeColumns } from '../../nearbyEvents';
  import type { NearbyIntent, NearbyMinutes } from '../../nearbyEvents';
  const { backend, projectDetail, columnLabels, search, addFilterCondition, createReadScope } = useWorkspace();

  const reads = createReadScope();
  const MAX_SEARCH_BYTES = 64 * 1024;
  const NO_SEARCH_TEXT = 'This cell has no text to search.';

  export let projectId: string;
  export let rowIndex: number;
  export let columnId: string;
  export let preview: string;
  export let truncated: boolean;
  export let kind: CellKind;
  export let x: number;
  export let y: number;
  export let nearbyActive = false;
  export let timeColumns: readonly string[] = [];

  const dispatch = createEventDispatcher<{
    close: void;
    notify: { message: string; tone: 'success' | 'error' };
    iocRule: { projectId: string; columnId: string; value: string };
    nearby: NearbyIntent;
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
  let timeColumn = timeColumns[0] ?? '';
  let matchColumnId = '';

  onDestroy(() => {
    alive = false;
    reads.dispose();
  });

  const close = () => { closed = true; dispatch('close'); };

  const placeMenu = () => {
    if (!menuEl) return;
    const margin = 8;
    const rect = menuEl.getBoundingClientRect();
    left = x + rect.width + margin > window.innerWidth ? Math.max(margin, x - rect.width) : x;
    top = y + rect.height + margin > window.innerHeight ? Math.max(margin, y - rect.height) : y;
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
    if (event.key === 'Escape') {
      event.preventDefault();
      close();
    }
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
      close();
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
      close();
      return null;
    }
  };

  const applyFilter = async (op: 'eq' | 'ne') => {
    if (busy) return;
    busy = true;
    const value = await resolveValue();
    if (value === null) return;
    // The menu belongs to the project and row it was opened for. A project
    // switch must not add a condition built from another project's cell.
    if (!alive || $projectDetail?.project.meta.id !== projectId) {
      close();
      return;
    }
    addFilterCondition(columnId, op, value);
    close();
  };

  const copyValue = async () => {
    if (busy || kind === 'missing') return;
    busy = true;
    const value = await resolveValue();
    if (value === null) return;
    try {
      await writeClipboard(value);
      if (!alive) return;
      dispatch('notify', { message: 'Copied cell value.', tone: 'success' });
    } catch (error) {
      console.error(error);
      if (!alive) return;
      dispatch('notify', { message: 'Failed to copy cell value.', tone: 'error' });
    }
    close();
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

  const searchValue = () => {
    if (!searchable) return;
    return withFullValue(value => {
      // Match what the single-line search input displays and submits.
      const query = normalizeSearchText(value.replace(/\r\n?|\n/g, ' '));
      if (!query) {
        dispatch('notify', { message: NO_SEARCH_TEXT, tone: 'error' });
        return;
      }
      if (query.length > MAX_SEARCH_BYTES || new TextEncoder().encode(query).byteLength > MAX_SEARCH_BYTES) {
        dispatch('notify', { message: 'This cell exceeds the 64 KiB search query limit.', tone: 'error' });
        return;
      }
      search.set(query);
      document.querySelector<HTMLInputElement>('input[aria-label="Search rows"]')?.focus();
    });
  };

  const createIocRule = () => withFullValue((value, { projectId, columnId }) => {
    dispatch('iocRule', { projectId, columnId, value });
  });

  const showNearby = (minutes: NearbyMinutes) => {
    if (busy || !timeColumn || closed) return;
    dispatch('nearby', {
      projectId, rowIndex, columnId: timeColumn, minutes,
      ...(matchColumnId ? { matchColumnId } : {}),
    });
    close();
  };
</script>

<svelte:window
  on:mousedown={handleWindowMouseDown}
  on:keydown={handleWindowKeydown}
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
  {#if !nearbyActive}
  <button
    type="button"
    role="menuitem"
    disabled={busy || !filterable}
    title={filterable ? '' : 'Null and missing cells have no filter value.'}
    on:click={() => applyFilter('eq')}
  >
    Filter in
  </button>
  <button
    type="button"
    role="menuitem"
    disabled={busy || !filterable}
    title={filterable ? '' : 'Null and missing cells have no filter value.'}
    on:click={() => applyFilter('ne')}
  >
    Filter out
  </button>
  <button type="button" role="menuitem" disabled={busy || !searchable}
    title={searchable ? 'Use this value as the search query' : NO_SEARCH_TEXT} on:click={searchValue}>
    Search
  </button>
  {/if}
  <button type="button" role="menuitem" disabled={busy || kind === 'missing'}
    title={kind === 'missing' ? 'This field is missing; there is no value to copy.' : ''} on:click={copyValue}>
    Copy value
  </button>
  {#if !nearbyActive}
  <button type="button" role="menuitem" disabled={busy || !filterable}
    title={filterable ? 'Create a Critical IOC rule from this exact value.' : 'Null and missing cells have no IOC rule value.'}
    on:click={createIocRule}>
    Create IOC rule…
  </button>
  {/if}
  {/if}
  {#if timeColumns.length}
    <div class="nearby-actions" class:with-cell-actions={Boolean(columnId)}>
      <span class="nearby-menu-label">Nearby events</span>
      {#if timeColumns.length > 1}
        <select aria-label="Time column" bind:value={timeColumn}>
          {#each timeColumns as column}
            <option value={column}>{$columnLabels.get(column) ?? column}</option>
          {/each}
        </select>
      {:else}
        <span class="nearby-menu-column" title={$columnLabels.get(timeColumn) ?? timeColumn}>{$columnLabels.get(timeColumn) ?? timeColumn}</span>
      {/if}
      <label class="nearby-scope-setting">
        <span>Scope</span>
        <select aria-label="Nearby event scope" bind:value={matchColumnId}>
          <option value="">Entire file</option>
          <optgroup label="Same value in">
            {#each nearbyScopeColumns($projectDetail?.columns ?? [], $columnLabels) as column (column.id)}
              <option value={column.id}>{column.label}</option>
            {/each}
          </optgroup>
        </select>
      </label>
      <div class="nearby-durations">
        {#each NEARBY_DURATIONS as duration}
          <button type="button" role="menuitem" disabled={busy}
            title={matchColumnId ? 'Show events with the same value in this column' : 'Show events in the entire file'}
            on:click={() => showNearby(duration.minutes)}>{duration.label}</button>
        {/each}
      </div>
    </div>
  {/if}
</div>

<style>
  .cell-context-menu { max-height: calc(100vh - 16px); overflow-y: auto; overscroll-behavior: contain; }
  .nearby-actions { display: grid; gap: 4px; padding: 4px; min-width: 0; }
  .nearby-actions.with-cell-actions { margin-top: 3px; border-top: 1px solid var(--border); }
  .nearby-menu-label { color: var(--fg); font-size: 11px; font-weight: 600; }
  .nearby-menu-column { color: var(--muted); font-size: 10.5px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .nearby-actions select { width: 100%; max-width: 220px; }
  .nearby-scope-setting { display: flex; align-items: center; gap: 5px; color: var(--muted); font-size: 10.5px; }
  .nearby-scope-setting select { width: auto; flex: 1; min-width: 0; }
  .nearby-durations { display: flex; gap: 3px; }
  .nearby-durations button { white-space: nowrap; border: 1px solid var(--border); padding: 3px 5px; }
</style>
