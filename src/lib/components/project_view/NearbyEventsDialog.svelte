<script lang="ts">
  import { createEventDispatcher, onDestroy, onMount } from 'svelte';
  import { get } from 'svelte/store';
  import { NEARBY_DURATIONS } from '../../nearbyEvents';
  import type { NearbyIntent, NearbyMinutes } from '../../nearbyEvents';
  import { columnPickerLabels } from '../../columnLabelFilter';
  import { useWorkspace } from '../../workspaceContext';

  export let projectId: string;
  export let rowIndex: number;
  export let timeColumns: readonly string[];
  export let validTimeColumns: readonly string[];
  export let unloadedTimeColumns: readonly string[] = [];

  const { backend, projectDetail, columnLabels, createReadScope } = useWorkspace();
  const dispatch = createEventDispatcher<{ cancel: void; submit: NearbyIntent }>();
  let dialog: HTMLDialogElement;
  let availableColumns = new Set(validTimeColumns);
  let columnId = timeColumns.find(column => availableColumns.has(column)) ?? '';
  let minutes: NearbyMinutes = NEARBY_DURATIONS[0].minutes;
  let checking = unloadedTimeColumns.length > 0;
  let lookupUnavailable = false;
  let active = true;
  let reads: ReturnType<typeof createReadScope> | undefined;

  $: labels = columnPickerLabels($projectDetail?.columns ?? timeColumns, $columnLabels);
  $: choices = timeColumns.filter(column => availableColumns.has(column));

  const resolveTimeColumn = async () => {
    const api = get(backend);
    if (!api) {
      lookupUnavailable = true;
      checking = false;
      return;
    }
    reads = createReadScope();
    try {
      const cells = await reads.run('nearby-time-column', api, requestId => api.getRowCells({
        projectId, rowIndex, columnIds: unloadedTimeColumns, requestId,
      }));
      if (!active || get(projectDetail)?.project.meta.id !== projectId) return;
      availableColumns = new Set([
        ...availableColumns,
        ...unloadedTimeColumns.filter(column => cells[column]?.datetime_nanos != null),
      ]);
      columnId ||= timeColumns.find(column => availableColumns.has(column)) ?? '';
    } catch {
      if (active) lookupUnavailable = true;
    } finally {
      if (active) checking = false;
    }
  };

  const stopLookup = () => {
    active = false;
    reads?.dispose();
    reads = undefined;
  };

  onMount(() => {
    dialog.showModal();
    if (checking) void resolveTimeColumn();
  });
  onDestroy(() => {
    stopLookup();
    if (dialog?.open) dialog.close();
  });

  const cancel = () => {
    stopLookup();
    dialog.close();
    dispatch('cancel');
  };

  const submit = () => {
    if (checking || !dialog.open || !availableColumns.has(columnId)) return;
    dialog.close();
    dispatch('submit', { projectId, rowIndex, columnId, minutes });
  };
</script>

<!-- The native dialog keeps keyboard focus and pointer input inside the modal. -->
<!-- svelte-ignore a11y_no_noninteractive_element_interactions -->
<dialog class="nearby-events-dialog" bind:this={dialog} aria-labelledby="nearby-events-title"
  on:cancel|preventDefault={cancel} on:keydown|stopPropagation>
  <form aria-busy={checking} on:submit|preventDefault={submit}>
    <h2 id="nearby-events-title">Show nearby events</h2>
    <label>
      Time column
      <select aria-label="Time column" bind:value={columnId} disabled={checking || !choices.length}>
        {#each choices as column}
          <option value={column}>{labels.get(column) ?? column}</option>
        {/each}
      </select>
    </label>
    <label>
      Range
      <select aria-label="Range" bind:value={minutes}>
        {#each NEARBY_DURATIONS as duration}
          <option value={duration.minutes}>{duration.label}</option>
        {/each}
      </select>
    </label>
    {#if lookupUnavailable}
      <p class="dialog-status" role="status">Could not check all timestamps on this row.</p>
    {:else if !checking && !choices.length}
      <p class="dialog-status" role="status">This row has no valid timestamp.</p>
    {/if}
    <div class="dialog-actions">
      <button type="button" on:click={cancel}>Cancel</button>
      <button type="submit" class="primary" disabled={checking || !availableColumns.has(columnId)}>{checking ? 'Checking timestamps…' : 'Open new tab'}</button>
    </div>
  </form>
</dialog>

<style>
  dialog {
    position: fixed;
    inset: 0;
    margin: auto;
    width: min(340px, calc(100vw - 32px));
    padding: 16px;
    border: 1px solid var(--border-strong);
    border-radius: 8px;
    background: var(--surface);
    color: var(--fg);
    box-shadow: var(--shadow-strong);
  }
  dialog::backdrop { background: color-mix(in srgb, var(--bg) 65%, transparent); }
  form, label { display: grid; gap: 6px; }
  form { gap: 12px; }
  h2 { margin: 0; font-size: 14px; font-weight: 600; }
  label { font-size: 12px; }
  select { width: 100%; }
  .dialog-status { margin: 0; font-size: 12px; color: var(--muted); }
  .dialog-actions { display: flex; justify-content: flex-end; gap: 6px; }
</style>
