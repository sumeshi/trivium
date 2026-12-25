<script lang="ts">
  import { dismissOnBackdrop, syncModal } from '../../utils/dialogBackdrop';
  import { createEventDispatcher, onDestroy, onMount } from 'svelte';
  import { get } from 'svelte/store';
  import { NEARBY_DURATIONS } from '../../analysis/nearbyEvents';
  import type { NearbyIntent, NearbyMinutes } from '../../analysis/nearbyEvents';
  import { useWorkspace } from '../../workspace/context';

  export let projectId: string;
  export let rowIndex: number;
  export let timeColumns: readonly string[];
  export let validTimeColumns: readonly string[];
  export let unloadedTimeColumns: readonly string[] = [];
  export let closing = false;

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

  $: choices = timeColumns.filter(column => availableColumns.has(column));
  $: if (active && dialog) syncModal(dialog, closing);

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

  const closeDialog = () => {
    active = false;
    reads?.dispose();
    reads = undefined;
    if (dialog?.open) dialog.close();
  };

  onMount(() => {
    if (checking) void resolveTimeColumn();
  });
  onDestroy(closeDialog);

  const cancel = () => {
    closeDialog();
    dispatch('cancel');
  };

  const submit = () => {
    if (closing || checking || !dialog.open || !availableColumns.has(columnId)) return;
    closeDialog();
    dispatch('submit', { projectId, rowIndex, columnId, minutes });
  };
</script>

<!-- The native dialog keeps keyboard focus and pointer input inside the modal. -->
<!-- svelte-ignore a11y_no_noninteractive_element_interactions -->
<dialog class="nearby-events-dialog" bind:this={dialog} aria-labelledby="nearby-events-title"
  use:dismissOnBackdrop={cancel}
  on:cancel|preventDefault={cancel} on:keydown|stopPropagation>
  <form aria-busy={checking} on:submit|preventDefault={submit}>
    <h2 id="nearby-events-title">Show nearby events</h2>
    <label>
      Time column
      <select aria-label="Time column" bind:value={columnId} disabled={checking || !choices.length}>
        {#each choices as column}
          <option value={column}>{$columnLabels.get(column) ?? column}</option>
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
      <button type="button" class="ghost" on:click={cancel}>Cancel</button>
      <button type="submit" class="primary" disabled={checking || !availableColumns.has(columnId)}>{checking ? 'Checking timestamps…' : 'Open new tab'}</button>
    </div>
  </form>
</dialog>

<style>
  dialog {
    width: min(340px, calc(100vw - 32px));
  }
  form, label { display: grid; gap: 6px; }
  form { gap: 12px; }
  h2 { margin: 0; font-size: 1rem; }
  label { font-size: 12px; }
  select { width: 100%; }
  .dialog-status { margin: 0; font-size: 12px; color: var(--muted); }
  .dialog-actions { display: flex; justify-content: flex-end; gap: 6px; }
</style>
