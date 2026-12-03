<script lang="ts">
  import { createEventDispatcher, onDestroy, onMount } from 'svelte';
  import { get } from 'svelte/store';
  import { NEARBY_DURATIONS, nearbyColumnChoices } from '../../nearbyEvents';
  import type { NearbyIntent, NearbyMinutes } from '../../nearbyEvents';
  import { useWorkspace } from '../../workspaceContext';

  export let projectId: string;
  export let rowIndex: number;
  export let timeColumns: readonly string[];
  export let unloadedTimeColumns: readonly string[] = [];

  const { backend, projectDetail, columnLabels, createReadScope } = useWorkspace();
  const dispatch = createEventDispatcher<{ cancel: void; submit: NearbyIntent }>();
  let dialog: HTMLDialogElement;
  let columnId = timeColumns[0];
  let minutes: NearbyMinutes = NEARBY_DURATIONS[0].minutes;
  let checking = unloadedTimeColumns.length > 0;
  let active = true;
  let reads: ReturnType<typeof createReadScope> | undefined;

  $: labels = new Map(nearbyColumnChoices($projectDetail?.columns ?? timeColumns, $columnLabels)
    .map(({ id, label }) => [id, label]));

  const resolveTimeColumn = async () => {
    const api = get(backend);
    if (!api) {
      checking = false;
      return;
    }
    reads = createReadScope();
    try {
      const cells = await reads.run('nearby-time-column', api, requestId => api.getRowCells({
        projectId, rowIndex, columnIds: unloadedTimeColumns, requestId,
      }));
      if (!active || get(projectDetail)?.project.meta.id !== projectId) return;
      columnId = unloadedTimeColumns.find(column => cells[column]?.datetime_nanos != null) ?? columnId;
    } catch {
      // Preserve the existing choices for manual selection if the lookup fails.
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
    if (checking || !dialog.open || !timeColumns.includes(columnId)) return;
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
      <select aria-label="Time column" bind:value={columnId} disabled={checking}>
        {#each timeColumns as column}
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
    <div class="dialog-actions">
      <button type="button" on:click={cancel}>Cancel</button>
      <button type="submit" class="primary" disabled={checking}>{checking ? 'Checking timestamps…' : 'Open new tab'}</button>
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
  .dialog-actions { display: flex; justify-content: flex-end; gap: 6px; }
</style>
