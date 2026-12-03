<script lang="ts">
  import { createEventDispatcher, onDestroy, onMount } from 'svelte';
  import { NEARBY_DURATIONS, nearbyColumnChoices } from '../../nearbyEvents';
  import type { NearbyIntent, NearbyMinutes } from '../../nearbyEvents';
  import { useWorkspace } from '../../workspaceContext';

  export let projectId: string;
  export let rowIndex: number;
  export let timeColumns: readonly string[];

  const { projectDetail, columnLabels } = useWorkspace();
  const dispatch = createEventDispatcher<{ cancel: void; submit: NearbyIntent }>();
  let dialog: HTMLDialogElement;
  let columnId = timeColumns[0];
  let minutes: NearbyMinutes = NEARBY_DURATIONS[0].minutes;

  $: labels = new Map(nearbyColumnChoices($projectDetail?.columns ?? timeColumns, $columnLabels)
    .map(({ id, label }) => [id, label]));

  onMount(() => dialog.showModal());
  onDestroy(() => { if (dialog?.open) dialog.close(); });

  const cancel = () => {
    dialog.close();
    dispatch('cancel');
  };

  const submit = () => {
    if (!dialog.open || !timeColumns.includes(columnId)) return;
    dialog.close();
    dispatch('submit', { projectId, rowIndex, columnId, minutes });
  };
</script>

<!-- The native dialog keeps keyboard focus and pointer input inside the modal. -->
<!-- svelte-ignore a11y_no_noninteractive_element_interactions -->
<dialog class="nearby-events-dialog" bind:this={dialog} aria-labelledby="nearby-events-title"
  on:cancel|preventDefault={cancel} on:keydown|stopPropagation>
  <form on:submit|preventDefault={submit}>
    <h2 id="nearby-events-title">Show nearby events</h2>
    <label>
      Time column
      <select aria-label="Time column" bind:value={columnId}>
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
      <button type="submit" class="primary">Open new tab</button>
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
