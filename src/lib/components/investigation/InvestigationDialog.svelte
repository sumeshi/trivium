<script lang="ts">
  import { dismissOnBackdrop } from '../../utils/dialogBackdrop';
  import { createEventDispatcher, onMount, onDestroy } from 'svelte';
  import type { Backend } from '../../backend';
  import type { LoadProjectResponse } from '../../types';
  import { labelLogs, type Investigation, type OpenLog, type RowTarget } from '../../analysis/logs';
  import { useWorkspace } from '../../workspace/context';
  import LogSearch from './LogSearch.svelte';
  import LogOptions from './LogOptions.svelte';
  import RowComparison from './RowComparison.svelte';

  export let investigation: Investigation;
  export let projectDetail: LoadProjectResponse;
  export let backend: Backend;
  export let logs: OpenLog[];
  export let selected: number[];
  const dispatch = createEventDispatcher<{ close: void; jump: RowTarget; submit: import('../../generated/engine').OpenLogsPayload }>();
  const reads = useWorkspace().createReadScope();
  const readRow = (target: RowTarget) => reads.run('row', backend, requestId => backend.getRowCells({ ...target, requestId }));
  let dialog: HTMLDialogElement;
  const sources = labelLogs(logs);
  let matches: OpenLog[] | null = null;
  $: timeline = investigation.mode === 'timeline' || !!matches;
  const comparing = investigation.mode === 'compare';
  onMount(() => dialog.showModal());
  onDestroy(() => {
    reads.dispose();
    dialog?.close();
  });
</script>

<!-- svelte-ignore a11y_no_noninteractive_element_interactions -->
<dialog class="investigation" class:comparing aria-labelledby="investigation-title" bind:this={dialog}
  use:dismissOnBackdrop={() => dispatch('close')}
  on:cancel|preventDefault={() => dispatch('close')} on:keydown|stopPropagation>
  <header>
    <h2 id="investigation-title">{comparing ? 'Compare rows' : timeline ? 'Unified timeline' : 'Search across logs'}</h2>
    <button class="ghost compact-action" on:click={() => dispatch('close')}>Close</button>
  </header>
  {#if comparing}
    <RowComparison {projectDetail} {selected} {readRow} on:jump />
  {:else if !timeline}
    <LogSearch {backend} logs={sources} projectId={projectDetail.project.meta.id} literal={investigation.value ?? ''}
      on:submit on:merge={event => matches = event.detail} />
  {:else}
    <LogOptions {backend} logs={matches ?? sources} {projectDetail} columnId={investigation.columnId} literal={investigation.value ?? ''} on:submit />
  {/if}
</dialog>

<style>
  dialog {
    position: fixed;
    inset: 0;
    margin: auto;
    width: min(660px, 92vw);
    max-height: 90vh;
    padding: 16px;
    border: 1px solid var(--border-strong);
    border-radius: 10px;
    color: var(--fg);
    background: var(--surface);
    box-shadow: var(--shadow-strong);
    font-size: 12px;
  }
  dialog.comparing { width: min(1120px, 92vw); }
  dialog[open] { display: flex; flex-direction: column; gap: 12px; }
  dialog::backdrop { background: color-mix(in srgb, var(--bg) 65%, transparent); }
  header, dialog :global(.controls) { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; }
  h2 { font-size: 16px; margin: 0 auto 0 0; }
  dialog :global(.scroll) { overflow: auto; min-height: 80px; }
  dialog :global(label) { display: inline-flex; gap: 5px; align-items: center; }
  dialog :global(summary) { cursor: pointer; color: var(--accent); }
  dialog :global(.fields) { display: flex; flex-wrap: wrap; gap: 10px; padding: 8px; overflow-wrap: anywhere; }
  dialog :global(table) { border-collapse: separate; border-spacing: 0; width: 100%; text-align: left; }
  dialog :global(th), dialog :global(td) { padding: 7px; border-bottom: 1px solid var(--border); vertical-align: top; }
  dialog :global(th) { background: var(--surface); position: sticky; top: 0; }
  dialog :global(.value) { font-family: var(--font-mono); white-space: pre-wrap; overflow-wrap: anywhere; user-select: text; }
  dialog :global([role=alert]) { color: var(--danger); }
</style>
