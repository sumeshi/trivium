<script lang="ts">
  import PanelHeader from '../PanelHeader.svelte';
  import { closeModal, modal } from '../../utils/dialogBackdrop';
  import { createEventDispatcher } from 'svelte';
  import type { Backend } from '../../backend';
  import type { OpenLogsPayload } from '../../generated/engine';
  import type { LoadProjectResponse } from '../../types';
  import type { Investigation, OpenLog, RowTarget } from '../../analysis/logs';
  import LogSearch from './LogSearch.svelte';
  import LogOptions from './LogOptions.svelte';
  import RowComparison from './RowComparison.svelte';

  export let investigation: Investigation;
  export let projectDetail: LoadProjectResponse;
  export let backend: Backend;
  export let logs: OpenLog[];
  export let closing: boolean;
  const dispatch = createEventDispatcher<{ close: void; jump: RowTarget; submit: OpenLogsPayload }>();
  let dialog: HTMLDialogElement;
  let matches: OpenLog[] | null = null;
  $: timeline = investigation.mode === 'timeline' || !!matches;
  const comparing = investigation.mode === 'compare';
  const dismiss = () => {
    closeModal(dialog);
    dispatch('close');
  };
  const submit = (event: CustomEvent<OpenLogsPayload>) => {
    dismiss();
    dispatch('submit', event.detail);
  };
</script>

<dialog class="investigation" class:comparing aria-labelledby="investigation-title" bind:this={dialog}
  use:modal={{ closing, dismiss, initialFocus: dialog }}>
  <PanelHeader id="investigation-title" title={comparing ? 'Compare rows' : timeline ? 'Unified timeline' : 'Search across logs'}
    on:click={dismiss} />
  {#if investigation.mode === 'compare'}
    <RowComparison snapshot={investigation.rows} {projectDetail} {backend}
      on:jump={event => { dismiss(); dispatch('jump', event.detail); }} />
  {:else if !timeline}
    <LogSearch {backend} {logs} projectId={projectDetail.project.meta.id} literal={investigation.value ?? ''}
      on:submit={submit} on:merge={event => { dialog.focus({ preventScroll: true }); matches = event.detail; }} />
  {:else}
    <LogOptions {backend} logs={matches ?? logs} {projectDetail} literal={investigation.value ?? ''} on:submit={submit} />
  {/if}
</dialog>

<style>
  dialog {
    width: min(660px, 92vw);
    max-height: 90vh;
    font-size: 12px;
  }
  dialog.comparing { width: min(1120px, 92vw); }
  dialog[open] { display: flex; flex-direction: column; gap: 12px; }
  dialog :global(.controls) { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; }
  dialog:not(.comparing) :global(.dialog-actions > [role=status]) { flex: 1; line-height: 1.25; }
  dialog :global(.scroll) { overflow: auto; min-height: 80px; }
  dialog:not(.comparing) :global(.scroll) { scroll-padding-top: 2lh; }
  dialog :global(label) { display: inline-flex; gap: 5px; align-items: center; }
  dialog :global(table) { border-collapse: separate; border-spacing: 0; width: 100%; text-align: left; }
  dialog :global(th), dialog :global(td) { padding: 7px; border-bottom: 1px solid var(--border); vertical-align: top; }
  dialog:not(.comparing) :global(td) { vertical-align: middle; overflow-wrap: anywhere; }
  dialog:not(.comparing) :global(.count) { width: 104px; text-align: right; white-space: nowrap; font-variant-numeric: tabular-nums; }
  dialog :global(th) { background: var(--surface); position: sticky; top: 0; }
  dialog :global(.value) { font-family: var(--font-mono); white-space: pre-wrap; overflow-wrap: anywhere; user-select: text; }
  dialog :global([role=alert]) { color: var(--danger); }
</style>
