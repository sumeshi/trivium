<script lang="ts">
  import PanelAction from './PanelAction.svelte';

  export let title: string;
  export let id: string | undefined = undefined;
  export let compact = false;
  export let divided = false;
  export let closeLabel = 'Close';
  export let closeTitle: string | undefined = undefined;
  export let closeButton: HTMLButtonElement | undefined = undefined;
  export let disabled = false;
</script>

<header class="panel-header" class:compact class:divided>
  <h3 {id} title={title}>{title}</h3>
  <PanelAction icon="close" label={closeLabel} title={closeTitle} bind:element={closeButton} {disabled} on:click />
</header>

<style>
  header { display: flex; flex: none; align-items: center; justify-content: space-between; gap: 8px; min-width: 0; }
  h3 { margin: 0; color: var(--fg); font-size: 1rem; overflow-wrap: anywhere; }
  .divided { padding: 10px 14px; border-bottom: 1px solid var(--border); }
  .compact { margin-bottom: 5px; }
  .compact h3 { font-size: 11px; font-weight: 600; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
</style>
