<script lang="ts">
  export let message: string;
  export let retry: (() => void) | undefined = undefined;
</script>

<div class="panel-error">
  <p role="alert">{message}</p>
  {#if retry}
    <button type="button" class="ghost compact-action" on:click={retry}>Retry</button>
  {/if}
</div>

<style>
  .panel-error { display: flex; align-items: center; gap: 8px; }
  p { margin: 0; min-width: 0; overflow-wrap: anywhere; font-size: 11px; color: var(--danger); }
</style>
