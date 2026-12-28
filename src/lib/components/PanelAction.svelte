<script lang="ts">
  import Icon from './Icon.svelte';
  import type { IconName } from './icons';

  export let icon: IconName;
  export let label: string;
  export let title: string | undefined = undefined;
  export let element: HTMLButtonElement | undefined = undefined;
  export let descriptionId: string | undefined = undefined;
  export let disabled = false;
</script>

<button {...$$restProps} type="button" class="icon-button" class:remove={icon === 'delete'} class:dialog-close={icon === 'close'} bind:this={element}
  aria-label={label} aria-describedby={descriptionId} title={title ?? label} {disabled} on:click on:keydown>
  <Icon name={icon} />
</button>

<style>
  button { display: inline-grid; place-items: center; flex: 0 0 29px; width: 29px; height: 27px; border-radius: 4px; color: var(--fg); }
  button.dialog-close { color: var(--muted); width: 26px; height: 26px; flex-basis: 26px; }
  button:hover:not(:disabled, [aria-disabled="true"]) { color: var(--fg); background: var(--hover); }
  .remove:hover:not(:disabled, [aria-disabled="true"]) { color: var(--danger); background: var(--danger-soft); }
  button:focus-visible { outline: var(--focus-ring); outline-offset: -2px; }
  button:disabled, button[aria-disabled="true"] { opacity: .45; cursor: default; }
</style>
