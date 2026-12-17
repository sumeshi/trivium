<script lang="ts">
  const paths = {
    copy: 'M8 8h12v13H8zM16 8V3H3v13h5',
    edit: 'm15 4 5 5M4 20l5-1L21 7a2 2 0 0 0-5-5L4 14Z',
    delete: 'M3 6h18M9 6V3h6v3M5 6l1 15h12l1-15M10 10v7m4-7v7',
    reload: 'M20 7v5h-5M4 17v-5h5M6 7a7 7 0 0 1 12-2l2 7M4 12l2 7a7 7 0 0 0 12-2',
    close: 'M6 6l12 12M18 6 6 18',
    add: 'M12 4v16M4 12h16',
    load: 'M12 3v12m-4-4 4 4 4-4M4 18v3h16v-3',
    save: 'M12 16V4m-4 4 4-4 4 4M4 18v3h16v-3',
    filter: 'M4 4h16v4l-6 6v5l-4 2v-7L4 8Z',
    open: 'M14 4h6v6m0-6L10 14M10 5H4v15h15v-6',
  };
  export let icon: keyof typeof paths;
  export let label: string;
  export let title: string | undefined = undefined;
  export let element: HTMLButtonElement | undefined = undefined;
  export let descriptionId: string | undefined = undefined;
  export let disabled = false;
</script>

<button {...$$restProps} type="button" class="icon-button" class:remove={icon === 'delete'} class:dialog-close={icon === 'close'} bind:this={element}
  aria-label={label} aria-describedby={descriptionId} title={title ?? label} {disabled} on:click>
  <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"
    stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
    <path d={paths[icon]} />
  </svg>
</button>

<style>
  button { display: inline-grid; place-items: center; flex: 0 0 29px; width: 29px; height: 27px; border-radius: 4px; color: var(--fg); }
  button.dialog-close { color: var(--muted); width: 26px; height: 26px; flex-basis: 26px; }
  button:hover:not(:disabled) { color: var(--fg); background: var(--hover); }
  .remove:hover:not(:disabled) { color: var(--danger); background: var(--danger-soft); }
  button:focus-visible { outline: var(--focus-ring); outline-offset: -2px; }
  button:disabled { opacity: .45; }
</style>
