<script lang="ts">
  import { createEventDispatcher, onDestroy, onMount, tick } from 'svelte';
  import PanelAction from '../PanelAction.svelte';
  import { copyWithFeedback } from '../../utils/clipboard';
  import { isTabKey } from '../../utils/keyboard';

  export let label: string;
  export let sourcePath: string | null = null;
  export let x: number;
  export let y: number;
  export let canCloseOthers = true;
  export let canCloseRight = false;
  export let disabled = false;
  export let analysisBusy = false;
  export let timelineDisabled = false;

  const dispatch = createEventDispatcher<{
    close: { restoreFocus: boolean };
    action: 'timeline' | 'close' | 'others' | 'right' | 'all';
  }>();
  let menu: HTMLDivElement;
  let left = x;
  let top = y;
  let alive = true;
  const close = (restoreFocus = false) => dispatch('close', { restoreFocus });
  const copyPath = () => {
    if (disabled || !sourcePath) return;
    void copyWithFeedback(sourcePath, 'Source path');
    close(true);
  };
  const choose = (action: 'timeline' | 'close' | 'others' | 'right' | 'all') => {
    if (disabled || action === 'timeline' && (analysisBusy || timelineDisabled)
      || action === 'others' && !canCloseOthers || action === 'right' && !canCloseRight) return;
    dispatch('action', action);
  };
  const outside = (event: MouseEvent) => {
    if (!menu?.contains(event.target as Node)) close();
  };
  const scrolling = (event: Event) => {
    if (!(event.target instanceof Node) || !menu?.contains(event.target)) close();
  };
  const keydown = (event: KeyboardEvent) => {
    if (event.key === 'Escape' || isTabKey(event)) {
      if (event.key === 'Escape') event.preventDefault();
      event.stopPropagation();
      close(true);
      return;
    }
    const buttons = [...menu.querySelectorAll<HTMLButtonElement>('button:not(:disabled)')];
    if (!buttons.length) return;
    const at = buttons.indexOf(document.activeElement as HTMLButtonElement);
    const next = event.key === 'ArrowDown' ? (at + 1) % buttons.length
      : event.key === 'ArrowUp' ? (at - 1 + buttons.length) % buttons.length
      : event.key === 'Home' ? 0 : event.key === 'End' ? buttons.length - 1 : null;
    if (next === null) return;
    event.preventDefault();
    event.stopPropagation();
    buttons[next]?.focus({ preventScroll: true });
  };
  const placeMenu = async () => {
    await tick();
    if (!alive || !menu?.isConnected) return;
    const bounds = menu.getBoundingClientRect();
    left = Math.max(8, Math.min(x, innerWidth - bounds.width - 8));
    top = Math.max(8, Math.min(y, innerHeight - bounds.height - 8));
    menu.querySelector<HTMLButtonElement>('button:not(:disabled)')?.focus({ preventScroll: true });
  };
  onMount(() => { void placeMenu(); });
  onDestroy(() => { alive = false; });
</script>

<svelte:window on:mousedown={outside} on:scroll|capture={scrolling} on:resize={() => close()} />

<div class="popover project-tab-context-menu" bind:this={menu} role="menu" aria-label={`Tab actions: ${label}`}
  style={`left: ${left}px; top: ${top}px;`} tabindex="-1" on:keydown={keydown}>
  <div class="tab-menu-header" role="presentation">
    <span class="tab-menu-label" title={sourcePath || label}>{label}</span>
    {#if sourcePath}
      <PanelAction icon="copy" role="menuitem" label="Copy source path" title={`Copy source path\n${sourcePath}`}
        {disabled} on:click={copyPath} />
    {/if}
  </div>
  <button type="button" role="menuitem" disabled={disabled} title="Close this tab" on:click={() => choose('close')}>Close</button>
  <button type="button" role="menuitem" disabled={disabled || !canCloseOthers} title="Close other tabs. Saved projects remain in Recent. Temporary views are discarded." on:click={() => choose('others')}>Close others</button>
  <button type="button" role="menuitem" disabled={disabled || !canCloseRight} title="Close tabs to the right. Saved projects remain in Recent. Temporary views are discarded." on:click={() => choose('right')}>Close tabs to the right</button>
  <button type="button" role="menuitem" disabled={disabled} title="Close all tabs. Saved projects remain in Recent. Temporary views are discarded." on:click={() => choose('all')}>Close all</button>
  <button type="button" role="menuitem" aria-haspopup="dialog" disabled={disabled || analysisBusy || timelineDisabled} on:click={() => choose('timeline')}>Unified timeline…</button>
</div>

<style>
  .project-tab-context-menu { position: fixed; z-index: 220; display: flex; flex-direction: column; min-width: min(176px, calc(100vw - 16px)); max-width: min(280px, calc(100vw - 16px)); max-height: calc(100vh - 16px); padding: 4px; overflow-y: auto; overscroll-behavior: contain; }
  .tab-menu-header { display: flex; align-items: center; gap: 6px; padding: 0 0 3px 7px; border-bottom: 1px solid var(--border); }
  .tab-menu-label { flex: 1; padding: 4px 0; overflow: hidden; white-space: nowrap; text-overflow: ellipsis; color: var(--muted); font-size: 11px; }
</style>
