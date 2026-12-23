<script lang="ts">
  import { createEventDispatcher, onDestroy, onMount, tick } from 'svelte';
  import { isTabKey } from '../../utils/keyboard';
  import type { AppCloseState } from '../../workspace/appClose';

  export let phase: AppCloseState['phase'];
  export let message: string;
  export let startupError = false;
  const dispatch = createEventDispatcher<{ keepOpen: void; retry: void }>();
  let dialog: HTMLElement;
  let previousFocus: HTMLElement | null = null;
  let capturedFocus = false;
  let mounted = false;
  let focusRevision = 0;

  const focusButtons = () => dialog
    ? [...dialog.querySelectorAll<HTMLButtonElement>('button:not(:disabled)')]
    : [];
  const captureFocus = () => {
    if (capturedFocus) return;
    capturedFocus = true;
    const active = document.activeElement as HTMLElement | null;
    if (active && active !== document.body && typeof active.focus === 'function') previousFocus = active;
  };
  const focusDialog = () => {
    if (!dialog) return;
    (focusButtons()[0] ?? dialog).focus({ preventScroll: true });
  };
  const syncFocus = async () => {
    const revision = ++focusRevision;
    await tick();
    if (revision !== focusRevision || !dialog) return;
    const buttons = focusButtons();
    const active = document.activeElement;
    if (!buttons.length) {
      if (active !== dialog) dialog.focus({ preventScroll: true });
    } else if (active === dialog || !dialog.contains(active)) {
      buttons[0].focus({ preventScroll: true });
    }
  };
  const restoreFocus = () => {
    focusRevision += 1;
    const target = previousFocus;
    previousFocus = null;
    if (!target?.isConnected || typeof target.focus !== 'function') return;
    target.focus({ preventScroll: true });
    if (document.activeElement !== target) {
      // The workspace may still be leaving `inert` in this same update.
      void tick().then(() => {
        if (target.isConnected) target.focus({ preventScroll: true });
      });
    }
  };
  const keyboard = (event: KeyboardEvent) => {
    event.stopPropagation();
    if (!isTabKey(event) || event.altKey || event.ctrlKey || event.metaKey) return;
    const items = focusButtons();
    const active = document.activeElement;
    if (!items.length) {
      event.preventDefault();
      dialog.focus({ preventScroll: true });
      return;
    }
    const first = items[0], last = items.at(-1)!;
    if (active === dialog || !items.includes(active as HTMLButtonElement)) {
      event.preventDefault();
      (event.shiftKey ? last : first).focus({ preventScroll: true });
    } else if (event.shiftKey && active === first) {
      event.preventDefault();
      last.focus({ preventScroll: true });
    } else if (!event.shiftKey && active === last) {
      event.preventDefault();
      first.focus({ preventScroll: true });
    }
  };

  onMount(() => {
    captureFocus();
    mounted = true;
    focusDialog();
  });
  onDestroy(restoreFocus);
  $: if (mounted && dialog && phase) void syncFocus();
</script>

<div class="dialog-backdrop close-backdrop">
  <!-- The modal owns its keyboard focus loop. -->
  <div class="dialog-surface close-dialog" bind:this={dialog} role="alertdialog" aria-modal="true"
    aria-labelledby="app-close-title" aria-describedby="app-close-message" tabindex="-1" on:keydown={keyboard}>
    <h3 id="app-close-title">{startupError ? 'Could not prepare the app' : phase === 'failed' || phase === 'recovering' ? 'Could not close safely' : 'Closing Trivium'}</h3>
    <p id="app-close-message">{message}</p>
    {#if phase === 'failed' && !startupError}
      <p>Keep the app open to check your changes before trying again.</p>
    {/if}
    <div class="close-actions dialog-actions">
      {#if !startupError && phase === 'failed'}
        <button type="button" class="ghost" on:click={() => dispatch('keepOpen')}>Keep open</button>
      {/if}
      {#if phase === 'failed' || startupError}
        <button type="button" class="primary" on:click={() => dispatch('retry')}>{startupError ? 'Retry' : 'Try closing again'}</button>
      {/if}
    </div>
  </div>
</div>

<style>
  .close-backdrop { z-index: 260; }
  .close-dialog { width: min(440px, calc(100vw - 32px)); padding: 20px; }
  h3 { margin: 0 0 10px; font-size: 1rem; }
  p { margin: 8px 0; font-size: 12px; line-height: 1.5; }
  .close-actions { display: flex; justify-content: flex-end; gap: 8px; margin-top: 14px; }
</style>
