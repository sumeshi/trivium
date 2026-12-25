<script lang="ts">
  import { createEventDispatcher, onDestroy, tick } from 'svelte';
  import { cycleFocus, isTabKey } from '../../utils/keyboard';
  import type { AppCloseState } from '../../workspace/appClose';

  export let phase: AppCloseState['phase'];
  export let message: string;
  export let startupError = false;
  const dispatch = createEventDispatcher<{ keepOpen: void; retry: void }>();
  let dialog: HTMLElement;
  let details: HTMLParagraphElement;
  const previousFocus = document.activeElement as HTMLElement | null;
  const focusButtons = () => [...dialog.querySelectorAll<HTMLButtonElement>('button:not(:disabled)')];
  const syncFocus = async () => {
    await tick();
    if (!dialog) return;
    const buttons = focusButtons();
    if (!buttons.some(button => button === document.activeElement)) {
      (buttons[0] ?? dialog).focus({ preventScroll: true });
    }
  };
  const keyboard = (event: KeyboardEvent) => {
    event.stopPropagation();
    if (!isTabKey(event) || event.altKey || event.ctrlKey || event.metaKey) return;
    event.preventDefault();
    const stops: HTMLElement[] = focusButtons();
    if (details.scrollHeight > details.clientHeight) stops.unshift(details);
    cycleFocus(stops.length ? stops : [dialog], event.shiftKey);
  };

  onDestroy(() => {
    void tick().then(() => {
      if (previousFocus?.isConnected && previousFocus !== document.body) previousFocus.focus?.({ preventScroll: true });
    });
  });
  $: if (dialog && phase) void syncFocus();
</script>

<div class="dialog-backdrop close-backdrop">
  <!-- The modal owns its keyboard focus loop. -->
  <div class="dialog-surface close-dialog" bind:this={dialog} role="alertdialog" aria-modal="true"
    aria-labelledby="app-close-title" aria-describedby="app-close-message" tabindex="-1" on:keydown={keyboard}>
    <h3 id="app-close-title">{startupError ? 'Could not prepare the app' : phase === 'failed' || phase === 'recovering' ? 'Could not close safely' : 'Closing Trivium'}</h3>
    <p id="app-close-message" bind:this={details} tabindex="-1">{message}</p>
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
  #app-close-message { max-height: 40vh; overflow: auto; overflow-wrap: anywhere; }
  .close-actions { display: flex; justify-content: flex-end; gap: 8px; margin-top: 14px; }
</style>
