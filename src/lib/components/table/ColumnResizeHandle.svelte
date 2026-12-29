<script lang="ts">
  import { createEventDispatcher, onDestroy } from 'svelte';
  import { MIN_DATA_WIDTH, MAX_DATA_WIDTH } from '../../table/state';
  import { trackMouseDrag } from '../../utils/mouseDrag';

  export let label: string;
  export let width: number;
  export let minWidth = MIN_DATA_WIDTH;
  export let maxWidth = MAX_DATA_WIDTH;
  export let tabIndex = -1;
  const dispatch = createEventDispatcher<{ resize: { width: number }; fit: void; resizing: boolean }>();
  let start: { x: number; width: number; stop: () => void } | null = null;
  let pendingWidth = width;
  let frame: number | null = null;
  $: clamp = (value: number) => Math.min(maxWidth, Math.max(minWidth, Math.round(value)));
  $: displayedWidth = clamp(width);
  const resize = (value: number, original = width) => {
    // Returning to the starting position restores the preference even when the viewport clips it.
    const visible = clamp(value);
    const next = visible === clamp(original) ? original : visible;
    if (next !== width) dispatch('resize', { width: next });
  };
  const publish = () => { frame = null; if (start) resize(pendingWidth, start.width); };
  const cleanup = () => {
    start?.stop();
    window.removeEventListener('keydown', cancel);
    if (frame !== null) cancelAnimationFrame(frame);
    frame = null;
    if (start) {
      start = null;
      dispatch('resizing', false);
    }
  };
  const move = (event: MouseEvent) => {
    if (!start) return;
    pendingWidth = clamp(start.width) + event.clientX - start.x;
    if (frame === null) frame = requestAnimationFrame(publish);
  };
  const finish = () => {
    if (!start) return;
    const original = start.width;
    cleanup();
    resize(pendingWidth, original);
  };
  const cancel = (event: KeyboardEvent) => {
    if (event.key !== 'Escape' || !start) return;
    event.preventDefault();
    pendingWidth = start.width;
    finish();
  };
  const begin = (event: MouseEvent) => {
    if (event.button !== 0) return;
    event.preventDefault();
    event.stopPropagation();
    cleanup();
    start = { x: event.clientX, width, stop: trackMouseDrag(move, finish) };
    pendingWidth = width;
    window.addEventListener('keydown', cancel);
    dispatch('resizing', true);
  };
  const fit = (event: MouseEvent | KeyboardEvent) => {
    event.preventDefault(); event.stopPropagation();
    cleanup();
    dispatch('fit');
  };
  const keydown = (event: KeyboardEvent) => {
    if (event.key === 'Escape' && start) {
      cancel(event); event.stopPropagation(); return;
    }
    if (event.altKey || event.ctrlKey || event.metaKey) return;
    if (event.key === 'Enter') { fit(event); return; }
    const step = event.shiftKey ? 1 : 10;
    const next = event.key === 'ArrowLeft' ? displayedWidth - step
      : event.key === 'ArrowRight' ? displayedWidth + step
      : event.key === 'Home' ? minWidth
      : event.key === 'End' ? maxWidth : null;
    if (next === null) return;
    event.preventDefault();
    event.stopPropagation();
    resize(next);
  };
  onDestroy(cleanup);
</script>

<div class="column-resize-handle" role="slider"
  aria-orientation="horizontal" aria-label={`Resize column ${label}`}
  aria-valuemin={minWidth} aria-valuemax={maxWidth} aria-valuenow={displayedWidth}
  aria-valuetext={`${displayedWidth} pixels`}
  title={`Resize ${label} (drag or arrow keys); double-click or Enter to fit visible rows`} aria-keyshortcuts="Enter"
  draggable="false" tabindex={tabIndex}
  on:mousedown={begin} on:dblclick={fit} on:keydown={keydown} on:keydown on:focusin on:click|stopPropagation></div>

<style>
  .column-resize-handle {
    position: absolute; inset: 0 0 0 auto; width: 7px; height: 100%;
    padding: 0; margin: 0; border: 0; border-radius: 0; background: transparent;
    cursor: col-resize; touch-action: none; z-index: 2;
  }
  .column-resize-handle::after {
    content: ''; position: absolute; top: 6px; bottom: 6px; right: 2px; width: 1px;
    background: var(--border); opacity: 0;
  }
  .column-resize-handle:hover::after, .column-resize-handle:focus-visible::after { opacity: 1; background: var(--accent-fill-border); }
  .column-resize-handle:focus-visible { outline: 1px solid var(--accent); outline-offset: -2px; }
</style>
