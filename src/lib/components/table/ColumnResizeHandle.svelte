<script lang="ts">
  import { createEventDispatcher, onDestroy } from 'svelte';
  import { MIN_DATA_WIDTH, MAX_DATA_WIDTH } from '../../table/state';

  export let label: string;
  export let width: number;
  export let minWidth = MIN_DATA_WIDTH;
  export let maxWidth = MAX_DATA_WIDTH;
  export let tabIndex = -1;
  const dispatch = createEventDispatcher<{ resize: { width: number }; fit: void; resizing: boolean }>();
  let start: { x: number; width: number } | null = null;
  let pendingWidth = width;
  let frame: number | null = null;
  const clamp = (value: number) => Math.min(maxWidth, Math.max(minWidth, Math.round(value)));
  const publish = () => { frame = null; dispatch('resize', { width: clamp(pendingWidth) }); };
  const cleanup = () => {
    window.removeEventListener('mousemove', move);
    window.removeEventListener('mouseup', finish);
    window.removeEventListener('keydown', cancel);
    window.removeEventListener('blur', finish);
    window.removeEventListener('trivium-pause-gestures', finish);
    if (frame !== null) cancelAnimationFrame(frame);
    frame = null;
    if (start) {
      start = null;
      dispatch('resizing', false);
    }
  };
  const move = (event: MouseEvent) => {
    if (!start) return;
    pendingWidth = clamp(start.width + event.clientX - start.x);
    if (frame === null) frame = requestAnimationFrame(publish);
  };
  const finish = () => {
    if (!start) return;
    const finalWidth = pendingWidth;
    cleanup();
    dispatch('resize', { width: clamp(finalWidth) });
  };
  const cancel = (event: KeyboardEvent) => {
    if (event.key !== 'Escape' || !start) return;
    event.preventDefault();
    const originalWidth = start.width;
    cleanup();
    dispatch('resize', { width: originalWidth });
  };
  const begin = (event: MouseEvent) => {
    if (event.button !== 0) return;
    event.preventDefault();
    event.stopPropagation();
    cleanup();
    start = { x: event.clientX, width };
    pendingWidth = width;
    dispatch('resizing', true);
    window.addEventListener('mousemove', move);
    window.addEventListener('mouseup', finish);
    window.addEventListener('keydown', cancel);
    window.addEventListener('blur', finish);
    window.addEventListener('trivium-pause-gestures', finish);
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
    const next = event.key === 'ArrowLeft' ? width - step
      : event.key === 'ArrowRight' ? width + step
      : event.key === 'Home' ? minWidth
      : event.key === 'End' ? maxWidth : null;
    if (next === null) return;
    event.preventDefault();
    event.stopPropagation();
    dispatch('resize', { width: clamp(next) });
  };
  onDestroy(cleanup);
</script>

<div class="column-resize-handle" role="slider"
  aria-orientation="horizontal" aria-label={`Resize column ${label}`}
  aria-valuemin={minWidth} aria-valuemax={maxWidth} aria-valuenow={Math.round(width)}
  aria-valuetext={`${Math.round(width)} pixels`}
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
