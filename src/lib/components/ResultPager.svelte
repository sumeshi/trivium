<script lang="ts">
  import { keepNavigationFocus } from '../utils/keyboard';
  import PanelAction from './PanelAction.svelte';

  export let label: string;
  export let item: string;
  export let offset: number;
  export let total: number;
  export let pageSize: number;
  export let blocked = false;
  export let move: (step: -1 | 1) => void;

  let controls: HTMLElement;
  $: end = Math.min(offset + pageSize, total);

  function navigate(event: MouseEvent, step: -1 | 1) {
    if (blocked) return;
    (event.currentTarget as HTMLButtonElement).focus({ preventScroll: true });
    move(step);
  }

  export function showPage(start: HTMLElement, changed = true) {
    void keepNavigationFocus(controls, start, changed ? start : undefined);
  }

  export function focus(options: FocusOptions) {
    controls.querySelector<HTMLButtonElement>('button:enabled')?.focus(options);
  }
</script>

<nav aria-label={label} bind:this={controls} tabindex="-1">
  <PanelAction icon="previous" label={`Previous ${item} page`} disabled={offset === 0}
    aria-disabled={blocked || undefined} on:click={event => navigate(event, -1)} />
  <span aria-live="polite">{(offset + 1).toLocaleString()}–{end.toLocaleString()} of {total.toLocaleString()}</span>
  <PanelAction icon="next" label={`Next ${item} page`} disabled={end >= total}
    aria-disabled={blocked || undefined} on:click={event => navigate(event, 1)} />
</nav>

<style>
  nav { display: flex; align-items: center; justify-content: center; gap: 4px; min-width: 0; color: var(--muted); font-size: 11px; font-variant-numeric: tabular-nums; }
  span { text-align: center; }
</style>
