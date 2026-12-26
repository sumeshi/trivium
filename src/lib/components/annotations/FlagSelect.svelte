<script lang="ts">
  import { createEventDispatcher } from 'svelte';
  import { isTabKey, menuItemIndex } from '../../utils/keyboard';
  import { placePopover } from '../../utils/popoverPosition';
  import { FLAG_OPTIONS } from '../../table/state';
  import type { FlagSymbol } from '../../types';

  export let value: string = 'safe';
  export let disabled = false;

  const dispatch = createEventDispatcher<{ change: FlagSymbol }>();

  let expanded = false;
  let fromEnd = false;
  let rootEl: HTMLDivElement;
  let triggerEl: HTMLButtonElement;

  const options = (menu: HTMLElement) =>
    [...menu.querySelectorAll<HTMLButtonElement>('[role="option"]:not(:disabled)')];

  const openMenu = (end = false) => {
    if (disabled || expanded) return;
    fromEnd = end;
    expanded = true;
  };

  const closeMenu = (restoreFocus = false) => {
    expanded = false;
    if (restoreFocus) triggerEl.focus({ preventScroll: true });
  };

  const selectValue = (next: FlagSymbol) => {
    closeMenu(true);
    if (next !== value) dispatch('change', next);
  };

  function showMenu(menu: HTMLUListElement) {
    const position = () => {
      const { top, left } = placePopover(triggerEl.getBoundingClientRect(), menu.getBoundingClientRect(),
        { width: window.innerWidth, height: window.innerHeight });
      menu.style.top = top + 'px';
      menu.style.left = left + 'px';
    };
    const closeOutside = (event: Event) => {
      if (event.target instanceof Node && !rootEl.contains(event.target)) closeMenu();
    };
    const controller = new AbortController();
    const { signal } = controller;
    document.addEventListener('click', closeOutside, { signal });
    document.addEventListener('focusin', closeOutside, { signal });
    window.addEventListener('scroll', position, { capture: true, signal });
    window.addEventListener('resize', position, { signal });
    position();
    const available = options(menu);
    (available.find(option => option.getAttribute('aria-selected') === 'true')
      ?? (fromEnd ? available.at(-1) : available[0]))?.focus({ preventScroll: true });
    return { destroy: () => controller.abort() };
  }

  const dismissOnEscape = (event: KeyboardEvent) => {
    if (event.key !== 'Escape' || !expanded) return false;
    event.preventDefault();
    event.stopPropagation();
    closeMenu(true);
    return true;
  };

  const handleTriggerKey = (event: KeyboardEvent) => {
    if (dismissOnEscape(event) || event.altKey || event.ctrlKey || event.metaKey) return;
    if (event.key !== 'ArrowDown' && event.key !== 'ArrowUp') return;
    event.preventDefault();
    openMenu(event.key === 'ArrowUp');
  };

  const handleListKey = (event: KeyboardEvent) => {
    if (dismissOnEscape(event) || event.altKey || event.ctrlKey || event.metaKey) return;
    if (isTabKey(event)) { closeMenu(true); return; }
    const available = options(event.currentTarget as HTMLUListElement);
    const current = available.indexOf(document.activeElement as HTMLButtonElement);
    const next = menuItemIndex(event.key, current, available.length);
    if (next === null) return;
    event.preventDefault();
    available[next].focus();
  };

  $: activeOption = FLAG_OPTIONS.find((option) => option.value === value);
  $: triggerLabel = activeOption ? `Select flag severity: ${activeOption.label}`
    : `Invalid flag: ${value || '(empty)'}. Choose a severity.`;
</script>

<div
  class={`flag-select flag-${value}`}
  data-flag={value}
  bind:this={rootEl}
>
  <button
    type="button"
    class={`flag-select-trigger flag-${value}`}
    aria-haspopup="listbox"
    aria-expanded={expanded}
    aria-label={triggerLabel}
    title={activeOption ? undefined : `Invalid flag: ${value || '(empty)'}. Choose a severity.`}
    on:click|stopPropagation={() => expanded ? closeMenu(true) : openMenu()}
    on:keydown={handleTriggerKey}
    disabled={disabled}
    bind:this={triggerEl}
  >
    <span class="flag-select-label">
      <span class="flag-icon">{activeOption?.hint ?? '!'}</span>
      <span class="flag-label">{activeOption?.label ?? 'Invalid'}</span>
    </span>
    <span class="flag-caret" aria-hidden="true">▾</span>
  </button>
  {#if expanded}
    <ul
      class="popover flag-select-menu"
      role="listbox"
      aria-label="Flag options"
      use:showMenu
      on:keydown={handleListKey}
    >
      {#each FLAG_OPTIONS as option}
        <li>
          <button
            type="button"
            role="option"
            aria-selected={option.value === value}
            tabindex="-1"
            class={`flag-option flag-${option.value} ${option.value === value ? 'selected' : ''}`}
            on:click|stopPropagation={() => selectValue(option.value)}
            disabled={disabled}
          >
            <span class="flag-icon">{option.hint}</span>
            <span class="flag-label">{option.label}</span>
          </button>
        </li>
      {/each}
    </ul>
  {/if}
</div>

<style>
  .flag-select-trigger, .flag-option {
    display: flex;
    align-items: center;
    gap: 6px;
    width: 100%;
    font-weight: 600;
    cursor: pointer;
  }
  .flag-select-trigger {
    justify-content: space-between;
    padding: 4px 7px;
    border: 1px solid var(--border);
    border-radius: 4px;
    background: var(--surface);
    color: var(--fg);
    font-size: 11px;
    transition: border 0.15s ease, background 0.15s ease, color 0.15s ease, box-shadow 0.15s ease;
  }
  .flag-select-trigger:disabled { opacity: 0.6; cursor: not-allowed; }
  .flag-select-label { display: flex; align-items: center; gap: 8px; }
  .flag-icon { font-size: 0.95rem; font-weight: 600; }
  .flag-label { font-size: 10.5px; }
  .flag-caret { font-size: 0.8rem; opacity: 0.7; }
  .flag-select-menu {
    position: fixed;
    z-index: 200;
    width: max-content;
    min-width: min(132px, calc(100vw - 16px));
    max-width: calc(100vw - 16px);
    max-height: min(240px, calc(100vh - 16px));
    overflow-y: auto;
    display: flex;
    flex-direction: column;
    gap: 4px;
    padding: 3px;
    border-radius: 4px;
  }
  .flag-option {
    padding: 5px 7px;
    border: 1px solid transparent;
    border-radius: 8px;
    background: transparent;
  }
  .flag-safe:not(.selected) { color: var(--flag-safe-text); }
  .flag-suspicious:not(.selected) { color: var(--flag-suspicious-text); }
  .flag-critical:not(.selected) { color: var(--flag-critical-text); }
  .flag-select-trigger.flag-safe {
    border-color: color-mix(in srgb, var(--positive) 30%, transparent);
    background: var(--positive-soft);
  }
  .flag-select-trigger.flag-suspicious {
    border-color: color-mix(in srgb, var(--warning) 30%, transparent);
    background: var(--warning-soft);
  }
  .flag-select-trigger.flag-critical {
    border-color: color-mix(in srgb, var(--danger) 35%, transparent);
    background: var(--danger-soft);
  }
  button:focus-visible {
    outline: 2px solid color-mix(in srgb, var(--accent) 55%, transparent);
    outline-offset: 2px;
  }
</style>
