<script lang="ts">
  import { createEventDispatcher, onDestroy, onMount, tick } from 'svelte';
  import { isTabKey } from '../../utils/keyboard';
  import { FLAG_OPTIONS } from '../../table/state';
  import type { FlagSymbol } from '../../types';

  export let value: string = 'safe';
  export let disabled = false;

  const dispatch = createEventDispatcher<{ change: FlagSymbol }>();

  let expanded = false;
  let rootEl: HTMLDivElement | null = null;
  let triggerEl: HTMLButtonElement | null = null;
  let menuEl: HTMLUListElement | null = null;
  let menuPosition: { top: number; left: number; width: number } | null = null;

  const options = () => [...(menuEl?.querySelectorAll<HTMLButtonElement>('[role="option"]:not(:disabled)') ?? [])];
  const openMenu = async (fromEnd = false) => {
    if (disabled || expanded) return;
    expanded = true;
    updateMenuPosition();
    attachGlobalPositionListeners();
    await tick();
    if (!expanded || !menuEl?.isConnected) return;
    const available = options();
    (available.find(option => option.getAttribute('aria-selected') === 'true')
      ?? (fromEnd ? available.at(-1) : available[0]))?.focus({ preventScroll: true });
  };

  const closeMenu = (restoreFocus = false) => {
    if (!expanded) return;
    expanded = false;
    detachGlobalPositionListeners();
    if (restoreFocus) triggerEl?.focus({ preventScroll: true });
  };

  const toggleExpanded = () => {
    if (expanded) closeMenu(true);
    else void openMenu();
  };

  const selectValue = (next: FlagSymbol) => {
    closeMenu(true);
    if (next !== value) dispatch('change', next);
  };

  const closeOutside = (event: Event) => {
    if (event.target instanceof Node && !rootEl?.contains(event.target)) closeMenu();
  };

  const updateMenuPosition = () => {
    if (!triggerEl) return;
    const rect = triggerEl.getBoundingClientRect();
    menuPosition = {
      top: rect.bottom + 6,
      left: rect.left,
      width: rect.width,
    };
  };

  const handleWindowScroll = () => {
    if (!expanded) {
      return;
    }
    updateMenuPosition();
  };

  const attachGlobalPositionListeners = () => {
    window.addEventListener('scroll', handleWindowScroll, true);
    window.addEventListener('resize', handleWindowScroll);
  };

  const detachGlobalPositionListeners = () => {
    window.removeEventListener('scroll', handleWindowScroll, true);
    window.removeEventListener('resize', handleWindowScroll);
  };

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
    void openMenu(event.key === 'ArrowUp');
  };

  const handleListKey = (event: KeyboardEvent) => {
    if (dismissOnEscape(event) || event.altKey || event.ctrlKey || event.metaKey) return;
    if (isTabKey(event)) { closeMenu(true); return; }
    const available = options();
    if (!available.length) return;
    const current = available.indexOf(document.activeElement as HTMLButtonElement);
    const next = event.key === 'ArrowDown' ? (current + 1) % available.length
      : event.key === 'ArrowUp' ? (current > 0 ? current - 1 : available.length - 1)
      : event.key === 'Home' ? 0 : event.key === 'End' ? available.length - 1 : null;
    if (next === null) return;
    event.preventDefault();
    available[next]?.focus();
  };

  onMount(() => {
    document.addEventListener('click', closeOutside);
    document.addEventListener('focusin', closeOutside);
  });

  onDestroy(() => {
    document.removeEventListener('click', closeOutside);
    document.removeEventListener('focusin', closeOutside);
    detachGlobalPositionListeners();
  });

  $: activeOption = FLAG_OPTIONS.find((option) => option.value === value);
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
    aria-label={activeOption ? 'Select flag severity' : `Invalid flag: ${value || '(empty)'}. Choose a severity.`}
    title={activeOption ? undefined : `Invalid flag: ${value || '(empty)'}. Choose a severity.`}
    on:click|stopPropagation={toggleExpanded}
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
  {#if expanded && menuPosition}
    <ul
      class="popover flag-select-menu"
      role="listbox"
      aria-label="Flag options"
      bind:this={menuEl}
      on:keydown={handleListKey}
      style={`top:${menuPosition.top}px; left:${menuPosition.left}px; width:${menuPosition.width}px;`}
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
