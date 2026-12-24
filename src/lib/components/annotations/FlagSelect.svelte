<script lang="ts">
  import { createEventDispatcher, onDestroy, onMount, tick } from 'svelte';
  import { isTabKey } from '../../utils/keyboard';
  import { placePopover, type PopoverPosition } from '../../utils/popoverPosition';
  import { FLAG_OPTIONS } from '../../table/state';
  import type { FlagSymbol } from '../../types';

  export let value: string = 'safe';
  export let disabled = false;

  const dispatch = createEventDispatcher<{ change: FlagSymbol }>();

  let expanded = false;
  let rootEl: HTMLDivElement | null = null;
  let triggerEl: HTMLButtonElement | null = null;
  let menuEl: HTMLUListElement | null = null;
  let menuPosition: PopoverPosition | null = null;
  let menuMinWidth = 0;
  const estimatedMenuHeight = () => FLAG_OPTIONS.length * 36 + Math.max(0, FLAG_OPTIONS.length - 1) * 4 + 12;

  const options = () => [...(menuEl?.querySelectorAll<HTMLButtonElement>('[role="option"]:not(:disabled)') ?? [])];
  const openMenu = async (fromEnd = false) => {
    if (disabled || expanded) return;
    expanded = true;
    updateMenuPosition();
    attachGlobalPositionListeners();
    await tick();
    if (!expanded || !menuEl?.isConnected) return;
    updateMenuPosition();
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

  const measureMenu = () => {
    if (!menuEl) return null;
    const style = (menuEl as HTMLElement).style;
    const previousWidth = style?.width;
    const previousHeight = style?.maxHeight;
    const previousMinWidth = style?.minWidth;
    if (style) {
      style.width = '';
      style.maxHeight = '';
      style.minWidth = '';
    }
    const computedMinWidth = typeof getComputedStyle === 'function'
      ? parseFloat(getComputedStyle(menuEl).minWidth) || 0 : 0;
    const rect = menuEl.getBoundingClientRect();
    const width = Math.max(rect.width || 0, menuEl.scrollWidth || 0, computedMinWidth);
    const height = Math.max(rect.height || 0, menuEl.scrollHeight || 0);
    if (style) {
      style.width = previousWidth ?? '';
      style.maxHeight = previousHeight ?? '';
      style.minWidth = previousMinWidth ?? '';
    }
    return width > 0 ? { width, height, minWidth: computedMinWidth } : null;
  };

  const updateMenuPosition = () => {
    if (!triggerEl) return;
    const rect = triggerEl.getBoundingClientRect();
    const width = rect.width ?? Math.max(0, (rect.right ?? rect.left) - rect.left);
    const height = rect.height ?? Math.max(0, rect.bottom - (rect.top ?? rect.bottom));
    const measured = measureMenu();
    menuMinWidth = measured?.minWidth ?? 0;
    const viewport = typeof window !== 'undefined'
      ? { width: window.innerWidth, height: window.innerHeight } : { width: 0, height: 0 };
    menuPosition = placePopover({
      left: rect.left,
      top: rect.top ?? rect.bottom - height,
      right: rect.right ?? rect.left + width,
      bottom: rect.bottom,
      width,
      height,
    }, {
      width: measured?.width ?? width,
      height: measured?.height ?? estimatedMenuHeight(),
    }, viewport, { gap: 6, margin: 8 });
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
      style={`top:${menuPosition.top}px; left:${menuPosition.left}px; width:${menuPosition.width}px; min-width:${Math.min(menuMinWidth, menuPosition.width)}px; max-height:${Math.min(240, menuPosition.maxHeight)}px;`}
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
