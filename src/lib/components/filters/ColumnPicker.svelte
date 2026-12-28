<script lang="ts">
  import Icon from '../Icon.svelte';
  import PanelHeader from '../PanelHeader.svelte';
  import { createEventDispatcher } from 'svelte';
  import ColumnList from './ColumnList.svelte';

  export let columns: readonly string[];
  export let labels: ReadonlyMap<string, string>;
  export let selection: ReadonlySet<string>;
  export let inverted = false;
  export let disabled = false;
  export let open = false;
  export let id = 'visible-column-menu';
  export let heading = 'Visible columns';
  export let compact = false;
  export let label = compact ? '' : 'Columns';
  export let title: string | undefined = undefined;
  export let closeLabel: string | undefined = undefined;

  const dispatch = createEventDispatcher<{ open: void; change: Set<string> }>();
  let picker: HTMLDivElement;
  let trigger: HTMLButtonElement;

  $: selected = selection.size ? columns.reduce((n, col) => n + Number(selection.has(col)), 0) : 0;
  $: count = inverted ? columns.length - selected : selected;
  $: triggerLabel = title ?? 'Choose ' + heading.toLowerCase();

  function toggleColumn(column: string) {
    const next = new Set(selection);
    if (next.has(column)) next.delete(column);
    else next.add(column);
    dispatch('change', next);
  }

  function setAllColumns(visible: boolean) {
    const next = new Set(selection);
    for (const column of columns) {
      if (visible === inverted) next.delete(column);
      else next.add(column);
    }
    dispatch('change', next);
  }

  function dismiss() {
    open = false;
    trigger.focus({ preventScroll: true });
  }

  function showPanel(panel: HTMLDivElement) {
    if (compact) {
      const anchor = trigger.getBoundingClientRect();
      const below = window.innerHeight - anchor.bottom;
      const above = below < 340 && anchor.top > below;
      panel.style.position = 'fixed';
      panel.style.right = Math.max(8, Math.min(window.innerWidth - panel.offsetWidth - 8, window.innerWidth - anchor.right)) + 'px';
      panel.style.top = above ? 'auto' : anchor.bottom + 4 + 'px';
      if (above) panel.style.bottom = window.innerHeight - anchor.top + 4 + 'px';
      panel.style.maxHeight = Math.min(440, (above ? anchor.top : below) - 12) + 'px';
      panel.querySelector('input')?.focus({ preventScroll: true });
    }
    const outside = (event: Event) => {
      const target = event.target;
      if (!(target instanceof Node) || picker.contains(target)) return;
      // WebKit focuses the containing dialog before forwarding a label click.
      if (event.type === 'focusin' && target.contains(picker)) return;
      open = false;
    };
    const escape = (event: KeyboardEvent) => {
      if (event.key !== 'Escape' || event.defaultPrevented) return;
      event.preventDefault();
      event.stopPropagation();
      dismiss();
    };
    const controller = new AbortController();
    const { signal } = controller;
    document.addEventListener('click', outside, { signal });
    document.addEventListener('focusin', outside, { signal });
    document.addEventListener('keydown', escape, { capture: true, signal });
    if (compact) {
      const onLayoutChange = (event: Event) => {
        if (event.target instanceof Node && picker.contains(event.target)) return;
        if (panel.contains(document.activeElement)) dismiss();
        else open = false;
      };
      document.addEventListener('scroll', onLayoutChange, { capture: true, signal });
      window.addEventListener('resize', onLayoutChange, { signal });
    }
    return { destroy: () => controller.abort() };
  }
</script>

<div class="column-picker" bind:this={picker}>
  <button type="button" class="tool-button" class:compact bind:this={trigger}
    aria-expanded={open} aria-controls={id} aria-label={triggerLabel} title={triggerLabel} {disabled}
    on:click={() => {
      open = !open && dispatch('open', undefined, { cancelable: true });
    }}>
    <Icon name="columns" size={14} />
    {#if label}<span class="tool-label">{label}</span>{/if}
    <span class="count-chip">{count}/{columns.length}</span>
  </button>
  {#if open}
    <div class="popover column-panel" {id} use:showPanel role="group" aria-label={heading}>
      <PanelHeader compact title={heading} closeLabel={closeLabel ?? 'Close ' + heading.toLowerCase()}
        closeTitle="Close" on:click={dismiss} />
      <div class="column-actions">
        <button type="button" on:click={() => setAllColumns(true)}>Select all</button>
        <button type="button" on:click={() => setAllColumns(false)}>Deselect all</button>
      </div>
      <ColumnList {columns} {labels} {selection} {inverted} prefix={compact ? id : 'column'} toggle={toggleColumn} />
    </div>
  {/if}
</div>

<style>
  .compact { height: 29px; width: 100%; padding: 0 6px; gap: 4px; border-radius: 5px; }
  .compact .count-chip { min-width: 0; overflow: hidden; text-overflow: ellipsis; padding: 0 4px; }
  .column-panel { max-height: min(440px, 65vh); max-width: calc(100vw - 16px); text-align: left; }
  .column-actions { display: flex; gap: 6px; padding: 0 6px 7px; }
  .column-actions button {
    flex: 1; padding: 4px 5px; border: 1px solid var(--border); border-radius: 4px;
    background: var(--surface-weak); color: var(--fg); font-size: 11px;
  }
  .column-actions button:hover { border-color: var(--accent-border); }
  button:focus-visible { outline: var(--focus-ring); outline-offset: 1px; }
</style>
