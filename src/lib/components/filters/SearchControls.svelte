<script lang="ts">
  import Icon from '../Icon.svelte';
  import PanelHeader from '../PanelHeader.svelte';
  import { createEventDispatcher, tick } from 'svelte';
  import { useWorkspace } from '../../workspace/context';
  import { RULES_FEATURES, SEARCH_EXAMPLES, SEARCH_PLACEHOLDER, SEARCH_SYNTAX_HELP } from '../../filters/searchHelp';
  import { createCompositionGuard } from '../../utils/keyboard';
  import { columnLabelList } from '../../columns/columnLabelFilter';
  import ColumnList from './ColumnList.svelte';
  import { filterText } from '../../utils/textareaText';
  import PatternPicker from '../patterns/PatternPicker.svelte';
  const { search, searchColumns, projectDetail, columnLabels, patternSnippets, addPatternSnippet, removePatternSnippet } = useWorkspace();
  const dispatch = createEventDispatcher<{ open: void; submit: void }>();
  const searchComposition = createCompositionGuard();
  const popoverGap = 5;
  let searchToolsEl: HTMLDivElement | null = null;
  let scopeOpen = false;
  let helpOpen = false;
  let patternsOpen = false;
  let patternDirty = false;
  let patternPicker: PatternPicker | undefined;
  let scopeTrigger: HTMLButtonElement | null = null;
  let helpTrigger: HTMLButtonElement | null = null;
  let patternsTrigger: HTMLButtonElement | null = null;
  let searchInput: HTMLTextAreaElement | null = null;
  let popoverAbove = false;
  let popoverBounds = '';
  $: columns = $projectDetail?.columns ?? [];
  $: selectedNames = columnLabelList($searchColumns, $columnLabels) || 'all data columns';
  $: scopeLabel = $searchColumns.length === 0 ? 'All columns' : $searchColumns.length === 1
    ? selectedNames : `${$searchColumns.length} columns`;
  $: scopeTriggerLabel = `Choose search columns: ${scopeLabel}`;
  $: scopeTitle = `Search columns: ${selectedNames}. Applies to text and patterns.`;
  $: if (scopeOpen || helpOpen || patternsOpen) fitPopovers();

  const fitPopovers = () => {
    if (!searchToolsEl || (!scopeOpen && !helpOpen && !patternsOpen)) return;
    const anchor = searchToolsEl.getBoundingClientRect();
    const project = searchToolsEl.closest('.project-view')?.getBoundingClientRect();
    const right = Math.min(anchor.right, project?.right ?? window.innerWidth, window.innerWidth);
    const width = Math.max(0, right - Math.max(0, project?.left ?? 0));
    const below = Math.min(project?.bottom ?? window.innerHeight, window.innerHeight) - anchor.bottom - popoverGap;
    const above = anchor.top - Math.max(0, project?.top ?? 0) - popoverGap;
    popoverAbove = below < anchor.height && above > below;
    const height = Math.max(0, popoverAbove ? above : below);
    popoverBounds = `--popover-width:${width}px;--popover-height:${height}px;--popover-right:${anchor.right - right}px;`;
  };

  const keepPatternOpen = () => patternDirty || blocksPatternNavigation();
  export function close(): void {
    if (!keepPatternOpen()) scopeOpen = helpOpen = patternsOpen = false;
  }
  export function dismissPopover(): boolean {
    if (!scopeOpen && !helpOpen && !patternsOpen) return false;
    if (keepPatternOpen()) return true;
    const trigger = scopeOpen ? scopeTrigger : patternsOpen ? patternsTrigger : helpTrigger;
    close();
    trigger?.focus({ preventScroll: true });
    return true;
  }
  export function focusInput(): void { searchInput?.focus({ preventScroll: true }); }
  // Let close drain the accepted save before checking whether its draft remains.
  export function hasUnsavedPattern(): boolean { return patternDirty && !blocksPatternNavigation(); }
  export function blocksPatternNavigation(): boolean { return patternPicker?.blocksProjectNavigation() === true; }
  export async function focusUnsavedPattern(): Promise<void> {
    // Let the navigation click reach the outside-click handler before reopening.
    await new Promise<void>(resolve => requestAnimationFrame(() => resolve()));
    if (!patternDirty || !searchToolsEl?.isConnected) return;
    scopeOpen = helpOpen = false;
    patternsOpen = true;
    dispatch('open');
    await tick();
    searchToolsEl?.querySelector<HTMLElement>('.pattern-form input, .pattern-form textarea')?.focus();
  }
  const toggleSearchColumn = (column: string) => {
    searchColumns.update((current) => current.includes(column)
      ? current.filter((item) => item !== column) : [...current, column]);
  };
  const openSearchPopover = (kind: 'scope' | 'help' | 'patterns') => {
    if (keepPatternOpen()) return;
    const next = kind === 'scope' ? !scopeOpen : kind === 'help' ? !helpOpen : !patternsOpen;
    scopeOpen = kind === 'scope' && next;
    helpOpen = kind === 'help' && next;
    patternsOpen = kind === 'patterns' && next;
    if (next) dispatch('open');
  };
  const outside = (event: MouseEvent) => {
    // A picker action can replace its own button with an editor before this
    // document listener runs. The dispatch path still identifies that click
    // as internal even after its target has been detached by Svelte.
    if ((scopeOpen || helpOpen || patternsOpen) && searchToolsEl && !event.composedPath().includes(searchToolsEl)) close();
  };
  const handleFocusout = (event: FocusEvent) => {
    if (event.relatedTarget instanceof Node && !searchToolsEl?.contains(event.relatedTarget)) close();
  };
  const handleSearchKeydown = (event: KeyboardEvent) => {
    if (event.key !== 'Enter' || event.shiftKey || searchComposition.blocksShortcut(event)) return;
    event.preventDefault();
    dispatch('submit');
  };
  const clearSearch = () => { $search = ''; focusInput(); };
  const removePatternChip = (id: string, event?: MouseEvent) => {
    const source = event?.currentTarget as HTMLElement | null | undefined;
    const active = typeof document !== 'undefined' ? document.activeElement as HTMLElement | null : null;
    const ownsFocus = Boolean(source && active && (active === source
      || (typeof source.contains === 'function' && source.contains(active))));
    const index = $patternSnippets.findIndex(snippet => snippet.id === id);
    removePatternSnippet(id);
    if (!ownsFocus) return;
    void (async () => {
      await tick();
      const buttons = searchToolsEl && typeof searchToolsEl.querySelectorAll === 'function'
        ? [...searchToolsEl.querySelectorAll<HTMLElement>('.pattern-chip button')]
        : [];
      if (!buttons.length) {
        searchInput?.focus({ preventScroll: true });
        return;
      }
      buttons[Math.min(Math.max(index, 0), buttons.length - 1)]?.focus({ preventScroll: true });
    })();
  };
</script>

<svelte:document on:click={outside} />
<svelte:window on:resize={fitPopovers} />

<div class="search-controls" class:popover-above={popoverAbove} bind:this={searchToolsEl}
  style={popoverBounds} style:--popover-gap={`${popoverGap}px`} on:focusout={handleFocusout}>
  <div class="search-field" role="search" aria-label="Search table rows">
    <Icon name="search" className="search-icon" />
    <textarea rows="1" wrap="off" role="searchbox" placeholder={SEARCH_PLACEHOLDER} aria-label="Search rows"
      title={SEARCH_SYNTAX_HELP}
      bind:this={searchInput} use:filterText={{ value: $search, edit: search.set }}
      on:compositionstart={searchComposition.start} on:compositionend={searchComposition.end}
      on:keydown={handleSearchKeydown}></textarea>
    {#if $search}
      <button type="button" class="search-clear" aria-label="Clear search" title="Clear search" on:click={clearSearch}><Icon name="close" size={14} /></button>
    {/if}
    {#if $patternSnippets.length}
      <div class="pattern-chips" aria-label="Active search patterns">
        {#each $patternSnippets as snippet (snippet.id)}
          <span class="pattern-chip" title={`${snippet.format.name}\n${snippet.format.pattern}\nSearch in: ${selectedNames}`}>
            <span>{snippet.format.name}</span>
            <button type="button" aria-label={`Remove pattern ${snippet.format.name}`} title={`Remove ${snippet.format.name}`}
              on:click={(event) => removePatternChip(snippet.id, event)}><Icon name="close" size={14} /></button>
          </span>
        {/each}
      </div>
    {/if}
    <button type="button" class="patterns-trigger" bind:this={patternsTrigger} aria-label="Choose search patterns" title="Choose regular expression patterns"
      aria-controls="search-pattern-menu" aria-expanded={patternsOpen} class:active={patternsOpen}
      on:click={() => openSearchPopover('patterns')}>Patterns <span aria-hidden="true">▾</span></button>
    <button type="button" class="scope-chip scope-trigger" bind:this={scopeTrigger} aria-label={scopeTriggerLabel}
      aria-controls="search-column-menu" aria-expanded={scopeOpen} class:active={scopeOpen}
      title={scopeTitle}
      on:click={() => openSearchPopover('scope')}>
      <span class="scope-current">{scopeLabel}</span>
      <span aria-hidden="true">▾</span>
    </button>
    <button type="button" class="search-help-trigger" bind:this={helpTrigger} aria-label="Search syntax help" title="Search syntax and examples"
      aria-controls="search-syntax-help" aria-expanded={helpOpen} on:click={() => openSearchPopover('help')}>?</button>
  </div>
  {#if scopeOpen}
    <div class="popover search-popover scope-panel" id="search-column-menu" role="group" aria-label="Search columns">
      <PanelHeader compact title="Search columns" closeLabel="Close search columns" closeTitle="Close" on:click={dismissPopover} />
      <button type="button" class="all-search-columns" class:active={$searchColumns.length === 0}
        on:click={() => searchColumns.set([])}>All data columns</button>
      <ColumnList {columns} labels={$columnLabels} selection={new Set($searchColumns)} prefix="search-column"
        searchLabel="Find a search column" toggle={toggleSearchColumn} />
    </div>
  {:else if helpOpen}
    <div class="popover search-popover search-help" id="search-syntax-help" role="note" aria-label="Search syntax">
      <PanelHeader compact title="Search syntax" closeLabel="Close search syntax" closeTitle="Close" on:click={dismissPopover} />
      <p>Case-insensitive text search.</p>
      <dl>
        {#each SEARCH_EXAMPLES as [query, meaning]}
          <dt><code>{query}</code></dt><dd>{meaning}</dd>
        {/each}
      </dl>
      <p>Use <strong>Filter → Rules</strong> for {RULES_FEATURES}.</p>
    </div>
  {/if}
  {#if patternsOpen || patternDirty}
    <div class="popover search-popover" id="search-pattern-menu" role="group" aria-label="Search patterns" hidden={!patternsOpen}>
      <PanelHeader compact title="Patterns" closeLabel="Close search patterns" closeTitle="Close" on:click={dismissPopover} />
      <PatternPicker bind:this={patternPicker} bind:dirty={patternDirty} on:choose={(event) => { addPatternSnippet(event.detail); patternsOpen = false; searchInput?.focus(); }} />
    </div>
  {/if}
</div>

<style>
  .search-controls { position: relative; flex: 1 1 240px; min-width: 240px; }
  .search-field { width: 100%; }
  .search-clear { border: 0; background: transparent; color: var(--muted); padding: 0 2px; font-size: 15px; cursor: pointer; }
  .search-clear:hover { color: var(--fg); }
  .scope-trigger { display: inline-flex; align-items: center; gap: 5px; border: 0; cursor: pointer; color: var(--muted); white-space: nowrap; }
  .scope-current { min-width: 0; overflow: hidden; text-overflow: ellipsis; }
  .scope-trigger > span:last-child { flex-shrink: 0; }
  .scope-trigger:hover, .scope-trigger.active { color: var(--fg); background: var(--surface-weak); }
  .search-help-trigger { display: inline-flex; align-items: center; justify-content: center; flex: 0 0 23px; width: 23px; height: 23px; border: 1px solid var(--border); border-radius: 50%; padding: 0; background: transparent; color: var(--muted); font-size: 11px; margin-right: 5px; }
  .search-help-trigger:hover { color: var(--fg); border-color: var(--accent-border); }
  .patterns-trigger { display: inline-flex; align-items: center; gap: 4px; flex: 0 0 auto; height: 25px; padding: 0 5px; border: 1px solid transparent; border-radius: 4px; background: transparent; color: var(--muted); font: inherit; font-size: 11px; white-space: nowrap; }
  .patterns-trigger:hover, .patterns-trigger.active { color: var(--accent); background: var(--surface-weak); }
  .scope-trigger, .pattern-chips { min-width: min(15%, 54px); }
  .pattern-chips { display: flex; align-items: center; gap: 3px; max-width: 40%; overflow-x: auto; scroll-padding-inline: min(16px, 25%); scrollbar-width: thin; }
  .pattern-chip { display: inline-flex; min-width: min(54px, 100%); align-items: center; gap: 3px; padding: 1px 3px 1px 5px; border: 1px solid var(--accent-border); border-radius: 4px; color: var(--fg); background: var(--accent-soft); font-size: 10px; }
  .pattern-chip > span { max-width: 90px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .pattern-chip button { display: inline-flex; flex: none; align-items: center; justify-content: center; width: 16px; height: 18px; border: 0; padding: 0; color: var(--fg); background: transparent; }
  .search-popover { position: absolute; top: calc(100% + var(--popover-gap)); right: var(--popover-right, 0px); width: min(430px, calc(100vw - 30px), var(--popover-width, 100vw)); max-height: var(--popover-height); overflow-y: auto; overscroll-behavior: contain; z-index: 45; padding: 9px; font-size: 11px; }
  .popover-above .search-popover { top: auto; bottom: calc(100% + var(--popover-gap)); }
  .search-popover p { margin: 5px 0; color: var(--muted); line-height: 1.5; }
  .search-popover code { font-family: var(--font-mono); color: var(--fg); }
  .search-help dl { display: grid; grid-template-columns: max-content minmax(0, 1fr); gap: 5px 9px; margin: 8px 0; }
  .search-help dt, .search-help dd { margin: 0; }
  .search-help dd { color: var(--muted); }
  .search-help strong { white-space: nowrap; }
  .all-search-columns { width: 100%; padding: 5px 7px; text-align: left; border: 1px solid var(--border); border-radius: 4px; background: transparent; color: var(--fg); font-size: 11px; margin: 4px 0 7px; }
  .all-search-columns.active { border-color: var(--accent-border); background: var(--accent-soft); }
  .scope-panel :global(.column-list) { max-height: min(300px, 40vh); }
  button:focus-visible { outline: var(--focus-ring); outline-offset: 1px; }
</style>
