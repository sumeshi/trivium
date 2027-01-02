<script lang="ts">
  import Icon from '../Icon.svelte';
  import PanelAction from '../PanelAction.svelte';
  import { isHistoryShortcut, keepNavigationFocus } from '../../utils/keyboard';
  import { createEventDispatcher, onMount, onDestroy, tick } from 'svelte';
  import { FLAG_FILTER_OPTIONS } from '../../table/state';
  import { appendEmptyColumnRule } from '../../filters/appliedFilterSummary';
  import ColumnPicker from './ColumnPicker.svelte';
  import { addGroupColumn } from '../../analysis/grouping';
  import type { GroupGranularity, GroupPanelSettings, SavedGroupPanel, GroupSortDirection, GroupSortKey } from '../../analysis/grouping';
  import type { FlagFilterSelection } from '../../types';
  import { checkedFlags, isUnrestrictedFlagFilter, toggleFlagFilter } from '../../filters/flagFilters';
  import { showToast } from '../../utils/toast';
  import ConditionEditor from './ConditionEditor.svelte';
  import BookmarksMenu from '../annotations/BookmarksMenu.svelte';
  import BookmarkIcon from '../annotations/BookmarkIcon.svelte';
  import SearchControls from './SearchControls.svelte';
  import StatsPanel from '../analysis/StatsPanel.svelte';
  import TagsPanel from '../annotations/TagsPanel.svelte';
  import GroupingPanel from '../analysis/GroupingPanel.svelte';
  import TimePanel from '../analysis/TimePanel.svelte';
  import PresetControls from './PresetControls.svelte';
  import BulkControls from '../annotations/BulkControls.svelte';
  import TimelinePanel from '../analysis/TimelinePanel.svelte';
  import ExtractPanel from '../patterns/ExtractPanel.svelte';
  import IocRulesPanel from '../annotations/IocRulesPanel.svelte';
  import type { ExtractPanelState, ExtractPending } from '../../patterns/extractTypes';
  import { initialDatetimeColumn } from '../../analysis/analysisColumns';
  import { initialAnalysisInputs } from '../../analysis/analysisInputs';
  import type { AnalysisInputs } from '../../analysis/analysisInputs';
  import type { RowJump } from "../../analysis/observationLinks";
  import { useWorkspace } from "../../workspace/context";
  const workspace = useWorkspace();
  const {
    hiddenColumns, flagFilter, bookmarkedOnly,
    projectDetail, columnLabels, conditionTree, search, addTagFilter, makeGroupRulesEditable,
  } = workspace;

  export let extractPending: ExtractPending | null = null;
  export let extractError: string | null = null;
  export let extractSession: ExtractPanelState | null = null;
  export let analysisSession: AnalysisInputs | null = null;
  export let groupSession: GroupPanelSettings | null = null;
  export let groupReady = true;
  export let analysisBusy = false;
  export let exportBusy = false;
  export let resultReady = true;
  export let jumpToGroupOccurrence: (jump: RowJump) => Promise<boolean | undefined> = async () => undefined;

  let toolbarHeight = 0;
  let toolbarEl: HTMLElement;
  let toolbarObserver: ResizeObserver | null = null;
  let columnsOpen = false;
  let menu: 'bookmarks' | 'flags' | null = null;
  let searchPopover: SearchControls['popover'] = null;
  let bookmarkPickerEl: HTMLDivElement;

  const groups = [
    { id: 'filters', label: 'Filter', first: 'conditions' },
    { id: 'analysis', label: 'Analyze', first: 'timeline' },
    { id: 'annotations', label: 'Mark', first: 'bulk' },
  ] as const;
  const tools = [
    { id: 'conditions', label: 'Rules', group: 'filters', help: 'Filter rows with AND and OR rules. Changes apply automatically.' },
    { id: 'extract', label: 'Extract', group: 'filters', help: 'Filter by a pattern or open matching values in a new tab.' },
    { id: 'presets', label: 'Presets', group: 'filters', help: 'Save a view or preview its filters, sorting and layout before applying it.' },
    { id: 'timeline', label: 'Timeline', group: 'analysis', help: 'Plot events over time. Drag across intervals to filter rows.' },
    { id: 'time', label: 'Time analysis', group: 'analysis', help: 'Find gaps between events. Click an interval to filter rows.' },
    { id: 'stats', label: 'Column stats', group: 'analysis', help: 'Inspect value counts and rare values. Click a value to filter rows.' },
    { id: 'groups', label: 'Groups', group: 'analysis', help: 'Group results by one or more columns and inspect matching rows.' },
    { id: 'bulk', label: 'Bulk annotate', group: 'annotations', help: 'Apply flags, tags or notes to multiple rows.' },
    { id: 'iocs', label: 'IOC rules', group: 'annotations', help: 'Manage indicator rules. Only the rule marked On runs when you save.' },
    { id: 'tags', label: 'Tags', group: 'annotations', help: 'Count tags across the entire project and filter by tag.' },
  ] as const;
  type Tool = typeof tools[number]['id'];
  type ToolGroup = typeof groups[number]['id'];
  let activeTool: Tool | null = null;
  let rememberedTools: Partial<Record<ToolGroup, Tool>> = {};
  let drawerEl: HTMLDivElement | null = null;
  let drawerContentEl: HTMLDivElement | undefined;
  let searchControls: SearchControls | undefined;
  let iocPanel: IocRulesPanel | undefined;
  let presetControls: PresetControls | undefined;
  let groupColumns: string[] = [];
  let groupGranularities: Record<string, GroupGranularity> = {};
  let groupTimeColumn = "";
  let groupSortBy: GroupSortKey = "count";
  let groupSortDirection: GroupSortDirection = "desc";
  let groupingProjectId = "";
  let restoredGrouping: GroupPanelSettings | null = null;
  // Keep small analysis inputs while inactive panels are unmounted. Results
  // and request scopes remain owned by the mounted panel.
  let analysisInputs = initialAnalysisInputs();
  let analysisProjectId = "";
  let extractColumns: string[] | null = null;
  let extractScope: 'all' | 'filtered' = 'filtered';
  $: if (($projectDetail?.project.meta.id ?? "") !== analysisProjectId) {
    analysisProjectId = $projectDetail?.project.meta.id ?? "";
    menu = null;
    analysisInputs = analysisSession ? structuredClone(analysisSession) : initialAnalysisInputs();
    extractColumns = extractSession?.selectedColumns ? [...extractSession.selectedColumns] : null;
    extractScope = extractSession?.scope ?? 'filtered';
    if (extractSession?.open) {
      activeTool = 'extract';
      rememberedTools.filters = 'extract';
    }
  }
  // Resolve the column before the mounted panel starts its first read.
  $: if ($projectDetail && (activeTool === 'timeline' || activeTool === 'time')) {
    const source = activeTool === 'timeline' ? 'timeline' : 'time-analysis';
    const saved = workspace.activePeriod(source, $conditionTree);
    const current = analysisInputs[activeTool].column;
    const column = initialDatetimeColumn($projectDetail.columns, $projectDetail.column_kinds, saved?.column ?? current);
    if (column !== current) analysisInputs[activeTool].column = column;
  }
  $: if (analysisProjectId !== groupingProjectId || groupSession !== restoredGrouping) {
    groupingProjectId = analysisProjectId;
    restoredGrouping = groupSession;
    groupColumns = [...(groupSession?.columns ?? [])];
    groupGranularities = { ...(groupSession?.granularities ?? {}) };
    groupTimeColumn = groupSession?.timeColumn ?? '';
    groupSortBy = groupSession?.sortBy ?? 'count';
    groupSortDirection = groupSession?.sortDirection ?? 'desc';
    if (groupSession?.open) {
      activeTool = 'groups';
      rememberedTools.analysis = 'groups';
    }
  }
  $: grouping = {
    open: activeTool === 'groups', columns: groupColumns, granularities: groupGranularities,
    ...(groupTimeColumn ? { timeColumn: groupTimeColumn } : {}),
    sortBy: groupSortBy, sortDirection: groupSortDirection,
  } satisfies GroupPanelSettings;
  $: if (groupReady) dispatch('grouping', grouping);
  export function snapshotExtraction(): ExtractPanelState {
    return { open: activeTool === 'extract', selectedColumns: extractColumns === null ? null : [...extractColumns], scope: extractScope };
  }
  export function snapshotAnalysisInputs(): AnalysisInputs {
    return structuredClone(analysisInputs);
  }
  export function blocksToolNavigation(protectOpenTools = false): boolean {
    return (protectOpenTools && activeTool === 'bulk') || drawerBusy()
      || searchControls?.blocksPatternNavigation() === true;
  }
  export function snapshotGrouping(): SavedGroupPanel {
    return { ...structuredClone(grouping), filter: workspace.snapshotGroupFilter() };
  }
  $: activeGroup = tools.find((tool) => tool.id === activeTool)?.group;
  $: if (activeGroup === 'analysis' && !resultReady) void keepNavigationFocus(drawerContentEl);
  $: categoryTools = tools.filter((tool) => tool.group === activeGroup);
  $: categoryLabel = groups.find((group) => group.id === activeGroup)?.label ?? 'Tools';

  const drawerBusy = () => presetControls?.blocksDrawerNavigation() === true || iocPanel?.blocksProjectNavigation() === true;
  const prepareSwitch = () => {
    if (drawerBusy()) return false;
    if (searchControls?.close() === false) {
      searchControls.focusUnsavedPattern();
      return false;
    }
    menu = null;
    columnsOpen = false;
    return true;
  };
  const requestPopover = (event: CustomEvent) => {
    if (!prepareSwitch()) event.preventDefault();
  };
  const closeTool = (restoreFocus = true) => {
    if (!prepareSwitch()) return false;
    if (restoreFocus) document.getElementById(`tool-group-${activeGroup}`)?.focus({ preventScroll: true });
    activeTool = null;
    return true;
  };
  const handleGroupJump = async ({ detail }: CustomEvent<RowJump>) => {
    if (await jumpToGroupOccurrence(detail) && !detail.signal.aborted && activeTool === 'groups') closeTool();
  };
  const searchByTag = (query: string) => {
    search.set(query);
    closeTool(false);
    searchControls?.focusInput();
  };
  const filterByTag = (tag: string) => {
    const added = addTagFilter(tag);
    showToast(added ? 'Tag filter added.' : 'Tag filter already applied.');
  };
  const convertGroupsToRules = () => {
    makeGroupRulesEditable();
    groupColumns = [];
    groupGranularities = {};
    drawerEl?.focus({ preventScroll: true });
  };
  const selectTool = (tool: Tool, resetScroll = tool !== activeTool) => {
    if (!prepareSwitch()) return false;
    if (resetScroll && drawerContentEl) drawerContentEl.scrollTop = 0;
    activeTool = tool;
    const group = tools.find((entry) => entry.id === tool)!.group;
    rememberedTools[group] = tool;
    return true;
  };
  const openTool = async (tool: Tool) => {
    if (!selectTool(tool, true)) return;
    await tick();
    if (activeTool !== tool) return;
    drawerEl?.querySelector<HTMLButtonElement>('[aria-label="Close analysis panel"]')?.focus();
  };
  const openGroup = (group: typeof groups[number]) => {
    if (activeGroup === group.id) closeTool();
    else void openTool(rememberedTools[group.id] ?? group.first);
  };
  const moveToolTab = async (event: KeyboardEvent, current: Tool) => {
    if (isHistoryShortcut(event)) return;
    const index = categoryTools.findIndex((tool) => tool.id === current);
    const delta = event.key === 'ArrowRight' ? 1 : event.key === 'ArrowLeft' ? -1 : 0;
    if (!delta && event.key !== 'Home' && event.key !== 'End') return;
    event.preventDefault();
    const target = event.key === 'Home' ? 0 : event.key === 'End' ? categoryTools.length - 1
      : (index + delta + categoryTools.length) % categoryTools.length;
    const tool = categoryTools[target];
    if (!selectTool(tool.id)) return;
    await tick();
    document.getElementById(`tool-tab-${tool.id}`)?.focus();
  };

  export async function openRuleForColumn(columnId: string): Promise<void> {
    if (!$projectDetail?.columns.includes(columnId) || !selectTool('conditions')) return;
    let ruleId = "";
    conditionTree.update((root) => {
      const result = appendEmptyColumnRule(root, columnId);
      ruleId = result.ruleId;
      return result.tree;
    });
    await tick();
    drawerEl?.querySelector<HTMLTextAreaElement>(`[data-condition-id="${ruleId}"]`)?.focus();
  }
  export async function openGroupingForColumn(columnId: string, keyboard = false): Promise<void> {
    const levels = addGroupColumn($projectDetail?.columns ?? [], groupColumns, columnId);
    if (!levels || !selectTool('groups')) return;
    // Set the requested levels before mounting, so reopening the panel does
    // not start an aggregation for its old levels followed by a second one.
    if (levels !== groupColumns) groupColumns = levels;
    await tick();
    if (activeTool !== 'groups') return;
    const index = groupColumns.indexOf(columnId);
    if (index < 0) drawerEl?.querySelector<HTMLElement>('#group-limit')?.focus();
    else if (keyboard) drawerEl?.querySelector<HTMLSelectElement>(`#group-level-${index}`)?.focus();
  }
  export function openBulkEditor() {
    return openTool('bulk');
  }
  export async function openIocEditor(cell?: import('../../ipcValues').CellLiteral): Promise<boolean> {
    if (!selectTool('iocs')) return false;
    const ruleId = cell && workspace.iocEditor.addCell(cell.columnId, cell.value, cell.kind);
    await tick();
    if (ruleId) await iocPanel?.focusRule(ruleId);
    else drawerEl?.querySelector<HTMLElement>('.ioc-editor textarea, .ioc-panel button.primary')?.focus();
    return true;
  }
  export function hasUnsavedPattern(): boolean { return searchControls?.hasUnsavedPattern() ?? false; }
  export function focusUnsavedPattern(): void { void searchControls?.focusUnsavedPattern(); }
  let flagPickerEl: HTMLDivElement | null = null;

  const dispatch = createEventDispatcher();

  $: selectedFlags = checkedFlags($flagFilter);
  $: filteringFlags = !isUnrestrictedFlagFilter($flagFilter);
  $: flagLabel = !filteringFlags ? 'All rows' : FLAG_FILTER_OPTIONS
    .filter((option) => selectedFlags.includes(option.value)).map((option) => option.label).join(', ') || 'No rows';

  const toggleMenu = async (next: 'flags' | 'bookmarks') => {
    if (menu === next) {
      menu = null;
      return;
    }
    if (!prepareSwitch()) return;
    menu = next;
    if (next === 'bookmarks') {
      await tick();
      if (menu === next) bookmarkPickerEl?.querySelector('input')?.focus({ preventScroll: true });
    }
  };

  const closeBookmarks = (restoreFocus = true) => {
    menu = null;
    if (restoreFocus) bookmarkPickerEl?.querySelector('button')?.focus({ preventScroll: true });
  };

  const handlePickerFocusout = (event: FocusEvent) => {
    const picker = event.currentTarget;
    const next = event.relatedTarget;
    if (!(picker instanceof Element) || !(next instanceof Node) || picker.contains(next)) return;
    if (picker === bookmarkPickerEl) closeBookmarks(false);
    else if (picker === flagPickerEl) menu = null;
  };

  const toggleFlag = (value: FlagFilterSelection) => {
    flagFilter.update((current) => toggleFlagFilter(current, value));
  };

  const handleEscape = (event: KeyboardEvent) => {
    if (event.key !== 'Escape' || event.defaultPrevented) return;
    if (menu === 'bookmarks') {
      closeBookmarks();
    } else if (menu === 'flags') {
      menu = null;
      flagPickerEl?.querySelector('button')?.focus({ preventScroll: true });
    } else if (!searchControls?.dismissPopover()) {
      if (!activeTool) return;
      closeTool();
    }
    event.preventDefault();
    event.stopPropagation();
  };

  let pointerStart: { x: number; y: number } | null = null;
  const handlePointerDown = (event: PointerEvent) => {
    pointerStart = event.isPrimary && event.button === 0 ? { x: event.clientX, y: event.clientY } : null;
  };
  const interactiveTargets = [
    'button,a[href],input,select,textarea,label,summary,[contenteditable]:not([contenteditable="false"]),[draggable="true"]',
    '[role="button"],[role="tab"],[role="menuitem"],[role="checkbox"],[role="switch"],[role="slider"],[role="separator"],[role="scrollbar"]',
    'dialog,[role="dialog"],[role="menu"],[role="listbox"],.cell-dialog-backdrop,.drawer-backdrop,.workspace-options,.search-controls,.column-panel,.flag-menu,.bookmark-menu',
  ].join(',');
  const handleClickOutside = (event: MouseEvent) => {
    const start = pointerStart;
    pointerStart = null;
    const target = event.target;
    if (!(target instanceof Element)) return;

    const inside = (panel: Element | null) => panel && event.composedPath().includes(panel);
    if (menu === 'bookmarks' && !inside(bookmarkPickerEl)) closeBookmarks(false);
    if (menu === 'flags' && !inside(flagPickerEl)) menu = null;

    if (!activeTool || event.button !== 0 || event.defaultPrevented || event.detail === 0 || inside(drawerEl)) return;
    // Blank clicks dismiss the tool; controls, selection and drag gestures
    // retain their own actions and focus.
    if (target.closest(interactiveTargets)) return;
    if ((start && Math.hypot(event.clientX - start.x, event.clientY - start.y) > 5) || window.getSelection()?.isCollapsed === false) return;
    const viewport = target.closest<HTMLElement>('.virtual-viewport');
    if (viewport && viewport.scrollHeight > viewport.clientHeight
      && event.clientX >= viewport.getBoundingClientRect().right - Math.max(16, viewport.offsetWidth - viewport.clientWidth)) return;
    closeTool(false);
  };

  onMount(() => {
    // Svelte's offsetHeight binding makes static elements positioned for its
    // resize sensor, which would anchor the drawer to this short toolbar.
    const measureToolbar = () => { toolbarHeight = toolbarEl?.offsetHeight ?? 0; };
    toolbarObserver = new ResizeObserver(measureToolbar);
    if (toolbarEl) toolbarObserver.observe(toolbarEl);
    measureToolbar();
    document.addEventListener('click', handleClickOutside);
    document.addEventListener('pointerdown', handlePointerDown, true);
    document.addEventListener('keydown', handleEscape);
  });

  onDestroy(() => {
    toolbarObserver?.disconnect();
    document.removeEventListener('click', handleClickOutside);
    document.removeEventListener('pointerdown', handlePointerDown, true);
    document.removeEventListener('keydown', handleEscape);
  });
</script>

<section class="filters" bind:this={toolbarEl} style:--filter-toolbar-height={`${toolbarHeight}px`}>
  <div class="filter-row">
    <div class="filter-primary">
      <slot name="history" />
    <div class="bookmark-picker" bind:this={bookmarkPickerEl} on:focusout={handlePickerFocusout}>
      <button type="button" class="tool-button bookmark-toggle" class:active={$bookmarkedOnly || menu === 'bookmarks'}
        aria-label="Bookmarks" title="Bookmarks" aria-expanded={menu === 'bookmarks'} aria-controls="bookmark-menu"
        on:click={() => toggleMenu('bookmarks')}>
        <BookmarkIcon />
      </button>
      {#if menu === 'bookmarks'}
        <BookmarksMenu jumpReady={resultReady} on:close={() => closeBookmarks()}
          on:jump={(event) => { closeBookmarks(); dispatch('jump', event.detail); }} />
      {/if}
    </div>

    <div class="flag-picker" bind:this={flagPickerEl} on:focusout={handlePickerFocusout}>
      <button
        type="button"
        class="flag-trigger"
        class:open={menu === 'flags'}
        class:filtered={filteringFlags}
        on:click={() => toggleMenu('flags')}
        aria-label={`Filter by flag: ${flagLabel}`}
        aria-pressed={filteringFlags}
        title={`Filter by flag: ${flagLabel}`}
        aria-controls="flag-filter-menu"
        aria-expanded={menu === 'flags'}
      >
        <Icon name="flag" size={16} />
        {#if filteringFlags}<span class="flag-filter-indicator" aria-hidden="true"></span>{/if}
      </button>
      {#if menu === 'flags'}
        <div class="popover flag-menu" id="flag-filter-menu" role="group" aria-label="Flag filters">
          {#each FLAG_FILTER_OPTIONS as option}
            <label class="flag-checkbox-option" class:active={selectedFlags.includes(option.value)}>
              <input type="checkbox" checked={selectedFlags.includes(option.value)}
                on:change={() => toggleFlag(option.value)} />
              <span class={`filter-flag-dot filter-flag-${option.value}`} aria-hidden="true"></span>
              <span>{option.label}</span>
            </label>
          {/each}
          <button type="button" class="clear-flag-filter" title="Clear the flag filter"
            on:click={() => flagFilter.set('all')}>Clear selection</button>
        </div>
      {/if}
    </div>

    <slot name="navigation" />
    <div class="tool-groups" role="group" aria-label="Investigation tools">
      {#each groups as group}
        <button type="button" class="aux-trigger" class:active={activeGroup === group.id}
          id={`tool-group-${group.id}`} aria-label={`Open ${group.label}`} title={`Open ${group.label}`}
          aria-controls="analysis-drawer" aria-expanded={activeGroup === group.id}
          on:click={() => openGroup(group)}>{group.label}</button>
      {/each}
    </div>

    </div>
    <div class="filter-secondary">
    <SearchControls bind:this={searchControls} bind:popover={searchPopover} on:open={requestPopover} on:submit />

    <ColumnPicker columns={$projectDetail?.columns ?? []} labels={$columnLabels} selection={$hiddenColumns} inverted
      bind:open={columnsOpen} on:open={requestPopover}
      on:change={event => hiddenColumns.set(event.detail)} />

    <button type="button" class="tool-button export-button" on:click={() => !exportBusy && dispatch('export')} aria-disabled={exportBusy}
      aria-label={exportBusy ? 'Exporting rows' : 'Export rows'} title={exportBusy ? 'Exporting rows…' : 'Export rows to CSV'} aria-busy={exportBusy}>
      <Icon name="save" />
    </button>
    </div>
  </div>

  {#if activeTool}
    <div class="analysis-drawer" id="analysis-drawer" bind:this={drawerEl} tabindex="-1" style={`top: ${toolbarHeight + 4}px;`}>
      <div class="analysis-content" role="dialog" aria-labelledby="analysis-tool-label"
        inert={!!menu || !!searchPopover || columnsOpen}>
        <div class="analysis-head">
          <h3 id="analysis-tool-label">{categoryLabel}</h3>
          <PanelAction icon="close" label="Close analysis panel" title="Close panel" on:click={() => closeTool()} />
        </div>
        <div class="analysis-tabs" role="tablist" aria-label={`${categoryLabel} tools`}>
          {#each categoryTools as tool}
            <button type="button" role="tab" id={`tool-tab-${tool.id}`} title={tool.help} aria-selected={activeTool === tool.id}
              tabindex={activeTool === tool.id ? 0 : -1} aria-controls="analysis-tool-content"
              on:click={() => void selectTool(tool.id)} on:keydown={(event) => void moveToolTab(event, tool.id)}>{tool.label}</button>
          {/each}
        </div>
        <div class="analysis-body" id="analysis-tool-content" bind:this={drawerContentEl}
          role="tabpanel" tabindex="-1" aria-labelledby={`tool-tab-${activeTool}`}>
          {#if activeTool === 'conditions'}
            <ConditionEditor on:convertGroups={convertGroupsToRules} />
          {:else if activeTool === 'extract'}
            <ExtractPanel pending={extractPending} error={extractError}
              bind:selectedColumns={extractColumns} bind:scope={extractScope}
              on:extract={(event) => dispatch('extract', event.detail)} />
          {:else if activeTool === 'stats'}
            <StatsPanel {resultReady} on:submit
              bind:column={analysisInputs.stats.column} bind:histogramMode={analysisInputs.stats.histogramMode}
              bind:rareMax={analysisInputs.stats.rareMax} bind:bucketCount={analysisInputs.stats.bucketCount} />
          {:else if activeTool === 'groups'}
            <GroupingPanel bind:groupColumns bind:granularities={groupGranularities}
              bind:sortBy={groupSortBy} bind:sortDirection={groupSortDirection} bind:timeColumn={groupTimeColumn}
              {analysisBusy} {resultReady} on:submit on:openResults on:jumpOccurrence={handleGroupJump} />
          {:else if activeTool === 'time'}
            <TimePanel {resultReady} bind:inputs={analysisInputs.time} on:submit />
          {:else if activeTool === 'timeline'}
            <TimelinePanel {resultReady} bind:column={analysisInputs.timeline.column} bind:view={analysisInputs.timeline.view}
              bind:viewport={analysisInputs.timeline.viewport} on:submit />
          {:else if activeTool === 'presets'}
            <PresetControls bind:this={presetControls} ready={groupReady} on:submit />
          {:else if activeTool === 'bulk'}
            <BulkControls />
          {:else if activeTool === 'tags'}
            <TagsPanel on:search={(event) => searchByTag(event.detail.query)}
              on:filter={(event) => filterByTag(event.detail.tag)} />
          {:else}
            <IocRulesPanel bind:this={iocPanel} />
          {/if}
        </div>
        {#if activeTool === 'conditions' || activeTool === 'groups'}
          <div class="analysis-drawer-footer">
            <button type="button" class="ghost compact-action" on:click={() => void openTool(activeTool === 'conditions' ? 'groups' : 'conditions')}>
              {activeTool === 'conditions' ? 'Go to Groups' : 'Go to Rules'}
              <Icon name="right" size={13} />
            </button>
          </div>
        {/if}
      </div>
    </div>
  {/if}
</section>

<style>
  .bookmark-picker {
    position: relative;
    flex: 0 0 auto;
  }

  /* Let the project view contain the overlay; opening a tool never adds a
     vertical block above the table. Individual pickers remain positioned. */
  .filters { position: static; }
  .aux-trigger {
    display: inline-flex;
    align-items: center;
    min-height: 25px;
    padding: 3px 7px;
    border: 1px solid transparent;
    border-radius: 4px;
    background: transparent;
    color: var(--muted);
    font-size: 10.5px;
  }
  .aux-trigger:hover, .aux-trigger.active {
    background: var(--surface-weak);
    border-color: var(--border);
    color: var(--fg);
  }
  .analysis-drawer {
    position: absolute;
    top: 0;
    right: 0;
    bottom: calc(var(--filter-status-height, 26px) + 4px);
    z-index: 25;
    width: min(560px, calc(100% - 16px));
    min-height: 0;
    border: 1px solid var(--border);
    background: var(--surface);
    box-shadow: var(--shadow-strong);
  }
  .analysis-content { display: flex; flex-direction: column; height: 100%; }
  .analysis-head {
    display: flex;
    align-items: center;
    gap: 8px;
    justify-content: space-between;
    min-height: 28px;
    padding: 2px 8px;
    border-bottom: 1px solid var(--border);
    background: var(--surface-strong);
  }
  .analysis-head h3 { margin: 0; color: var(--muted); font-size: 10px; font-weight: 600; letter-spacing: .07em; text-transform: uppercase; cursor: default; }
  .analysis-tabs { display: flex; min-width: 0; gap: 3px; flex-wrap: wrap; padding: 4px 7px; background: var(--surface-weak); border-bottom: 1px solid var(--border); }
  .analysis-tabs button { flex: 0 0 112px; max-width: 100%; border: 1px solid transparent; border-radius: 4px; padding: 4px 7px; background: transparent; color: var(--muted); font-size: 11px; }
  .analysis-tabs button[aria-selected='true'] { background: var(--accent-soft); border-color: var(--accent-border); color: var(--fg); }
  .analysis-tabs button:hover { color: var(--fg); background: var(--surface-weak); }
  .tool-groups { display: flex; align-items: center; flex: 0 0 auto; gap: 3px; margin-left: 3px; padding-left: 8px; border-left: 1px solid var(--border); }
  .export-button { width: 33px; min-width: 33px; padding: 0; justify-content: center; }
  button:focus-visible { outline: var(--focus-ring); outline-offset: 1px; }

  .analysis-body { flex: 1; min-height: 0; overflow: auto; padding: 10px; scroll-padding-top: 10px; }
  .analysis-drawer-footer { flex: 0 0 auto; padding: 5px 10px; border-top: 1px solid var(--border); }
  .analysis-drawer-footer button { width: 100%; }
  .flag-checkbox-option {
    display: flex;
    align-items: center;
    gap: 8px;
    padding: 6px 7px;
    border-radius: 4px;
    color: var(--fg);
    cursor: pointer;
    font-size: 12px;
  }
  .flag-checkbox-option:hover, .flag-checkbox-option.active {
    background: var(--surface-weak);
  }
  .flag-checkbox-option input {
    width: 14px;
    height: 14px;
    margin: 0;
    accent-color: var(--accent);
  }
  .filter-flag-dot {
    width: 7px;
    height: 7px;
    border-radius: 50%;
    flex: 0 0 7px;
    background: var(--muted);
  }
  .filter-flag-safe { background: var(--flag-safe-text); }
  .filter-flag-suspicious { background: var(--flag-suspicious-text); }
  .filter-flag-critical { background: var(--flag-critical-text); }
  .clear-flag-filter {
    margin-top: 3px;
    padding: 5px 7px;
    border: 0;
    border-top: 1px solid var(--border);
    border-radius: 0;
    text-align: left;
    background: transparent;
    color: var(--muted);
    font-size: 11px;
  }
</style>
