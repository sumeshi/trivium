<script lang="ts">
  import { createEventDispatcher, onMount, onDestroy, tick } from 'svelte';
  import { FLAG_FILTER_OPTIONS } from './state';
  import { appendEmptyColumnRule } from '../../appliedFilterSummary';
  import { columnPickerLabels, filterColumnLabels } from '../../columnLabelFilter';
  import { MAX_GROUP_LEVELS } from '../../grouping';
  import type { GroupGranularity, GroupPanelSettings, GroupPanelState, GroupSortDirection, GroupSortKey } from '../../grouping';
  import type { FlagFilterSelection } from '../../types';
  import { parseFlagFilter, toggleFlagFilter } from '../../flagFilters';
  import { showToast } from '../../utils/toast';
  import { errorMessage } from '../../errors';
  import { tagSearch } from '../../tagSearch';
  import ConditionEditor from './ConditionEditor.svelte';
  import BookmarksMenu from './BookmarksMenu.svelte';
  import SearchControls from './SearchControls.svelte';
  import StatsPanel from './StatsPanel.svelte';
  import TagsPanel from './TagsPanel.svelte';
  import GroupingPanel from './GroupingPanel.svelte';
  import TimePanel from './TimePanel.svelte';
  import PresetControls from './PresetControls.svelte';
  import BulkControls from './BulkControls.svelte';
  import TimelinePanel from './TimelinePanel.svelte';
  import ExtractPanel from './ExtractPanel.svelte';
  import IocRulesPanel from './IocRulesPanel.svelte';
  import type { ExtractPanelState, ExtractPending } from '../../extractTypes';
  import { initialAnalysisInputs } from '../../analysisInputs';
  import type { AnalysisInputs } from '../../analysisInputs';
  import { useWorkspace } from "../../workspaceContext";
  const workspace = useWorkspace();
  const {
    visibleColumns, hiddenColumns, flagFilter, bookmarkedOnly,
    isExporting, projectDetail, backend, columnLabels, conditionTree, search, addTagFilter, makeGroupRulesEditable,
  } = workspace;

  export let columnWidths: ReadonlyMap<string, number> = new Map();
  export let defaultColumnWidths: ReadonlyMap<string, number> = new Map();
  export let extractPending: ExtractPending | null = null;
  export let extractError: string | null = null;
  export let extractSession: ExtractPanelState | null = null;
  export let analysisSession: AnalysisInputs | null = null;
  export let groupSession: GroupPanelSettings | null = null;
  export let groupReady = true;
  export let openingGroupResults = false;
  export let bookmarkJumpReady = true;
  export let jumpToGroupOccurrence: (rowIndex: number) => Promise<boolean | undefined> = async () => undefined;

  let toolbarHeight = 0;
  let toolbarEl: HTMLElement;
  let toolbarObserver: ResizeObserver | null = null;
  let columnsOpen = false;
  let bookmarkMenuOpen = false;
  let bookmarkPickerEl: HTMLDivElement;
  let columnPickerEl: HTMLDivElement | null = null;
  let columnSearch = '';

  const groups = [
    { id: 'filters', label: 'Filter', first: 'conditions' },
    { id: 'analysis', label: 'Analyze', first: 'timeline' },
    { id: 'annotations', label: 'Mark', first: 'bulk' },
  ] as const;
  const tools = [
    { id: 'conditions', label: 'Rules', group: 'filters' },
    { id: 'extract', label: 'Extract', group: 'filters' },
    { id: 'presets', label: 'Presets', group: 'filters' },
    { id: 'timeline', label: 'Timeline', group: 'analysis' },
    { id: 'time', label: 'Time analysis', group: 'analysis' },
    { id: 'stats', label: 'Column stats', group: 'analysis' },
    { id: 'groups', label: 'Groups', group: 'analysis' },
    { id: 'bulk', label: 'Bulk annotate', group: 'annotations' },
    { id: 'iocs', label: 'IOC rules', group: 'annotations' },
    { id: 'tags', label: 'Tags', group: 'annotations' },
  ] as const;
  type Tool = typeof tools[number]['id'];
  type ToolGroup = typeof groups[number]['id'];
  let activeTool: Tool | null = null;
  let rememberedTools: Partial<Record<ToolGroup, Tool>> = {};
  let drawerEl: HTMLDivElement | null = null;
  let drawerContentEl: HTMLDivElement | undefined;
  let drawerTrigger: HTMLButtonElement | null = null;
  let searchControls: SearchControls | undefined;
  let groupingPanel: GroupingPanel | undefined;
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
    bookmarkMenuOpen = false;
    analysisInputs = analysisSession ? structuredClone(analysisSession) : initialAnalysisInputs();
    extractColumns = extractSession?.selectedColumns ? [...extractSession.selectedColumns] : null;
    extractScope = extractSession?.scope ?? 'filtered';
    if (extractSession?.open) {
      activeTool = 'extract';
      rememberedTools.filters = 'extract';
    }
  }
  $: if (analysisProjectId !== groupingProjectId || groupSession !== restoredGrouping) {
    groupingProjectId = analysisProjectId;
    restoredGrouping = groupSession;
    groupColumns = [...(groupSession?.columns ?? [])];
    groupGranularities = { ...(groupSession?.granularities ?? {}) };
    groupTimeColumn = groupSession?.timeColumn ?? '';
    groupSortBy = groupSession?.sortBy ?? 'count';
    groupSortDirection = groupSession?.sortDirection ?? 'desc';
    if (groupSession?.open && !extractSession?.open) {
      activeTool = 'groups';
      rememberedTools.analysis = 'groups';
    }
  }
  $: groupOpen = activeTool === 'groups';
  $: if (groupReady) dispatch('grouping', { open: groupOpen, columns: groupColumns, granularities: groupGranularities,
    timeColumn: groupTimeColumn || undefined, sortBy: groupSortBy, sortDirection: groupSortDirection } satisfies GroupPanelSettings);
  export function snapshotExtraction(): ExtractPanelState {
    return { open: activeTool === 'extract', selectedColumns: extractColumns === null ? null : [...extractColumns], scope: extractScope };
  }
  export function snapshotAnalysisInputs(): AnalysisInputs {
    return structuredClone(analysisInputs);
  }
  export function blocksToolNavigation(): boolean {
    return presetControls?.blocksProjectNavigation() === true || iocPanel?.blocksProjectNavigation() === true
      || searchControls?.blocksPatternNavigation() === true;
  }
  export function snapshotGrouping(): GroupPanelState {
    return { open: activeTool === 'groups', columns: [...groupColumns], granularities: { ...groupGranularities },
      ...(groupTimeColumn ? { timeColumn: groupTimeColumn } : {}),
      sortBy: groupSortBy, sortDirection: groupSortDirection, filter: workspace.snapshotGroupFilter() };
  }
  $: activeGroup = tools.find((tool) => tool.id === activeTool)?.group;
  $: categoryTools = tools.filter((tool) => tool.group === activeGroup);
  $: categoryLabel = groups.find((group) => group.id === activeGroup)?.label ?? 'Tools';

  const presetOwnsDrawer = () => activeTool === 'presets' && presetControls?.blocksDrawerNavigation() === true;
  const closeTool = (restoreFocus = true) => {
    if (presetOwnsDrawer()) return false;
    activeTool = null;
    if (restoreFocus && drawerTrigger?.isConnected) drawerTrigger.focus({ preventScroll: true });
    return true;
  };
  const handleGroupJump = async (event: CustomEvent<number>) => {
    const owner = groupingPanel;
    if (!owner || !await jumpToGroupOccurrence(event.detail)) return;
    if (activeTool === 'groups' && groupingPanel === owner) closeTool();
  };
  const searchByTag = (tag: string) => {
    search.set(tagSearch(tag));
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
  const selectTool = async (tool: Tool, focusPanel = false) => {
    if (tool !== activeTool && presetOwnsDrawer()) return false;
    activeTool = tool;
    const group = tools.find((entry) => entry.id === tool)!.group;
    rememberedTools[group] = tool;
    flagMenuOpen = columnsOpen = bookmarkMenuOpen = false;
    searchControls?.close();
    if (focusPanel) {
      await tick();
      drawerEl?.querySelector<HTMLButtonElement>('[aria-label="Close analysis panel"]')?.focus();
    }
    return true;
  };
  const openGroup = (group: typeof groups[number], event: MouseEvent) => {
    if (activeGroup === group.id) { closeTool(); return; }
    if (presetOwnsDrawer()) return;
    drawerTrigger = event.currentTarget as HTMLButtonElement;
    void selectTool(rememberedTools[group.id] ?? group.first, true);
  };
  const moveToolTab = async (event: KeyboardEvent, current: Tool) => {
    const index = categoryTools.findIndex((tool) => tool.id === current);
    const delta = event.key === 'ArrowRight' ? 1 : event.key === 'ArrowLeft' ? -1 : 0;
    if (!delta && event.key !== 'Home' && event.key !== 'End') return;
    event.preventDefault();
    const target = event.key === 'Home' ? 0 : event.key === 'End' ? categoryTools.length - 1
      : (index + delta + categoryTools.length) % categoryTools.length;
    const tool = categoryTools[target];
    if (!await selectTool(tool.id)) return;
    await tick();
    document.getElementById(`tool-tab-${tool.id}`)?.focus();
  };

  export async function openRuleForColumn(columnId: string): Promise<void> {
    if (presetOwnsDrawer() || !$projectDetail?.columns.includes(columnId)) return;
    let ruleId = "";
    conditionTree.update((root) => {
      const result = appendEmptyColumnRule(root, columnId);
      ruleId = result.ruleId;
      return result.tree;
    });
    drawerTrigger = document.getElementById('tool-group-filters') as HTMLButtonElement | null;
    await selectTool('conditions');
    await tick();
    drawerEl?.querySelector<HTMLTextAreaElement>(`[data-condition-id="${ruleId}"]`)?.focus();
  }
  export async function openGroupingForColumn(columnId: string, keyboard = false): Promise<void> {
    if (presetOwnsDrawer() || !$projectDetail?.columns.includes(columnId)) return;
    // Set the requested levels before mounting, so reopening the panel does
    // not start an aggregation for its old levels followed by a second one.
    if (!groupColumns.includes(columnId) && groupColumns.length < MAX_GROUP_LEVELS) {
      groupColumns = [...groupColumns, columnId];
    }
    drawerTrigger = document.getElementById('tool-group-analysis') as HTMLButtonElement | null;
    await selectTool('groups');
    await tick();
    await groupingPanel?.groupByColumn(columnId);
    if (keyboard && activeTool === 'groups') {
      const index = Math.max(0, groupColumns.indexOf(columnId));
      drawerEl?.querySelector<HTMLSelectElement>(`#group-level-${index}`)?.focus();
    }
  }
  const openRelatedTool = async (tool: 'conditions' | 'groups') => {
    const category = tool === 'groups' ? 'analysis' : 'filters';
    drawerTrigger = document.getElementById(`tool-group-${category}`) as HTMLButtonElement | null;
    if (!await selectTool(tool, true)) return;
    if (drawerContentEl) drawerContentEl.scrollTop = 0;
  };
  export async function openIocEditor(ruleId?: string): Promise<void> {
    if (presetOwnsDrawer()) return;
    drawerTrigger = document.getElementById('tool-group-annotations') as HTMLButtonElement | null;
    await selectTool('iocs');
    await tick();
    if (ruleId) await iocPanel?.focusRule(ruleId);
    else drawerEl?.querySelector<HTMLElement>('.ioc-editor input, .ioc-editor textarea, .ioc-panel button.primary')?.focus();
  }
  export function hasUnsavedPattern(): boolean { return searchControls?.hasUnsavedPattern() ?? false; }
  export function focusUnsavedPattern(): void { void searchControls?.focusUnsavedPattern(); }
  let flagMenuOpen = false;
  let flagPickerEl: HTMLDivElement | null = null;

  const dispatch = createEventDispatcher();

  $: selectedFlags = parseFlagFilter($flagFilter) ?? [];
  $: selectedFlagNames = FLAG_FILTER_OPTIONS
    .filter((option) => selectedFlags.includes(option.value)).map((option) => option.label);
  $: pickerColumns = $projectDetail?.columns ?? [];
  $: pickerLabels = columnPickerLabels(pickerColumns, $columnLabels);
  $: matchingColumns = filterColumnLabels(pickerColumns, pickerLabels, columnSearch);

  const toggleFlagMenu = () => {
    flagMenuOpen = !flagMenuOpen;
    if (flagMenuOpen) {
      columnsOpen = bookmarkMenuOpen = false;
      searchControls?.close();
    }
  };

  const closeBookmarks = (restoreFocus = true) => {
    bookmarkMenuOpen = false;
    if (restoreFocus) bookmarkPickerEl?.querySelector('button')?.focus({ preventScroll: true });
  };

  const handlePickerFocusout = (event: FocusEvent) => {
    const picker = event.currentTarget;
    const next = event.relatedTarget;
    if (!(picker instanceof Element) || !(next instanceof Node) || picker.contains(next)) return;
    if (picker === bookmarkPickerEl) closeBookmarks(false);
    else if (picker === flagPickerEl) flagMenuOpen = false;
    else if (picker === columnPickerEl) columnsOpen = false;
  };

  const toggleBookmarks = async () => {
    if (bookmarkMenuOpen) {
      closeBookmarks();
      return;
    }
    bookmarkMenuOpen = true;
    flagMenuOpen = columnsOpen = false;
    searchControls?.close();
    await tick();
    bookmarkPickerEl?.querySelector('input')?.focus({ preventScroll: true });
  };

  const toggleFlag = (value: FlagFilterSelection) => {
    flagFilter.update((current) => toggleFlagFilter(current, value));
  };

  const persistColumns = () => {
    // Capture this project's snapshot before another tab can replace stores.
    const service = $backend;
    const projectId = $projectDetail?.project.meta.id;
    const nextHidden = Array.from($hiddenColumns);
    if (!service || !projectId) return;
    // Register immediately; the backend orders saves across tab instances.
    void service.setHiddenColumns({
      projectId, hiddenColumns: nextHidden,
    }).catch((error) => {
      console.error('Failed to save hidden columns:', error);
      showToast(errorMessage(error, 'Failed to save visible columns.'), 'error');
    });
  };

  const toggleColumn = (column: string) => {
    hiddenColumns.update(hidden => {
      const nextHidden = new Set(hidden);
      if (nextHidden.has(column)) {
        nextHidden.delete(column);
      } else {
        nextHidden.add(column);
      }
      return nextHidden;
    });
    persistColumns();
  };

  const setAllColumns = (visible: boolean) => {
    hiddenColumns.set(new Set(visible ? [] : $projectDetail?.columns ?? []));
    persistColumns();
  };

  const finishChoosingColumns = () => {
    columnsOpen = false;
    columnPickerEl?.querySelector('button')?.focus({ preventScroll: true });
  };

  const handleEscape = (event: KeyboardEvent) => {
    if (event.key !== 'Escape' || event.defaultPrevented) return;
    if (bookmarkMenuOpen) {
      closeBookmarks();
      return;
    }
    if (flagMenuOpen) {
      flagMenuOpen = false;
      flagPickerEl?.querySelector('button')?.focus({ preventScroll: true });
    } else if (columnsOpen) {
      finishChoosingColumns();
    } else if (!searchControls?.dismissPopover()) {
      if (!activeTool || closeTool()) return;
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
    '[role="dialog"],[role="menu"],[role="listbox"],.cell-dialog-backdrop,.drawer-backdrop,.workspace-options,.search-controls,.column-panel,.flag-menu,.bookmark-menu',
  ].join(',');
  const handleClickOutside = (event: MouseEvent) => {
    const start = pointerStart;
    pointerStart = null;
    const target = event.target;
    if (!(target instanceof Element)) return;

    if (bookmarkMenuOpen && !bookmarkPickerEl?.contains(target)) closeBookmarks(false);
    
    // Outside click for flag picker
    if (flagMenuOpen && flagPickerEl && !flagPickerEl.contains(target)) {
      flagMenuOpen = false;
    }
    
    // Outside click for column picker
    if (columnsOpen && columnPickerEl && !columnPickerEl.contains(target)) {
      columnsOpen = false;
    }

    if (!activeTool || event.button !== 0 || event.defaultPrevented || event.detail === 0 || drawerEl?.contains(target)) return;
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
    const measureToolbar = () => { toolbarHeight = toolbarEl.offsetHeight; };
    toolbarObserver = new ResizeObserver(measureToolbar);
    toolbarObserver.observe(toolbarEl);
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

<section class="filters" bind:this={toolbarEl}>
  <div class="filter-row">
    <div class="filter-primary">
      <slot name="history" />
    <div class="bookmark-picker" bind:this={bookmarkPickerEl} on:focusout={handlePickerFocusout}>
      <button type="button" class="tool-button bookmark-toggle" class:active={$bookmarkedOnly || bookmarkMenuOpen}
        aria-label="Bookmarks" title="Bookmarks" aria-expanded={bookmarkMenuOpen} aria-controls="bookmark-menu"
        on:click={toggleBookmarks}>
        <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
          <path d="m12 3 2.8 5.7 6.2.9-4.5 4.4 1.1 6.2L12 17.3 6.4 20.2l1.1-6.2L3 9.6l6.2-.9z" />
        </svg>
      </button>
      {#if bookmarkMenuOpen}
        <BookmarksMenu jumpReady={bookmarkJumpReady} on:close={() => closeBookmarks()}
          on:jump={(event) => { closeBookmarks(); dispatch('jump', event.detail); }} />
      {/if}
    </div>

    <div class="flag-picker" bind:this={flagPickerEl} on:focusout={handlePickerFocusout}>
      <button
        type="button"
        class="flag-trigger"
        class:open={flagMenuOpen}
        class:filtered={selectedFlags.length > 0}
        on:click={toggleFlagMenu}
        aria-label={`Filter by flag: ${selectedFlagNames.join(', ') || 'All rows'}`}
        aria-pressed={selectedFlags.length > 0}
        title={`Filter by flag: ${selectedFlagNames.join(', ') || 'All rows'}; no selection shows all rows`}
        aria-controls="flag-filter-menu"
        aria-expanded={flagMenuOpen}
      >
        <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
          <path d="M5 21V4m0 0c4-3 10 3 14 0v11c-4 3-10-3-14 0" />
        </svg>
        {#if selectedFlags.length > 0}<span class="flag-filter-indicator" aria-hidden="true"></span>{/if}
      </button>
      {#if flagMenuOpen}
        <div class="flag-menu" id="flag-filter-menu" role="group" aria-label="Flag filters">
          {#each FLAG_FILTER_OPTIONS as option}
            <label class="flag-checkbox-option" class:active={selectedFlags.includes(option.value)}>
              <input type="checkbox" checked={selectedFlags.includes(option.value)}
                on:change={() => toggleFlag(option.value)} />
              <span class={`filter-flag-dot filter-flag-${option.value}`} aria-hidden="true"></span>
              <span>{option.label}</span>
            </label>
          {/each}
          <button type="button" class="clear-flag-filter" title="Clear flag selection and show all rows"
            on:click={() => flagFilter.set('all')}>Show all</button>
        </div>
      {/if}
    </div>

    <slot name="navigation" />
    <div class="tool-groups" role="group" aria-label="Investigation tools">
      {#each groups as group}
        <button type="button" class="aux-trigger" class:active={activeGroup === group.id}
          id={`tool-group-${group.id}`} aria-label={`Open ${group.label}`} title={`Open ${group.label}`}
          aria-controls="analysis-drawer" aria-expanded={activeGroup === group.id}
          on:click={(event) => openGroup(group, event)}>{group.label}</button>
      {/each}
    </div>

    </div>
    <div class="filter-secondary">
    <SearchControls bind:this={searchControls} on:open={() => { flagMenuOpen = columnsOpen = bookmarkMenuOpen = false; }} on:submit />

    <div class="column-picker" bind:this={columnPickerEl} on:focusout={handlePickerFocusout}>
      <button
        type="button"
        class="tool-button"
        on:click={() => {
          flagMenuOpen = bookmarkMenuOpen = false;
          searchControls?.close();
          columnsOpen = !columnsOpen;
        }}
        aria-expanded={columnsOpen}
        aria-controls="visible-column-menu"
        aria-label="Choose visible columns"
        title="Choose visible columns"
      >
        <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round">
          <rect x="3" y="4" width="18" height="16" rx="2" />
          <path d="M9 4v16m6-16v16" />
        </svg>
        <span class="tool-label">Columns</span>
        <span class="count-chip">{$visibleColumns.length}/{$projectDetail?.columns.length ?? 0}</span>
      </button>
      {#if columnsOpen}
        <div class="column-panel" id="visible-column-menu">
          <div class="column-panel-head">
            <span>Visible columns</span>
            <button type="button" class="column-close" title="Close visible columns" on:click={finishChoosingColumns}>Done</button>
          </div>
          <div class="column-actions">
            <button type="button" title="Show every data column" on:click={() => setAllColumns(true)}>Select all</button>
            <button type="button" title="Hide every data column" on:click={() => setAllColumns(false)}>Deselect all</button>
          </div>
          <input class="column-search" type="search" aria-label="Find a column" placeholder="Find column"
            bind:value={columnSearch} />
          <ul>
            {#each matchingColumns as column}
              <li>
                <input
                  type="checkbox"
                  id="column-{column}"
                  checked={!$hiddenColumns.has(column)}
                  on:change={() => toggleColumn(column)}
                />
                <label for="column-{column}" title={pickerLabels.get(column)}>{pickerLabels.get(column)}</label>
              </li>
            {/each}
          </ul>
          {#if matchingColumns.length === 0}<p class="column-empty">No matching columns</p>{/if}
        </div>
      {/if}
    </div>

    <button type="button" class="tool-button export-button" on:click={() => dispatch('export')} disabled={$isExporting}
      aria-label={$isExporting ? 'Exporting rows' : 'Export rows'} title={$isExporting ? 'Exporting rows…' : 'Export rows to CSV'} aria-busy={$isExporting}>
      <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">
        <path d="M12 4v11m0 0 4-4m-4 4-4-4M4 20h16" />
      </svg>

    </button>
    </div>
  </div>

  {#if activeTool}
    <div class="analysis-drawer" id="analysis-drawer" role="dialog" aria-labelledby="analysis-tool-label"
      bind:this={drawerEl} tabindex="-1" style={`top: ${toolbarHeight + 4}px;`}>
      <div class="analysis-head">
        <h3 id="analysis-tool-label">{categoryLabel}</h3>
        <button type="button" class="analysis-close" aria-label="Close analysis panel"
          title="Close panel" on:click={() => closeTool()}>
          <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true">
            <path d="m6 6 12 12M6 18 18 6" />
          </svg>
        </button>
      </div>
      <div class="analysis-tabs" role="tablist" aria-label={`${categoryLabel} tools`}>
        {#each categoryTools as tool}
          <button type="button" role="tab" id={`tool-tab-${tool.id}`} aria-selected={activeTool === tool.id}
            tabindex={activeTool === tool.id ? 0 : -1} aria-controls="analysis-tool-content"
            on:click={() => void selectTool(tool.id)} on:keydown={(event) => void moveToolTab(event, tool.id)}>{tool.label}</button>
        {/each}
      </div>
      <div class="analysis-body" class:extract-content={activeTool === 'extract'} id="analysis-tool-content" bind:this={drawerContentEl}
        role="tabpanel" aria-labelledby={`tool-tab-${activeTool}`}>
        {#if activeTool === 'conditions'}
          <ConditionEditor on:convertGroups={convertGroupsToRules} />
        {:else if activeTool === 'extract'}
          <ExtractPanel open={true} pending={extractPending} error={extractError}
            bind:selectedColumns={extractColumns} bind:scope={extractScope}
            on:extract={(event) => dispatch('extract', event.detail)} />
        {:else if activeTool === 'stats'}
          <StatsPanel open={true}
            bind:column={analysisInputs.stats.column} bind:histogramMode={analysisInputs.stats.histogramMode}
            bind:rareMax={analysisInputs.stats.rareMax} bind:bucketCount={analysisInputs.stats.bucketCount} />
        {:else if activeTool === 'groups'}
          <GroupingPanel open={groupReady} bind:this={groupingPanel} bind:groupColumns bind:granularities={groupGranularities}
            bind:sortBy={groupSortBy} bind:sortDirection={groupSortDirection} bind:timeColumn={groupTimeColumn}
            openingResults={openingGroupResults} jumpReady={bookmarkJumpReady} on:openResults on:jumpOccurrence={handleGroupJump} />
        {:else if activeTool === 'time'}
          <TimePanel open={true} bind:inputs={analysisInputs.time} />
        {:else if activeTool === 'timeline'}
          <TimelinePanel open={true} bind:column={analysisInputs.timeline.column} bind:view={analysisInputs.timeline.view} />
        {:else if activeTool === 'presets'}
          <PresetControls bind:this={presetControls} ready={groupReady} {columnWidths} {defaultColumnWidths} on:columnWidths={(event) => dispatch('columnWidths', event.detail)} />
        {:else if activeTool === 'bulk'}
          <BulkControls on:refresh />
        {:else if activeTool === 'tags'}
          <TagsPanel on:search={(event) => searchByTag(event.detail.tag)}
            on:filter={(event) => filterByTag(event.detail.tag)} />
        {:else}
          <IocRulesPanel bind:this={iocPanel} />
        {/if}
      </div>
      {#if activeTool === 'conditions' || activeTool === 'groups'}
        <div class="analysis-drawer-footer">
          <button type="button" class="ghost compact-action" on:click={() => void openRelatedTool(activeTool === 'conditions' ? 'groups' : 'conditions')}>
            {activeTool === 'conditions' ? 'Go to Groups' : 'Go to Rules'}
            <svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"
              stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M5 12h14m-6-6 6 6-6 6" /></svg>
          </button>
        </div>
      {/if}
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
    display: flex;
    flex-direction: column;
    width: min(560px, calc(100% - 16px));
    min-height: 0;
    border: 1px solid var(--border);
    background: var(--surface);
    box-shadow: var(--shadow-strong);
  }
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
  .analysis-tabs button { border: 1px solid transparent; border-radius: 4px; padding: 4px 7px; background: transparent; color: var(--muted); font-size: 11px; }
  .analysis-tabs button[aria-selected='true'] { background: var(--accent-soft); border-color: var(--accent-border); color: var(--fg); }
  .analysis-tabs button:hover { color: var(--fg); background: var(--surface-weak); }
  .tool-groups { display: flex; align-items: center; flex: 0 0 auto; gap: 3px; margin-left: 3px; padding-left: 8px; border-left: 1px solid var(--border); }
  .export-button { width: 33px; min-width: 33px; padding: 0; justify-content: center; }
  button:focus-visible { outline: 2px solid var(--accent-border); outline-offset: 1px; }

  .analysis-close {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    width: 27px;
    height: 27px;
    padding: 0;
    border: 1px solid transparent;
    border-radius: 4px;
    color: var(--muted);
    background: transparent;
  }
  .analysis-close:hover { background: var(--surface-weak); color: var(--fg); }
  .analysis-body { flex: 1; min-height: 0; overflow: auto; padding: 10px; }
  .analysis-body.extract-content { display: flex; flex-direction: column; overflow: hidden; }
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
  .column-panel {
    max-height: min(440px, 65vh);
  }
  .column-actions {
    display: flex;
    gap: 10px;
    padding: 0 6px 7px;
  }
  .column-actions button {
    padding: 0;
    border: 0;
    border-radius: 0;
    background: transparent;
    color: var(--accent);
    font-size: 11px;
  }
  .column-search {
    width: 100%;
    margin-bottom: 5px;
    min-height: 27px;
  }
  .column-panel ul {
    min-height: 0;
  }
  .column-panel li {
    padding: 3px 6px;
    min-height: 25px;
  }
  .column-panel li label {
    min-width: 0;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }
  .column-empty {
    margin: 6px;
    color: var(--muted);
    font-size: 11px;
  }
</style>
