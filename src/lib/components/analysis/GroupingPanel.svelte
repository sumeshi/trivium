<script lang="ts">
  import { formatCount } from "../../utils/formatCount";
  import { keepNavigationFocus } from "../../utils/keyboard";
  import Icon from "../Icon.svelte";
  import TimeColumnOptions from "./TimeColumnOptions.svelte";
  import { createPanelRequest } from "../../panelRequest";
  import { createEventDispatcher, onDestroy, tick } from "svelte";
  import { get } from "svelte/store";
  import { datetimeAnalysisColumns } from "../../analysis/analysisColumns";
  import { formatDateTimeInColumn } from "../../analysis/dateDisplay";
  import { showToast } from "../../utils/toast";
  import { GROUP_GRANULARITIES, GROUP_PAGE_SIZE, groupDisplayValue, groupRowsPage, isMissingGroup, MAX_GROUP_LEVELS, pruneGroupGranularities, selectedGroupGranularities, visibleGroups } from "../../analysis/grouping";
  import type { GroupGranularity, GroupSortDirection, GroupSortKey } from "../../analysis/grouping";
  import type { AnalysisQuery, Backend, GroupTreeArgs, OpenGroupCsvArgs } from "../../backend";
  import type { GroupTreeNode, GroupTreeResponse } from "../../types";
  import type { RowJump } from "../../workspace/navigation";
  import { useWorkspace } from "../../workspace/context";

  const { backend, columnFormats, columnLabels, projectDetail, analysisQuery, requestAnnotationRefresh, resultAnnotationVersion, filterByGroupPath, clearGroupFilter, groupSelection, createReadScope, captureRows } = useWorkspace();
  const reads = createReadScope();
  const requests = createPanelRequest((busy, message) => {
    loading = busy; error = message;
  }, requestAnnotationRefresh);
  const dispatch = createEventDispatcher<{ openResults: OpenGroupCsvArgs; jumpOccurrence: RowJump; submit: void }>();
  export let groupColumns: string[] = [];
  export let granularities: Record<string, GroupGranularity> = {};
  export let sortBy: GroupSortKey = "count";
  export let sortDirection: GroupSortDirection = "desc";
  export let timeColumn = "";
  export let analysisBusy = false;
  export let resultReady = true;
  let panel: HTMLElement | null = null;
  let pageControls: HTMLElement;
  let nextLevelSelect: HTMLSelectElement | undefined;
  let tree: GroupTreeResponse | null = null;
  let treeScope: GroupTreeArgs | null = null;
  let expanded = new Set<GroupTreeNode>();
  let page = 0;
  let error = "";
  let loading = false;
  let lastKey = "";
  let refreshRevision = 0;
  let previousGrouping = "";
  let changingPath = false;
  let previousColumns: string[] = [];
  let previousGranularities: GroupGranularity[] = [];

  let occurrenceJump: AbortController | undefined;
  onDestroy(() => { occurrenceJump?.abort(); reads.dispose(); requests.dispose(); });

  $: columns = $projectDetail?.columns ?? [];
  $: timeChoices = datetimeAnalysisColumns(columns, $projectDetail?.column_kinds);
  $: effectiveTimeColumn = columns.includes(timeColumn) ? timeColumn : "";
  $: projectId = $projectDetail?.project.meta.id ?? "";
  $: availableColumns = columns.filter((name) => !groupColumns.includes(name));
  $: selectedGranularities = selectedGroupGranularities(groupColumns, granularities);
  $: groupingKey = JSON.stringify([projectId, groupColumns, selectedGranularities]);
  $: if (groupingKey !== previousGrouping) {
    const selection = get(groupSelection);
    if (selection && previousGrouping) {
      let keep = 0;
      while (keep < selection.columns.length && selection.columns[keep] === groupColumns[keep]
        && (previousColumns[keep] !== groupColumns[keep]
          || previousGranularities[keep] === selectedGranularities[keep])) keep++;
      if (keep < selection.path.length) void selectPath(keep);
    }
    previousGrouping = groupingKey;
    previousColumns = [...groupColumns];
    previousGranularities = [...selectedGranularities];
  }
  $: requestKey = JSON.stringify([
    projectId, groupColumns, selectedGranularities, effectiveTimeColumn, $resultAnnotationVersion, $analysisQuery, refreshRevision,
    $projectDetail?.project.meta.datetime_formats ?? {},
  ]);
  $: if (!$backend || !projectId || groupColumns.length === 0 || (!resultReady && loading)) {
    reads.cancelAll();
    requests.invalidate();
    lastKey = "";
    clearTree();
    loading = false;
    error = "";
  } else if (resultReady && !changingPath && requestKey !== lastKey) {
    lastKey = requestKey;
    void loadTree($backend, projectId, groupColumns, selectedGranularities, effectiveTimeColumn, $analysisQuery);
  }
  $: visible = visibleGroups(tree?.nodes ?? [], expanded, sortBy, sortDirection);
  $: presentation = groupRowsPage(visible, page);
  $: treeReady = resultReady && !!tree && !loading && lastKey === requestKey;

  $: if (!treeReady && occurrenceJump) {
    occurrenceJump.abort();
    occurrenceJump = undefined;
  }

  function setLevels(levels: string[]) {
    groupColumns = levels;
    granularities = pruneGroupGranularities(levels, granularities);
  }

  export async function groupByColumn(columnId: string): Promise<void> {
    if (!columns.includes(columnId) || groupColumns.includes(columnId)) return;
    if (groupColumns.length >= MAX_GROUP_LEVELS) {
      error = `Use up to ${MAX_GROUP_LEVELS} group levels. Remove a level before adding another.`;
      return;
    }
    setLevels([...groupColumns, columnId]);
    await tick();
  }

  async function restoreGroupingFocus(event: MouseEvent | undefined, index: number, keepTrigger = false) {
    if (event?.detail !== 0) return;
    const trigger = event.currentTarget as HTMLButtonElement;
    if (document.activeElement !== trigger) return;
    await tick();
    const active = document.activeElement;
    if (!panel?.isConnected || (active && active !== trigger && active !== document.body)) return;
    const level = index < 0 ? nextLevelSelect : panel.querySelector<HTMLElement>(`#group-level-${index}`);
    const target = keepTrigger && trigger.isConnected && !trigger.disabled ? trigger : level;
    target?.focus();
  }

  function moveColumn(index: number, delta: -1 | 1, event: MouseEvent) {
    const next = index + delta;
    if (next < 0 || next >= groupColumns.length) return;
    const copy = [...groupColumns];
    [copy[index], copy[next]] = [copy[next], copy[index]];
    setLevels(copy);
    void restoreGroupingFocus(event, next, true);
  }

  async function replaceColumn(index: number, column: string) {
    if (groupColumns[index] === column || !columns.includes(column) || groupColumns.some((name, position) => position !== index && name === column)) return;
    setLevels(groupColumns.map((name, position) => position === index ? column : name));
    await tick();
    if (panel?.isConnected) panel.querySelector<HTMLElement>(`#group-level-${index}`)?.focus({ preventScroll: true });
  }

  async function addLevel(event: Event) {
    const select = event.currentTarget as HTMLSelectElement;
    const hadFocus = document.activeElement === select;
    await groupByColumn(select.value);
    if (!hadFocus || select.isConnected || !nextLevelSelect) return;
    const nextFocus = nextLevelSelect.disabled
      ? panel?.querySelector<HTMLElement>(`#group-level-${groupColumns.length - 1}`)
      : nextLevelSelect;
    nextFocus?.focus({ preventScroll: true });
  }

  function removeLevel(column: string, event?: MouseEvent) {
    const index = groupColumns.indexOf(column);
    setLevels(groupColumns.filter(name => name !== column));
    void restoreGroupingFocus(event, Math.min(index, groupColumns.length - 1));
  }

  function ungroupAll(event?: MouseEvent) {
    setLevels([]);
    void selectPath(0);
    void restoreGroupingFocus(event, -1);
  }

  async function changeGranularity(name: string, index: number, value: GroupGranularity, control: HTMLElement) {
    const hadFocus = document.activeElement === control;
    granularities = { ...granularities, [name]: value };
    if (!hadFocus) return;
    await tick();
    if (!control.isConnected && panel?.isConnected && groupColumns[index] === name) {
      panel.querySelector<HTMLElement>(`#group-calendar-${index}`)?.focus({ preventScroll: true });
    }
  }

  function changeSort(event: Event) {
    sortBy = (event.currentTarget as HTMLSelectElement).value as GroupSortKey;
    sortDirection = sortBy === "name" ? "asc" : "desc";
    page = 0;
  }

  function toggleSortDirection() {
    sortDirection = sortDirection === "asc" ? "desc" : "asc";
    page = 0;
  }

  function movePage(step: -1 | 1) {
    page = presentation.page + step;
    void keepNavigationFocus(pageControls);
  }

  function recalculate() {
    if (!loading && groupColumns.length > 0) refreshRevision += 1;
  }

  function toggle(node: GroupTreeNode) {
    const next = new Set(expanded);
    if (!next.delete(node)) next.add(node);
    expanded = next;
  }

  function clearTree() {
    tree = null;
    treeScope = null;
    page = 0;
    expanded = new Set();
  }

  async function loadTree(
    api: Backend, activeProjectId: string, selected: string[], groupGranularities: GroupGranularity[], time: string, spec: AnalysisQuery,
  ) {
    reads.cancel("groups");
    clearTree();
    const scope: GroupTreeArgs = structuredClone({
      projectId: activeProjectId, groupColumns: selected, groupGranularities,
      ...(time ? { timeColumn: time } : {}),
      ...spec,
    });
    await requests.run(
      () => reads.run("groups", api, (requestId) => api.groupTree({ ...scope, requestId })),
      next => { tree = next; treeScope = scope; },
    );
  }

  function openResults() {
    if (treeReady && treeScope && tree?.nodes.length && !analysisBusy) {
      const rows = captureRows("filtered");
      if (typeof rows === "string") {
        showToast(rows, "error");
        return;
      }
      dispatch("openResults", {
        ...treeScope, groupSortBy: sortBy, groupSortDirection: sortDirection,
        expectedResultToken: tree.result_token, expectedDatetimeFormats: tree.datetimeFormats,
      });
    }
  }

  function jumpOccurrence(rowIndex: number) {
    if (!treeReady) return;
    occurrenceJump ??= new AbortController();
    dispatch("jumpOccurrence", { rowIndex, signal: occurrenceJump.signal });
  }

  function compactTime(timestamp: string): { date: string; clock: string } {
    const match = timestamp.match(/^\d{2}(\d{2}-\d{2}-\d{2})T(\d{2}:\d{2})/);
    return match ? { date: match[1], clock: match[2] } : { date: "", clock: timestamp };
  }

  function applyPath(path: GroupTreeNode[]) {
    if (!treeReady || !tree) return;
    filterByGroupPath(tree.columns, path, "narrow");
    dispatch("submit");
    void keepNavigationFocus(panel);
  }

  const pathLabel = (labels: ReadonlyMap<string, string>, selectedColumns: string[], path: GroupTreeNode[]) => path.map((part, index) =>
    `${labels.get(selectedColumns[index]) ?? selectedColumns[index]}: ${groupDisplayValue(part)}`).join(" / ");

  function navigatePath(depth: number) {
    void selectPath(depth);
    void keepNavigationFocus(panel);
  }

  async function selectPath(depth: number) {
    const selection = get(groupSelection);
    if (!selection) return;
    if (depth <= 0) clearGroupFilter();
    else filterByGroupPath(selection.columns, selection.path.slice(0, depth));
    // Avoid a second aggregation of the new levels with the previous filter.
    changingPath = true;
    dispatch("submit");
    await tick();
    changingPath = false;
  }
</script>

<section class="grouping-panel" aria-label="Nested grouping" bind:this={panel} tabindex="-1">
  <div class="group-setup-heading">
    <span class="section-label">Grouping</span>
    <div class="group-path-actions">
      <button type="button" class="text-button" on:click={() => navigatePath(($groupSelection?.path.length ?? 1) - 1)} disabled={!$groupSelection}
        aria-label="Back one group" title="Remove the last group filter; keep grouping levels"><Icon name="previous" size={12} />Back</button>
      <button type="button" class="text-button" on:click={ungroupAll} disabled={groupColumns.length === 0 && !$groupSelection}
        title="Remove all grouping levels and their filters">Ungroup all</button>
    </div>
    <div class="group-result-actions">
      <button type="button" class="icon-button" on:click={recalculate}
        disabled={groupColumns.length === 0} aria-disabled={loading || groupColumns.length === 0} aria-busy={loading}
        title="Recalculate groups" aria-label="Recalculate groups">
        <Icon name="reload" size={14} />
      </button>
      <button type="button" class="icon-button" on:click={openResults}
        disabled={!treeReady || analysisBusy || !tree?.nodes.length} aria-busy={analysisBusy}
        aria-label="Open group results in a new tab" title={analysisBusy ? "Opening a results tab…" : "Open group results in a new tab"}>
        <Icon name="open" size={14} />
      </button>
    </div>
  </div>
  {#if groupColumns.length > 0}
    <ol class="group-levels" aria-label="Group levels">
      {#each groupColumns as name, index (name)}
        <li data-group-column={name} style={`--level-depth: ${index}`}>
          <span class="level-link" aria-hidden="true"><Icon name={index === 0 ? 'level' : 'next'} size={12} /></span>
          <select class="level-column" id={`group-level-${index}`} aria-label={`Group level ${index + 1} column`}
            value={name} title={$columnLabels.get(name) ?? name}
            on:change={event => replaceColumn(index, event.currentTarget.value)}>
            {#each columns.filter(column => column === name || !groupColumns.includes(column)) as column}
              <option value={column}>{$columnLabels.get(column) ?? column}</option>
            {/each}
          </select>
          {#if $projectDetail?.column_kinds[name] === "datetime" || selectedGranularities[index] !== "exact"}
            <select class="group-granularity" id={`group-calendar-${index}`}
              aria-label={`Group ${$columnLabels.get(name) ?? name} by`} title="Datetime groups use UTC"
              value={selectedGranularities[index]}
              on:change={(event) => changeGranularity(name, index, event.currentTarget.value as GroupGranularity, event.currentTarget)}>
              {#each GROUP_GRANULARITIES as [value, label]}<option {value}>{label}</option>{/each}
            </select>
          {:else}
            <button type="button" class="icon-button" id={`group-calendar-${index}`}
              aria-label={`Group ${$columnLabels.get(name) ?? name} by day (UTC)`} title="Interpret this column as datetime and group by UTC day"
              on:click={(event) => changeGranularity(name, index, "day", event.currentTarget)}>
              <Icon name="calendar" size={14} />
            </button>
          {/if}
          <div class="level-actions">
            <button type="button" class="icon-button" on:click={(event) => moveColumn(index, -1, event)} disabled={index === 0}
              aria-label={`Move group ${$columnLabels.get(name) ?? name} up`} title="Move level up"><Icon name="moveUp" size={14} /></button>
            <button type="button" class="icon-button" on:click={(event) => moveColumn(index, 1, event)} disabled={index === groupColumns.length - 1}
              aria-label={`Move group ${$columnLabels.get(name) ?? name} down`} title="Move level down"><Icon name="moveDown" size={14} /></button>
            <button type="button" class="icon-button" on:click={(event) => removeLevel(name, event)}
              aria-label={`Remove group ${$columnLabels.get(name) ?? name}`} title="Remove group level"><Icon name="close" size={14} /></button>
          </div>
        </li>
      {/each}
    </ol>
  {/if}
  <div class="add-level">
    <!-- WebKit can suppress a second change at the same option index after an addition. -->
    {#key groupColumns.length}
      <select id="group-next-column" bind:this={nextLevelSelect} value="" aria-label="Group column"
        on:change={addLevel} disabled={availableColumns.length === 0 || groupColumns.length >= MAX_GROUP_LEVELS}>
        <option value="" disabled>Add level…</option>
        {#each availableColumns as name (name)}
          <option value={name}>{$columnLabels.get(name) ?? name}</option>
        {/each}
      </select>
    {/key}
  </div>
  {#if groupColumns.length > 0}
    <label class="group-time-column" title="Missing and invalid timestamps are excluded from the first and last times. All matching rows count.">
      Time column
      <select aria-label="Group time column" bind:value={timeColumn}>
        <TimeColumnOptions choices={timeChoices} labels={$columnLabels} empty="No time range" />
      </select>
    </label>
  {/if}
  {#if $groupSelection}
    <nav class="group-path" aria-label="Selected group path">
      <button type="button" class="text-button" on:click={() => navigatePath(0)} title="Remove group filters; keep other Rules">All groups</button>
      {#each $groupSelection.path as part, index}
        <Icon name="next" size={14} />
        <button type="button" class="path-part" on:click={() => navigatePath(index + 1)}
          aria-current={index === $groupSelection.path.length - 1 ? 'step' : undefined}
          title={`${$columnLabels.get($groupSelection.columns[index]) ?? $groupSelection.columns[index]}: ${groupDisplayValue(part)}`}>
          <span class="path-column">{$columnLabels.get($groupSelection.columns[index]) ?? $groupSelection.columns[index]}</span>
          <Icon name="next" size={14} />
          <span class="group-value-label">{groupDisplayValue(part)}</span>
        </button>
      {/each}
    </nav>
  {/if}
  {#if resultReady && error}<p class="panel-error" role="alert">{error}</p>{/if}
  {#if resultReady && loading}
    <p class="group-summary" role="status">Grouping current results…</p>
  {:else if treeReady && tree}
    <div class="group-summary">
      <span><strong class="section-label">Values</strong> ({formatCount(tree.total, 'row')} in {formatCount(tree.nodes.length, 'group')})</span>
      <div class="group-sort">
        <select aria-label="Sort groups by" title="Sort each group level" value={sortBy} on:change={changeSort}>
          <option value="name">Name</option><option value="count">Count</option>
        </select>
        <button type="button" class="icon-button" on:click={toggleSortDirection}
          aria-label={sortDirection === "asc" ? "Sort groups descending" : "Sort groups ascending"}
          title={sortDirection === "asc" ? "Ascending — switch to descending" : "Descending — switch to ascending"}>
          <Icon name={sortDirection === 'asc' ? 'sortAsc' : 'sortDesc'} size={14} />
        </button>
        <button type="button" class="text-button" on:click={() => { expanded = new Set(); page = 0; }} disabled={expanded.size === 0}>Collapse all</button>
      </div>
    </div>
    {#if treeScope?.timeColumn && tree.nodes.length}
      {@const timeFormat = $columnFormats[treeScope.timeColumn]}
      <p class="group-time-scope">First and last observed in current results (UTC{timeFormat && timeFormat !== "iso" ? timeFormat : ""})</p>
    {/if}
    {#if tree.nodes.length === 0}<p class="group-summary">No groups in the current result.</p>{/if}
    <div class="group-tree" class:with-time={Boolean(treeScope?.timeColumn)} aria-label="Group results">
      {#if presentation.rows.length}
        <div class="group-result-heading" aria-hidden="true">
          <span class="value-heading">Value</span><span class="group-count">Count</span>
          {#if treeScope?.timeColumn}<div class="group-occurrences"><span>First</span><span>Last</span></div>{/if}
        </div>
      {/if}
      {#each presentation.rows as row (row.node)}
        <div class="group-row" data-depth={row.depth} data-group-label={row.node.label} data-group-missing={isMissingGroup(row.node)} style={`--group-depth: ${row.depth}`}>
          {#if row.node.children.length > 0}
            <button type="button" class="expand-group" on:click={() => toggle(row.node)}
              aria-expanded={expanded.has(row.node)} aria-label={`${expanded.has(row.node) ? "Collapse" : "Expand"} group ${groupDisplayValue(row.node)}`}
              title={expanded.has(row.node) ? "Collapse nested groups" : "Expand nested groups"}>
              <Icon name={expanded.has(row.node) ? 'down' : 'next'} size={12} />
            </button>
          {:else}<span class="leaf-mark" aria-hidden="true"></span>{/if}
          <button type="button" class="analysis-row-action group-value" on:click={() => applyPath(row.path)}
            title={`Filter by ${pathLabel($columnLabels, tree.columns, row.path)} (${formatCount(row.node.count, 'row')})`}>
            <span class="group-value-column">{$columnLabels.get(tree.columns[row.depth]) ?? tree.columns[row.depth]}</span><span class="group-value-divider" aria-hidden="true"><Icon name="next" size={12} /></span><span class="group-value-label">{groupDisplayValue(row.node)}</span>
          </button>
          <span class="group-count">{row.node.count.toLocaleString()}</span>
          {#if treeScope?.timeColumn}
            {@const timeFormat = $columnFormats[treeScope.timeColumn]}
            <div class="group-occurrences">
              {#each [{ kind: "first", label: "First", occurrence: row.node.first }, { kind: "last", label: "Last", occurrence: row.node.last }] as { kind, label, occurrence }}
                {#if occurrence}
                  {@const timestamp = formatDateTimeInColumn(occurrence.timestamp, timeFormat)}
                  {@const short = compactTime(timestamp)}
                  {@const description = `${label} observed ${timestamp}. Go to row #${(occurrence.rowIndex + 1).toLocaleString()}`}
                  <button type="button" data-group-occurrence={kind} class="group-occurrence"
                    title={description} aria-label={description} on:click={() => jumpOccurrence(occurrence.rowIndex)}>
                    <time datetime={occurrence.timestamp}><span class="group-date">{short.date}</span> {short.clock}</time>
                  </button>
                {:else}
                  <span class="group-no-time" title={`No valid timestamp for ${kind} occurrence`}>—</span>
                {/if}
              {/each}
            </div>
          {/if}
        </div>
      {/each}
    </div>
    {#if presentation.pages > 1}
      <nav class="group-pages" aria-label="Group result pages" bind:this={pageControls} tabindex="-1">
        <button type="button" class="ghost compact-action" on:click={() => movePage(-1)} disabled={presentation.page === 0} aria-label="Previous group page">Previous</button>
        <span>{presentation.page + 1} / {presentation.pages} ({GROUP_PAGE_SIZE} per page)</span>
        <button type="button" class="ghost compact-action" on:click={() => movePage(1)} disabled={presentation.page + 1 >= presentation.pages} aria-label="Next group page">Next</button>
      </nav>
    {/if}
  {:else if !groupColumns.length}
    <p class="group-summary">No grouping columns selected.</p>
  {/if}
</section>

<style>
  .grouping-panel { display: grid; grid-template-columns: minmax(0, 1fr); gap: 9px; container-type: inline-size; }
  .group-setup-heading, .group-path-actions, .group-result-actions, .level-actions { display: flex; align-items: center; gap: 5px; }
  .group-setup-heading { flex-wrap: wrap; }
  .group-path-actions { flex-wrap: wrap; }
  .group-result-actions, .level-actions { margin-inline-start: auto; }
  .section-label { font-weight: 600; color: var(--fg); font-size: 10px; }
  .add-level select { width: 100%; min-width: 0; }
  .group-time-column { display: flex; align-items: center; gap: 8px; min-width: 0; color: var(--muted); font-size: 11px; }
  .group-time-column select { flex: 1; min-width: 0; }
  .icon-button { display: inline-flex; align-items: center; justify-content: center; flex: 0 0 auto; width: 24px; height: 24px; padding: 0; border: 1px solid transparent; border-radius: 3px; background: transparent; color: var(--muted); }
  .icon-button:hover:not(:disabled, [aria-disabled="true"]), .text-button:hover:not(:disabled) { color: var(--fg); background: var(--accent-soft); }
  .icon-button[aria-disabled="true"]:not(:disabled) { opacity: .45; cursor: default; }
  .icon-button:focus-visible, .expand-group:focus-visible, .group-occurrence:focus-visible, .text-button:focus-visible, .path-part:focus-visible { outline: 1px solid var(--accent); outline-offset: 1px; }
  button:disabled { opacity: .4; }
  .group-levels { list-style: none; padding: 0; margin: 0; display: grid; gap: 3px; }
  .group-levels li { display: flex; flex-wrap: wrap; align-items: center; gap: 5px; min-width: 0; padding-left: calc(5px + min(var(--level-depth), 3) * 5px); border-left: 2px solid var(--border); }
  .level-link { display: inline-flex; align-items: center; flex: 0 0 12px; color: var(--muted); }
  .level-column { flex: 1 1 96px; min-width: min(96px, 100%); width: 0; height: 27px; padding: 0 5px; font-size: 11px; }
  .group-granularity { flex: 0 0 102px; width: 102px; height: 25px; padding: 0 3px; font-size: 10px; }
  .group-summary { display: flex; align-items: center; justify-content: space-between; flex-wrap: wrap; gap: 8px; margin: 0; padding-top: 8px; border-top: 1px solid var(--border); font-size: 10px; color: var(--muted); }
  .group-sort { display: flex; flex-wrap: wrap; align-items: center; gap: 3px; min-width: 0; }
  .group-sort select { flex: 0 0 auto; width: auto; min-width: 65px; height: 24px; padding: 2px 4px; font-size: 10px; }
  .group-sort .text-button { white-space: nowrap; }
  .text-button { display: inline-flex; align-items: center; gap: 3px; background: transparent; border: 0; padding: 2px 4px; border-radius: 3px; color: var(--muted); font-size: 10px; }
  .panel-error { margin: 0; color: var(--danger); font-size: 11px; }
  .group-tree { display: grid; grid-template-columns: minmax(0, 1fr); min-width: 0; }
  .group-result-heading, .group-row {
    display: grid;
    grid-template-columns: calc(19px + var(--group-depth, 0) * 8px) minmax(0, 1fr) clamp(40px, 13%, 74px);
    align-items: center;
    gap: 3px;
    min-width: 0;
  }
  .group-occurrences {
    display: grid;
    grid-column: 1 / -1;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 3px;
    justify-self: end;
    width: min(171px, 100%);
  }
  @container (width > 420px) {
    .with-time .group-result-heading, .with-time .group-row {
      grid-template-columns: calc(19px + var(--group-depth, 0) * 8px) minmax(0, 1fr)
        clamp(40px, 13%, 74px) repeat(2, minmax(0, clamp(84px, 18%, 92px)));
    }
    .group-occurrences { display: contents; }
  }
  .group-result-heading { padding-bottom: 3px; color: var(--muted); font-size: 10px; }
  .group-result-heading > .value-heading { grid-column: 2; padding-left: 6px; }
  .group-result-heading .group-occurrences > span { padding-left: 4px; }
  .group-row { border-top: 1px solid var(--border); }
  .expand-group, .leaf-mark { display: inline-flex; align-items: center; justify-content: center; justify-self: end; width: 19px; height: 25px; background: transparent; border: 0; padding: 0; color: var(--muted); }
  .expand-group:hover { color: var(--fg); }
  .group-value { align-items: center; gap: 5px; }
  .group-value-divider { display: inline-flex; }
  .group-value-label { min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: pre; }
  .group-value-column { flex: 0 1 auto; max-width: 45%; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; color: var(--muted); font-size: 10px; }
  .group-path { display: flex; align-items: center; flex-wrap: wrap; gap: 3px; min-width: 0; color: var(--muted); font-size: 10px; }
  .path-part { display: inline-flex; gap: 4px; align-items: center; min-width: 0; max-width: 100%; padding: 2px 4px; border: 1px solid var(--border); border-radius: 3px; color: var(--fg); background: var(--surface); font: inherit; }
  .path-part > span:not(.group-value-label) { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .path-part[aria-current="step"] { border-color: var(--accent-border); }
  .path-column { color: var(--muted); }
  .group-count { padding-right: 5px; overflow: hidden; text-overflow: ellipsis; text-align: right; color: var(--muted); font-size: 11px; font-variant-numeric: tabular-nums; }
  .group-result-heading > .group-count { font-size: inherit; }
  .group-time-scope { margin: 0; color: var(--muted); font-size: 10px; }
  .group-occurrence, .group-no-time { padding: 3px 4px; font-variant-numeric: tabular-nums; font-size: 10px; text-align: left; }
  .group-occurrence { min-width: 0; min-height: 25px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; border: 0; border-radius: 3px; background: transparent; color: var(--fg); }
  .group-date, .group-no-time { color: var(--muted); }
  .group-occurrence:hover:not(:disabled) { background: var(--accent-soft); }
  .group-pages { display: flex; align-items: center; justify-content: space-between; gap: 5px; font-size: 10px; color: var(--muted); }
</style>
