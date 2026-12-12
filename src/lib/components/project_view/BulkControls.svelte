<script lang="ts">
  import { createEventDispatcher, onDestroy } from "svelte";
  import { get } from "svelte/store";
  import { errorMessage, isResultChanged } from "../../errors";
  import { buildBulkAnnotateArgs, buildBulkPatch } from "../../bulkAnnotation";
  import type { BulkFlag, BulkTagOperation, BulkTarget } from "../../bulkAnnotation";
  import { showToast } from "../../utils/toast";
  import { FLAG_OPTIONS } from './state';
  import { useWorkspace } from "../../workspaceContext";

  const workspace = useWorkspace();
  const { appliedResultLoading, queryCountKnown, backend, projectDetail, selectedCount, selectionNeedsValidation, totalFilteredRows } = workspace;
  const dispatch = createEventDispatcher<{ refresh: void }>();
  let target: BulkTarget = "filtered";
  let flag: BulkFlag = "keep";
  let memo = "";
  let clearMemo = false;
  let tagInput = "";
  let tagOperation: BulkTagOperation = "add";
  let count: number | null = null;
  let resultKind: "applied" | "restored" = "applied";
  let error = "";
  let busy = false;
  let alive = true;
  let generation = 0;

  const invalidate = () => {
    generation += 1;
    error = "";
  };
  // Only results and selections depend on the current table view. A project
  // change invalidates every scope, including All rows.
  const subscriptions = [workspace.currentProjectId, workspace.appliedFilters,
    workspace.search, workspace.searchColumns, workspace.flagFilter,
    workspace.bookmarkedOnly, workspace.conditionPayload,
    workspace.sortKey, workspace.sortDirection, workspace.selectedRowIds].map(store => {
    let initial = true;
    return store.subscribe(() => {
      if (initial) { initial = false; return; }
      if (store === workspace.currentProjectId || target !== "all") invalidate();
    });
  });
  const cleanup = () => {
    if (!alive) return;
    alive = false; subscriptions.forEach(stop => stop());
  };
  // Workspace teardown clears stores before child components unmount. Stop
  // observing those clears so a captured Apply can finish for its old case.
  const unregister = workspace.onDispose(cleanup);
  onDestroy(() => { unregister(); cleanup(); });

  $: allRowCount = $projectDetail?.project.meta.total_records ?? 0;
  $: selectedTargetEmpty = target === "selection" && $selectedCount === 0;
  $: selectionUnavailable = target === "selection" && $selectionNeedsValidation;
  $: filteredResultUnavailable = target === "filtered" && ($appliedResultLoading || !$queryCountKnown);
  $: targetEmpty = selectedTargetEmpty || (target === "filtered" && $totalFilteredRows === 0) || (target === "all" && allRowCount === 0);
  $: patch = buildBulkPatch({ flag, memo, clearMemo, tag: tagInput, tagOperation });
  $: hasPatch = Object.keys(patch).length > 0;
  $: targetUnavailable = filteredResultUnavailable || selectionUnavailable;
  $: cannotApply = !hasPatch || targetEmpty || targetUnavailable;

  const captureArgs = () => buildBulkAnnotateArgs({
    projectId: get(workspace.currentProjectId) ?? "", target,
    selectedRowIds: Array.from(get(workspace.selectedRowIds)),
    resultToken: get(workspace.resultToken),
    // The displayed result's applied query remains authoritative while the
    // main search input is still waiting for its debounce.
    filters: get(workspace.appliedFilters), sortKey: get(workspace.sortKey),
    sortDirection: get(workspace.sortDirection),
    patch: buildBulkPatch({ flag, memo, clearMemo, tag: tagInput, tagOperation }),
  });

  const chooseFlag = (value: BulkFlag) => {
    flag = flag === value ? "keep" : value;
    invalidate();
  };

  const run = async (operation: "apply" | "undo") => {
    const api = get(backend), owner = get(workspace.currentProjectId);
    if (!api || !owner || busy) return;
    if (operation === "apply" && cannotApply) return;
    if (operation === "apply" && target === "filtered" && workspace.annotationResultPending()) {
      count = null;
      error = "Wait for annotation changes to finish before applying to current results.";
      return;
    }
    const meta = get(projectDetail)?.project.meta;
    const sourceName = meta?.source_file_name || meta?.name;
    const ticket = generation;
    const owned = () => alive && get(workspace.currentProjectId) === owner;
    const current = () => owned() && generation === ticket
      && !(target === "selection" && get(selectionNeedsValidation))
      && !(target === "filtered" && (get(appliedResultLoading) || !get(queryCountKnown)));
    busy = true; error = ""; count = null;
    try {
      // Closing the panel preserves an accepted Apply. Changes that affect
      // the target while mounted cancel a pending preview.
      const result = operation === "undo"
        ? await api.bulkUndo({ projectId: owner })
        : await api.bulkApply(captureArgs(), () => generation === ticket && (!alive || current()));
      if (!owned()) return;
      if (!result) { error = "Target changed. Apply again."; return; }
      count = result.updated;
      resultKind = operation === "undo" ? "restored" : "applied";
      if (count > 0) dispatch("refresh");
    } catch (err) {
      const detail = errorMessage(err);
      if (owned() && !isResultChanged(err)) error = detail;
      else {
        const action = operation === "undo" ? "undo bulk annotation" : "apply bulk annotation";
        const source = sourceName ? ` for ${sourceName}` : "";
        showToast(`Could not ${action}${source}. ${detail}`, "error");
      }
    } finally { if (alive) busy = false; }
  };
</script>

<div class="stats-panel bulk-form">
  <p class="bulk-help bulk-wide">Apply flags, notes, or tags to the rows you choose.</p>
  <label class="bulk-field bulk-inline">Rows
    <select bind:value={target} aria-label="Bulk target" disabled={busy} on:change={invalidate}>
      <option value="selection" disabled={$selectedCount === 0}>Selected ({$selectedCount})</option>
      <option value="filtered">Current results ({$queryCountKnown ? $totalFilteredRows : $appliedResultLoading ? '…' : 'unavailable'})</option>
      <option value="all">All rows ({allRowCount})</option>
    </select>
  </label>
  <div class="bulk-field bulk-inline">
    <span title="Unselected flags stay unchanged">Flag</span>
    <div class="bulk-flag-buttons" role="group" aria-label="Bulk flag">
      {#each FLAG_OPTIONS as option}
        <button type="button" class={`bulk-flag bulk-flag-${option.value}`} class:selected={flag === option.value}
          aria-label={`Set bulk flag ${option.label}`} aria-pressed={flag === option.value}
          title={`Set ${option.label}; click again to leave flags unchanged`} disabled={busy}
          on:click={() => chooseFlag(option.value)}>{option.hint} {option.label}</button>
      {/each}
      <button type="button" class="bulk-flag bulk-unflag" class:selected={flag === ''}
        aria-label="Clear bulk flags" aria-pressed={flag === ''}
        title="Remove flags from target rows; click again to leave flags unchanged" disabled={busy}
        on:click={() => chooseFlag('')}>Unflagged</button>
    </div>
  </div>
  <div class="bulk-field bulk-wide">
    <div class="bulk-field-heading">
      <label for="bulk-note">Note</label>
      <label class="bulk-clear" title="Remove notes from matching rows">
        <input type="checkbox" bind:checked={clearMemo} disabled={busy} on:change={event => { if (event.currentTarget.checked) memo = ""; invalidate(); }} />
        Clear note
      </label>
    </div>
    <input id="bulk-note" bind:value={memo} placeholder="Add or replace note" aria-label="Bulk note" disabled={busy || clearMemo} on:input={invalidate} />
  </div>
  <div class="bulk-field bulk-wide">
    <label for="bulk-tag">Tag</label>
    <div class="bulk-tag">
      <select bind:value={tagOperation} aria-label="Bulk tag action" disabled={busy} on:change={invalidate}>
        <option value="add">Add</option><option value="remove">Remove</option><option value="clear">Clear tags</option>
      </select>
      <input id="bulk-tag" bind:value={tagInput} placeholder="Tag name" aria-label="Bulk tag"
        title={tagOperation === 'remove' ? 'Remove one exact tag name, including spaces.' : 'Add one tag name with surrounding spaces trimmed.'}
        disabled={busy || tagOperation === 'clear'} on:input={invalidate} />
    </div>
  </div>
  <div class="bulk-actions bulk-wide">
    <button type="button" class="ghost compact-action" on:click={() => void run("undo")} aria-disabled={busy} title="Undo the last bulk annotation">Undo</button>
    <button type="button" class="primary compact-action" on:click={() => void run("apply")}
      aria-disabled={busy || cannotApply}>Apply</button>
  </div>
  {#if count !== null}<span class="condition-count bulk-wide" role="status">{count.toLocaleString()} rows {resultKind}</span>{/if}
  {#if selectedTargetEmpty}<span class="condition-count bulk-wide">No rows selected</span>{/if}
  {#if error}<p class="condition-count bulk-wide" role="alert">{error}</p>{/if}
</div>

<style>
  .bulk-form { display: grid; grid-template-columns: minmax(0, 1fr); gap: 8px; container-type: inline-size; }
  .bulk-help { color: var(--muted); font-size: 10px; line-height: 1.45; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .bulk-field { display: flex; flex-direction: column; align-items: stretch; gap: 4px; min-width: 0; color: var(--muted); font-size: 11px; }
  .bulk-field > label { color: var(--muted); }
  .bulk-inline { display: grid; grid-template-columns: 38px minmax(0, 1fr); align-items: center; gap: 6px; }
  .bulk-field-heading { display: flex; align-items: center; justify-content: space-between; gap: 8px; }
  .bulk-wide { grid-column: 1 / -1; }
  .bulk-field input:not([type=checkbox]), .bulk-field select { min-width: 0; width: 100%; }
  .bulk-flag-buttons { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); align-items: center; gap: 4px; min-height: 31px; }
  @container (width < 360px) {
    .bulk-flag-buttons { grid-template-columns: repeat(2, minmax(0, 1fr)); }
  }
  .bulk-flag { padding: 4px 5px; border: 1px solid var(--border); border-radius: 4px; background: transparent; font: inherit; white-space: nowrap; }
  .bulk-flag-safe { color: var(--positive); }
  .bulk-flag-suspicious { color: var(--warning); }
  .bulk-flag-critical { color: var(--danger); }
  .bulk-unflag { min-width: 25px; color: var(--muted); }
  .bulk-flag:hover, .bulk-unflag.selected { background: var(--accent-soft); border-color: var(--accent-border); }
  .bulk-flag-safe.selected { background: var(--flag-safe-selected-bg, var(--positive)); color: var(--flag-safe-selected-fg, var(--flag-selected-text)); border-color: var(--flag-safe-selected-border, var(--positive)); }
  .bulk-flag-suspicious.selected { background: var(--flag-suspicious-selected-bg, var(--warning)); color: var(--flag-suspicious-selected-fg, var(--flag-selected-text)); border-color: var(--flag-suspicious-selected-border, var(--warning)); }
  .bulk-flag-critical.selected { background: var(--flag-critical-selected-bg, var(--danger)); color: var(--flag-critical-selected-fg, var(--flag-selected-text)); border-color: var(--flag-critical-selected-border, var(--danger)); }
  .bulk-flag:focus-visible { outline: 2px solid var(--accent); outline-offset: 1px; }
  .bulk-clear { display: inline-flex; align-items: center; gap: 5px; white-space: nowrap; }
  .bulk-tag { display: flex; gap: 5px; }
  .bulk-tag select { flex: 0 0 92px; }
  .bulk-tag input { flex: 1; }
  .bulk-actions { display: flex; align-items: center; gap: 5px; }
  .bulk-actions .primary { flex: 1; }
  .bulk-actions button[aria-disabled='true'] { opacity: .5; cursor: default; }
  .bulk-form > p { margin: 0; }
</style>
