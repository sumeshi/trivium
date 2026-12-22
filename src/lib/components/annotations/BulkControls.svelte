<script lang="ts">
  import { formatCount } from "../../utils/formatCount";
  import { onDestroy } from "svelte";
  import { rawText } from "../../utils/textareaText";
  import { get } from "svelte/store";
  import { errorMessage, isResultChanged } from "../../errors";
  import { buildBulkAnnotateArgs, buildBulkPatch } from "../../annotations/bulkAnnotation";
  import type { BulkFlag, BulkTagOperation, BulkTarget } from "../../annotations/bulkAnnotation";
  import { showToast } from "../../utils/toast";
  import { FLAG_OPTIONS } from '../../table/state';
  import { useWorkspace } from "../../workspace/context";

  const workspace = useWorkspace();
  const { resultStatus, backend, projectDetail, rowSelection, selectedCount, selectionNeedsValidation, totalFilteredRows } = workspace;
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
    workspace.sortKey, workspace.sortDirection, rowSelection].map(store => {
    let initial = true;
    return store.subscribe(() => {
      if (initial) { initial = false; return; }
      if (store === rowSelection && target !== "selection") return;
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
  $: usesResult = target === "filtered" || (target === "selection" && !!$rowSelection.all);
  $: filteredResultUnavailable = usesResult && $resultStatus !== "ready";
  $: targetEmpty = selectedTargetEmpty || (target === "filtered" && $totalFilteredRows === 0) || (target === "all" && allRowCount === 0);
  $: patch = buildBulkPatch({ flag, memo, clearMemo, tag: tagInput, tagOperation });
  $: hasPatch = Object.keys(patch).length > 0;
  $: targetUnavailable = filteredResultUnavailable || selectionUnavailable;
  $: cannotApply = !hasPatch || targetEmpty || targetUnavailable;

  const captureArgs = () => buildBulkAnnotateArgs({
    projectId: get(workspace.currentProjectId) ?? "", target,
    selection: get(rowSelection),
    resultToken: get(workspace.resultToken),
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
    if (operation === "apply" && usesResult && workspace.annotationResultPending()) {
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
      && (!usesResult || get(resultStatus) === "ready");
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
  <label class="bulk-field">Rows
    <select bind:value={target} aria-label="Bulk target" disabled={busy} on:change={invalidate}>
      <option value="selection" disabled={$selectedCount === 0}>Selected ({$selectedCount})</option>
      <option value="filtered">Current results ({$resultStatus === 'ready' ? $totalFilteredRows : $resultStatus === 'pending' ? '…' : 'unavailable'})</option>
      <option value="all">All rows ({allRowCount})</option>
    </select>
  </label>
  <div class="bulk-field">
    <span title="Unselected flags stay unchanged">Flag</span>
    <div class="bulk-flag-buttons" role="group" aria-label="Bulk flag">
      {#each FLAG_OPTIONS as option}
        <button type="button" class={`bulk-flag bulk-flag-${option.value}`} class:selected={flag === option.value}
          aria-label={`Set bulk flag ${option.label}`} aria-pressed={flag === option.value}
          title={`Set ${option.label}; click again to leave flags unchanged`} disabled={busy}
          on:click={() => chooseFlag(option.value)}>{option.hint}<span>{option.label}</span></button>
      {/each}
      <button type="button" class="bulk-flag bulk-unflag" class:selected={flag === ''}
        aria-label="Clear bulk flags" aria-pressed={flag === ''}
        title="Remove flags from target rows; click again to leave flags unchanged" disabled={busy}
        on:click={() => chooseFlag('')}>–<span>Unflagged</span></button>
    </div>
  </div>
  <div class="bulk-field">
    <label for="bulk-tag">Tag</label>
    <div class="bulk-tag">
      <select bind:value={tagOperation} aria-label="Bulk tag action" disabled={busy} on:change={invalidate}>
        <option value="add">Add</option><option value="remove">Remove</option><option value="clear">Clear tags</option>
      </select>
      <textarea id="bulk-tag" rows={/[\r\n]/.test(tagInput) ? 2 : 1} wrap="off" placeholder="Tag name" aria-label="Bulk tag"
        use:rawText={{ value: tagInput, edit: text => { tagInput = text; invalidate(); } }}
        title={tagOperation === 'remove' ? 'Remove one exact tag name, including spaces.' : 'Add one tag name with surrounding spaces trimmed.'}
        disabled={busy || tagOperation === 'clear'}></textarea>
    </div>
  </div>
  <div class="bulk-field">
    <label for="bulk-note">Note</label>
    <label class="bulk-clear" title="Remove notes from matching rows">
      <input type="checkbox" bind:checked={clearMemo} disabled={busy} on:change={event => { if (event.currentTarget.checked) memo = ""; invalidate(); }} />
      Clear note
    </label>
    <textarea id="bulk-note" rows="3" placeholder="Add or replace note" aria-label="Bulk note"
      use:rawText={{ value: memo, edit: text => { memo = text; invalidate(); } }}
      disabled={busy || clearMemo}></textarea>
  </div>
  <div class="bulk-actions">
    <button type="button" class="ghost compact-action" on:click={() => void run("undo")} aria-disabled={busy} title="Undo the last bulk annotation">Undo</button>
    <button type="button" class="primary compact-action" on:click={() => void run("apply")}
      aria-disabled={busy || cannotApply}>Apply</button>
  </div>
  {#if count !== null}<span class="condition-count" role="status">{formatCount(count, 'row')} {resultKind}</span>{/if}
  {#if selectedTargetEmpty}<span class="condition-count">No rows selected</span>{/if}
  {#if error}<p class="condition-count" role="alert">{error}</p>{/if}
</div>

<style>
  .bulk-form { display: grid; grid-template-columns: minmax(0, 1fr); gap: 8px; container-type: inline-size; }
  .bulk-field { display: grid; grid-template-columns: 38px minmax(0, 1fr); align-items: center; gap: 6px; min-width: 0; color: var(--muted); font-size: 11px; }
  .bulk-field select { min-width: 0; width: 100%; }
  #bulk-note { grid-column: 1 / -1; min-width: 0; min-height: 64px; height: auto; resize: vertical; padding: 7px 9px; }
  .bulk-flag-buttons { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); align-items: center; gap: 4px; min-height: 31px; }
  @container (width < 400px) {
    .bulk-flag span { display: none; }
  }
  .bulk-flag { display: flex; align-items: center; justify-content: center; gap: 5px; padding: 4px 5px; border: 1px solid var(--border); border-radius: 4px; background: transparent; font: inherit; white-space: nowrap; }
  .bulk-flag-safe { color: var(--positive); }
  .bulk-flag-suspicious { color: var(--warning); }
  .bulk-flag-critical { color: var(--danger); }
  .bulk-unflag { min-width: 25px; color: var(--muted); }
  .bulk-flag:hover, .bulk-unflag.selected { background: var(--accent-soft); border-color: var(--accent-border); }
  .bulk-flag-safe.selected { background: var(--flag-safe-selected-bg, var(--positive)); color: var(--flag-safe-selected-fg, var(--flag-selected-text)); border-color: var(--flag-safe-selected-border, var(--positive)); }
  .bulk-flag-suspicious.selected { background: var(--flag-suspicious-selected-bg, var(--warning)); color: var(--flag-suspicious-selected-fg, var(--flag-selected-text)); border-color: var(--flag-suspicious-selected-border, var(--warning)); }
  .bulk-flag-critical.selected { background: var(--flag-critical-selected-bg, var(--danger)); color: var(--flag-critical-selected-fg, var(--flag-selected-text)); border-color: var(--flag-critical-selected-border, var(--danger)); }
  .bulk-flag:focus-visible { outline: var(--focus-ring); outline-offset: 1px; }
  .bulk-clear { display: inline-flex; justify-self: start; align-items: center; gap: 5px; white-space: nowrap; }
  .bulk-tag { display: flex; align-items: center; min-width: 0; gap: 5px; }
  .bulk-tag select { flex: 0 0 116px; }
  .bulk-tag textarea { flex: 1; min-width: 0; height: auto; padding: 7px 9px; font-family: inherit; line-height: 16px; resize: none; scrollbar-width: none; }
  .bulk-actions { display: flex; align-items: center; gap: 5px; }
  .bulk-actions .primary { flex: 1; }
  .bulk-actions button[aria-disabled='true'] { opacity: .5; cursor: default; }
  .bulk-form > p { margin: 0; }
</style>
