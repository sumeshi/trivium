<script lang="ts">
  import { chooseSaveDestination } from '../../saveDestination';
  import { onDestroy, tick } from 'svelte';
  import { get } from 'svelte/store';
  import { confirm, open } from '@tauri-apps/plugin-dialog';
  import { iocEntryError } from '../../annotations/iocRules';
  import { copyTextareaText, createTextareaTextEditor, pastedTextareaText, textForTextarea } from '../../utils/textareaText';
  import { SEARCH_SYNTAX_HELP } from '../../filters/searchHelp';
  import { errorMessage } from '../../errors';
  import { caseInsensitivePickerExtensions } from '../../utils/pickerExtensions';
  import { acceptSavePreparation } from '../../workspace/saveDrain';
  import { useWorkspace } from '../../workspace/context';
  import { FLAG_OPTIONS } from '../../table/state';
  import type { IocEntry } from '../../types';
  import type { IocCellMatch } from '../../generated/engine';
  import FlagSelect from './FlagSelect.svelte';

  const { iocEditor, projectDetail, currentProjectId, columnLabels } = useWorkspace();
  const editorState = iocEditor.state;
  const ruleText = createTextareaTextEditor();
  let panel: HTMLDivElement | null = null;
  let picking = false;
  let pickerError = '';
  let alive = true;
  let selectedId = '';
  let selectedPosition = 0;
  let focusTicket = 0;
  onDestroy(() => { alive = false; });
  export function blocksProjectNavigation(): boolean {
    return picking;
  }
  $: busy = picking || $editorState.busy;
  $: dirty = ($editorState.entries, $editorState.applyId, iocEditor.hasUnsavedChanges());
  $: columns = $projectDetail?.columns ?? [];
  $: selectedIndex = Math.max(0, $editorState.entries.findIndex(entry => entry.id === selectedId));
  $: activeIndex = $editorState.entries.some(entry => entry.id === selectedId) ? selectedIndex
    : Math.min(selectedPosition, Math.max(0, $editorState.entries.length - 1));
  $: activeEntry = $editorState.entries[activeIndex] ?? null;
  $: activeProblem = activeEntry ? iocEntryError(activeEntry, columns) : null;
  $: draft = $editorState.draftId ? $editorState.entries.at(-1) : null;
  $: draftProblem = draft ? iocEntryError(draft, columns) : null;
  $: applying = $editorState.entries.find(entry => entry.id === $editorState.applyId);
  $: applyProblem = applying ? iocEntryError(applying, columns) : null;

  const summary = (entry: IocEntry) => {
    const text = entry.cell ? entry.cell.value : entry.query;
    return text === '' ? entry.cell ? 'Empty string' : 'New query rule' : text.slice(0, 180) + (text.length > 180 ? '…' : '');
  };
  const editCellValue = (id: string, cell: IocCellMatch, textarea: HTMLTextAreaElement) => {
    iocEditor.updateCell(id, cell.column, ruleText.edit(cell.value, textarea));
  };
  const pasteCellValue = (id: string, cell: IocCellMatch, event: ClipboardEvent & { currentTarget: HTMLTextAreaElement }) => {
    const value = pastedTextareaText(cell.value, event);
    if (value !== undefined) iocEditor.updateCell(id, cell.column, value);
  };
  const editQuery = (id: string, query: string, input: HTMLTextAreaElement) => {
    iocEditor.update(id, 'query', ruleText.edit(query, input));
  };
  const pasteQuery = (id: string, query: string, event: ClipboardEvent & { currentTarget: HTMLTextAreaElement }) => {
    const value = pastedTextareaText(query, event);
    if (value !== undefined) iocEditor.update(id, 'query', value);
  };

  export async function focusRule(id: string): Promise<void> {
    const index = get(editorState).entries.findIndex(entry => entry.id === id);
    if (!alive || index < 0) return;
    selectedId = id;
    selectedPosition = index;
    const ticket = ++focusTicket;
    await tick();
    if (!alive || ticket !== focusTicket) return;
    const row = [...(panel?.querySelectorAll<HTMLElement>('[data-rule-id]') ?? [])]
      .find(element => element.dataset.ruleId === id);
    row?.scrollIntoView({ block: 'nearest' });
    panel?.querySelector<HTMLTextAreaElement>('.ioc-editor .ioc-query textarea, .ioc-editor .ioc-cell-value')?.focus({ preventScroll: true });
  }
  const add = () => { const id = iocEditor.add(); if (id) void focusRule(id); };
  const remove = (id: string) => {
    if (busy) return;
    const index = get(editorState).entries.findIndex(entry => entry.id === id);
    const wasActive = index === activeIndex;
    selectedPosition = Math.max(0, activeIndex - (index < activeIndex ? 1 : 0));
    if (wasActive) selectedId = '';
    iocEditor.remove(id);
    const next = get(editorState).entries[selectedPosition]?.id ?? get(editorState).entries.at(-1)?.id;
    if (wasActive && next) void focusRule(next);
  };
  const pick = async (operation: 'import' | 'export') => {
    if (busy) return;
    const owner = get(currentProjectId);
    if (!owner) return;
    const isCurrent = () => alive && get(currentProjectId) === owner;
    const stem = ($projectDetail?.project.meta.source_file_name ?? $projectDetail?.project.meta.name ?? 'rules').replace(/\.[^.]+$/, '');
    picking = true; pickerError = '';
    try {
      await acceptSavePreparation(async () => {
        const filters = [{ name: 'IOC rules', extensions: caseInsensitivePickerExtensions(['csv']) }];
        const path = operation === 'import' ? await open({ multiple: false, filters })
          : await chooseSaveDestination('iocs', `trivium-iocs-${stem}.csv`, owner);
        if (!path || !isCurrent()) return;
        const selected = Array.isArray(path) ? path[0] : path;
        if (operation === 'import') {
          if (iocEditor.hasUnsavedChanges()) {
            const replace = await confirm('Discard unsaved IOC rule changes and replace the saved rules with this CSV?', {
              title: 'Replace IOC rules?', kind: 'warning', okLabel: 'Replace rules', cancelLabel: 'Keep changes',
            });
            if (!replace) return;
          }
          if (isCurrent()) await iocEditor.importFile(selected);
        } else await iocEditor.exportFile(selected);
      });
    } catch (error) { if (isCurrent()) pickerError = errorMessage(error); }
    finally { if (alive) picking = false; }
  };
</script>

<div class="ioc-panel" bind:this={panel} aria-label="IOC rules">
  <div class="ioc-controls">
    <button type="button" class="ghost compact-action" on:click={add} disabled={busy || Boolean(draft)}
      title={draft ? 'Save or discard the new rule before adding another.' : undefined}>Add rule</button>
    <span class="condition-count" title="IOC rules search every row, independently of table filters.">{$editorState.entries.length} rules · All rows</span>
    <span class="ioc-spacer"></span>
    <button type="button" class="icon-button" aria-label="Import IOC rules" title="Replace saved rules from CSV. Apply them when ready."
      on:click={() => void pick('import')} disabled={busy}>
      <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><path d="M12 3v12m-4-4 4 4 4-4M4 18v3h16v-3" /></svg>
    </button>
    <button type="button" class="icon-button" aria-label="Export IOC rules" title="Export these rules to CSV"
      on:click={() => void pick('export')} disabled={busy}>
      <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><path d="M12 16V4m-4 4 4-4 4 4M4 18v3h16v-3" /></svg>
    </button>
  </div>
  <div class="ioc-content">
    <div class="ioc-editor" aria-label="Edit selected IOC rule">
    {#if activeEntry}
      {@const entry = activeEntry}
      {@const id = entry.id ?? ''}
        <div class="ioc-labels">
          <span class="condition-count">Rule {activeIndex + 1}</span>
          <FlagSelect value={entry.flag} disabled={busy} on:change={event => iocEditor.update(id, 'flag', event.detail)} />
          <input value={entry.tag} placeholder="Tag" aria-label={`Rule tag ${activeIndex + 1}`}
            on:input={event => iocEditor.update(id, 'tag', event.currentTarget.value)} disabled={busy} />
        </div>
        <div class="ioc-rule-body">
        {#if entry.cell}
          {@const cell = entry.cell}
          <div class="ioc-cell-label"><span>Cell equals</span>
            <select aria-label={`Rule column ${activeIndex + 1}`} disabled={busy} value={cell.column}
              on:change={event => iocEditor.updateCell(id, event.currentTarget.value, cell.value)}>
              {#if !columns.includes(cell.column)}<option value={cell.column}>{cell.column} (unavailable)</option>{/if}
              {#each columns as column}<option value={column}>{$columnLabels.get(column) ?? column}</option>{/each}
            </select>
          </div>
          <textarea class="ioc-cell-value" rows="2" value={textForTextarea(cell.value)} aria-label={`Rule value ${activeIndex + 1}`}
            placeholder="Empty string" aria-invalid={activeProblem ? 'true' : undefined}
            aria-describedby={activeProblem ? 'ioc-editor-error' : undefined}
            title="Exact source text; an empty value matches empty strings. Null and missing fields are excluded."
            on:beforeinput={ruleText.beforeInput}
            on:input={event => editCellValue(id, cell, event.currentTarget)}
            on:copy={event => copyTextareaText(cell.value, event)}
            on:paste={event => pasteCellValue(id, cell, event)} disabled={busy}></textarea>
        {:else}
          <div class="ioc-query">
            <textarea rows="1" wrap="off" value={textForTextarea(entry.query)} placeholder="Search query" aria-label={`Rule query ${activeIndex + 1}`} title={SEARCH_SYNTAX_HELP}
              aria-invalid={activeProblem ? 'true' : undefined} aria-describedby={activeProblem ? 'ioc-editor-error' : undefined}
              on:beforeinput={ruleText.beforeInput}
              on:input={event => editQuery(id, entry.query, event.currentTarget)}
              on:copy={event => copyTextareaText(entry.query, event)}
              on:paste={event => pasteQuery(id, entry.query, event)} disabled={busy}></textarea>
          </div>
        {/if}
        </div>
        <div class="ioc-editor-status">
          {#if activeProblem}<small id="ioc-editor-error" class="ioc-query-error" title={activeProblem}>{activeProblem}</small>
          {:else if !entry.pendingApply && id !== $editorState.draftId && id !== $editorState.applyId}
            <button type="button" class="ghost compact-action" disabled={busy}
              title="Select this saved rule to run once when saving" on:click={() => iocEditor.selectForApply(id, true)}>Run on save</button>
          {:else}<p class="condition-count ioc-intro">Only the rule switched on runs when you save.</p>{/if}
        </div>
    {:else}<p class="condition-count ioc-empty">Add a rule to start.</p>{/if}
    </div>
    <div class="ioc-table" role="list" aria-label="Registered IOC rules">
      {#if $editorState.entries.length === 0}<p class="condition-count ioc-empty">No rules</p>{/if}
      {#each $editorState.entries as entry, index (entry.id)}
        {@const problem = iocEntryError(entry, columns)}
        {@const flag = FLAG_OPTIONS.find(option => option.value === entry.flag)}
        {@const id = entry.id ?? ''}
        {@const checked = id === $editorState.applyId}
        {@const canApply = checked || Boolean(entry.pendingApply) || id === $editorState.draftId}
        <div class="ioc-row" class:selected={index === activeIndex} data-rule-id={entry.id} data-rule-index={index} role="listitem">
          <button type="button" class="ioc-select" aria-label={`Edit rule ${index + 1}`} aria-pressed={index === activeIndex}
            on:click={() => void focusRule(id)} title={problem ?? (entry.cell
              ? `${$columnLabels.get(entry.cell.column) ?? entry.cell.column} equals ${entry.cell.value === '' ? 'Empty string' : entry.cell.value}`
              : entry.query || 'Edit this rule')}>
            <span class={`ioc-list-flag flag-${entry.flag}`} data-flag={entry.flag} title={flag?.label ?? `Invalid flag: ${entry.flag || '(empty)'}`} aria-label={flag?.label ?? `Invalid flag: ${entry.flag || '(empty)'}`}>{flag?.hint ?? '!'}</span>
            <span class="ioc-summary">
              <span class="ioc-rule-text">{summary(entry)}</span>
              <span class="ioc-rule-meta">{entry.cell ? `${$columnLabels.get(entry.cell.column) ?? entry.cell.column} equals` : 'Query'}{entry.tag ? ` · ${entry.tag}` : ''}{problem ? ' · Needs attention' : ''}</span>
            </span>
          </button>
          <div class="ioc-rule-actions">
          {#if canApply}
            <label class="ioc-apply" title={problem ?? 'Run this rule once when saving.'}>
              <input type="checkbox" role="switch" {checked} aria-label={`Apply rule ${index + 1} on save`}
                disabled={busy || (!checked && Boolean(problem))}
                on:change={event => iocEditor.selectForApply(id, event.currentTarget.checked)} />
              <span aria-hidden="true">{checked ? 'On' : 'Off'}</span>
            </label>
          {:else}
            <span class="ioc-rule-status">Saved</span>
          {/if}
          <button type="button" class="icon-button danger" aria-label={`Delete rule ${index + 1}`} title="Delete rule"
            on:click={() => remove(id)} disabled={busy}>
            <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><path d="M3 6h18M9 6V3h6v3M5 6l1 15h12l1-15M10 10v7M14 10v7" /></svg>
          </button>
          </div>
        </div>
      {/each}
    </div>
  </div>
  {#if pickerError || $editorState.error}<p class="memo-error" role="alert">{pickerError || $editorState.error}</p>
  {:else if $editorState.notice || busy}<p class="condition-count" role="status">{busy ? 'Working…' : $editorState.notice}</p>{/if}
  <div class="ioc-footer">
    <button type="button" class="ghost compact-action" on:click={() => void iocEditor.undo()} disabled={busy}
      title="Restore the last bulk operation in this case">Undo</button>
    <span class="ioc-spacer"></span>
    <button type="button" class="ghost compact-action" on:click={() => iocEditor.discard()} disabled={busy || !dirty}>Discard</button>
    <button type="button" class="primary compact-action" title={draftProblem ?? applyProblem ?? (applying ? 'Save changes and annotate matching rows.' : undefined)}
      on:click={() => void iocEditor.save()} disabled={busy || !dirty || Boolean(draftProblem || applyProblem)}>
      {applying ? 'Save & apply' : 'Save rules'}
    </button>
  </div>
</div>

<style>
  .ioc-panel { display: flex; flex-direction: column; gap: 6px; min-width: 0; min-height: 0; height: 100%; }
  .ioc-controls, .ioc-rule-actions, .ioc-footer { display: flex; align-items: center; gap: 6px; }
  .ioc-controls .icon-button { padding: 4px 7px; }
  .ioc-spacer { flex: 1; }
  .ioc-intro, .ioc-empty { margin: 0; }
  .ioc-editor-status { display: flex; align-items: center; flex: 0 0 27px; min-width: 0; }
  .ioc-intro { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .ioc-content { display: grid; grid-template-rows: minmax(0, 3fr) minmax(0, 7fr); flex: 1; min-width: 0; min-height: 0; gap: 6px; }
  .ioc-editor { display: flex; flex-direction: column; gap: 5px; min-width: 0; min-height: 0; overflow: hidden auto; scrollbar-gutter: stable; padding-bottom: 6px; border-bottom: 1px solid var(--border); }
  .ioc-labels { display: grid; grid-template-columns: 48px 112px minmax(0, 1fr); align-items: center; gap: 6px; min-width: 0; flex: 0 0 auto; }
  .ioc-rule-body { display: flex; flex-direction: column; gap: 5px; flex: 1 0 auto; min-width: 0; min-height: 61px; }
  .ioc-editor .ioc-empty { margin: auto 0; }
  .ioc-table { min-width: 0; min-height: 0; overflow: hidden auto; overscroll-behavior: contain; }
  .ioc-row { display: flex; align-items: center; min-width: 0; min-height: 42px; border-bottom: 1px solid var(--border); border-left: 2px solid transparent; }
  .ioc-row.selected { border-left-color: var(--accent-border); background: var(--accent-soft); }
  .ioc-select { display: flex; align-items: center; gap: 7px; flex: 1; min-width: 0; padding: 4px 6px; text-align: left; border: 0; background: transparent; color: var(--fg); }
  .ioc-select:hover { background: var(--surface-weak); }
  .ioc-summary { display: flex; flex-direction: column; min-width: 0; gap: 2px; }
  .ioc-rule-text, .ioc-rule-meta { display: block; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .ioc-rule-text { font-size: 11px; line-height: 14px; }
  .ioc-rule-meta { color: var(--muted); font-size: 10px; line-height: 12px; }
  .ioc-list-flag { display: inline-flex; align-items: center; justify-content: center; width: 22px; height: 22px; flex: 0 0 22px; font-size: 12px; font-weight: 700; }
  .ioc-list-flag.flag-safe { color: var(--flag-safe-text); }
  .ioc-list-flag.flag-suspicious { color: var(--flag-suspicious-text); }
  .ioc-list-flag.flag-critical, .ioc-list-flag:not(.flag-safe):not(.flag-suspicious) { color: var(--flag-critical-text); }
  .ioc-labels :global(.flag-select) { width: 112px; }
  .ioc-labels :global(.flag-select-trigger) { padding: 4px 7px; border-radius: 4px; font-size: 11px; gap: 6px; }
  .ioc-labels :global(.flag-label) { font-size: 10.5px; text-transform: none; letter-spacing: 0; }
  .ioc-labels :global(.flag-select-menu) { min-width: 132px; border-radius: 4px; padding: 3px; }
  .ioc-labels :global(.flag-option) { padding: 5px 7px; gap: 6px; }
  .ioc-labels input { width: 100%; }
  .ioc-cell-label { display: grid; grid-template-columns: 72px minmax(0, 1fr); align-items: center; gap: 6px; min-width: 0; color: var(--muted); font-size: 11px; }
  .ioc-editor input, .ioc-editor textarea, .ioc-editor select { box-sizing: border-box; min-width: 0; max-width: 100%; width: 100%; padding: 4px 6px; border: 1px solid var(--border); border-radius: 3px; background: var(--surface); color: var(--fg); font-size: 11px; }
  .ioc-editor input:focus-visible, .ioc-editor textarea:focus-visible, .ioc-editor select:focus-visible, .ioc-select:focus-visible { outline: 2px solid var(--accent-border); outline-offset: -2px; }
  .ioc-query { display: flex; align-items: flex-start; flex: 1; min-width: 0; }
  .ioc-query textarea { font-family: inherit; line-height: 14px; resize: none; scrollbar-width: none; }
  .ioc-cell-value { flex: 1; min-height: 40px; resize: none; font-family: var(--font-mono); }
  .ioc-rule-actions { flex: 0 0 auto; gap: 3px; padding-right: 3px; }
  .ioc-rule-actions .icon-button { width: 25px; height: 25px; padding: 4px; }
  .ioc-apply, .ioc-rule-status { flex: 0 0 58px; color: var(--muted); font-size: 11px; }
  .ioc-apply { display: flex; align-items: center; gap: 5px; min-height: 26px; cursor: pointer; }
  .ioc-rule-status { text-align: center; }
  .ioc-apply input { appearance: none; display: inline-flex; align-items: center; width: 27px; height: 16px; margin: 0; padding: 2px; border: 1px solid var(--border-strong); border-radius: 9px; background: var(--surface-weak); color: inherit; cursor: inherit; }
  .ioc-apply input::after { content: ''; width: 10px; height: 10px; border-radius: 50%; background: currentColor; }
  .ioc-apply input:checked { justify-content: flex-end; border-color: var(--accent-border); background: var(--accent-soft); color: var(--accent); }
  .ioc-apply input:disabled { opacity: .55; cursor: default; }
  .ioc-apply input:focus-visible { outline: 2px solid var(--accent); outline-offset: 2px; }
  @media (forced-colors: active) { .ioc-apply input { appearance: auto; } .ioc-apply input::after { content: none; } }
  .ioc-query-error { color: var(--danger); font-size: 10px; overflow: hidden; white-space: nowrap; text-overflow: ellipsis; }
  .ioc-footer { flex-wrap: wrap; flex: 0 0 auto; padding-top: 6px; background: var(--surface); border-top: 1px solid var(--border); }
</style>
