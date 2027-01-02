<script lang="ts">
  import PanelAction from '../PanelAction.svelte';
  import ColumnSelect from '../filters/ColumnSelect.svelte';
  import { focusIfLost, releaseOffscreenFocus, unmodifiedKey } from '../../utils/keyboard';
  import { chooseSaveDestination, forgetSaveDestination } from '../../saveDestination';
  import { onDestroy, onMount, tick } from 'svelte';
  import { get } from 'svelte/store';
  import { confirm } from '@tauri-apps/plugin-dialog';
  import { IOC_CELL_TYPES, createIocValidator } from '../../annotations/iocRules';
  import { exactValueLabel, quoteIfHidden } from '../../ipcValues';
  import { guardActivation } from '../../utils/activation';
  import { rawText } from '../../utils/textareaText';
  import { SEARCH_SYNTAX_HELP } from '../../filters/searchHelp';
  import { chooseImportFile, forgetImportFile } from '../../utils/filePicker';
  import { useWorkspace } from '../../workspace/context';
  import { FLAG_OPTIONS } from '../../table/state';
  import { rowForKey, scrollTopToRevealRow, virtualWindow } from '../../table/virtualScroll';
  import type { IocEntry } from '../../types';
  import { tagLabel } from '../../filters/tagSearch';
  import FlagSelect from './FlagSelect.svelte';

  const { iocEditor, projectDetail, currentProjectId, columnLabels } = useWorkspace();
  const editorState = iocEditor.state;
  const actionScope = () => [$currentProjectId, $editorState.entries, $editorState.applyId];
  let panel: HTMLDivElement | null = null;
  let addButton: HTMLButtonElement | undefined;
  let picking = false;
  let alive = true;
  let selectedId = $editorState.draftId ?? $editorState.applyId ?? '';
  let selectedPosition = 0;
  let focusTicket = 0;
  const rowHeight = 42;
  let list: HTMLDivElement;
  let listHeight = 0;
  let scrollTop = 0;
  let focusedId: string | undefined;
  onDestroy(iocEditor.attachPanel());
  onDestroy(() => { alive = false; });
  export function blocksProjectNavigation(): boolean {
    return picking;
  }
  $: busy = picking || $editorState.busy;
  $: dirty = ($editorState.entries, $editorState.applyId, iocEditor.hasUnsavedChanges());
  $: columns = $projectDetail?.columns ?? [];
  $: columnIds = new Set(columns);
  $: selectedIndex = $editorState.entries.findIndex(entry => entry.id === selectedId);
  $: activeIndex = selectedIndex >= 0 ? selectedIndex
    : Math.min(selectedPosition, Math.max(0, $editorState.entries.length - 1));
  $: activeEntry = $editorState.entries[activeIndex] ?? null;
  $: count = $editorState.entries.length;
  $: ({ start, end, height, visibleStart, visibleEnd, focusStart, focusEnd } = virtualWindow(scrollTop, count, listHeight, 40, rowHeight));
  $: focused = focusedId ? $editorState.entries.findIndex(entry => entry.id === focusedId) : -1;
  $: tabStop = focused >= visibleStart && focused < visibleEnd ? focused
    : activeIndex >= focusStart && activeIndex < focusEnd ? activeIndex : focusStart;
  $: rendered = Array.from({ length: end - start }, (_, i) => start + i);
  $: validate = createIocValidator(columnIds);
  $: problems = $editorState.entries.map(validate);
  $: activeProblem = problems[activeIndex];
  $: draft = $editorState.draftId;
  $: applying = $editorState.applyId;
  $: applyIndex = applying ? $editorState.entries.findIndex(entry => entry.id === applying) : -1;
  $: pendingProblem = problems.find((error, i) => error
    && ($editorState.entries[i].id === draft || $editorState.entries[i].id === applying));

  const ruleText = ({ cell, query }: IocEntry) => cell
    ? exactValueLabel(cell.value, 'Empty string', undefined, { valueKind: cell.kind, quoted: cell.kind === 'string' })
    : quoteIfHidden(query);
  const summary = (text: string) => (text.length > 180 ? text.slice(0, 180) + '…' : text).replace(/\r\n?|\n/g, ' ');
  function navigateRules(event: KeyboardEvent) {
    if (focused < 0) return;
    const next = rowForKey(unmodifiedKey(event), focused, count, listHeight, rowHeight);
    const id = next === null ? undefined : $editorState.entries[next]?.id;
    if (!id) return;
    event.preventDefault();
    void focusRule(id, 'row');
  }
  function revealRule(index: number) {
    if (list) list.scrollTop = scrollTop = scrollTopToRevealRow(index, list.scrollTop, count, list.clientHeight, rowHeight);
  }
  onMount(() => {
    selectedPosition = activeIndex;
    if (activeIndex) revealRule(activeIndex);
  });
  export async function focusRule(id: string, target: 'editor' | 'row' | 'apply' = 'editor'): Promise<void> {
    const entries = get(editorState).entries;
    const index = entries.findIndex(entry => entry.id === id);
    if (!alive || index < 0) return;
    if (target === 'editor') {
      selectedId = id;
      selectedPosition = index;
    }
    const ticket = ++focusTicket;
    await tick();
    if (!alive || ticket !== focusTicket) return;
    revealRule(index);
    await tick();
    if (!alive || ticket !== focusTicket) return;
    if (target === 'editor') {
      panel?.querySelector<HTMLTextAreaElement>('.ioc-editor .ioc-query textarea, .ioc-editor .ioc-cell-value')?.focus({ preventScroll: true });
      return;
    }
    const row = panel?.querySelector<HTMLElement>(`[data-rule-id="${id}"]`);
    const button = row?.querySelector<HTMLButtonElement>('.ioc-select');
    if (target === 'row') button?.focus({ preventScroll: true });
    else focusIfLost(row?.querySelector<HTMLInputElement>('.ioc-apply input'),
      activeEntry?.id === id ? panel?.querySelector<HTMLButtonElement>('.ioc-editor-status button') : null, button);
  }
  const add = () => { const id = iocEditor.add(); if (id) void focusRule(id); };
  const selectForApply = (id: string, selected: boolean) => {
    iocEditor.selectForApply(id, selected);
    void focusRule(id, 'apply');
  };
  const focusAdd = async () => {
    await tick();
    if (alive) addButton?.focus({ preventScroll: true });
  };
  const remove = (id: string) => {
    if (busy) return;
    const entries = get(editorState).entries;
    const index = entries.findIndex(entry => entry.id === id);
    if (index < 0) return;
    const focusWasInRow = focusedId === id;
    const wasActive = index === activeIndex;
    selectedPosition = Math.max(0, activeIndex - (index < activeIndex ? 1 : 0));
    if (wasActive) selectedId = '';
    iocEditor.remove(id);
    const remaining = get(editorState).entries;
    const next = remaining[selectedPosition]?.id ?? remaining.at(-1)?.id;
    if (wasActive) {
      if (next) void focusRule(next);
      else void focusAdd();
      return;
    }
    if (!focusWasInRow) return;
    const neighbor = remaining[Math.min(index, remaining.length - 1)]?.id;
    if (neighbor) void focusRule(neighbor, 'row');
    else void focusAdd();
  };
  const run = async (event: MouseEvent, action: () => void | Promise<unknown>) => {
    const owner = get(currentProjectId);
    const button = event.currentTarget as HTMLButtonElement;
    try {
      await action();
    } finally {
      await tick();
      if (alive && get(currentProjectId) === owner) focusIfLost(button, addButton);
    }
  };

  const pick = async (operation: 'import' | 'export') => {
    if (busy) return;
    const owner = get(currentProjectId);
    if (!owner) return;
    const isCurrent = () => alive && get(currentProjectId) === owner;
    const stem = ($projectDetail?.project.meta.source_file_name ?? $projectDetail?.project.meta.name ?? 'rules').replace(/\.[^.]+$/, '');
    picking = true;
    try {
      await iocEditor.prepareFile(async () => {
        const path = operation === 'import' ? await chooseImportFile('iocs')
          : await chooseSaveDestination('iocs', `trivium-iocs-${stem}.csv`, owner);
        if (!path) return;
        const forget = () => operation === 'import'
          ? forgetImportFile('iocs', path) : forgetSaveDestination('iocs', path, owner);
        if (!isCurrent()) {
          await forget();
          return;
        }
        try {
          if (operation === 'import') {
            const changed = iocEditor.hasUnsavedChanges();
            if (changed || get(editorState).entries.length || $projectDetail?.ioc_error) {
              const message = changed ? 'Discard unsaved IOC rule changes and replace the saved rules with this CSV?'
                : 'Replace the saved IOC rules with this CSV?';
              const replace = await confirm(message, {
                title: 'Replace IOC rules?', kind: 'warning', okLabel: 'Replace rules', cancelLabel: changed ? 'Keep changes' : 'Keep rules',
              });
              if (!replace) {
                await forget();
                return;
              }
            }
            if (isCurrent()) {
              if (!await iocEditor.importFile(path)) await forget();
            } else await forget();
          } else {
            if (!await iocEditor.exportFile(path)) await forget();
          }
        } catch (error) {
          await forget();
          throw error;
        }
      });
    } finally { if (alive) picking = false; }
  };
</script>

<div class="ioc-panel" bind:this={panel} aria-label="IOC rules">
  <div class="ioc-controls">
    <PanelAction icon="add" label="Add rule" bind:element={addButton} on:click={add} disabled={busy || Boolean(draft)}
      title={draft ? 'Save or discard the new rule before adding another.' : 'Add rule'} />
    {#if $editorState.entries.length}
      <span class="condition-count" title="IOC rules search every row, independently of table filters.">{$editorState.entries.length} {$editorState.entries.length === 1 ? 'rule' : 'rules'} across all rows</span>
    {/if}
    <span class="ioc-spacer"></span>
    <PanelAction icon="load" label="Import IOC rules" title="Replace saved rules from CSV. Apply them when ready."
      on:click={event => run(event, () => pick('import'))} disabled={busy} />
    <PanelAction icon="save" label="Export IOC rules" title="Export these rules to CSV"
      on:click={event => run(event, () => pick('export'))} disabled={busy} />
  </div>
  {#if $projectDetail?.ioc_error}
    <p class="ioc-load-error" role="alert">{$projectDetail.ioc_error.message}</p>
  {/if}
  <div class="ioc-content">
    {#if activeEntry}
      {@const entry = activeEntry}
      {@const id = entry.id ?? ''}
      {#key id}
      <div class="ioc-editor" aria-label="Edit selected IOC rule">
        <div class="ioc-labels">
          <span class="condition-count">Rule {activeIndex + 1}</span>
          <FlagSelect value={entry.flag} disabled={busy} on:change={event => iocEditor.update(id, 'flag', event.detail)} />
          <textarea rows={/[\r\n]/.test(entry.tag) ? 2 : 1} wrap="off"
            placeholder="Tag" aria-label={`Rule tag ${activeIndex + 1}`}
            use:rawText={{ value: entry.tag, edit: text => iocEditor.update(id, 'tag', text) }} disabled={busy}></textarea>
        </div>
        <div class="ioc-rule-body">
        {#if entry.cell}
          {@const cell = entry.cell}
          <div class="ioc-cell-label"><span>Cell equals</span>
            <ColumnSelect aria-label={`Rule column ${activeIndex + 1}`} disabled={busy} value={cell.column}
              {columns} labels={$columnLabels} choose={column => iocEditor.updateCell(id, { column })}>
              {#if !columnIds.has(cell.column)}<option value={cell.column}>{cell.column} (unavailable)</option>{/if}
            </ColumnSelect>
            <select aria-label="Cell type" disabled={busy} value={cell.kind ?? ''}
              on:change={event => iocEditor.updateCell(id, { kind: IOC_CELL_TYPES.find(type => type === event.currentTarget.value) })}>
              <option value="">Any type</option>
              {#each IOC_CELL_TYPES as type}<option value={type}>{type}</option>{/each}
            </select>
          </div>
          <textarea class="ioc-cell-value" rows="2" aria-label={`Rule value ${activeIndex + 1}`}
            placeholder="Empty string" aria-invalid={activeProblem ? 'true' : undefined}
            aria-describedby={activeProblem ? 'ioc-editor-error' : undefined}
            title="Exact source text. Null and missing fields are excluded."
            use:rawText={{ value: cell.value, edit: text => iocEditor.updateCell(id, { value: text }) }} disabled={busy}></textarea>
        {:else}
          <div class="ioc-query">
            <textarea rows="1" wrap="off" placeholder="Search query" aria-label={`Rule query ${activeIndex + 1}`} title={SEARCH_SYNTAX_HELP}
              aria-invalid={activeProblem ? 'true' : undefined} aria-describedby={activeProblem ? 'ioc-editor-error' : undefined}
              use:rawText={{ value: entry.query, edit: text => iocEditor.update(id, 'query', text) }} disabled={busy}></textarea>
          </div>
        {/if}
        </div>
        <div class="ioc-editor-status">
          {#if activeProblem}<small id="ioc-editor-error" class="ioc-query-error" title={activeProblem}>{activeProblem}</small>
          {:else if !entry.pendingApply && id !== $editorState.draftId && id !== $editorState.applyId}
            <button type="button" class="ghost compact-action" disabled={busy}
              title="Select this saved rule to run once when saving" on:click={() => selectForApply(id, true)}>Run on save</button>
          {/if}
        </div>
      </div>
      {/key}
    {/if}
    <div class="ioc-table" role="list" aria-label="Registered IOC rules" tabindex="-1"
      bind:this={list} bind:clientHeight={listHeight}
      on:scroll={releaseOffscreenFocus} on:scroll={() => { if (list?.isConnected) scrollTop = list.scrollTop; }}
      on:focusout={({ relatedTarget }) => { if (relatedTarget === list || !(relatedTarget instanceof Node && list?.contains(relatedTarget))) focusedId = undefined; }}
      style:--row-height={rowHeight + 'px'} style:--list-height={height + 'px'}>
      {#if !count}<p class="condition-count ioc-empty">No rules</p>{/if}
      {#each rendered as index ($editorState.entries[index].id)}
        {@const entry = $editorState.entries[index]}
        {@const problem = problems[index]}
        {@const text = ruleText(entry)}
        {@const field = entry.cell ? `${$columnLabels.get(entry.cell.column) ?? entry.cell.column} equals` : 'Query'}
        {@const detail = field + (entry.tag ? ` (tag: ${tagLabel(entry.tag)})` : '')}
        {@const flag = FLAG_OPTIONS.find(option => option.value === entry.flag)}
        {@const id = entry.id ?? ''}
        {@const tabindex = index === tabStop ? 0 : -1}
        {@const checked = id === $editorState.applyId}
        {@const canApply = checked || Boolean(entry.pendingApply) || id === $editorState.draftId}
        <div class="ioc-row" class:selected={index === activeIndex} data-rule-id={entry.id} role="listitem"
          style:top={index * rowHeight + 'px'} aria-posinset={index + 1} aria-setsize={count}
          on:focusin={() => focusedId = id}>
          <button type="button" class="ioc-select" {tabindex} aria-label={`Edit rule ${index + 1}`} aria-pressed={index === activeIndex}
            aria-keyshortcuts="ArrowUp ArrowDown Home End PageUp PageDown" on:keydown={navigateRules}
            on:click={() => void focusRule(id)} title={problem ?? (entry.cell
              ? `${field} ${text}`
              : text || 'Edit this rule')}>
            <span class={`ioc-list-flag flag-${entry.flag}`} data-flag={entry.flag} title={flag?.label ?? `Invalid flag: ${entry.flag || '(empty)'}`} aria-label={flag?.label ?? `Invalid flag: ${entry.flag || '(empty)'}`}>{flag?.hint ?? '!'}</span>
            <span class="ioc-summary">
              <span class="ioc-rule-text">{summary(text || 'New query rule')}</span>
              <span class="ioc-rule-meta" title={problem ?? detail}>{summary(detail)}{problem ? ' (needs attention)' : ''}</span>
            </span>
          </button>
          <div class="ioc-rule-actions">
          {#if canApply}
            <label class="ioc-apply" title={problem ?? 'Run this rule once when saving.'}>
              <input type="checkbox" role="switch" {checked} {tabindex} aria-label={`Apply rule ${index + 1} on save`}
                disabled={busy || (!checked && Boolean(problem))} on:keydown={navigateRules}
                on:change={event => selectForApply(id, event.currentTarget.checked)} />
              <span aria-hidden="true">{checked ? 'On' : 'Off'}</span>
            </label>
          {/if}
          <PanelAction icon="delete" {tabindex} label={`Delete rule ${index + 1}`} title="Delete rule"
            on:click={() => remove(id)} on:keydown={navigateRules} disabled={busy} />
          </div>
        </div>
      {/each}
    </div>
  </div>
  {#if $editorState.error}<p class="memo-error" role="alert">{$editorState.error}</p>
  {:else if $editorState.notice || busy}<p class="condition-count" role="status">{busy ? 'Working…' : $editorState.notice}</p>{/if}
  <div class="ioc-footer" use:guardActivation={actionScope}>
    <button type="button" class="ghost compact-action" on:click={event => run(event, iocEditor.undo)} disabled={busy}
      title="Restore the last bulk operation in this case">Undo</button>
    <span class="ioc-spacer"></span>
    <button type="button" class="ghost compact-action" on:click={event => run(event, iocEditor.discard)} disabled={busy || !dirty}>Discard</button>
    <button type="button" class="primary compact-action" title={pendingProblem ?? (applying ? 'Save changes and annotate matching rows.' : undefined)}
      on:click={event => run(event, iocEditor.save)} disabled={busy || !dirty || Boolean(pendingProblem)}>
      {applyIndex >= 0 ? 'Save & apply #' + (applyIndex + 1) : 'Save rules'}
    </button>
  </div>
</div>

<style>
  .ioc-panel { display: flex; flex-direction: column; gap: 6px; min-width: 0; min-height: 0; height: 100%; }
  .ioc-controls, .ioc-footer { display: flex; align-items: center; gap: 6px; }
  .ioc-spacer { flex: 1; }
  .ioc-load-error { margin: 0; padding: 5px 6px; color: var(--danger); font-size: 11px; overflow-wrap: anywhere; }
  .ioc-empty { margin: 0; }
  .ioc-editor-status { display: flex; align-items: center; flex: 0 0 27px; min-width: 0; }
  .ioc-content { display: grid; grid-template-rows: minmax(0, 3fr) minmax(0, 7fr); flex: 1; min-width: 0; min-height: 0; gap: 6px; }
  .ioc-editor { display: flex; flex-direction: column; gap: 5px; min-width: 0; min-height: 0; overflow: hidden auto; scrollbar-gutter: stable; padding-bottom: 6px; border-bottom: 1px solid var(--border); }
  .ioc-labels { display: grid; grid-template-columns: 48px 112px minmax(0, 1fr); align-items: center; gap: 6px; min-width: 0; flex: 0 0 auto; }
  .ioc-rule-body { display: flex; flex-direction: column; gap: 5px; flex: 1 0 auto; min-width: 0; min-height: 61px; }
  .ioc-table:only-child { grid-row: 1 / -1; }
  .ioc-table { position: relative; min-width: 0; min-height: 0; overflow: hidden auto; overscroll-behavior: contain; overflow-anchor: none; }
  .ioc-table::before { display: block; content: ''; height: var(--list-height); }
  .ioc-row { position: absolute; inset-inline: 0; display: flex; align-items: center; min-width: 0; height: var(--row-height); border-bottom: 1px solid var(--border); border-left: 2px solid transparent; }
  .ioc-row.selected { border-left-color: var(--accent-border); background: var(--accent-soft); }
  .ioc-select { display: flex; align-items: center; gap: 7px; flex: 1; min-width: 0; padding: 4px 6px; text-align: left; border: 0; background: transparent; color: var(--fg); }
  .ioc-select:hover { background: var(--surface-weak); }
  .ioc-summary { display: flex; flex-direction: column; min-width: 0; gap: 2px; }
  .ioc-rule-text, .ioc-rule-meta { display: block; overflow: hidden; text-overflow: ellipsis; white-space: pre; }
  .ioc-rule-text { font-size: 11px; line-height: 14px; }
  .ioc-rule-meta { color: var(--muted); font-size: 10px; line-height: 12px; }
  .ioc-list-flag { display: inline-flex; align-items: center; justify-content: center; width: 22px; height: 22px; flex: 0 0 22px; font-size: 12px; font-weight: 700; }
  .ioc-list-flag.flag-safe { color: var(--flag-safe-text); }
  .ioc-list-flag.flag-suspicious { color: var(--flag-suspicious-text); }
  .ioc-list-flag.flag-critical, .ioc-list-flag:not(.flag-safe):not(.flag-suspicious) { color: var(--flag-critical-text); }
  .ioc-cell-label { display: grid; grid-template-columns: auto minmax(0, 1fr) 82px; align-items: center; gap: 6px; min-width: 0; color: var(--muted); font-size: 11px; }
  .ioc-editor textarea, .ioc-editor :global(select) { box-sizing: border-box; min-width: 0; max-width: 100%; width: 100%; padding: 4px 6px; border: 1px solid var(--border); border-radius: 3px; background: var(--surface); color: var(--fg); font-size: 11px; }
  .ioc-editor textarea:focus-visible, .ioc-editor :global(select:focus-visible), .ioc-select:focus-visible { outline: var(--focus-ring); outline-offset: -2px; }
  .ioc-query { display: flex; align-items: flex-start; flex: 1; min-width: 0; }
  .ioc-labels textarea, .ioc-query textarea { font-family: inherit; line-height: 14px; resize: none; scrollbar-width: none; }
  .ioc-cell-value { flex: 1; min-height: 40px; resize: none; font-family: var(--font-mono); }
  .ioc-rule-actions { display: grid; grid-template-columns: 58px auto; align-items: center; flex: 0 0 auto; gap: 3px; padding-right: 3px; }
  .ioc-rule-actions :global(button) { grid-column: 2; }
  .ioc-apply { display: flex; align-items: center; gap: 5px; min-height: 26px; color: var(--muted); font-size: 11px; cursor: pointer; }
  .ioc-apply input { appearance: none; display: inline-flex; align-items: center; width: 27px; height: 16px; margin: 0; padding: 2px; border: 1px solid var(--border-strong); border-radius: 9px; background: var(--surface-weak); color: inherit; cursor: inherit; }
  .ioc-apply input::after { content: ''; width: 10px; height: 10px; border-radius: 50%; background: currentColor; }
  .ioc-apply input:checked { justify-content: flex-end; border-color: var(--accent-border); background: var(--accent-soft); color: var(--accent); }
  .ioc-apply input:disabled { opacity: .55; cursor: default; }
  .ioc-apply input:focus-visible { outline: var(--focus-ring); outline-offset: 2px; }
  @media (forced-colors: active) { .ioc-apply input { appearance: auto; } .ioc-apply input::after { content: none; } }
  .ioc-query-error { color: var(--danger); font-size: 10px; overflow: hidden; white-space: nowrap; text-overflow: ellipsis; }
  .ioc-footer { flex-wrap: wrap; flex: 0 0 auto; padding-top: 6px; background: var(--surface); border-top: 1px solid var(--border); }
</style>
