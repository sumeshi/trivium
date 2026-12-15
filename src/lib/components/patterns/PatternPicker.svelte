<script lang="ts">
  import { chooseSaveDestination, exportDefinitionFile } from '../../saveDestination';
  import { createEventDispatcher, onDestroy, onMount, tick } from 'svelte';
  import { get } from 'svelte/store';
  import { confirm, open } from '@tauri-apps/plugin-dialog';
  import { useWorkspace } from '../../workspace/context';
  import { formats, formatCatalogError, ensureFormatsLoaded, saveCustomFormat, deleteCustomFormat } from '../../patterns/patternCatalog';
  import { formatFileName, parseFormatDefinition } from '../../patterns/formats';
  import type { FormatCatalogEntry, FormatDefinition } from '../../patterns/formats';
  import { acceptSavePreparation } from '../../workspace/saveDrain';
  import { errorMessage } from '../../errors';
  import { readImportText } from '../../utils/boundedText';
  import { caseInsensitivePickerExtensions } from '../../utils/pickerExtensions';
  import PatternLabel from './PatternLabel.svelte';

  const { backend } = useWorkspace();
  const dispatch = createEventDispatcher<{ choose: FormatDefinition }>();
  export let dirty = false;
  let find = '', name = '', pattern = '', valueGroup = '', json = '', error = '';
  let editing: 'new' | 'json' | null = null;
  let original: FormatDefinition | null = null;
  let busy = false, loading = true, destroyed = false;
  let pickerEl: HTMLDivElement;
  let patternName: HTMLInputElement;
  let definitionEditor: HTMLTextAreaElement;
  let newPatternButton: HTMLButtonElement;
  let editTriggerId: string | null = null;
  export function blocksProjectNavigation(): boolean { return busy; }
  $: visible = $formats.filter(entry => entry.definition.name.toLocaleLowerCase().includes(find.trim().toLocaleLowerCase()));
  $: originalJson = original === null ? null : JSON.stringify(original, null, 2);
  $: dirty = editing === 'new' ? Boolean(name || pattern || valueGroup)
    : editing === 'json' && (originalJson === null || json !== originalJson);
  onDestroy(() => { destroyed = true; });
  onMount(() => { void reload(); });

  async function reload() {
    const service = get(backend);
    if (!service) return;
    loading = true;
    try { await ensureFormatsLoaded(service, Boolean($formatCatalogError)); }
    catch { /* The shared catalog displays the load error. */ }
    finally { if (!destroyed) loading = false; }
  }
  type PatternAction = MouseEvent & { currentTarget: HTMLButtonElement };
  function focusedButton(event: PatternAction) {
    return event.currentTarget === document.activeElement ? event.currentTarget : null;
  }
  function listFocusTarget(triggerId: string | null) {
    return (triggerId && pickerEl?.querySelector<HTMLButtonElement>(`[data-edit-pattern="${CSS.escape(triggerId)}"]`)) || newPatternButton;
  }
  async function focusPatternControl(source: HTMLButtonElement | null, target: () => HTMLElement | null) {
    if (!source) return;
    const mode = editing;
    await tick();
    const active = document.activeElement;
    if (destroyed || editing !== mode || (active !== document.body && active !== source)) return;
    const control = target();
    if (control?.isConnected) control.focus();
  }
  function newPattern(event: PatternAction) {
    const source = focusedButton(event);
    editTriggerId = null;
    original = null; name = pattern = valueGroup = error = ''; editing = 'new';
    void focusPatternControl(source, () => patternName);
  }
  function cancelEdit(event: PatternAction) {
    const source = focusedButton(event);
    const triggerId = editTriggerId;
    editTriggerId = null;
    editing = null; error = '';
    void focusPatternControl(source, () => listFocusTarget(triggerId));
  }
  function edit(entry: FormatCatalogEntry, event: PatternAction) {
    const source = focusedButton(event);
    editTriggerId = entry.definition.id;
    original = entry.builtin ? null : entry.definition;
    const definition = structuredClone(entry.definition);
    if (entry.builtin) { definition.id = `user-${crypto.randomUUID()}`; definition.name += ' copy'; }
    json = JSON.stringify(definition, null, 2); error = ''; editing = 'json';
    void focusPatternControl(source, () => definitionEditor);
  }
  async function storePattern(event: PatternAction) {
    const service = get(backend);
    if (!service || busy) return;
    const source = focusedButton(event);
    let savedId: string | undefined;
    busy = true; error = '';
    try {
      const definition = editing === 'json' ? parseFormatDefinition(JSON.parse(json)) : {
        schemaVersion: 1, id: `user-${crypto.randomUUID()}`, name: name.trim(), pattern,
        ...(valueGroup.trim() ? { valueGroup: valueGroup.trim() } : {}),
      };
      const saved = await saveCustomFormat(service, definition, original, async name =>
        !destroyed && await confirm(`Replace the existing pattern “${name}”?`) && !destroyed);
      if (saved && !destroyed) {
        savedId = saved.definition.id;
        editing = null;
      }
    } catch (reason) { if (!destroyed) error = errorMessage(reason, 'Could not save pattern.'); }
    finally {
      if (!destroyed) {
        busy = false;
        await focusPatternControl(source, () => savedId ? listFocusTarget(savedId) : source);
      }
    }
  }
  async function remove(entry: FormatCatalogEntry) {
    const service = get(backend);
    if (!service || busy || entry.builtin) return;
    busy = true; error = '';
    try { await deleteCustomFormat(service, entry.definition.id); }
    catch (reason) { if (!destroyed) error = errorMessage(reason, 'Could not delete pattern.'); }
    finally { if (!destroyed) busy = false; }
  }
  async function importPattern(event: PatternAction) {
    const service = get(backend);
    if (!service || busy) return;
    const button = focusedButton(event);
    busy = true; error = '';
    try {
      await acceptSavePreparation(async () => {
        const source = await open({ multiple: false, filters: [{ name: 'Trivium pattern', extensions: caseInsensitivePickerExtensions(['json']) }] });
        if (!source || destroyed) return;
        const path = Array.isArray(source) ? source[0] : source;
        const text = await readImportText(path, 'pattern');
        const definition = parseFormatDefinition(JSON.parse(text));
        if (destroyed) return;
        if ($formats.some(entry => entry.builtin && entry.definition.id === definition.id)) {
          definition.id = `user-${crypto.randomUUID()}`;
          definition.name += ' copy';
        }
        // Inspect imported IDs and examples before saving.
        editTriggerId = null;
        original = null; json = JSON.stringify(definition, null, 2); editing = 'json';
      });
    } catch (reason) { if (!destroyed) error = errorMessage(reason, 'Could not read pattern file.'); }
    finally {
      if (!destroyed) {
        busy = false;
        await focusPatternControl(button, () => editing === 'json' ? definitionEditor : button);
      }
    }
  }
  async function exportPattern(definition: FormatDefinition) {
    if (busy) return;
    const snapshot = structuredClone(definition);
    busy = true; error = '';
    try {
      await acceptSavePreparation(async () => {
        const destination = await chooseSaveDestination('pattern', formatFileName(snapshot));
        if (!destination || destroyed) return;
        await exportDefinitionFile('pattern', destination, JSON.stringify(snapshot, null, 2) + '\n');
      });
    } catch (reason) { if (!destroyed) error = errorMessage(reason, 'Could not export pattern.'); }
    finally { if (!destroyed) busy = false; }
  }
</script>

<div class="pattern-picker" bind:this={pickerEl}>
  {#if editing}
    <div class="pattern-form" aria-label="Pattern editor">
      {#if editing === 'new'}
        <label>Name<input aria-label="Pattern name" bind:this={patternName} bind:value={name} autocomplete="off" disabled={busy} /></label>
        <label>Regular expression<textarea aria-label="Pattern expression" bind:value={pattern} rows="3" spellcheck="false" placeholder="(?i)error|warning" disabled={busy}></textarea></label>
        <label>Capture group<input aria-label="Pattern capture group" bind:value={valueGroup} placeholder="Whole match" autocomplete="off" disabled={busy} /></label>
      {:else}
        <label>Definition JSON<textarea class="definition-json" aria-label="Pattern definition JSON" bind:this={definitionEditor} bind:value={json} rows="12" spellcheck="false" disabled={busy}></textarea></label>
      {/if}
      <div class="pattern-actions">
        <button type="button" class="ghost compact-action" on:click={cancelEdit} disabled={busy}>Cancel</button>
        <button type="button" class="primary compact-action" on:click={storePattern} disabled={busy || (editing === 'new' && (!name.trim() || !pattern))}>{busy ? 'Saving…' : 'Save pattern'}</button>
      </div>
    </div>
  {:else}
    <input class="pattern-find" type="search" aria-label="Find a pattern" placeholder="Find pattern" bind:value={find} />
    <div class="pattern-list" aria-label="Pattern definitions">
      {#each visible as entry (entry.definition.id)}
        <div class="pattern-row">
          <button type="button" class="pattern-select" aria-label={`Use pattern ${entry.definition.name}`} title={entry.definition.pattern} disabled={busy}
            aria-describedby={`search-pattern-${entry.definition.id}`}
            on:click={() => dispatch('choose', structuredClone(entry.definition))}>
            <PatternLabel {entry} descriptionId={`search-pattern-${entry.definition.id}`} /><span class="pattern-expression">{entry.definition.pattern}</span>
          </button>
          <button type="button" class="pattern-icon" data-edit-pattern={entry.definition.id} aria-label={`${entry.builtin ? 'Copy' : 'Edit'} ${entry.definition.name}`} title={entry.builtin ? 'Copy definition' : 'Edit definition'} on:click={(event) => edit(entry, event)} disabled={busy}>
            <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" aria-hidden="true"><path d="m15 4 5 5M4 20l5-1L21 7a2 2 0 0 0-5-5L4 14Z" /></svg>
          </button>
          <button type="button" class="pattern-icon" aria-label={`Export ${entry.definition.name}`} title="Export definition" on:click={() => exportPattern(entry.definition)} disabled={busy}>
            <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" aria-hidden="true"><path d="M12 3v12m-4-4 4 4 4-4M4 15v6h16v-6" /></svg>
          </button>
          {#if !entry.builtin}
            <button type="button" class="pattern-icon" aria-label={`Delete ${entry.definition.name}`} title="Delete definition" on:click={() => remove(entry)} disabled={busy}>
              <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" aria-hidden="true"><path d="M3 6h18M9 6V3h6v3M5 6l1 15h12l1-15M10 10v7m4-7v7" /></svg>
            </button>
          {/if}
        </div>
      {/each}
      {#if loading}<p role="status">Loading patterns…</p>{:else if !visible.length}<p>No matching patterns</p>{/if}
    </div>
    <div class="pattern-actions">
      <button type="button" class="ghost compact-action" bind:this={newPatternButton} on:click={newPattern} disabled={busy}>New pattern</button>
      <button type="button" class="ghost compact-action" on:click={importPattern} disabled={busy}>Import JSON</button>
      <button type="button" class="pattern-icon" aria-label="Reload pattern definitions" title="Reload definitions" on:click={() => { const service = get(backend); if (service) void ensureFormatsLoaded(service, true).catch(() => {}); }} disabled={busy || loading}>
        <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" aria-hidden="true"><path d="M20 7v5h-5M4 17v-5h5M6 7a7 7 0 0 1 12-2l2 7M4 12l2 7a7 7 0 0 0 12-2" /></svg>
      </button>
    </div>
  {/if}
  {#if error || $formatCatalogError}<p class="pattern-error" role="alert">{error || $formatCatalogError}</p>{/if}
</div>

<style>
  .pattern-picker { min-width: 0; font-size: 11px; }
  input, textarea { width: 100%; min-width: 0; padding: 5px 7px; color: var(--fg); background: var(--surface); border: 1px solid var(--border); border-radius: 4px; font: inherit; }
  textarea { font-family: var(--font-mono); resize: vertical; }
  .pattern-find { margin-bottom: 5px; }
  .pattern-list { max-height: min(300px, 40vh); overflow: auto; }
  .pattern-row { display: flex; align-items: center; gap: 2px; border-bottom: 1px solid var(--border); }
  .pattern-select { min-width: 0; flex: 1; display: flex; flex-direction: column; align-items: start; gap: 2px; padding: 5px; text-align: left; border: 0; background: transparent; color: var(--fg); }
  .pattern-expression { display: block; width: 100%; min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; color: var(--muted); font: 400 10px/14px var(--font-mono); }
  .pattern-select:hover { background: var(--surface-weak); }
  .pattern-icon { flex: 0 0 25px; width: 25px; height: 25px; display: inline-flex; align-items: center; justify-content: center; padding: 2px; color: var(--muted); border: 1px solid transparent; background: transparent; border-radius: 4px; }
  .pattern-icon:hover { color: var(--fg); background: var(--surface-weak); }
  .pattern-actions { display: flex; gap: 5px; align-items: center; justify-content: flex-end; margin-top: 7px; }
  .pattern-form { display: grid; gap: 6px; }
  label { display: grid; gap: 3px; color: var(--muted); }
  p { margin: 5px 0; color: var(--muted); }
  .pattern-error { color: var(--danger); overflow-wrap: anywhere; white-space: pre-wrap; }
  button:disabled { opacity: .5; cursor: default; }
  button:focus-visible, input:focus-visible, textarea:focus-visible { outline: 2px solid var(--accent-border); outline-offset: 1px; }
</style>
