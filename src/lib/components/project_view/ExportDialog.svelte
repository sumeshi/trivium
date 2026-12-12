<script lang="ts">
  import { createEventDispatcher, onDestroy, onMount } from 'svelte';
  import { isTabKey } from '../../keyboard';
  import type { ExportOptions, ExportSnapshot } from './state';

  export let snapshot: ExportSnapshot;

  const dispatch = createEventDispatcher<{
    close: void;
    export: ExportOptions;
  }>();

  // The default is the applied query result, not every row.
  let scope: ExportOptions['scope'] = 'filtered';
  let columnMode: 'all' | 'visible' = 'all';
  let includeAnnotations = true;
  let excludeOriginalAnnotations = false;
  let excludePossibleAnnotations = false;
  const labels = (columns: string[], names?: Map<string, string>) =>
    columns.filter(id => names?.has(id)).map(id => names?.get(id) ?? id);
  const exposedParents = (columns: ExportSnapshot['jsonColumns'], output: string[]) => {
    if (!columns || columns.length === output.length) return [];
    const selected = new Set(output);
    const included = new Map(columns.filter(c => selected.has(c.id)).map(c => [c.source, c.label || c.source]));
    const parents = new Set<string>();
    for (const { id, source } of columns) {
      if (selected.has(id)) continue;
      for (let i = source.indexOf('/', 1); i >= 0; i = source.indexOf('/', i + 1)) {
        const label = included.get(source.slice(0, i));
        if (label) parents.add(label);
      }
    }
    return [...parents];
  };
  $: selectedColumns = columnMode === 'visible' ? snapshot.visibleColumns : snapshot.allColumns;
  $: originalLabels = labels(selectedColumns, snapshot.annotationSourceLabels);
  $: possibleLabels = labels(selectedColumns, snapshot.possibleAnnotationLabels);
  $: outputColumns = selectedColumns.filter(id =>
    !(excludeOriginalAnnotations && snapshot.annotationSourceLabels.has(id))
    && !(excludePossibleAnnotations && snapshot.possibleAnnotationLabels?.has(id)));
  $: jsonParentLabels = exposedParents(snapshot.jsonColumns, outputColumns);
  $: canExport = includeAnnotations || outputColumns.length > 0;
  let dialogEl: HTMLDivElement;
  let closeButton: HTMLButtonElement;
  let previousFocus: HTMLElement | null = null;
  let alive = true;

  const mountDialog = () => {
    if (!alive) return;
    previousFocus = document.activeElement instanceof HTMLElement ? document.activeElement : null;
    closeButton?.focus({ preventScroll: true });
  };
  onMount(mountDialog);
  onDestroy(() => {
    alive = false;
    if (previousFocus?.isConnected) previousFocus.focus({ preventScroll: true });
  });

  const keyboard = (event: KeyboardEvent) => {
    event.stopPropagation();
    if (event.key === 'Escape') {
      event.preventDefault();
      dispatch('close');
      return;
    }
    if ((!isTabKey(event) && event.keyCode !== 9) || event.altKey || event.ctrlKey || event.metaKey) return;
    const controls = [...dialogEl.querySelectorAll<HTMLElement>(
      'button:not(:disabled), input:not(:disabled), select:not(:disabled), textarea:not(:disabled), [tabindex]:not([tabindex="-1"])'
    )].filter(control => control.tabIndex >= 0 && control.getClientRects().length);
    const first = controls[0], last = controls.at(-1);
    if (!first || !last) {
      event.preventDefault();
      dialogEl.focus({ preventScroll: true });
    } else if (!controls.includes(document.activeElement as HTMLElement)) {
      event.preventDefault();
      (event.shiftKey ? last : first).focus({ preventScroll: true });
    } else if (event.shiftKey && document.activeElement === first) {
      event.preventDefault();
      last.focus({ preventScroll: true });
    } else if (!event.shiftKey && document.activeElement === last) {
      event.preventDefault();
      first.focus({ preventScroll: true });
    }
  };

  const submit = () => {
    if (!canExport) return;
    dispatch('export', {
      scope,
      ...(columnMode === 'all' && outputColumns.length === selectedColumns.length ? {} : { columns: outputColumns }),
      includeAnnotations
    });
  };
</script>

<div class="cell-dialog-backdrop" role="presentation">
  <div
    class="cell-dialog export-dialog"
    bind:this={dialogEl}
    role="dialog"
    aria-modal="true"
    aria-labelledby="export-dialog-title"
    tabindex="-1"
    on:keydown={keyboard}
  >
    <div class="cell-dialog-header">
      <h3 id="export-dialog-title">Export CSV</h3>
      <button type="button" class="ghost dialog-close" bind:this={closeButton} aria-label="Close" title="Close export dialog"
        on:click={() => dispatch('close')}>
        <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" aria-hidden="true"><path d="m6 6 12 12M18 6 6 18" /></svg>
      </button>
    </div>

    <div class="export-body">
      <fieldset class="export-section">
        <legend>Rows</legend>
        <div class="export-options">
          <label class="export-option">
            <input type="radio" value="all" bind:group={scope} />
            <span>All rows ({snapshot.totalRows})</span>
          </label>
          <label class="export-option">
            <input type="radio" value="filtered" bind:group={scope} />
            <span>Current results ({snapshot.totalFilteredRows})</span>
          </label>
          <label class="export-option" class:disabled={snapshot.selectedCount === 0}>
            <input
              type="radio"
              value="selected"
              bind:group={scope}
              disabled={snapshot.selectedCount === 0}
            />
            <span>Selected rows ({snapshot.selectedCount})</span>
          </label>
          {#if snapshot.selectedCount === 0}
            <p class="export-hint">
              Select rows in the table to export an explicit selection.
            </p>
          {/if}
        </div>
      </fieldset>

      <fieldset class="export-section">
        <legend>Columns</legend>
        <div class="export-options">
          <label class="export-option">
            <input type="radio" value="all" bind:group={columnMode} />
            <span>All data columns</span>
          </label>
          <label class="export-option">
            <input
              type="radio"
              value="visible"
              bind:group={columnMode}
              disabled={snapshot.visibleColumns.length === 0}
            />
            <span>Visible columns ({snapshot.visibleColumns.length})</span>
          </label>
          {#if jsonParentLabels.length}
            <p class="export-hint" role="status">
              Hidden fields may still appear inside these JSON parent columns. Hide the parents to exclude those fields.
            </p>
            <p class="export-hint export-column-names">{jsonParentLabels.join(', ')}</p>
          {/if}
          {#if originalLabels.length}
            <label class="export-option">
              <input type="checkbox" bind:checked={excludeOriginalAnnotations} />
              <span>Exclude original annotation columns ({originalLabels.length})</span>
            </label>
            <p class="export-hint export-column-names">{originalLabels.join(', ')}</p>
            {#if !excludeOriginalAnnotations}
              <p class="export-hint" role="status">
                These columns may export previous notes, flags, tags and bookmarks even when “Include annotations” is off.
              </p>
            {/if}
          {/if}
          {#if possibleLabels.length}
            <label class="export-option">
              <input type="checkbox" bind:checked={excludePossibleAnnotations} />
              <span>Exclude possible annotation columns ({possibleLabels.length})</span>
            </label>
            <p class="export-hint export-column-names">{possibleLabels.join(', ')}</p>
            <p class="export-hint" role="status">
              These names may belong to older annotations or ordinary source data. Review them before sharing.
            </p>
          {/if}
        </div>
      </fieldset>

      <label class="export-option export-annotations">
        <input type="checkbox" bind:checked={includeAnnotations} />
        <span>Include annotations (flags, note, tags, bookmark)</span>
      </label>
      <p class="export-hint">
        {includeAnnotations
          ? 'Adds independent trivium-* columns. Tags are separate from the note.'
          : 'Adds no current annotations.'}
      </p>
      {#if !canExport}
        <p class="export-hint" role="alert">Choose at least one column or include annotations.</p>
      {/if}
      <p class="export-hint"
        title="Values starting with =, +, -, or @ can be treated as formulas by spreadsheet software.">
        CSV preserves original values. Spreadsheet apps may interpret formulas.
      </p>
    </div>

    <div class="cell-dialog-actions export-actions dialog-actions">
      <button type="button" class="ghost" on:click={() => dispatch('close')}>
        Cancel
      </button>
      <button type="button" class="primary" disabled={!canExport} on:click={submit}>
        Export…
      </button>
    </div>
  </div>
</div>

<style>
  .export-dialog {
    width: min(520px, 92vw);
  }

  .export-body {
    min-height: 0;
    overflow: auto;
  }

  .export-body > :not(:first-child) {
    margin-top: 16px;
  }

  .export-section {
    min-width: 0;
    margin: 0;
    padding: 12px 14px;
    border: 1px solid var(--border);
    border-radius: 12px;
  }

  .export-options {
    display: flex;
    flex-direction: column;
    gap: 8px;
  }

  .export-section legend {
    padding: 0 6px;
    font-size: 0.8rem;
    color: var(--muted);
    text-transform: uppercase;
    letter-spacing: 0.06em;
  }

  .export-option {
    display: flex;
    align-items: center;
    gap: 8px;
    font-size: 0.9rem;
    color: var(--fg);
  }

  .export-option.disabled {
    color: var(--muted);
  }

  .export-annotations {
    padding: 0 2px;
  }

  .export-hint {
    margin: 0;
    font-size: 0.8rem;
    color: var(--muted);
  }

  .export-column-names {
    max-height: 5em;
    overflow: auto;
    overflow-wrap: anywhere;
  }

  .export-actions {
    justify-content: flex-end;
  }
</style>
