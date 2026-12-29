<script lang="ts">
  import { displayName } from '../../ipcValues';
  import RecentProjects from './RecentProjects.svelte';
  import Icon from '../Icon.svelte';
  import PanelAction from '../PanelAction.svelte';
  import { beforeUpdate, createEventDispatcher, tick } from 'svelte';
  import { fade, fly } from 'svelte/transition';
  import type { ImportOptions as ImportOptionsData, ProjectSummary } from '../../types';
  import type { createImportPreview } from '../../imports/importPreview';
  import ImportOptions from './ImportOptions.svelte';
  import ImportPreview from './ImportPreview.svelte';
  import { defaultImportOptions, importColumnCount, importFileName, isCsvSource, type ImportColumns } from '../../imports/importOptions';
  import { cycleDialogFocus } from '../../utils/dialogBackdrop';
  import { createCompositionGuard, focusIfLost, isTabKey } from '../../utils/keyboard';
  import type { ProjectImportFailure } from '../../stores/projects';

  const dispatch = createEventDispatcher();

  export let projects: ProjectSummary[];
  export let recentLabels = new Map<string, string>();
  export let preview: ReturnType<typeof createImportPreview>;
  export let active = true;
  export let selectedProjectId: string | null;
  export let isLoadingProjects: boolean;
  export let deleteErrors: ReadonlyMap<string, string> = new Map();
  export let deletingProjectIds: ReadonlySet<string> = new Set();
  export let projectsError = '';
  export let creating: boolean;
  export let cancellingImport = false;
  export let pendingDescription: string;
  export let pendingFilePaths: string[] = [];
  export let importSelectionRevision = 0;
  export let pendingDelimiters: ReadonlyMap<string, string> = new Map();
  export let pendingColumns: ReadonlyMap<string, ImportColumns> = new Map();
  export let pendingRestoreAnnotations = false;
  export let pendingImportOptions: ImportOptionsData = defaultImportOptions();
  export let importProgress: { index: number; total: number; fileName: string } | null = null;
  export let importFailures: ProjectImportFailure[] = [];
  export let canCreateProject: boolean;

  let panel: HTMLElement;
  let recent: RecentProjects;
  let restoreRecent: (() => void) | undefined;
  let closeButton: HTMLButtonElement;
  let chooseButton: HTMLButtonElement;
  let importButton: HTMLButtonElement;
  let cancelButton: HTMLButtonElement;
  const composition = createCompositionGuard();
  const { match } = preview;
  let selectedFile = $match?.path ?? '';
  $: matching = $match?.checking;
  $: pendingFileName = importFileName(pendingFilePaths[0] ?? '');
  $: reviewPath = pendingFilePaths.includes(selectedFile) ? selectedFile : pendingFilePaths[0] ?? '';
  $: reviewDelimiter = pendingDelimiters.get(reviewPath) ?? '';
  $: csvSettingsRelevant = pendingFilePaths.some(isCsvSource);

  const changeDelimiter = (delimiter: string) => {
    if (isCsvSource(reviewPath)) dispatch('delimiterChange', { path: reviewPath, delimiter });
  };

  const focusDrawer = async (drawer: HTMLElement) => {
    await tick();
    if (!active || !drawer.isConnected || drawer.contains(document.activeElement)) return;
    restoreRecent?.();
    if (!drawer.contains(document.activeElement)) closeButton?.focus({ preventScroll: true });
  };
  $: if (active && panel) void focusDrawer(panel);

  beforeUpdate(async () => {
    const target = document.activeElement;
    if (!active || !panel?.contains(target)) return;
    const restore = restoreRecent;
    if (!restore && target !== importButton && target !== cancelButton) return;
    await tick();
    if (!active || !panel?.isConnected || (document.activeElement === target && !target?.matches(':disabled'))) return;
    if (restore) restore();
    else focusIfLost(importButton, chooseButton);
  });

  export function handleKeyboard(event: KeyboardEvent): boolean {
    if (!panel || (!isTabKey(event) && event.key !== 'Escape')) return false;
    if (event.key === 'Escape' && panel.querySelector('.column-panel')) return false;
    event.stopImmediatePropagation();
    if (composition.blocksShortcut(event)) {
      if (isTabKey(event)) event.preventDefault();
      return true;
    }
    event.preventDefault();
    if (event.key === 'Escape') {
      dispatch('close');
      return true;
    }

    cycleDialogFocus(panel, event.shiftKey);
    return true;
  }
</script>

<div
  class="drawer-backdrop"
  transition:fade={{ duration: 120 }}
>
  <button
    type="button"
    class="drawer-scrim"
    aria-label="Close workspace menu"
    tabindex="-1"
    on:click={() => dispatch('close')}
  ></button>
  <div
    class="workspace-drawer"
    bind:this={panel}
    role="dialog"
    aria-modal="true"
    aria-labelledby="workspace-projects-title"
    tabindex="-1"
    on:compositionstart={composition.start}
    on:compositionend={composition.end}
    on:focusout={composition.reset}
    on:focusin={event => restoreRecent = recent?.captureFocus(event.target)}
    transition:fly={{ x: -24, duration: 160 }}
  >
    <header class="drawer-header">
      <div>
        <p class="eyebrow">Workspace</p>
        <h2 id="workspace-projects-title">Projects</h2>
      </div>
      <PanelAction icon="close" label="Close workspace menu" bind:element={closeButton}
        on:click={() => dispatch('close')} />
    </header>

    <div class="drawer-content">
      <section class="import-panel">
        <button class="button choose-file full" bind:this={chooseButton} disabled={creating}
          on:click={() => dispatch('pickCsv')}>
          <Icon name="folder" />
          Choose files
        </button>
        {#if pendingFileName}
          <div class="pending-file" title={pendingFilePaths.map(displayName).join('\n') || pendingFileName}>
            <span class="pending-dot"></span>
            <span>{pendingFilePaths.length > 1 ? `${pendingFilePaths.length} files selected` : pendingFileName}</span>
          </div>
          {#if pendingFilePaths.length > 1}
            <ul class="pending-files" aria-label="Selected data files">
              {#each pendingFilePaths as path (path)}
                {@const selection = pendingColumns.get(path)}
                <li title={displayName(path)}>
                  <button type="button" aria-pressed={reviewPath === path} disabled={creating || matching}
                    on:click={() => { selectedFile = path; }}>
                    <span>{importFileName(path)}</span>
                    {#if selection}<span class="column-count">{importColumnCount(selection)}</span>{/if}
                  </button>
                </li>
              {/each}
            </ul>
          {/if}
        {/if}

        <div class="field-grid">
          <label class="field">
            <span>Description</span>
            <input
              type="text"
              placeholder="Optional"
              bind:value={pendingDescription}
              disabled={creating}
            />
          </label>
          {#if isCsvSource(reviewPath)}
            <label class="field">
              <span>CSV delimiter</span>
              <select
                aria-label="CSV delimiter"
                value={reviewDelimiter === ',' ? '' : reviewDelimiter}
                on:change={(event) => changeDelimiter(event.currentTarget.value)}
                disabled={creating || matching}
              >
                <option value="">Comma , (default)</option>
                <option value={'\t'}>Tab</option>
                <option value=";">Semicolon ;</option>
                <option value="|">Pipe |</option>
              </select>
            </label>
          {/if}
        </div>

        {#if csvSettingsRelevant}
          <label class="restore-annotations" title="Restore flags, notes, tags and bookmarks from the first six columns in Trivium's CSV export order. Leave off for ordinary source data.">
            <input type="checkbox" aria-label="Restore Trivium annotations"
              checked={pendingRestoreAnnotations} disabled={creating || matching || !pendingImportOptions.hasHeaders}
              on:change={(event) => dispatch('restoreAnnotationsChange', event.currentTarget.checked)} />
            <span>Restore Trivium annotations</span>
          </label>
        {/if}

        <ImportPreview {preview} path={reviewPath || null} delimiter={reviewDelimiter} selectionRevision={importSelectionRevision}
          options={pendingImportOptions} disabled={creating}
          hasColumnChoices={pendingFilePaths.length > 1 && pendingColumns.size > 0}
          selection={pendingColumns.get(reviewPath)}
          on:columnsChange on:applyColumns
          restoreAnnotations={pendingRestoreAnnotations && pendingImportOptions.hasHeaders && isCsvSource(reviewPath)}
          on:delimiter={(event) => changeDelimiter(event.detail)} />

        <ImportOptions options={pendingImportOptions} csv={csvSettingsRelevant} disabled={creating || matching}
          on:change={(event) => dispatch('importOptionsChange', event.detail)} />

        <button
          class="button primary full"
          bind:this={importButton}
          disabled={!creating && !canCreateProject}
          aria-disabled={creating || undefined}
          on:click={() => { if (!creating && canCreateProject) dispatch('createProject'); }}
        >
          {creating ? (cancellingImport ? 'Cancelling…' : importProgress ? `Importing ${importProgress.index} / ${importProgress.total}…` : 'Importing…') : 'Import and open'}
        </button>
        {#if creating && importProgress}
          <div class="import-progress">
            <p class="import-help" role="status" title={importProgress.fileName}>{importProgress.fileName}</p>
            <button type="button" class="button cancel-import" bind:this={cancelButton} aria-label="Cancel import" disabled={cancellingImport}
              on:click={() => dispatch('cancelImport')}>Cancel</button>
          </div>
        {/if}
        {#if importFailures.length}
          <ul class="import-failures" aria-label="Files that could not be imported" role="status">
            {#each importFailures as failure}
              <li><strong title={displayName(failure.path)}>{failure.fileName}</strong>: {failure.message}</li>
            {/each}
          </ul>
        {/if}
      </section>

      <RecentProjects bind:this={recent} {projects} {recentLabels} {selectedProjectId} {deletingProjectIds} {deleteErrors} {isLoadingProjects} {projectsError}
        on:recentInteraction on:openProjects on:deleteProjects on:loadProjects />
    </div>
    <button type="button" class="projects-folder" on:click={() => dispatch('openProjectsFolder')}>
      Open projects folder
    </button>
  </div>
</div>

<style>
  .drawer-backdrop {
    position: fixed;
    inset: 0;
    z-index: 80;
    display: flex;
    background: color-mix(in srgb, var(--bg) 55%, transparent);
    backdrop-filter: blur(3px);
  }

  .drawer-scrim {
    position: absolute;
    inset: 0;
    border: 0;
    background: transparent;
  }

  .workspace-drawer {
    --drawer-inset: 22px;
    position: relative;
    z-index: 1;
    width: min(400px, 92vw);
    height: 100%;
    display: flex;
    flex-direction: column;
    overflow: hidden;
    background: var(--surface);
    border-right: 1px solid var(--border);
    box-shadow: var(--shadow-strong);
  }

  .drawer-header {
    flex: 0 0 auto;
    display: flex;
    align-items: flex-start;
    justify-content: space-between;
    gap: 12px;
    padding: var(--drawer-inset) var(--drawer-inset) 20px;
  }

  .drawer-content {
    display: flex;
    flex: 1;
    min-height: 0;
    flex-direction: column;
    gap: 20px;
    padding: 0 var(--drawer-inset) var(--drawer-inset);
    overflow-y: auto;
  }

  .projects-folder {
    flex: none;
    align-self: flex-start;
    margin: 0 var(--drawer-inset) 10px;
    padding: 6px 0;
    color: var(--muted);
    font-size: 11px;
  }

  .projects-folder:hover { color: var(--fg); text-decoration: underline; }
  .projects-folder:focus-visible { outline: var(--focus-ring); outline-offset: 2px; }

  .eyebrow {
    margin: 0 0 2px;
    color: var(--muted);
    font-size: 10px;
    font-weight: 600;
    letter-spacing: 0.1em;
    text-transform: uppercase;
  }

  .drawer-header h2 {
    margin: 0;
    color: var(--fg);
    font-size: 20px;
    font-weight: 650;
    letter-spacing: -0.02em;
  }

  .import-panel {
    display: flex;
    flex-direction: column;
    gap: 10px;
    padding: 14px;
    border: 1px solid var(--border);
    border-radius: var(--radius-lg);
    background: var(--surface-weak);
  }

  .import-panel > :global(details) { font-size: 11px; }
  .import-panel :global(summary) { cursor: pointer; padding: 4px 0; }
  .import-panel :global(summary[aria-disabled="true"]) { color: var(--muted); cursor: default; }
  .import-progress { display: flex; align-items: center; justify-content: space-between; gap: 8px; }
  .import-help { min-width: 0; margin: 0; color: var(--muted); font-size: 10.5px; line-height: 1.45; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }

  .button {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    gap: 8px;
    height: 36px;
    padding: 0 14px;
    border-radius: 8px;
    border: 1px solid transparent;
    font-size: 12.5px;
    font-weight: 600;
  }

  .button.full {
    width: 100%;
  }

  .button.primary {
    background: var(--accent-fill);
    color: var(--accent-fill-text);
    border-color: var(--accent-fill-border);
  }

  .button.primary:hover:not(:disabled, [aria-disabled="true"]) {
    filter: brightness(1.06);
  }

  .button.choose-file { border-color: var(--border-strong); background: var(--surface); color: var(--fg); }
  .button.choose-file:hover:not(:disabled) { border-color: var(--accent-border); background: var(--accent-soft); }
  .button.cancel-import { height: 26px; padding: 0 8px; border-color: var(--border); color: var(--fg); background: var(--surface); font-size: 11px; }

  .button:disabled, .button[aria-disabled="true"] {
    opacity: 0.45;
    cursor: not-allowed;
  }

  .pending-file {
    display: flex;
    align-items: center;
    gap: 8px;
    min-width: 0;
    color: var(--muted);
    font-size: 11px;
  }

  .pending-file span:last-child {
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .pending-files, .import-failures { margin: 0; padding-left: 16px; font-size: 11px; line-height: 1.5; max-height: 112px; overflow: auto; }
  .pending-files { display: grid; grid-template-columns: minmax(0, 1fr); gap: 2px; padding: 0; list-style: none; color: var(--muted); }
  .pending-files button {
    display: flex;
    justify-content: space-between;
    gap: 8px;
    width: 100%;
    padding: 2px 6px;
    border: 1px solid transparent;
    border-radius: 4px;
    color: inherit;
    background: transparent;
    text-align: left;
    white-space: nowrap;
  }
  .pending-files span:first-child {
    overflow: hidden;
    text-overflow: ellipsis;
  }
  .column-count { color: var(--muted); font-size: 10px; }
  .pending-files button[aria-pressed="true"], .pending-files button:hover:not(:disabled) {
    border-color: var(--accent-border);
    color: var(--fg);
    background: var(--accent-soft);
  }
  .import-failures { color: var(--danger); overflow-wrap: anywhere; }
  .pending-dot {
    width: 6px;
    height: 6px;
    flex: 0 0 6px;
    border-radius: 50%;
    background: var(--positive);
  }

  .field-grid {
    display: grid;
    gap: 8px;
  }

  .restore-annotations { display: flex; align-items: center; gap: 8px; color: var(--muted); font-size: 11px; line-height: 1.4; }

  .field {
    display: flex;
    flex-direction: column;
    gap: 4px;
    color: var(--muted);
    font-size: 10px;
    font-weight: 600;
    letter-spacing: 0.06em;
    text-transform: uppercase;
  }

  .field input,
  .field select {
    height: 34px;
    padding: 0 10px;
    border-radius: 7px;
    border: 1px solid var(--border);
    background: var(--surface);
    color: var(--fg);
    font-size: 12.5px;
    font-weight: 400;
    letter-spacing: 0;
    text-transform: none;
    outline: none;
  }

  .field input:focus,
  .field select:focus {
    border-color: var(--accent-border);
    box-shadow: 0 0 0 3px var(--accent-soft);
  }
  .field select:disabled, .field input:disabled { opacity: .6; cursor: not-allowed; }
</style>
