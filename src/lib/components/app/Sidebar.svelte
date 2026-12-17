<script lang="ts">
  import { createEventDispatcher, tick } from 'svelte';
  import { fade, fly } from 'svelte/transition';
  import type { ImportOptions as ImportOptionsData, ProjectSummary } from '../../types';
  import type { Backend } from '../../backend';
  import ImportOptions from './ImportOptions.svelte';
  import ImportPreview from './ImportPreview.svelte';
  import { defaultImportOptions, importFileName, isCsvSource } from '../../imports/importOptions';
  import { createCompositionGuard, isTabKey } from '../../utils/keyboard';
  import type { ProjectImportFailure } from '../../stores/projects';

  const dispatch = createEventDispatcher();

  export let projects: ProjectSummary[];
  export let recentLabels = new Map<string, string>();
  export let backend: Backend;
  export let active = true;
  export let selectedProjectId: string | null;
  export let isLoadingProjects: boolean;
  export let deletingProjectIds: string[] = [];
  export let projectsError = '';
  export let creating: boolean;
  export let cancellingImport = false;
  export let pendingDescription: string;
  export let pendingFilePaths: string[] = [];
  export let importSelectionRevision = 0;
  export let pendingDelimiters: ReadonlyMap<string, string> = new Map();
  export let pendingRestoreAnnotations = false;
  export let pendingImportOptions: ImportOptionsData = defaultImportOptions();
  export let importProgress: { index: number; total: number; fileName: string } | null = null;
  export let importFailures: ProjectImportFailure[] = [];
  export let canCreateProject: boolean;

  let panel: HTMLElement;
  let closeButton: HTMLButtonElement;
  const composition = createCompositionGuard();
  let selectedFile = '';
  $: pendingFileName = importFileName(pendingFilePaths[0] ?? '');
  $: reviewPath = pendingFilePaths.includes(selectedFile) ? selectedFile : pendingFilePaths[0] ?? '';
  $: reviewDelimiter = pendingDelimiters.get(reviewPath) ?? '';
  $: csvSettingsRelevant = pendingFilePaths.some(isCsvSource);
  const shortSha = (sha: string) => `${sha.slice(0, 12)}${sha.length > 12 ? '…' : ''}`;
  const formatCreatedAt = (timestamp: string) => {
    const date = new Date(timestamp);
    if (!timestamp || !Number.isFinite(date.getTime())) return '—';
    const two = (value: number) => String(value).padStart(2, '0');
    const year = String(date.getFullYear()).padStart(4, '0');
    return `${year}-${two(date.getMonth() + 1)}-${two(date.getDate())} ${two(date.getHours())}:${two(date.getMinutes())}`;
  };

  const truncateText = (text: string, length: number) => {
    return text.length > length ? `${text.slice(0, length)}…` : text;
  };

  const handleDescriptionInput = (event: Event) => {
    const nextValue = (event.target as HTMLInputElement | null)?.value ?? '';
    dispatch('descriptionChange', nextValue);
  };

  const changeDelimiter = (delimiter: string) => {
    if (isCsvSource(reviewPath)) dispatch('delimiterChange', { path: reviewPath, delimiter });
  };

  const focusDrawer = async (drawer: HTMLElement) => {
    await tick();
    if (active && drawer.isConnected && !drawer.contains(document.activeElement)) closeButton?.focus({ preventScroll: true });
  };
  $: if (active && panel) void focusDrawer(panel);

  export function handleKeyboard(event: KeyboardEvent): boolean {
    if (!panel || (!isTabKey(event) && event.key !== 'Escape')) return false;
    event.stopImmediatePropagation();
    if (composition.blocksShortcut(event)) return true;
    event.preventDefault();
    if (event.key === 'Escape') {
      dispatch('close');
      return true;
    }

    const controls = [...panel.querySelectorAll<HTMLElement>('button,input,select,textarea,summary,[tabindex]')]
      .filter(control => control.tabIndex >= 0 && !control.matches(':disabled') && control.getClientRects().length > 0);
    const index = controls.findIndex(control => control === document.activeElement);
    const next = index < 0 ? (event.shiftKey ? controls.length - 1 : 0)
      : (index + (event.shiftKey ? controls.length - 1 : 1)) % controls.length;
    (controls[next] ?? panel).focus();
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
    transition:fly={{ x: -24, duration: 160 }}
  >
    <header class="drawer-header">
      <div>
        <p class="eyebrow">Workspace</p>
        <h2 id="workspace-projects-title">Projects</h2>
      </div>
      <button
        bind:this={closeButton}
        type="button"
        class="icon-button"
        on:click={() => dispatch('close')}
        aria-label="Close workspace menu"
      >
        <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round">
          <path d="M6 6l12 12M18 6 6 18" />
        </svg>
      </button>
    </header>

    <div class="drawer-content">
      <section class="import-panel">
        <button class="button choose-file full" disabled={creating}
          on:click={() => dispatch('pickCsv')}>
          <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">
            <path d="M3 7h7l2-3h9v16H3V7Z" />
          </svg>
          Choose files
        </button>
        {#if pendingFileName}
          <div class="pending-file" title={pendingFilePaths.join('\n') || pendingFileName}>
            <span class="pending-dot"></span>
            <span>{pendingFilePaths.length > 1 ? `${pendingFilePaths.length} files selected` : pendingFileName}</span>
          </div>
          {#if pendingFilePaths.length > 1}
            <ul class="pending-files" aria-label="Selected data files">
              {#each pendingFilePaths as path (path)}
                <li title={path}>
                  <button type="button" aria-pressed={reviewPath === path} disabled={creating}
                    on:click={() => { selectedFile = path; }}>{importFileName(path)}</button>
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
              value={pendingDescription}
              on:input={handleDescriptionInput}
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
                disabled={creating}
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
              checked={pendingRestoreAnnotations} disabled={creating || !pendingImportOptions.hasHeaders}
              on:change={(event) => dispatch('restoreAnnotationsChange', event.currentTarget.checked)} />
            <span>Restore Trivium annotations</span>
          </label>
        {/if}

        <ImportPreview {backend} path={reviewPath || null} delimiter={reviewDelimiter} selectionRevision={importSelectionRevision}
          options={pendingImportOptions} disabled={creating}
          restoreAnnotations={pendingRestoreAnnotations && pendingImportOptions.hasHeaders && isCsvSource(reviewPath)}
          on:delimiter={(event) => changeDelimiter(event.detail)} />

        <ImportOptions options={pendingImportOptions} csv={csvSettingsRelevant} disabled={creating}
          on:change={(event) => dispatch('importOptionsChange', event.detail)} />

        <button
          class="button primary full"
          disabled={!canCreateProject || creating}
          on:click={() => dispatch('createProject')}
        >
          {creating ? (cancellingImport ? 'Cancelling…' : importProgress ? `Importing ${importProgress.index} / ${importProgress.total}…` : 'Importing…') : 'Import and open'}
        </button>
        {#if creating && importProgress}
          <div class="import-progress">
            <p class="import-help" role="status" title={importProgress.fileName}>{importProgress.fileName}</p>
            <button type="button" class="button cancel-import" aria-label="Cancel import" disabled={cancellingImport}
              on:click={() => dispatch('cancelImport')}>Cancel</button>
          </div>
        {/if}
        {#if importFailures.length}
          <ul class="import-failures" aria-label="Files that could not be imported" role="status">
            {#each importFailures as failure}
              <li><strong title={failure.path}>{failure.fileName}</strong>: {failure.message}</li>
            {/each}
          </ul>
        {/if}
      </section>

      <section class="project-section" aria-label="Recent projects" aria-busy={isLoadingProjects}>
        <div class="section-head">
          <h3>Recent</h3>
          {#if isLoadingProjects && projects.length > 0}<span class="project-refresh-state" role="status">Refreshing…</span>{/if}
          <button
            class="icon-button"
            disabled={isLoadingProjects}
            on:click={() => dispatch('loadProjects')}
            aria-label="Refresh projects"
            title="Refresh projects"
          >
            <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">
              <path d="M20 11a8 8 0 1 0-2.3 6.3M20 4v7h-7" />
            </svg>
          </button>
        </div>

        {#if projectsError}
          <p class="project-load-error" role="alert">{projectsError}</p>
        {/if}
        {#if isLoadingProjects && projects.length === 0}
          <p class="empty-list">Loading projects…</p>
        {:else if projects.length === 0 && !projectsError}
          <div class="empty-list">
            <p>No projects yet.</p>
          </div>
        {:else if projects.length > 0}
          <ul class="project-list">
            {#each projects as project (project.meta.id)}
              {@const label = recentLabels.get(project.meta.id) ?? project.meta.name}
              {@const deleting = deletingProjectIds.includes(project.meta.id)}
              <li class="project-row" aria-busy={deleting}>
                <button
                  type="button"
                  class="project-card"
                  class:selected={project.meta.id === selectedProjectId}
                  disabled={deleting}
                  on:click={() => dispatch('selectProject', project.meta.id)}
                >
                  <div class="project-top">
                    <span class="project-name" title={project.meta.source_path || project.meta.source_file_name || project.meta.name}>{project.meta.name}</span>
                    <span class="project-date">
                      {deleting ? 'Deleting…' : formatCreatedAt(project.meta.created_at)}
                    </span>
                  </div>
                  {#if project.meta.source_sha256 || label !== project.meta.name}
                    <div class="project-hash" title={project.meta.source_sha256 ? `SHA-256: ${project.meta.source_sha256}` : undefined}>
                      {#if project.meta.source_sha256}
                        <code>{shortSha(project.meta.source_sha256)}</code>
                      {/if}
                      {#if label !== project.meta.name}
                        <code title={project.meta.id}>{label.slice(project.meta.name.length)}</code>
                      {/if}
                    </div>
                  {/if}
                  {#if project.meta.description}
                    <p class="project-desc">{truncateText(project.meta.description, 70)}</p>
                  {/if}
                  <div class="project-stats">
                    <span>{project.meta.total_records.toLocaleString()} rows</span>
                    <span class="stat-dot">·</span>
                    <span class="project-flagged">{project.meta.flagged_records} flagged</span>
                    {#if project.meta.created_with_version}
                      <span class="project-version" title={`Created with Trivium ${project.meta.created_with_version}`}>v{project.meta.created_with_version}</span>
                    {/if}
                  </div>
                </button>
                <button
                  type="button"
                  class="delete-button"
                  disabled={deleting}
                  on:click={(event) => {
                    event.stopPropagation();
                    dispatch('deleteProject', project.meta.id);
                  }}
                  aria-label={`Delete ${label}`}
                  title={`Delete ${label}`}
                >
                  <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true" focusable="false">
                    <path d="M3 6h18M9 6V4h6v2M5 6l1 14h12l1-14M10 10v6m4-6v6" />
                  </svg>
                </button>
              </li>
            {/each}
          </ul>
        {/if}
      </section>
    </div>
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

  .icon-button {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    width: 32px;
    height: 32px;
    border-radius: 8px;
    border: 1px solid transparent;
    background: transparent;
    color: var(--muted);
  }

  .icon-button:hover {
    background: var(--surface-weak);
    border-color: var(--border);
    color: var(--fg);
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

  .button.primary:hover {
    filter: brightness(1.06);
  }

  .button.choose-file { border-color: var(--border-strong); background: var(--surface); color: var(--fg); }
  .button.choose-file:hover:not(:disabled) { border-color: var(--accent-border); background: var(--accent-soft); }
  .button.cancel-import { height: 26px; padding: 0 8px; border-color: var(--border); color: var(--fg); background: var(--surface); font-size: 11px; }

  .button:disabled {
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
    width: 100%;
    padding: 2px 6px;
    border: 1px solid transparent;
    border-radius: 4px;
    color: inherit;
    background: transparent;
    text-align: left;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }
  .pending-files button[aria-pressed="true"], .pending-files button:hover:not(:disabled) {
    border-color: var(--accent-border);
    color: var(--fg);
    background: var(--accent-soft);
  }
  .import-failures { color: var(--danger); overflow-wrap: anywhere; }
  .project-load-error { max-height: 9rem; flex-shrink: 0; overflow-y: auto; white-space: pre-line; margin: 0; color: var(--danger); font-size: 11px; overflow-wrap: anywhere; }
  .project-refresh-state { margin-left: auto; color: var(--muted); font-size: 10px; }
  .project-card:disabled, .delete-button:disabled { opacity: .6; cursor: progress; }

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

  .project-section {
    display: flex;
    flex-direction: column;
    gap: 10px;
  }

  .section-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
  }

  .section-head h3 {
    margin: 0;
    color: var(--muted);
    font-size: 10px;
    font-weight: 600;
    letter-spacing: 0.1em;
    text-transform: uppercase;
  }

  .empty-list {
    margin: 0;
    padding: 18px 2px;
    color: var(--muted);
    font-size: 12px;
  }

  .empty-list p {
    margin: 0 0 4px;
  }

  .project-list {
    list-style: none;
    margin: 0;
    padding: 0;
    display: flex;
    flex-direction: column;
    gap: 6px;
  }

  .project-row {
    display: flex;
    align-items: stretch;
    gap: 4px;
  }

  .project-card {
    flex: 1;
    min-width: 0;
    display: flex;
    flex-direction: column;
    gap: 4px;
    padding: 10px 11px;
    border: 1px solid var(--border);
    border-radius: 9px;
    background: var(--surface);
    text-align: left;
    transition: background 120ms ease, border-color 120ms ease;
  }

  .project-card:hover {
    border-color: var(--border-strong);
    background: var(--surface-weak);
  }

  .project-card.selected {
    border-color: var(--accent-border);
    background: var(--accent-soft);
  }

  .project-top {
    display: flex;
    align-items: baseline;
    justify-content: space-between;
    gap: 8px;
    min-width: 0;
  }

  .project-name {
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    color: var(--fg);
    font-size: 12.5px;
    font-weight: 600;
  }

  .project-date {
    flex: 0 0 auto;
    color: var(--muted);
    font-family: var(--font-mono);
    font-size: 9.5px;
  }

  .project-desc {
    margin: 0;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    color: var(--muted);
    font-size: 11px;
  }

  .project-hash { display: flex; flex-wrap: wrap; align-items: center; gap: 6px; color: var(--muted); font-size: 10px; }
  .project-hash code { font: 10.5px var(--font-mono); white-space: nowrap; }

  .project-stats {
    display: flex;
    align-items: center;
    gap: 5px;
    color: var(--muted);
    font-size: 10.5px;
  }

  .project-version {
    margin-left: auto;
    font-family: var(--font-mono);
  }

  .stat-dot {
    color: var(--border-strong);
  }

  .delete-button {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    align-self: center;
    flex: 0 0 28px;
    width: 28px;
    height: 28px;
    padding: 0;
    line-height: 1;
    border: 1px solid transparent;
    border-radius: 8px;
    background: transparent;
    color: var(--muted);
  }

  .delete-button:hover {
    border-color: color-mix(in srgb, var(--danger) 35%, transparent);
    background: var(--danger-soft);
    color: var(--danger);
  }
</style>
