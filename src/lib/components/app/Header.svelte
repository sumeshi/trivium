<script lang="ts">
  import { displayName } from '../../ipcValues';
  import Icon from '../Icon.svelte';
  import { createEventDispatcher, tick } from 'svelte';
  import type { LoadProjectResponse } from '../../types';
  import type { Backend } from '../../backend';
  import { theme, setTheme, themeOptions } from '../../appearance/theme';
  import AppearanceDialog from './AppearanceDialog.svelte';
  import DescriptionDialog from './DescriptionDialog.svelte';
  import ImportReportDialog from './ImportReportDialog.svelte';
  import { importNeedsAttention, importReportSummary, shortSha } from '../../imports/importOptions';
  import { parseTheme } from '../../appearance/themeModel';
  import { BUILD_LABEL } from '../../buildInfo';
  import { copyWithFeedback } from '../../utils/clipboard';
  import { tableTextSize, TABLE_TEXT_SIZES, DEFAULT_TABLE_TEXT_SIZE, adjustTableTextSize, setTableTextSize } from '../../appearance/tableTextSize';

  export let temporary = false;
  export let closing = false;
  export let projectDetail: LoadProjectResponse | null;
  export let backend: Backend | undefined = undefined;
  export let saveDescription: Backend['saveProjectDescription'];

  const dispatch = createEventDispatcher();
  let menuEl: HTMLDetailsElement;
  let workspaceOptionsSummary: HTMLElement;
  let appearanceOpen = false;
  let descriptionOpen = false;
  let descriptionDialog: DescriptionDialog | null = null;
  let importReportOpen = false;
  let importReportTrigger: HTMLElement | null = null;
  let projectMenuButton: HTMLButtonElement;
  let appearanceDialog: AppearanceDialog | null = null;
  let importReportDialog: ImportReportDialog | null = null;
  let menuProjectId = projectDetail?.project.meta.id ?? null;

  export function canAutoNavigate(): boolean {
    return !descriptionOpen && !importReportDialog?.isChoosingExportDestination();
  }

  export function unsavedDraftMessage(): string | null {
    if (descriptionDialog?.hasChanges()) return 'Save or cancel your description changes before closing.';
    return appearanceDialog?.hasUnsavedTheme() ? 'Save or cancel your theme changes before closing.' : null;
  }

  export function focusUnsavedDraft(): void {
    descriptionDialog?.focusDraft();
    appearanceDialog?.focusThemeDraft();
  }

  export function focusProjectMenu(): void {
    projectMenuButton?.focus({ preventScroll: true });
  }

  $: meta = projectDetail?.project.meta;
  $: if ((meta?.id ?? null) !== menuProjectId) {
    menuProjectId = meta?.id ?? null;
    descriptionOpen = false;
    importReportOpen = false;
    importReportTrigger = null;
  }
  $: fileName = meta?.source_file_name || meta?.name || '';
  $: sourcePath = temporary ? '' : meta?.source_path || '';

  const copySha = async () => {
    if (meta?.source_sha256) await copyWithFeedback(meta.source_sha256, 'SHA-256');
  };

  const closeOutside = (event: Event) => {
    if (menuEl?.open && event.target instanceof Node && !menuEl.contains(event.target)) menuEl.open = false;
  };
  const closeOnEscape = (event: KeyboardEvent) => {
    if (menuEl?.open && event.key === 'Escape' && !event.defaultPrevented) {
      event.preventDefault();
      event.stopPropagation();
      dismissOptions();
    }
  };
  const closeOnUnfocusedEscape = (event: KeyboardEvent) => {
    if (event.target === document.body) closeOnEscape(event);
  };
  const restoreHeaderFocus = async (trigger: HTMLElement | null = workspaceOptionsSummary) => {
    await tick();
    if (trigger?.isConnected) trigger.focus({ preventScroll: true });
  };
  const dismissOptions = () => {
    menuEl.open = false;
    void restoreHeaderFocus();
  };
  const changeTableSize = async (event: MouseEvent & { currentTarget: HTMLButtonElement }, action: -1 | 1 | 'reset') => {
    const button = event.currentTarget;
    const hadFocus = document.activeElement === button;
    if (action === 'reset') void setTableTextSize(DEFAULT_TABLE_TEXT_SIZE);
    else void adjustTableTextSize(action);
    if (!hadFocus) return;
    await tick();
    const active = document.activeElement;
    if (menuEl?.open && button.disabled && (active === button || active === document.body)) {
      const next = button.nextElementSibling as HTMLButtonElement | null;
      const previous = button.previousElementSibling as HTMLButtonElement | null;
      (next && !next.disabled ? next : previous)?.focus({ preventScroll: true });
    }
  };
  const openImportReport = (trigger: HTMLElement) => {
    menuEl.open = false;
    importReportTrigger = trigger;
    importReportOpen = true;
  };
  const closeImportReport = () => {
    importReportOpen = false;
    void restoreHeaderFocus(importReportTrigger);
    importReportTrigger = null;
  };
  const changeTheme = (event: Event) => {
    const next = parseTheme((event.currentTarget as HTMLSelectElement).value);
    if (next) void setTheme(next);
  };

</script>

<svelte:window on:keydown|capture={closeOnUnfocusedEscape} />
<svelte:document on:click={closeOutside} on:focusin={closeOutside} />

<header class="app-header">
  <div class="header-left">
    <button
      bind:this={projectMenuButton}
      type="button"
      class="header-button"
      on:click={(event) => { event.stopPropagation(); dispatch('menuClick'); }}
      aria-label="Open project menu"
      title="Projects"
    >
      <Icon name="menu" size={18} />
    </button>

    <span class="brand-name">Trivium</span>
  </div>

  <div class="header-actions">
    {#if meta?.source_sha256}
      <button
        type="button"
        class="header-button sha-button"
        on:click={() => void copySha()}
        aria-label="Copy full SHA-256"
        title={`${displayName(sourcePath || fileName)}\nSHA-256: ${meta.source_sha256}\nCopy full hash`}
      >
        {shortSha(meta.source_sha256)}
      </button>
    {/if}
    {#if importNeedsAttention(meta?.import_report) && meta?.import_report}
      <button type="button" class="import-report-indicator"
        class:incomplete={meta.import_report.skippedRecords > 0 || meta.import_report.unreadableTail}
        aria-label="View import report" title={importReportSummary(meta.import_report)}
        on:click={(event) => openImportReport(event.currentTarget)}>
        <Icon name="warning" size={13} />
        <span>{importReportSummary(meta.import_report)}</span>
      </button>
    {/if}
    <!-- Details handles Escape only for its focused summary or descendants. -->
    <!-- svelte-ignore a11y_no_noninteractive_element_interactions -->
    <details class="workspace-menu" bind:this={menuEl} on:keydown={closeOnEscape}>
      <summary bind:this={workspaceOptionsSummary} class="header-button" aria-label="Workspace options" title="Workspace options">
        <Icon name="more" size={18} />
      </summary>
      <div class="popover workspace-options">
        <label class="theme-setting">
          <span>Theme</span>
          <select aria-label="Theme" value={$theme} on:change={changeTheme}>
            {#each $themeOptions as option}
              <option value={option.value}>{option.label}</option>
            {/each}
          </select>
        </label>
        <div class="table-text-setting" role="group" aria-label="Table text size">
          <span title="Change text size inside the table">Table text</span>
          <div class="table-text-controls">
            <button type="button" aria-label="Decrease table text size" title="Smaller table text"
              disabled={$tableTextSize === TABLE_TEXT_SIZES[0]} on:click={(event) => changeTableSize(event, -1)}>
              <span aria-hidden="true">A−</span>
            </button>
            <button type="button" class="table-text-reset" aria-label="Reset table text size" title="Reset table text to 100%"
              disabled={$tableTextSize === DEFAULT_TABLE_TEXT_SIZE} on:click={(event) => changeTableSize(event, 'reset')}>
              <span aria-live="polite">{$tableTextSize}%</span>
            </button>
            <button type="button" aria-label="Increase table text size" title="Larger table text"
              disabled={$tableTextSize === TABLE_TEXT_SIZES[TABLE_TEXT_SIZES.length - 1]} on:click={(event) => changeTableSize(event, 1)}>
              <span aria-hidden="true">A+</span>
            </button>
          </div>
        </div>
        <button type="button" class="menu-action" on:click={() => { menuEl.open = false; appearanceOpen = true; }}>Appearance…</button>
        {#if meta && !temporary}
          <button type="button" class="menu-action" on:click={() => { menuEl.open = false; descriptionOpen = true; }}>Edit description…</button>
        {/if}
        {#if meta?.import_report}
          <button type="button" class="menu-action" on:click={() => openImportReport(workspaceOptionsSummary)}>Import report…</button>
        {/if}
        <button
          type="button"
          class="menu-action"
          disabled={!projectDetail}
          title="Reload the saved project and annotations"
          on:click={() => { menuEl.open = false; dispatch('refreshClick'); }}
        >
          <Icon name="reload" size={14} />
          Reload saved project
        </button>
        {#if sourcePath}
          <button type="button" class="menu-action" title={displayName(sourcePath)}
            on:click={() => { dismissOptions(); void copyWithFeedback(sourcePath, 'Source path'); }}>
            <Icon name="copy" size={14} />
            Copy source path
          </button>
        {/if}
        {#if meta?.description}
          <p class="project-description">{meta.description}</p>
        {/if}
        <p class="build-identity" aria-label="Application version">
          <span>Version</span><span>{BUILD_LABEL}</span>
        </p>
      </div>
    </details>
  </div>
</header>

{#if appearanceOpen}<AppearanceDialog {closing} bind:this={appearanceDialog} on:close={() => { appearanceOpen = false; void restoreHeaderFocus(); }} />{/if}
{#if descriptionOpen && meta && !temporary}
  <DescriptionDialog bind:this={descriptionDialog} {saveDescription} {closing} projectId={meta.id} description={meta.description}
    on:close={() => { descriptionOpen = false; void restoreHeaderFocus(); }} />
{/if}
{#if importReportOpen && meta?.import_report}
  {#key meta.id}
    <ImportReportDialog {closing} bind:this={importReportDialog} {backend} projectId={meta.id} report={meta.import_report} {fileName} format={meta.source_format} on:close={closeImportReport} />
  {/key}
{/if}

<style>
  .app-header {
    --header-height: 38px;
    --header-inset: 12px;
    flex: 0 0 auto;
    height: var(--header-height);
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    padding: 0 var(--header-inset);
    border-bottom: 1px solid var(--border);
    background: var(--surface);
    position: relative;
    z-index: 40;
  }
  .header-left, .header-actions {
    display: flex;
    align-items: center;
    min-width: 0;
    gap: 12px;
  }
  .import-report-indicator { display: inline-flex; align-items: center; gap: 4px; max-width: 260px; padding: 3px 6px; border: 1px solid var(--border); border-radius: 4px; color: var(--muted); background: var(--surface); font-size: 10px; }
  .import-report-indicator span { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .import-report-indicator :global(svg) { flex: 0 0 auto; }
  .import-report-indicator.incomplete { color: var(--warning); }
  @media (max-width: 700px) { .import-report-indicator { padding: 5px; } .import-report-indicator span { display: none; } }
  .brand-name { font-size: 14px; font-weight: 650; }
  .sha-button { font-size: var(--font-size-caption); }
  .header-button {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    height: 28px;
    min-width: 28px;
    padding: 0 5px;
    border: 0;
    border-radius: 4px;
    background: transparent;
    color: var(--muted);
    cursor: pointer;
    list-style: none;
  }
  .header-button::-webkit-details-marker { display: none; }
  .header-button:hover, .workspace-menu[open] > summary { background: var(--surface-weak); color: var(--fg); }
  button:focus-visible, summary:focus-visible, select:focus-visible { outline: var(--focus-ring); outline-offset: 1px; }
  .workspace-menu { position: relative; }
  .workspace-options {
    position: absolute;
    right: 0;
    top: calc(100% + 5px);
    width: min(232px, calc(100vw - 2 * var(--header-inset)));
    max-height: calc(100dvh - var(--header-height) - var(--header-inset));
    overflow-y: auto;
    overscroll-behavior: contain;
    padding: 6px;
  }
  .theme-setting { display: flex; align-items: center; justify-content: space-between; gap: 10px; padding: 3px 5px 6px; font-size: 12px; }
  .table-text-setting { display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 8px; padding: 3px 5px 6px; font-size: 12px; }
  .table-text-controls { display: inline-flex; gap: 2px; }
  .table-text-controls button { height: 25px; min-width: 28px; padding: 0 5px; border: 1px solid var(--border); border-radius: 4px; background: var(--surface-weak); color: var(--fg); font-size: 12px; }
  .table-text-controls .table-text-reset { min-width: 47px; font-variant-numeric: tabular-nums; }
  .table-text-controls button:hover:not(:disabled) { border-color: var(--accent-border); background: var(--accent-soft); }
  .table-text-controls button:disabled { color: var(--muted); opacity: .5; cursor: default; }
  select { min-width: 0; max-width: 132px; padding: 3px 6px; border: 1px solid var(--border); border-radius: 4px; background: var(--surface-weak); color: var(--fg); }
  .menu-action { display: flex; align-items: center; gap: 8px; width: 100%; padding: 6px 5px; border: 0; border-radius: 4px; background: transparent; color: var(--fg); text-align: left; font-size: 12px; }
  .menu-action:hover { background: var(--surface-weak); }
  .menu-action:disabled { opacity: .45; cursor: default; }
  .project-description { margin: 5px 5px 2px; padding-top: 6px; border-top: 1px solid var(--border); color: var(--muted); font-size: 11px; overflow-wrap: anywhere; }
  .build-identity { display: flex; align-items: center; justify-content: space-between; gap: 8px; margin: 6px 5px 2px; padding-top: 6px; border-top: 1px solid var(--border); color: var(--muted); font-size: 10.5px; }
</style>
