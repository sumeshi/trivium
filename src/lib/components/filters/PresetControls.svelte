<script lang="ts">
  import PanelAction from '../PanelAction.svelte';
  import { chooseSaveDestination, forgetSaveDestination } from '../../saveDestination';
  import { errorMessage } from "../../errors";
  import { get } from 'svelte/store';
  import { createEventDispatcher, onDestroy, tick } from 'svelte';
  import type { PresetData } from "../../types";
  import { applyPresetView, changedPresetLayout, presetPreview } from '../../presets/presetView';
  import { presetFileName } from '../../presets/presetFileName';
  import { normalizeSearchText } from '../../filters/searchScope';
  import { chooseImportFile, forgetImportFile } from '../../utils/filePicker';
  import { acceptSavePreparation } from '../../workspace/saveDrain';
  import { showToast } from '../../utils/toast';
  import { useWorkspace } from "../../workspace/context";
  const workspace = useWorkspace();
  const {
    conditionPayload, backend, hiddenColumns, columnLabels, projectDetail, sortDirection, sortKey, columnOrder,
    search, searchColumns, flagFilter, bookmarkedOnly,
  } = workspace;

  export let columnWidths: ReadonlyMap<string, number> = new Map();
  export let defaultColumnWidths: ReadonlyMap<string, number> = new Map();
  export let ready = true;
  const dispatch = createEventDispatcher<{ columnWidths: Record<string, number>; submit: void }>();

  let error = '';
  let notice = '';
  let preview: { projectId: string; name: string; data: PresetData } | null = null;
  $: if (preview && (!ready || preview.projectId !== $projectDetail?.project.meta.id)) preview = null;
  let phase: 'choosing-destination' | 'writing-preset' | 'reading-preset' | null = null;
  let destroyed = false;
  let loadButton: HTMLButtonElement | undefined;
  let saveButton: HTMLButtonElement | undefined;
  onDestroy(() => { destroyed = true; });
  $: busy = phase !== null;
  const writeStarted = () => phase === 'writing-preset';

  export function blocksDrawerNavigation(): boolean {
    return phase === 'choosing-destination' || phase === 'reading-preset';
  }
  const clearMessages = () => {
    error = '';
    notice = '';
    preview = null;
  };

  const savePreset = async () => {
    if (!ready || !$backend || !$projectDetail || phase) {
      return;
    }
    const service = $backend, projectId = $projectDetail.project.meta.id;
    const sourceName = $projectDetail.project.meta.source_file_name ?? $projectDetail.project.meta.name;
    const layout = changedPresetLayout($projectDetail.columns, get(columnOrder), columnWidths, defaultColumnWidths);
    const snapshot = structuredClone({
      condition: $conditionPayload,
      hiddenColumns: Array.from(get(hiddenColumns)),
      sortKey: get(sortKey),
      sortDirection: get(sortDirection),
      ...(layout.columnOrder !== undefined ? { columnOrder: layout.columnOrder } : {}),
      ...(layout.columnWidths !== undefined ? { columnWidths: layout.columnWidths } : {}),
      filters: { search: normalizeSearchText(get(search)), searchColumns: [...get(searchColumns)],
        flagFilter: get(flagFilter), bookmarkedOnly: get(bookmarkedOnly) },
    });
    const isCurrent = () => ready && !destroyed && get(workspace.currentProjectId) === projectId;
    clearMessages();
    phase = 'choosing-destination';
    try {
      await acceptSavePreparation(async () => {
        const destination = await chooseSaveDestination('preset', presetFileName(sourceName), projectId);
        if (!destination) return;
        if (!isCurrent()) {
          await forgetSaveDestination('preset', destination, projectId);
          return;
        }
        phase = 'writing-preset';
        const fileName = destination.split(/[\\/]/).pop() ?? '';
        // The native Save dialog confirms replacing an existing destination.
        try {
          await service.savePreset({
            projectId,
            name: fileName.replace(/\.json$/i, '') || null,
            ...snapshot,
            destination,
            allowOverwrite: true,
          });
        } catch (error) {
          await forgetSaveDestination('preset', destination, projectId);
          throw error;
        }
        if (isCurrent()) notice = 'Preset saved.';
        else showToast(`Preset saved for ${sourceName}.`);
      });
    } catch (err) {
      console.error(err);
      const message = errorMessage(err, 'Failed to save preset.');
      if (isCurrent()) error = message;
      else if (writeStarted()) showToast(`Could not save preset for ${sourceName}. ${message}`, 'error');
    } finally {
      phase = null;
    }
  };

  const loadPreset = async () => {
    if (!ready || !$backend || !$projectDetail || phase) {
      return;
    }
    const service = $backend, projectId = $projectDetail.project.meta.id;
    const isCurrent = () => ready && !destroyed && get(workspace.currentProjectId) === projectId;
    clearMessages();
    phase = 'reading-preset';
    try {
      await acceptSavePreparation(async () => {
        const source = await chooseImportFile('preset');
        if (!source) return;
        if (!isCurrent()) {
          await forgetImportFile('preset', source);
          return;
        }
        let preset;
        try {
          preset = await service.loadPreset({
            projectId,
            source,
          });
        } catch (error) {
          await forgetImportFile('preset', source);
          throw error;
        }
        if (!isCurrent()) return;
        if (preset.unknown_columns.length > 0) {
          error = `Unknown columns: ${preset.unknown_columns.join(', ')}`;
          return;
        }
        preview = { projectId, data: preset, name: preset.name || source.split(/[\\/]/).pop() || 'Preset' };
      });
    } catch (err) {
      console.error(err);
      if (isCurrent()) error = errorMessage(err, 'Failed to load preset.');
    } finally {
      phase = null;
    }
  };

  async function focusAfterPreview(button: HTMLButtonElement | undefined) {
    await tick();
    if (!destroyed && button && button.isConnected !== false) button.focus({ preventScroll: true });
  }

  function applyPreset() {
    if (!preview || phase || !ready || destroyed || get(workspace.currentProjectId) !== preview.projectId) return;
    const { data } = preview;
    preview = null;
    applyPresetView(workspace, data);
    if (data.columnWidths !== undefined) dispatch('columnWidths', { ...data.columnWidths });
    dispatch('submit');
    notice = 'Preset applied.';
    void focusAfterPreview(saveButton);
  }

  function cancelPreview() {
    if (!preview) return;
    preview = null;
    void focusAfterPreview(loadButton);
  }
</script>

<div class="stats-panel preset-panel">
  <div class="preset-actions">
    <div class="preset-title">
      {#if preview}
        <strong title={preview.name}>{preview.name}</strong>
        <span>Trivium {preview.data.version}</span>
      {:else if !error}
        <span role="status">{busy ? (phase === 'reading-preset' ? 'Loading preset…' : 'Saving preset…') : notice || 'No preset loaded.'}</span>
      {/if}
    </div>
    <PanelAction icon="load" label="Load preset file" title="Load preset for preview"
      bind:element={loadButton} on:click={loadPreset} disabled={busy || !ready} />
    <PanelAction icon="save" label="Save preset file" title="Save current view as a preset"
      bind:element={saveButton} on:click={savePreset} disabled={busy || !ready || !!preview} />
  </div>
  {#if error}
    <p class="panel-error" role="alert">{error}</p>
  {:else if preview}
    <p>Apply replaces the settings listed below in this tab. Other settings stay unchanged.</p>
    <dl aria-label="Preset preview">
      {#each presetPreview(preview.data, $columnLabels, $searchColumns) as [label, value]}
        <div><dt>{label}</dt><dd>{value}</dd></div>
      {/each}
    </dl>
    <div class="preset-actions">
      <button type="button" class="ghost compact-action" on:click={cancelPreview}>Cancel</button>
      <button type="button" class="primary compact-action" on:click={applyPreset}>Apply</button>
    </div>
  {/if}
</div>

<style>
  .preset-panel { font-size: 12px; color: var(--muted); min-width: 0; }
  .preset-actions { display: flex; align-items: center; gap: 6px; }
  .preset-title { flex: 1; min-width: 0; }
  strong { display: block; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; color: var(--fg); }
  dl + .preset-actions button { flex: 1; }
  dl { border-block: 1px solid var(--border); }
  dl div { display: grid; grid-template-columns: minmax(90px, 32%) minmax(0, 1fr); gap: 8px; padding: 5px 0; }
  dl div + div { border-top: 1px solid var(--border); }
  dd { white-space: pre-wrap; overflow-wrap: anywhere; color: var(--fg); user-select: text; }
</style>
