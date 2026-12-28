<script lang="ts">
  import PanelAction from '../PanelAction.svelte';
  import { saveProjectFile } from '../../saveDestination';
  import { errorMessage } from "../../errors";
  import { get } from 'svelte/store';
  import { createEventDispatcher, onDestroy, tick } from 'svelte';
  import type { PresetData } from "../../types";
  import { applyPresetView, changedPresetLayout, presetPreview } from '../../presets/presetView';
  import { presetFileName } from '../../presets/presetFileName';
  import { normalizeSearchText } from '../../filters/searchScope';
  import { focusIfLost } from '../../utils/keyboard';
  import { chooseImportFile, forgetImportFile } from '../../utils/filePicker';
  import { acceptSavePreparation } from '../../workspace/saveDrain';
  import { useWorkspace } from "../../workspace/context";
  const workspace = useWorkspace();
  const {
    editableCondition, backend, hiddenColumns, columnLabels, projectDetail, sortDirection, sortKey, columnOrder, columnWidths,
    search, searchColumns, flagFilter, bookmarkedOnly,
  } = workspace;

  export let ready = true;
  const dispatch = createEventDispatcher<{ submit: void }>();

  let error = '';
  let notice = '';
  let expanded: Record<string, boolean> = {};
  let preview: { projectId: string; name: string; data: PresetData } | null = null;
  $: if (preview && (!ready || preview.projectId !== $projectDetail?.project.meta.id)) preview = null;
  let phase: 'choosing-destination' | 'writing-preset' | 'reading-preset' | null = null;
  let destroyed = false;
  let loadButton: HTMLButtonElement | undefined;
  let saveButton: HTMLButtonElement | undefined;
  onDestroy(() => { destroyed = true; });
  $: busy = phase !== null;

  export function blocksDrawerNavigation(): boolean {
    return phase === 'choosing-destination' || phase === 'reading-preset';
  }
  const clearMessages = () => {
    error = '';
    notice = '';
    expanded = {};
    preview = null;
  };

  const current = (projectId: string) => ready && !destroyed && get(workspace.currentProjectId) === projectId;

  async function restoreFocus(projectId: string, button?: HTMLButtonElement) {
    await tick();
    if (!phase && current(projectId)) focusIfLost(button);
  }

  const savePreset = async () => {
    if (!ready || !$backend || !$projectDetail || phase) {
      return;
    }
    const service = $backend, meta = $projectDetail.project.meta;
    const projectId = meta.id, sourceName = meta.source_file_name || meta.name;
    const layout = changedPresetLayout($projectDetail.columns, get(columnOrder), columnWidths.snapshot());
    const snapshot = structuredClone({
      ...get(editableCondition),
      hiddenColumns: Array.from(get(hiddenColumns)),
      sortKey: get(sortKey),
      sortDirection: get(sortDirection),
      ...layout,
      filters: { search: normalizeSearchText(get(search)), searchColumns: [...get(searchColumns)],
        flagFilter: get(flagFilter), bookmarkedOnly: get(bookmarkedOnly) },
    });
    const isCurrent = () => current(projectId);
    clearMessages();
    phase = 'choosing-destination';
    try {
      const saved = await saveProjectFile({
        kind: 'preset', projectId, sourceName, isCurrent, suggestedName: presetFileName(sourceName),
        write: destination => {
          phase = 'writing-preset';
          const fileName = destination.split(/[\\/]/).pop() ?? '';
          return service.savePreset({
            projectId, name: fileName.replace(/\.json$/i, '') || null,
            ...snapshot, destination, allowOverwrite: true,
          });
        },
      });
      if (saved) notice = 'Preset saved.';
    } catch (err) {
      if (isCurrent()) error = errorMessage(err, 'Failed to save preset.');
    } finally {
      phase = null;
      await restoreFocus(projectId, saveButton);
    }
  };

  const loadPreset = async () => {
    if (!ready || !$backend || !$projectDetail || phase) {
      return;
    }
    const service = $backend, projectId = $projectDetail.project.meta.id;
    clearMessages();
    phase = 'reading-preset';
    try {
      await acceptSavePreparation(async () => {
        const source = await chooseImportFile('preset');
        if (!source) return;
        if (!current(projectId)) {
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
        if (!current(projectId)) return;
        if (preset.unknown_columns.length > 0) {
          error = `Unknown columns: ${preset.unknown_columns.join(', ')}`;
          return;
        }
        preview = { projectId, data: preset, name: preset.name || source.split(/[\\/]/).pop() || 'Preset' };
      });
    } catch (err) {
      console.error(err);
      if (current(projectId)) error = errorMessage(err, 'Failed to load preset.');
    } finally {
      phase = null;
      await restoreFocus(projectId, loadButton);
    }
  };

  function applyPreset() {
    if (!preview || phase || !current(preview.projectId)) return;
    const { data, projectId } = preview;
    preview = null;
    applyPresetView(workspace, data);
    dispatch('submit');
    notice = 'Preset applied.';
    void restoreFocus(projectId, saveButton);
  }

  function cancelPreview() {
    if (!preview) return;
    const { projectId } = preview;
    preview = null;
    void restoreFocus(projectId, loadButton);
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
      {#each presetPreview(preview.data, $columnLabels, $searchColumns) as { label, value, fullValue }}
        <div>
          <dt>{label}</dt>
          <dd>
            {#if fullValue}
              <details bind:open={expanded[label]}>
                <summary>{value}</summary>
                {#if expanded[label]}<pre>{fullValue()}</pre>{/if}
              </details>
            {:else}{value}{/if}
          </dd>
        </div>
      {/each}
    </dl>
    <div class="preset-actions">
      <button type="button" class="ghost compact-action" on:click={cancelPreview}>Cancel</button>
      <button type="button" class="primary compact-action" on:click={applyPreset}>Apply</button>
    </div>
  {/if}
</div>

<style>
  .preset-panel { max-height: 100%; font-size: 12px; color: var(--muted); min-width: 0; }
  .preset-actions { display: flex; align-items: center; gap: 6px; }
  .preset-title { flex: 1; min-width: 0; }
  strong { display: block; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; color: var(--fg); }
  dl + .preset-actions button { flex: 1; }
  dl { min-height: 6em; overflow: auto; border-block: 1px solid var(--border); }
  dl div { display: grid; grid-template-columns: minmax(90px, 32%) minmax(0, 1fr); gap: 8px; padding: 5px 0; }
  dl div + div { border-top: 1px solid var(--border); }
  summary { cursor: pointer; white-space: normal; }
  pre { max-height: min(160px, 25vh); overflow: auto; margin: 4px 0 0; white-space: pre-wrap; }
  dd { white-space: pre-wrap; overflow-wrap: anywhere; color: var(--fg); user-select: text; }
</style>
