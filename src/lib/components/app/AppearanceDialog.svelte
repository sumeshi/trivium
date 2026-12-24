<script lang="ts">
  import PanelHeader from '../PanelHeader.svelte';
  import { chooseSaveDestination, exportDefinitionFile, forgetSaveDestination } from '../../saveDestination';
  import { createEventDispatcher, onDestroy, onMount, tick } from 'svelte';
  import { confirm } from '@tauri-apps/plugin-dialog';
  import { beginThemePreview, theme, themeOptions, setTheme, importThemeFile, themeCatalogWarning,
    themeSelectionWarning } from '../../appearance/theme';
  import { exportTheme, parseTheme, themeBase } from '../../appearance/themeModel';
  import type { ThemeColor, UserTheme } from '../../appearance/themeModel';
  import { THEME_FIELDS, createThemeDraft, validThemeDraft, withPreviewColor, themeContrastWarning } from '../../appearance/themeEditor';
  import ThemeColorField from './ThemeColorField.svelte';
  import { wallpaper, wallpaperWarning, importWallpaper, clearWallpaper, setWallpaperSettings } from '../../appearance/appearance';
  import { acceptSavePreparation } from '../../workspace/saveDrain';
  import { errorMessage } from '../../errors';
  import { chooseImportFile, forgetImportFile } from '../../utils/filePicker';
  import type { WallpaperSettings } from '../../appearance/appearanceModel';
  import { createCompositionGuard, isTabKey } from '../../utils/keyboard';

  const dispatch = createEventDispatcher<{ close: void }>();
  let dialog: HTMLElement;
  let editColorsButton: HTMLButtonElement;
  let themeNameInput: HTMLInputElement | undefined;
  let busy = false;
  let savingTheme = false;
  let message = '';
  let failed = false;
  let messageRevision = 0;
  const resetMessage = () => {
    message = ''; failed = false;
    return ++messageRevision;
  };
  let draft: UserTheme | null = null;
  let initialDraft: UserTheme | null = null;
  let paintedDraft: UserTheme | null = null;
  let preview: ReturnType<typeof beginThemePreview> | null = null;
  let destroyed = false;
  const composition = createCompositionGuard();
  $: validDraft = draft ? validThemeDraft(draft) : null;
  $: contrastWarning = paintedDraft ? themeContrastWarning(paintedDraft) : '';
  $: canRemoveWallpaper = Boolean($wallpaper.image || $wallpaperWarning);
  export function hasUnsavedTheme(): boolean {
    return !savingTheme && draft !== null && JSON.stringify(draft) !== JSON.stringify(initialDraft);
  }
  export function focusThemeDraft(): void {
    themeNameInput?.focus({ preventScroll: true });
    themeNameInput?.scrollIntoView({ block: 'nearest' });
  }
  const cancelEditing = () => {
    preview?.cancel(); preview = null;
    draft = initialDraft = paintedDraft = null;
  };
  const requestClose = () => {
    if (busy) return;
    if (hasUnsavedTheme()) {
      message = 'Save or cancel your theme changes before closing.';
      failed = false;
      focusThemeDraft();
      return;
    }
    dispatch('close');
  };
  const discardColors = async () => {
    cancelEditing();
    await tick();
    editColorsButton?.focus();
  };
  const editColors = () => {
    if (busy) return;
    cancelEditing();
    draft = createThemeDraft($theme, `custom-${crypto.randomUUID()}`);
    initialDraft = structuredClone(draft);
    paintedDraft = structuredClone(draft);
    preview = beginThemePreview(); preview.apply(paintedDraft);
    resetMessage();
    void tick().then(() => {
      if (!draft || busy) return;
      focusThemeDraft();
      themeNameInput?.select();
    });
  };
  const changeColor = (key: ThemeColor, value: string) => {
    if (!draft || !paintedDraft || busy) return;
    draft = { ...draft, colors: { ...draft.colors, [key]: value } };
    paintedDraft = withPreviewColor(paintedDraft, key, value);
    preview?.apply(paintedDraft);
  };
  const resetColors = () => {
    if (!initialDraft || busy) return;
    draft = { ...structuredClone(initialDraft), name: draft?.name ?? initialDraft.name };
    paintedDraft = structuredClone(initialDraft);
    preview?.apply(paintedDraft);
  };
  const focusableControls = () => [...dialog.querySelectorAll<HTMLElement>(
    'button:not(:disabled),select:not(:disabled),input:not(:disabled)',
  )].filter(control => control.getClientRects().length > 0);
  const run = async (operation: () => Promise<unknown>) => {
    if (busy) return;
    const previousFocus = document.activeElement;
    // The focused control may be disabled for this operation. Move focus
    // before that update so the WebView cannot fall back to the workspace.
    dialog?.focus({ preventScroll: true });
    busy = true; resetMessage();
    try { await operation(); }
    catch (error) { failed = true; message = errorMessage(error, 'Could not update appearance.'); }
    finally {
      busy = false;
      await tick();
      if (dialog?.isConnected && (document.activeElement === dialog || document.activeElement === document.body)) {
        const controls = focusableControls();
        (controls.find(control => control === previousFocus) ?? controls[0])?.focus({ preventScroll: true });
      }
    }
  };
  const saveColors = () => {
    const definition = validDraft, editor = preview;
    if (!definition || !editor) return;
    void run(async () => {
      savingTheme = true;
      try {
        await editor.save(definition);
        preview = null; draft = initialDraft = paintedDraft = null;
        message = 'Theme saved.';
      } finally {
        savingTheme = false;
      }
    });
  };
  const chooseTheme = (event: Event) => {
    const next = parseTheme((event.currentTarget as HTMLSelectElement).value);
    if (next) void run(() => setTheme(next));
  };
  const importTheme = () => run(() => acceptSavePreparation(async () => {
    const selected = await chooseImportFile('theme');
    if (!selected) return;
    let imported: Awaited<ReturnType<typeof importThemeFile>>;
    try {
      imported = await importThemeFile(selected, name => confirm(`Replace the existing theme “${name}”?`));
    } catch (error) {
      await forgetImportFile('theme', selected);
      throw error;
    }
    if (imported) message = 'Theme imported.';
  }));
  const exportCurrent = () => run(() => acceptSavePreparation(async () => {
    const definition = exportTheme($theme, `${themeBase($theme)}-copy-${crypto.randomUUID().slice(0, 8)}`);
    const selected = await chooseSaveDestination('theme', `trivium-theme-${definition.id}.json`);
    if (!selected) return;
    if (destroyed) {
      await forgetSaveDestination('theme', selected);
      return;
    }
    try {
      await exportDefinitionFile('theme', selected, JSON.stringify(definition, null, 2));
      message = 'Theme JSON exported.';
    } catch (error) {
      await forgetSaveDestination('theme', selected);
      throw error;
    }
  }));
  const chooseWallpaper = () => run(() => acceptSavePreparation(async () => {
    const selected = await chooseImportFile('wallpaper');
    if (!selected) return;
    try {
      await importWallpaper(selected);
    } catch (error) {
      await forgetImportFile('wallpaper', selected);
      throw error;
    }
  }));
  const changeWallpaper = (patch: Partial<WallpaperSettings>) => {
    const revision = resetMessage();
    void setWallpaperSettings({ ...$wallpaper.settings, ...patch }).catch(error => {
      if (revision !== messageRevision) return;
      failed = true; message = errorMessage(error, 'Could not save background settings.');
    });
  };
  const keydown = (event: KeyboardEvent) => {
    event.stopPropagation();
    if (composition.blocksShortcut(event)) return;
    if (event.key === 'Escape') { event.preventDefault(); requestClose(); }
    if (!isTabKey(event)) return;
    if (busy) { event.preventDefault(); return; }
    const controls = focusableControls();
    if (!controls.length) { event.preventDefault(); dialog.focus(); return; }
    const first = controls[0], last = controls.at(-1);
    const active = document.activeElement;
    if (event.shiftKey && (active === first || active === dialog)) { event.preventDefault(); last?.focus(); }
    else if (!event.shiftKey && (active === last || active === dialog)) { event.preventDefault(); first?.focus(); }
  };
  onMount(() => { dialog?.querySelector<HTMLElement>('button')?.focus(); });
  onDestroy(() => {
    destroyed = true;
    cancelEditing();
  });
</script>

<div class="dialog-backdrop appearance-backdrop" role="presentation">
  <!-- This modal owns the keyboard focus loop and prevents table shortcuts. -->
  <div bind:this={dialog} class="dialog-surface appearance-dialog" role="dialog" aria-modal="true" aria-busy={busy} aria-labelledby="appearance-title" tabindex="-1" on:keydown={keydown} on:compositionstart={composition.start} on:compositionend={composition.end}>
    <PanelHeader divided id="appearance-title" title="Appearance" closeLabel="Close appearance" closeTitle="Close"
      disabled={busy} on:click={requestClose} />
    <div class="appearance-content">
      <section class="settings-section" aria-labelledby="appearance-theme-title">
        <h3 id="appearance-theme-title">Theme</h3>
        <select aria-label="Appearance theme" value={$theme} disabled={busy || Boolean(draft)} on:change={chooseTheme}>
          {#each $themeOptions as option}<option value={option.value}>{option.label}</option>{/each}
        </select>
        <div class="actions dialog-actions">
          <button class="ghost" bind:this={editColorsButton} disabled={busy || Boolean(draft)} on:click={editColors}>Edit colors</button>
          <button class="ghost" disabled={busy || Boolean(draft)} on:click={importTheme}>Import JSON…</button>
          <button class="ghost" disabled={busy || Boolean(draft)} on:click={exportCurrent}>Export theme…</button>
        </div>
        {#if draft && paintedDraft}
          <div class="theme-editor" aria-label="Theme color editor" aria-busy={busy}>
            <label class="theme-name">Name<input bind:this={themeNameInput} aria-label="Theme name" bind:value={draft.name} aria-invalid={!draft.name.trim()} disabled={busy} maxlength="64" autocomplete="off" /></label>
            <fieldset disabled={busy}>
              <legend class="visually-hidden">Theme colors</legend>
              {#each THEME_FIELDS as field}
                <ThemeColorField name={field.key} label={field.label} value={draft.colors[field.key] ?? ''}
                  fallback={paintedDraft.colors[field.key] ?? '#000000'} on:change={event => changeColor(field.key, event.detail)} />
              {/each}
            </fieldset>
            {#if contrastWarning}<p class="contrast-warning" role="status">{contrastWarning}</p>{/if}
            <div class="editor-actions dialog-actions">
              <button class="ghost reset-colors" disabled={busy} title="Restore the colors from when editing started" on:click={resetColors}>Reset colors</button>
              <button class="ghost" disabled={busy} on:click={discardColors}>Cancel editing</button>
              <button class="primary" disabled={busy || !validDraft} on:click={saveColors}>Save theme</button>
            </div>
          </div>
        {/if}
      </section>
      <section class="settings-section" aria-labelledby="appearance-background-title">
        <div class="settings-heading"><h3 id="appearance-background-title">Table wallpaper</h3><span>PNG / JPEG / WebP</span></div>
        <div class="actions dialog-actions"><button class="ghost" disabled={busy} on:click={chooseWallpaper}>Choose image…</button>
          <button class="ghost" disabled={busy || !canRemoveWallpaper} on:click={() => run(clearWallpaper)}>Remove</button></div>
        <label class="check"><input type="checkbox" disabled={busy || !$wallpaper.image} checked={$wallpaper.settings.enabled} on:change={event => changeWallpaper({ enabled: event.currentTarget.checked })} />Enable background</label>
        <div class="setting"><label for="wallpaper-strength">Strength</label><output for="wallpaper-strength">{$wallpaper.settings.strength}%</output></div>
        <input id="wallpaper-strength" type="range" min="0" max="100" step="1" disabled={busy || !$wallpaper.image} value={$wallpaper.settings.strength} on:input={event => changeWallpaper({ strength: Number(event.currentTarget.value) })} />
      </section>
      {#if message}<p class:error={failed} class="status" role="status">{message}</p>{/if}
      {#if $themeSelectionWarning}<p class="status error" role="status">{$themeSelectionWarning}</p>{/if}
      {#if $themeCatalogWarning}<p class="status error" role="status">{$themeCatalogWarning}</p>{/if}
      {#if $wallpaperWarning}<p class="status error" role="status">{$wallpaperWarning}</p>{/if}
    </div>
  </div>
</div>

<style>
  .appearance-backdrop { z-index: 200; }
  .appearance-dialog { width: min(460px, 94vw); max-height: min(720px, 92vh); display: flex; flex-direction: column; }
  .appearance-content { overflow-y: auto; min-height: 0; padding: 0 14px 12px; scroll-padding-block: 8px; }
  .settings-section { display: grid; gap: 8px; padding: 13px 0; }
  .settings-section + .settings-section { border-top: 1px solid var(--border); }
  h3 { margin: 0; font-size: 12px; font-weight: 600; }
  .settings-heading { display: flex; align-items: baseline; flex-wrap: wrap; gap: 8px; }
  .settings-heading span { color: var(--muted); font-size: 10px; }
  select { border: 1px solid var(--border); border-radius: 4px; background: var(--surface-weak); color: var(--fg); padding: 5px 8px; font-size: 12px; }
  select { min-width: 100px; }
  .actions { display: flex; flex-wrap: wrap; gap: 6px; }
  .actions button { flex: 1 1 0; min-width: max-content; }
  .theme-editor { display: grid; gap: 8px; padding-top: 8px; border-top: 1px solid var(--border); }
  .theme-name { display: grid; grid-template-columns: 42px minmax(0, 1fr); align-items: center; gap: 7px; font-size: 11px; }
  .theme-name input { width: 100%; min-width: 0; height: 28px; padding: 4px 7px; font: inherit; color: var(--fg); background: var(--surface); border: 1px solid var(--border); border-radius: 4px; }
  .theme-name input[aria-invalid=true] { border-color: var(--danger); }
  .theme-name input:focus-visible { outline: var(--focus-ring); outline-offset: 1px; }
  fieldset { display: grid; gap: 3px; min-width: 0; margin: 0; padding: 0; border: 0; }
  .editor-actions { display: flex; flex-wrap: wrap; align-items: center; gap: 5px; }
  .editor-actions .reset-colors { margin-inline-end: auto; }
  .contrast-warning { color: var(--warning); }
  .visually-hidden { position: absolute; width: 1px; height: 1px; overflow: hidden; clip: rect(0,0,0,0); white-space: nowrap; }
  .setting { display: flex; align-items: center; justify-content: space-between; font-size: 12px; }
  .check { display: flex; align-items: center; gap: 7px; font-size: 12px; }
  p { margin: 0; font-size: 11px; color: var(--muted); }
  input[type=range] { width: 100%; accent-color: var(--accent); }
  .status { margin-top: 5px; overflow-wrap: anywhere; }
  .error { color: var(--danger); }
  button:disabled, select:disabled, input:disabled { opacity: .5; cursor: default; }
  button:focus-visible, select:focus-visible, input:focus-visible { outline: var(--focus-ring); outline-offset: 2px; }
</style>
