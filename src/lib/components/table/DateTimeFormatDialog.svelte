<script lang="ts">
  import { dismissOnBackdrop } from '../../utils/dialogBackdrop';
  import { createEventDispatcher, onDestroy, onMount } from 'svelte';
  import { get } from 'svelte/store';
  import type { DateTimeFormatPreview, SaveDateTimeFormat } from '../../backend';
  import { errorMessage } from '../../errors';
  import { useWorkspace } from '../../workspace/context';

  export let projectId: string;
  export let columnId: string;
  export let label: string;
  export let initialPattern: string | null;
  export let closing = false;
  export let saveDateTimeFormat: SaveDateTimeFormat;

  const { backend } = useWorkspace();
  const dispatch = createEventDispatcher<{ close: void }>();
  let dialog: HTMLDialogElement;
  let modeSelect: HTMLSelectElement | null = null;
  let patternInput: HTMLInputElement | null = null;
  const original = initialPattern;
  let mode = original === null ? 'auto' : 'custom';
  let pattern = original ?? '';
  let active = false;
  let previewing = false;
  let previewTimer: ReturnType<typeof setTimeout> | undefined;
  let previewRequestId: string | null = null;
  let previewRevision = 0;
  let samples: DateTimeFormatPreview['samples'] = [];
  let previewError = '';
  let saveError = '';
  let saving = false;

  $: selectedPattern = mode === 'auto' ? null : pattern;
  $: canApply = selectedPattern !== '' && !previewing && !previewError;
  $: if (active) queuePreview(selectedPattern);

  export function hasUnsavedChanges(): boolean {
    return !saving && selectedPattern !== original;
  }

  export function focusDraft(): void {
    (mode === 'custom' ? patternInput ?? modeSelect : modeSelect)?.focus({ preventScroll: true });
  }

  function cancelPendingPreview() {
    const requestId = previewRequestId;
    previewRequestId = null;
    const api = get(backend);
    if (requestId && api && typeof api.cancelRequest === 'function') {
      void api.cancelRequest(requestId).catch(() => {});
    }
  }

  function queuePreview(value: string | null) {
    const revision = ++previewRevision;
    clearTimeout(previewTimer);
    cancelPendingPreview();
    samples = [];
    previewError = saveError = '';
    previewing = value !== '';
    if (previewing) previewTimer = setTimeout(() => void preview(value, revision), 180);
  }

  const preview = async (value: string | null, revision: number) => {
    const isCurrent = () => active && revision === previewRevision;
    const requestId = crypto.randomUUID();
    previewRequestId = requestId;
    try {
      const api = get(backend);
      if (!api) throw new Error('Could not preview timestamps.');
      const result = await api.previewDateTimeFormat(projectId, columnId, value, requestId);
      if (isCurrent()) samples = result.samples;
    } catch (reason) {
      if (isCurrent()) previewError = errorMessage(reason, 'Could not preview timestamps.');
    } finally {
      if (previewRequestId === requestId) previewRequestId = null;
      if (isCurrent()) previewing = false;
    }
  };

  const closeDialog = () => {
    active = false;
    clearTimeout(previewTimer);
    cancelPendingPreview();
    if (dialog?.open) dialog.close();
  };

  onMount(() => { active = true; });
  onDestroy(closeDialog);

  // Yield the native modal to the close prompt but retain the draft for Keep open.
  $: if (active && dialog) {
    if (closing && dialog.open) dialog.close();
    if (!closing && !dialog.open) dialog.showModal();
  }

  const dismiss = () => {
    closeDialog();
    dispatch('close');
  };
  const cancel = () => {
    if (!saving) dismiss();
  };
  const submit = async () => {
    const nextPattern = mode === 'auto' ? null : pattern;
    if (!active || saving || nextPattern === '' || previewing || previewError) return;
    saving = true;
    saveError = '';
    try {
      await saveDateTimeFormat({ projectId, columnId, pattern: nextPattern, expected: original });
      if (active) dismiss();
    } catch (reason) {
      if (active) saveError = errorMessage(reason, 'Could not save the date/time format.');
    } finally {
      if (active) saving = false;
    }
  };
</script>

<!-- svelte-ignore a11y_no_noninteractive_element_interactions -->
<dialog class="datetime-format-dialog" bind:this={dialog} aria-labelledby="datetime-format-title"
  use:dismissOnBackdrop={cancel}
  on:cancel|preventDefault={cancel} on:keydown|stopPropagation>
  <form aria-busy={saving} on:submit|preventDefault={submit}>
    <header>
      <h2 id="datetime-format-title">Parse date/time</h2>
      <p class="column-name">{label}</p>
    </header>
    <label>
      Parsing mode
      <select bind:value={mode} bind:this={modeSelect} disabled={saving}>
        <option value="auto">Auto</option>
        <option value="custom">Custom format</option>
      </select>
    </label>
    {#if mode === 'custom'}
      <label>
        Date/time format
        <input type="text" bind:value={pattern} bind:this={patternInput} readonly={saving} required autocomplete="off"
          spellcheck="false" placeholder="dd/MM/yyyy HH:mm:ss" />
      </label>
      <details>
        <summary>Format reference</summary>
        <dl>
          <dt><code>yyyy</code></dt><dd>Four-digit year</dd>
          <dt><code>MM dd</code></dt><dd>Two-digit month and day</dd>
          <dt><code>HH mm ss</code></dt><dd>Hour (00–23), minute (00–59), and second (00–59)</dd>
          <dt><code>S</code> to <code>SSSSSSSSS</code></dt><dd>Fractional seconds with exactly that many digits</dd>
          <dt><code>Z</code></dt><dd><code>Z</code>, <code>±HH:mm</code>, or <code>±HHmm</code>. Without a zone token, UTC is assumed.</dd>
          <dt><code>'text'</code></dt><dd>Literal text. Use <code>''</code> for a single quote.</dd>
        </dl>
        <p><code>dd/MM/yyyy HH:mm:ss</code> matches <code>04/12/2026 10:03:28</code>.</p>
      </details>
    {/if}
    <section aria-labelledby="datetime-preview-title">
      <h3 id="datetime-preview-title">Preview</h3>
      {#if previewing}
        <p role="status">Checking sample values…</p>
      {:else if previewError}
        <p class="error" role="status">{previewError}</p>
      {:else if samples.length}
        <table>
          <thead><tr><th scope="col">Source value</th><th scope="col">Parsed as UTC</th></tr></thead>
          <tbody>
            {#each samples as { text, iso }}
              <tr><td><code>{text}</code></td><td>{#if iso}<code>{iso}</code>{:else}<span>No match</span>{/if}</td></tr>
            {/each}
          </tbody>
        </table>
      {:else if selectedPattern === ''}
        <p>No format specified.</p>
      {:else}
        <p>No non-empty values were found in the sampled rows.</p>
      {/if}
    </section>
    <p>Source values stay unchanged.</p>
    {#if saveError}<p class="error" role="alert">{saveError}</p>{/if}
    <div class="dialog-actions">
      <button type="button" class="ghost" aria-disabled={saving} on:click={cancel}>Cancel</button>
      <button type="submit" class="primary" aria-disabled={saving || !canApply}>
        {saving ? 'Applying…' : 'Apply'}
      </button>
    </div>
  </form>
</dialog>

<style>
  dialog {
    width: min(520px, calc(100vw - 32px));
    max-height: calc(100vh - 32px);
    overflow-y: auto;
  }
  form, label, section { display: grid; gap: 6px; }
  form { gap: 12px; }
  h2, h3, p { margin: 0; }
  h2 { font-size: 1rem; }
  h3, p, label, details { font-size: 12px; }
  p, td span { color: var(--muted); }
  .column-name, td, .error { overflow-wrap: anywhere; }
  input, select { width: 100%; min-width: 0; }
  input { padding: 5px 7px; border: 1px solid var(--border-strong); border-radius: 4px; background: var(--surface); color: var(--fg); font-family: var(--font-mono); }
  input:focus-visible { outline: var(--focus-ring); outline-offset: 1px; }
  summary { cursor: pointer; width: fit-content; }
  dl { display: grid; grid-template-columns: auto 1fr; gap: 4px 8px; margin: 6px 0; }
  dd { margin: 0; }
  table { width: 100%; table-layout: fixed; border-collapse: collapse; font-size: 11px; }
  th, td { padding: 4px; border-bottom: 1px solid var(--border); text-align: left; vertical-align: top; }
  th { font-weight: 600; }
  td code { white-space: pre-wrap; }
  .error { color: var(--danger); }
  .dialog-actions { display: flex; justify-content: flex-end; gap: 6px; }
  button[aria-disabled="true"] { opacity: .5; cursor: default; }
</style>
