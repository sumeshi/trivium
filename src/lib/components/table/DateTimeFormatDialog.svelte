<script lang="ts">
  import { closeModal, dismissOnBackdrop, syncModal } from '../../utils/dialogBackdrop';
  import { createEventDispatcher, onDestroy, onMount } from 'svelte';
  import { get } from 'svelte/store';
  import type { DateTimeFormatPreview, SaveDateTimeFormat } from '../../backend';
  import { isUnixFormat, unixModes } from '../../columns/dateTimeFormats';
  import { errorMessage } from '../../errors';
  import { useWorkspace } from '../../workspace/context';

  export let projectId: string;
  export let columnId: string;
  export let label: string;
  export let initialPattern: string | null;
  export let closing = false;
  export let saveDateTimeFormat: SaveDateTimeFormat;

  const syslogPrefix = 'syslog:';
  const tokenGroups = [
    { name: 'Date', sets: [
      [['yyyy', 'Four-digit year', '2026'], ['yy', 'Two-digit year (1970–2069)', '26']],
      [['M', 'Month (1–12)', '1'], ['MM', 'Month (01–12)', '01'],
        ['MMM', 'Short month name', 'Jan'], ['MMMM', 'Full month name', 'January']],
      [['d', 'Day (1–31)', '2'], ['dd', 'Day (01–31)', '02']],
      [['EEE', 'Short weekday', 'Fri'], ['EEEE', 'Full weekday', 'Friday']],
    ] },
    { name: 'Time', sets: [
      [['H', '24-hour clock (0–23)', '15'], ['HH', '24-hour clock (00–23)', '15']],
      [['h', '12-hour clock (1–12)', '3'], ['hh', '12-hour clock (01–12)', '03'], ['a', 'AM or PM', 'PM']],
      [['m', 'Minute (0–59)', '4'], ['mm', 'Minute (00–59)', '04']],
      [['s', 'Second (0–59)', '5'], ['ss', 'Second (00–59)', '05']],
      [['S', 'Fractional digit', '1'], ['SSS', 'Milliseconds', '123']],
      [['Z', 'UTC or offset', '+0900']],
    ] },
    { name: 'Literal', sets: [
      [[' ']], [['-'], ['/'], [':'], ['.'], [',']], [['T'], ['['], [']'], ["'"]],
    ] },
  ];
  type TokenHint = { meaning: string; example: string };
  let hovered: TokenHint | undefined;
  let focused: TokenHint | undefined;
  $: hint = hovered ?? focused;

  const { backend, createReadScope } = useWorkspace();
  const reads = createReadScope();
  const dispatch = createEventDispatcher<{ close: void }>();
  let dialog: HTMLDialogElement;
  let modeSelect: HTMLSelectElement | null = null;
  let patternInput: HTMLInputElement | null = null;
  const original = initialPattern;
  let startMonth = original?.startsWith(syslogPrefix) ? original.slice(syslogPrefix.length) : '';
  let mode = original === null ? 'auto' : startMonth ? 'syslog'
    : isUnixFormat(original) ? original : 'custom';
  let pattern = mode === 'custom' ? original ?? '' : '';
  let active = false;
  let previewing = false;
  let previewTimer: ReturnType<typeof setTimeout> | undefined;
  let previewRevision = 0;
  let autoSamples: DateTimeFormatPreview['samples'] | undefined;
  let samples: DateTimeFormatPreview['samples'] | undefined;
  let previewError = '';
  let saveError = '';
  let saving = false;

  function formatPattern(mode: string, custom: string, month: string) {
    if (mode === 'auto') return null;
    if (mode === 'custom') return custom;
    if (mode === 'syslog') return month ? syslogPrefix + month : '';
    return mode;
  }

  $: selectedPattern = formatPattern(mode, pattern, startMonth);
  $: if (active) queuePreview(selectedPattern);
  $: canApply = selectedPattern !== '' && !previewing && !previewError;

  export function hasUnsavedChanges(): boolean {
    return !saving && selectedPattern !== original;
  }

  export function focusDraft(): void {
    (patternInput ?? modeSelect)?.focus({ preventScroll: true });
  }

  function insertToken(token: string) {
    if (!patternInput || saving) return;
    patternInput.focus({ preventScroll: true });
    const { selectionStart, selectionEnd } = patternInput;
    if (selectionStart === null || selectionEnd === null) return;
    patternInput.setRangeText(token, selectionStart, selectionEnd, 'end');
    pattern = patternInput.value;
  }

  function queuePreview(value: string | null) {
    if (!autoSamples) {
      if (!previewing) void loadSamples();
      return;
    }
    const revision = ++previewRevision;
    clearTimeout(previewTimer);
    previewError = saveError = '';
    samples = autoSamples;
    previewing = !!value;
    if (value) previewTimer = setTimeout(() => void preview(value, revision), 180);
  }

  async function loadSamples() {
    previewing = true;
    previewError = '';
    try {
      const api = get(backend);
      if (!api) throw new Error('Could not preview timestamps.');
      const result = await reads.run('samples', api, requestId =>
        api.previewDateTimeFormat(projectId, columnId, null, requestId));
      if (!active) return;
      autoSamples = result.samples;
      queuePreview(selectedPattern);
    } catch (reason) {
      if (!active) return;
      previewError = errorMessage(reason, 'Could not preview timestamps.');
      previewing = false;
    }
  }

  const preview = async (value: string, revision: number) => {
    const isCurrent = () => active && revision === previewRevision;
    try {
      const api = get(backend);
      if (!api) throw new Error('Could not preview timestamps.');
      const values = autoSamples?.map(sample => sample.text);
      const result = await api.previewDateTimeFormat(projectId, columnId, value, undefined, values);
      if (isCurrent()) {
        samples = result.samples;
        previewError = result.error ?? '';
      }
    } catch (reason) {
      if (isCurrent()) previewError = errorMessage(reason, 'Could not preview timestamps.');
    } finally {
      if (isCurrent()) previewing = false;
    }
  };

  const closeDialog = () => {
    active = false;
    clearTimeout(previewTimer);
    reads.dispose();
    closeModal(dialog);
  };

  onMount(() => { active = true; });
  onDestroy(closeDialog);

  $: if (active && dialog) syncModal(dialog, closing);

  const dismiss = () => {
    closeDialog();
    dispatch('close');
  };
  const cancel = () => {
    if (!saving) dismiss();
  };
  const submit = async () => {
    const nextPattern = formatPattern(mode, pattern, startMonth);
    if (!active || saving || !canApply || nextPattern !== selectedPattern) return;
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
<dialog class="column-format-dialog datetime-format-dialog" bind:this={dialog} aria-labelledby="datetime-format-title"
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
        {#each unixModes as [id, name]}
          <option value={id}>{name}</option>
        {/each}
        <option value="syslog">Yearless syslog</option>
      </select>
    </label>
    {#if mode === 'syslog'}
      <label class="syslog-start">
        Start of 12-month period
        <input type="month" bind:value={startMonth} bind:this={patternInput} readonly={saving}
          required autocomplete="off" placeholder="YYYY-MM" />
      </label>
    {:else if mode === 'custom'}
      <div class="builder">
        <div class="format-heading">
          <label for="datetime-format-input">Date/time format</label>
          {#if hint}
            <span aria-hidden="true">{hint.meaning} <code>{hint.example}</code></span>
          {/if}
        </div>
        <div class="draft">
          <input id="datetime-format-input" type="text" bind:value={pattern} bind:this={patternInput} readonly={saving}
            required autocomplete="off" spellcheck="false" placeholder="dd/MM/yyyy HH:mm:ss" />
          <button type="button" class="ghost compact-action" disabled={saving || !pattern}
            on:click={() => { pattern = ''; focusDraft(); }}>Clear</button>
        </div>
        {#each tokenGroups as group}
          <div class="tokens" role="group" aria-label={group.name}>
            <span>{group.name}</span>
            <div>
              {#each group.sets as set}
                <div class="token-set">
                  {#each set as [token, meaning, example]}
                    {@const tip = meaning ? { meaning, example } : undefined}
                    <button type="button" class="ghost compact-action" disabled={saving}
                      aria-label={meaning ? token + ', ' + meaning + ', for example ' + example : undefined}
                      on:mouseenter={() => hovered = tip} on:mouseleave={() => hovered = undefined}
                      on:focus={() => focused = tip} on:blur={() => focused = undefined}
                      on:mousedown|preventDefault on:click={() => insertToken(token)}>
                      {token === ' ' ? 'Space' : token}
                    </button>
                  {/each}
                </div>
              {/each}
            </div>
          </div>
        {/each}
      </div>
      <details>
        <summary>Format reference</summary>
        <dl>
          <dt><code>yyyy</code> / <code>yy</code></dt><dd>Four-digit year or two digits (70–99 for 1970–1999, 00–69 for 2000–2069).</dd>
          <dt><code>M d H m s</code></dt><dd>Month, day, hour (0–23), minute and second. Double a letter for exactly two digits.</dd>
          <dt><code>MMM MMMM</code></dt><dd>English month name (Dec or December).</dd>
          <dt><code>EEE EEEE</code></dt><dd>English weekday (Fri or Friday). Must match the date.</dd>
          <dt><code>h hh a</code></dt><dd>12-hour time with AM or PM. For 15:04, use <code>h:mm a</code> for <code>3:04 PM</code> or <code>hh:mm a</code> for <code>03:04 PM</code>.</dd>
          <dt><code>S</code> to <code>SSSSSSSSS</code></dt><dd>Fractional seconds with exactly that many digits.</dd>
          <dt><code>Z</code></dt><dd>Z, UTC, GMT, ±HH:mm or ±HHmm. Defaults to UTC.</dd>
          <dt><code>'text'</code></dt><dd>Literal text. Use <code>''</code> for a single quote.</dd>
        </dl>
        <p><code>M/d/yy h:mm a</code> matches <code>12/4/26 1:03 PM</code>.</p>
        <p><code>[dd/MMM/yyyy:HH:mm:ss Z]</code> matches <code>[04/Dec/2026:10:03:28 +0900]</code>.</p>
      </details>
    {/if}
    <section aria-labelledby="datetime-preview-title">
      <h3 id="datetime-preview-title">Preview</h3>
      {#if samples?.length}
        <table>
          <thead><tr><th scope="col">Source value</th><th scope="col">Parsed as UTC</th></tr></thead>
          <tbody>
            {#each samples as { text, iso }}
              <tr><td><code>{text}</code></td><td>
                {#if !canApply}<span>—</span>{:else if iso}<code>{iso}</code>{:else}<span>No match</span>{/if}
              </td></tr>
            {/each}
          </tbody>
        </table>
      {:else if samples}
        <p>No non-empty values were found in the sampled rows.</p>
      {/if}
      <p role="status" class:error={!!previewError}>
        {previewError || (previewing ? 'Checking sample values…' : 'Source values stay unchanged.')}
      </p>
    </section>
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
  .syslog-start { grid-template-columns: auto 1fr; align-items: center; }
  .builder { display: grid; gap: 6px; }
  .format-heading, .draft, .tokens > div { display: flex; gap: 6px; }
  .format-heading { justify-content: space-between; align-items: baseline; font-size: 12px; }
  .format-heading span { color: var(--muted); }
  .format-heading code { margin-left: 6px; color: var(--fg); }
  .draft button { height: auto; }
  .tokens { display: grid; grid-template-columns: 46px 1fr; align-items: center; font-size: 12px; color: var(--muted); }
  .tokens > div { flex-wrap: wrap; }
  .token-set { display: inline-flex; }
  .token-set button { height: 26px; min-width: 27px; padding: 0 7px; font: 12px var(--font-mono); }
  .token-set button:not(:first-child) { margin-left: -1px; border-top-left-radius: 0; border-bottom-left-radius: 0; }
  .token-set button:not(:last-child) { border-top-right-radius: 0; border-bottom-right-radius: 0; }
  .token-set button:is(:hover, :focus-visible) { z-index: 1; color: var(--accent); }
  input { padding: 5px 7px; border: 1px solid var(--border-strong); border-radius: 4px; background: var(--surface); color: var(--fg); font-family: var(--font-mono); }
  input:focus-visible { outline: var(--focus-ring); outline-offset: 1px; }
  summary { cursor: pointer; width: fit-content; }
  dl { display: grid; grid-template-columns: auto 1fr; gap: 4px 8px; margin: 6px 0; }
  dd { margin: 0; }
  p.error { color: var(--danger); }
</style>
