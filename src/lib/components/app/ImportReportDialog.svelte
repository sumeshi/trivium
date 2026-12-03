<script lang="ts">
  import { chooseSaveDestination } from '../../saveDestination';
  import { createEventDispatcher, onDestroy, onMount } from 'svelte';
  import { isTabKey } from '../../keyboard';
  import { acceptSavePreparation } from '../../saveDrain';
  import { errorMessage } from '../../errors';
  import { createOwnedRequests } from '../../workspaceRequests';
  import { showToast } from '../../utils/toast';
  import type { Backend } from '../../backend';
  import type { SkippedRecordsPage } from '../../generated/engine';
  import type { ImportReport } from '../../types';

  export let report: ImportReport;
  export let fileName: string;
  export let format: string | null | undefined;
  export let backend: Backend | undefined = undefined;
  export let projectId: string | undefined = undefined;
  const dispatch = createEventDispatcher<{ close: void }>();
  const reads = createOwnedRequests();
  let closeButton: HTMLButtonElement;
  let reportBody: HTMLDivElement;
  let reportFooter: HTMLElement | undefined;
  let previousFocus: HTMLElement | null = null;
  let showSkipped = false;
  let previewPage: SkippedRecordsPage | null = null;
  let previewPageIndex = 0;
  let cursors: { cursor?: number; skippedBefore: number }[] = [{ skippedBefore: 0 }];
  let previewLoading = false;
  let previewError = '';
  let previewMismatch = '';
  let exportStage: 'destination' | 'running' | null = null;
  $: exporting = exportStage !== null;
  let error = '';
  let notice = '';
  let destroyed = false;

  export function isChoosingExportDestination(): boolean {
    return exportStage === 'destination';
  }

  onMount(() => {
    previousFocus = document.activeElement instanceof HTMLElement ? document.activeElement : null;
    closeButton.focus();
  });
  onDestroy(() => {
    destroyed = true;
    reads.dispose();
    if (previousFocus?.isConnected) previousFocus.focus({ preventScroll: true });
  });
  const closeOutside = (event: MouseEvent) => {
    if (event.target === event.currentTarget) dispatch('close');
  };
  const keyboard = (event: KeyboardEvent) => {
    event.stopPropagation();
    if (event.key === 'Escape') { event.preventDefault(); dispatch('close'); }
    else if (isTabKey(event)) {
      event.preventDefault();
      const buttons = Array.from(reportFooter?.querySelectorAll<HTMLButtonElement>('button:not(:disabled)') ?? []);
      const stops = [closeButton, reportBody, ...buttons];
      const current = stops.findIndex(node => node === document.activeElement);
      const next = current < 0 ? (event.shiftKey ? stops.length - 1 : 0)
        : (current + (event.shiftKey ? stops.length - 1 : 1)) % stops.length;
      stops[next]?.focus();
    }
  };
  const delimiterName = (value: string) => value === '\t' ? 'Tab' : value === ',' ? 'Comma (,)' : JSON.stringify(value);
  const loadSkipped = async (pageIndex: number) => {
    if (!backend || !projectId || previewLoading) return;
    const service = backend, owner = projectId;
    const isCurrent = () => !destroyed && projectId === owner && backend === service;
    const { cursor, skippedBefore } = cursors[pageIndex];
    previewLoading = true;
    previewError = '';
    try {
      const next = await reads.run('skipped-preview', service,
        requestId => service.previewSkippedRecords({ projectId: owner, cursor, requestId }));
      if (!isCurrent()) return;
      previewPage = next;
      previewPageIndex = pageIndex;
      const skippedThroughPage = skippedBefore + next.records.length;
      cursors = cursors.slice(0, pageIndex + 1);
      const { nextCursor } = next;
      const hasNext = nextCursor !== null;
      if (hasNext) cursors.push({ cursor: nextCursor, skippedBefore: skippedThroughPage });
      previewMismatch = '';
      if (report.fullDiagnostics === true) {
        if (!hasNext && skippedThroughPage < report.skippedRecords) {
          previewMismatch = `Only ${skippedThroughPage.toLocaleString()} of ${report.skippedRecords.toLocaleString()} skipped records are available.`;
        } else if (skippedThroughPage > report.skippedRecords || (hasNext && skippedThroughPage === report.skippedRecords)) {
          previewMismatch = 'The skipped record count differs from the import report.';
        }
      }
      if (showSkipped && reportBody) reportBody.scrollTop = 0;
    } catch (failure) {
      if (isCurrent()) previewError = errorMessage(failure, 'Failed to preview skipped records.');
    } finally {
      if (isCurrent()) previewLoading = false;
    }
  };
  const togglePreview = async () => {
    showSkipped = !showSkipped;
    if (reportBody) reportBody.scrollTop = 0;
    if (showSkipped && !previewPage) await loadSkipped(0);
  };
  const changePage = (pageIndex: number) => {
    reportBody?.focus({ preventScroll: true });
    void loadSkipped(pageIndex);
  };
  const exportReport = async () => {
    if (!backend || !projectId || exportStage !== null || report.fullDiagnostics !== true) return;
    const service = backend, owner = projectId, sourceName = fileName;
    const isCurrent = () => !destroyed && projectId === owner && backend === service;
    const stem = (sourceName.split(/[/\\]/).at(-1) ?? 'data').replace(/\.[^.]*$/, '') || 'data';
    exportStage = 'destination'; error = ''; notice = '';
    try {
      await acceptSavePreparation(async () => {
        const destination = await chooseSaveDestination('importReport', `trivium-import-report-${stem}.jsonl`, owner);
        if (!destination || !isCurrent()) return;
        // Native Save confirms replacing an existing destination.
        exportStage = 'running';
        await service.exportImportReport({ projectId: owner, destination, allowOverwrite: true });
        if (isCurrent()) notice = 'Report exported.';
        else showToast(`Exported import report for ${sourceName}.`);
      });
    } catch (failure) {
      const message = errorMessage(failure, 'Failed to export import report.');
      if (isCurrent()) error = message;
      else if (!isChoosingExportDestination()) showToast(message, 'error');
    } finally {
      exportStage = null;
    }
  };
  $: positionLabel = format === 'json' ? 'Element' : 'Line';
</script>

<div class="import-report-backdrop" role="presentation" on:click={closeOutside}>
  <!-- The modal owns its keyboard focus and lets the report scroll with arrow keys. -->
  <div class="import-report-dialog" role="dialog" aria-modal="true" aria-labelledby="import-report-title"
    tabindex="-1" on:keydown={keyboard}>
    <header>
      <h3 id="import-report-title">{showSkipped ? 'Skipped records' : 'Import report'}</h3>
      <button type="button" class="dialog-close" bind:this={closeButton} aria-label="Close import report" title="Close import report"
        on:click={() => dispatch('close')}>
        <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" aria-hidden="true"><path d="m6 6 12 12M18 6 6 18" /></svg>
      </button>
    </header>
    <!-- A keyboard-focusable scroll region is the modal's second tab stop. -->
    <!-- svelte-ignore a11y-no-noninteractive-tabindex -->
    <div id="import-report-body" class="report-body" role="region" bind:this={reportBody} tabindex="0"
      aria-label={showSkipped ? 'Skipped record details' : 'Import report details'}>
      <p class="report-file">{fileName}</p>
      {#if showSkipped}
        {#if report.fullDiagnostics !== true && report.issueCount > report.issues.length}
          <p class="report-hint">Only retained issue details are available.</p>
        {/if}
        {#if previewLoading}<p class="report-hint" role="status">Loading skipped records…</p>{/if}
        {#if previewError}<p class="report-error" role="alert">{previewError}</p>{/if}
        {#if previewMismatch}<p class="report-warning" role="status">{previewMismatch}</p>{/if}
        {#if previewPage?.records.length}
          <ul class="skipped-records">
            {#each previewPage.records as record}
              <li>
                <div class="skipped-heading">
                  {#if record.sourceRecord !== null}<strong>{positionLabel} {record.sourceRecord.toLocaleString()}</strong>{/if}
                  <span>{record.reason}</span>
                </div>
                {#if record.preview?.text}
                  <pre>{record.preview.text}</pre>
                  {#if record.preview.truncated}<span class="report-hint">Preview truncated.</span>{/if}
                {:else}
                  <span class="report-hint">No readable text was retained.</span>
                {/if}
              </li>
            {/each}
          </ul>
        {:else if !previewLoading && !previewError && !previewMismatch}
          <p class="report-hint">No skipped record details are available.</p>
        {/if}
      {:else}
        <dl>
          <dt>Encoding</dt><dd>{report.encoding}{report.bom ? ' (BOM)' : ''}</dd>
          {#if report.delimiter !== undefined && report.delimiter !== null}<dt>CSV delimiter</dt><dd>{delimiterName(report.delimiter)}</dd>{/if}
          {#if report.hasHeaders !== null}<dt>CSV header</dt><dd>{report.hasHeaders ? 'First row' : 'Generated column names'}</dd>{/if}
          {#if report.recover !== undefined && report.recover !== null}<dt>Mode</dt><dd>{report.recover ? 'Recovery' : 'Strict'}</dd>{/if}
          {#if report.restoreAnnotations !== undefined && report.restoreAnnotations !== null}<dt>Restore annotations</dt><dd>{report.restoreAnnotations ? 'On' : 'Off'}</dd>{/if}
          <dt>Imported rows</dt><dd>{report.importedRecords.toLocaleString()}</dd>
          <dt>Skipped records</dt><dd>{report.skippedRecords.toLocaleString()}</dd>
          <dt>Repaired records</dt><dd>{report.repairedRecords.toLocaleString()}</dd>
          {#if report.generatedColumns}<dt>Generated column names</dt><dd>{report.generatedColumns.toLocaleString()}</dd>{/if}
        </dl>
        {#if report.unreadableTail}
          <p class="report-warning" role="status">An unreadable remainder was not imported. Its record count is unknown.</p>
        {/if}
        {#if report.issues.length}
          <table aria-label="Import issues">
            <thead><tr><th>{positionLabel}</th><th>Action</th><th>Reason</th></tr></thead>
            <tbody>
              {#each report.issues as issue}
                <tr><td>{issue.sourceRecord?.toLocaleString() ?? '—'}</td>
                  <td>{issue.action === 'unreadableTail' ? 'Unreadable remainder' : issue.action === 'skipped' ? 'Skipped' : 'Repaired'}</td>
                  <td>{issue.reason}</td></tr>
              {/each}
            </tbody>
          </table>
          {#if report.issueCount > report.issues.length}
            <p class="report-hint">Showing {report.issues.length.toLocaleString()} of {report.issueCount.toLocaleString()} issues.</p>
            {#if report.fullDiagnostics !== true}<p class="report-hint">Only these retained issue details are available for this import.</p>{/if}
          {/if}
        {/if}
      {/if}
    </div>
    {#if backend && projectId}
      <footer bind:this={reportFooter}>
        <div>
          {#if error}<p class="report-error" role="alert">{error}</p>{/if}
          {#if notice}<p class="report-hint" role="status">{notice}</p>{/if}
        </div>
        <div class="report-actions">
          {#if showSkipped && (previewPageIndex > 0 || previewPage?.nextCursor != null)}
            <button type="button" disabled={previewLoading || previewPageIndex === 0}
              on:click={() => changePage(previewPageIndex - 1)}>Previous</button>
            <button type="button" disabled={previewLoading || previewPage?.nextCursor == null}
              on:click={() => changePage(previewPageIndex + 1)}>Next</button>
          {/if}
          {#if showSkipped && !previewPage && previewError}
            <button type="button" on:click={() => changePage(0)}>Retry</button>
          {/if}
          {#if report.skippedRecords > 0}
            <button type="button" aria-controls="import-report-body"
              on:click={togglePreview}>{showSkipped ? 'Report details' : 'Preview skipped'}</button>
          {/if}
          <button type="button" disabled={exporting || report.fullDiagnostics !== true}
            title={report.fullDiagnostics === true ? undefined : 'This import has no complete diagnostic journal to export.'}
            on:click={exportReport}>{exporting ? 'Exporting…' : 'Export JSONL'}</button>
        </div>
      </footer>
    {/if}
  </div>
</div>

<style>
  .import-report-backdrop { position: fixed; inset: 0; z-index: 220; display: grid; place-items: center; background: color-mix(in srgb, var(--bg) 65%, transparent); }
  .import-report-dialog { display: grid; grid-template-rows: auto minmax(0, 1fr) auto; width: min(680px, calc(100vw - 32px)); max-height: calc(100vh - 48px); border: 1px solid var(--border-strong); border-radius: 6px; background: var(--surface); color: var(--fg); }
  header { display: flex; align-items: center; justify-content: space-between; padding: 9px 12px; border-bottom: 1px solid var(--border); }
  h3 { margin: 0; font-size: 13px; }
  .dialog-close { display: grid; place-items: center; width: 26px; height: 26px; padding: 0; border: 1px solid var(--border); border-radius: 4px; background: var(--surface); color: var(--fg); }
  .dialog-close:focus-visible { outline: 2px solid var(--accent-border); outline-offset: 2px; }
  .report-body { overflow: auto; min-height: 0; padding: 12px; font-size: 11px; line-height: 1.5; }
  .report-file { margin: 0 0 10px; overflow-wrap: anywhere; font-weight: 600; }
  dl { display: grid; grid-template-columns: minmax(140px, auto) 1fr; gap: 3px 16px; margin: 0 0 12px; }
  dt { color: var(--muted); } dd { margin: 0; overflow-wrap: anywhere; }
  .report-warning { padding: 7px 9px; border: 1px solid var(--warning); border-radius: 4px; }
  table { width: 100%; border-collapse: collapse; text-align: left; table-layout: fixed; }
  th { color: var(--muted); font-weight: 500; }
  th, td { padding: 6px 7px; border-bottom: 1px solid var(--border); vertical-align: top; overflow-wrap: anywhere; }
  th:first-child { width: 60px; } th:nth-child(2) { width: 100px; }
  .report-hint { color: var(--muted); margin: 8px 0 0; }
  .skipped-records { list-style: none; margin: 0; padding: 0; }
  .skipped-records li { padding: 7px 0; border-bottom: 1px solid var(--border); }
  .skipped-heading { display: flex; flex-wrap: wrap; gap: 2px 10px; overflow-wrap: anywhere; }
  .skipped-heading span { color: var(--muted); }
  .skipped-records pre { margin: 4px 0 0; padding: 5px 7px; border: 1px solid var(--border); border-radius: 4px; white-space: pre-wrap; overflow-wrap: anywhere; user-select: text; }
  footer { display: flex; justify-content: space-between; align-items: center; gap: 10px; padding: 8px 12px; border-top: 1px solid var(--border); font-size: 11px; }
  footer p { margin: 0; }
  .report-error { color: var(--critical); }
  .report-actions { display: flex; flex-wrap: wrap; justify-content: flex-end; gap: 6px; }
  .report-actions button { border: 1px solid var(--border); border-radius: 4px; padding: 5px 9px; font-size: 11px; background: var(--surface); color: var(--fg); }
  .report-actions button:disabled { opacity: .5; }
</style>
