<script lang="ts">
  import { errorMessage } from "../../errors";
  import { onDestroy } from "svelte";
  import { createLatestRequest } from "../../utils/latestRequest";
  import type { Backend } from "../../backend";
  import type { QueryFilters, TimeAnalysis } from "../../types";
  import { DEFAULT_TIME_ANALYSIS_INPUTS } from "../../analysis/analysisInputs";
  import type { TimeAnalysisInputs } from "../../analysis/analysisInputs";
  import { shouldRequestPanel } from "../../panelRequest";
  import TimeColumnSelect from "./TimeColumnSelect.svelte";
  import TimeSpanList from "./TimeSpanList.svelte";
  import { annotationVersions } from '../../table/state';
  import { useWorkspace } from "../../workspace/context";
  const { appliedFilters, backend, columnLabels, projectDetail, createReadScope } = useWorkspace();
  const reads = createReadScope();

  export let open = false;
  export let inputs: TimeAnalysisInputs = { ...DEFAULT_TIME_ANALYSIS_INPUTS };
  let analysis: TimeAnalysis | null = null;
  let error = "";
  let loading = false;
  let gapsOpen = true;
  let sessionsOpen = false;
  let burstsOpen = false;
  let lastAnalysisKey = "";
  const requests = createLatestRequest();

  onDestroy(() => {
    reads.dispose();
    requests.dispose();
  });

  $: timeColumns = $projectDetail?.columns ?? [];
  $: column = inputs.column;
  $: projectId = $projectDetail?.project.meta.id ?? "";
  $: annotationRevision = $annotationVersions[projectId] ?? 0;
  $: scope = { projectId, annotationRevision, datetimeFormats: $projectDetail?.project.meta.datetime_formats ?? {} };

  const ready = (value: number | null): value is number =>
    typeof value === "number" && Number.isSafeInteger(value) && value >= 0;

  const loadAnalysis = async (
    api: Backend,
    activeScope: { projectId: string; annotationRevision: number },
    activeInputs: TimeAnalysisInputs,
    spec: QueryFilters
  ) => {
    const { column, gapSeconds, sessionMinutes, burstWindowSeconds, burstMin } = activeInputs;
    if (column === null) return;
    reads.cancelAll();
    const ticket = requests.next();
    analysis = null;
    error = "";
    if (!ready(gapSeconds) || !ready(sessionMinutes) || !ready(burstWindowSeconds) || !ready(burstMin)) {
      loading = false;
      error = "Time analysis settings must be non-negative whole numbers.";
      return;
    }
    loading = true;
    try {
      const next = await reads.run("analysis", api, (requestId) => api.timeAnalysis({
        requestId,
        projectId: activeScope.projectId,
        column,
        asDatetime: true,
        gapSeconds,
        sessionMinutes,
        burstWindowSeconds,
        burstMin,
        ...spec,
        search: spec.search.trim() || undefined,
        searchColumns: [...spec.searchColumns],
      }));
      if (!requests.isCurrent(ticket)) {
        return;
      }
      analysis = next;
    } catch (err) {
      if (!requests.isCurrent(ticket)) {
        return;
      }
      error = errorMessage(err);
    } finally {
      if (requests.isCurrent(ticket)) loading = false;
    }
  };

  $: if (!open || !$backend || !projectId || !column) {
    reads.cancelAll();
    // Ignore any response that was already in flight.
    requests.invalidate();
    analysis = null;
    error = "";
    loading = false;
    lastAnalysisKey = "";
  }

  $: analysisKey = JSON.stringify([scope, inputs, $appliedFilters]);
  $: if ($backend && column !== null && shouldRequestPanel({ open, projectId, column }) && analysisKey !== lastAnalysisKey) {
    lastAnalysisKey = analysisKey;
    void loadAnalysis(
      $backend,
      scope,
      inputs,
      $appliedFilters
    );
  }
</script>

<div class="stats-panel time-panel">
  {#if timeColumns.length > 0}
    <TimeColumnSelect bind:column={inputs.column} source="time-analysis" label="Time column" on:submit />
    <div class="time-settings">
      <label class="condition-count">
        Gap seconds
        <input type="number" min="0" step="1" bind:value={inputs.gapSeconds} aria-label="Gap seconds" />
      </label>
      <label class="condition-count">
        Session minutes
        <input type="number" min="0" step="1" bind:value={inputs.sessionMinutes} aria-label="Session minutes" />
      </label>
      <label class="condition-count">
        Burst window
        <input type="number" min="0" step="1" bind:value={inputs.burstWindowSeconds} aria-label="Burst window seconds" />
      </label>
      <label class="condition-count">
        Burst over
        <input type="number" min="0" step="1" bind:value={inputs.burstMin} aria-label="Burst minimum count" />
      </label>
    </div>
    {#if error}
      <p class="panel-error" role="alert">{error}</p>
    {:else if loading}
      <p class="condition-count" role="status">Analyzing time…</p>
    {:else if analysis}
      <p class="condition-count">Missing {analysis.missing.toLocaleString()} · Unparseable {analysis.invalid.toLocaleString()}</p>
      <p class="time-help">Click an interval to filter. Hover for the original timestamps.</p>
      <details class="time-section" bind:open={gapsOpen}>
        <summary>Gaps <span>{analysis.gaps.length.toLocaleString()}</span></summary>
        {#if gapsOpen}<TimeSpanList column={analysis.column} spans={analysis.gaps} kind="gap" />{/if}
      </details>
      <details class="time-section" bind:open={sessionsOpen}>
        <summary>Sessions <span>{analysis.sessions.length.toLocaleString()}</span></summary>
        {#if sessionsOpen}<TimeSpanList column={analysis.column} spans={analysis.sessions} kind="session" />{/if}
      </details>
      <details class="time-section" bind:open={burstsOpen}>
        <summary>Bursts <span>{analysis.bursts.length.toLocaleString()}</span></summary>
        {#if burstsOpen}<TimeSpanList column={analysis.column} spans={analysis.bursts} kind="burst" />{/if}
      </details>
    {:else if !column}
      <p class="condition-count">Choose a column to analyze as datetime.</p>
    {/if}
  {:else}
    <p class="condition-count">This project has no columns.</p>
  {/if}
</div>

<style>
  .time-panel { gap: 10px; min-width: 0; }
  .time-settings { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 7px 10px; }
  .time-settings label { display: flex; flex-direction: column; gap: 3px; font-size: 10px; color: var(--muted); }
  .time-settings input { width: 100%; min-width: 0; }
  .time-help { margin: 0; color: var(--muted); font-size: 10px; }
  .time-section { border-top: 1px solid var(--border); padding-top: 8px; }
  summary { cursor: pointer; font-size: 11px; color: var(--fg); }
  summary span { color: var(--muted); margin-left: 5px; font-variant-numeric: tabular-nums; }
  .panel-error { margin: 0; font-size: 11px; color: var(--critical); }
</style>
