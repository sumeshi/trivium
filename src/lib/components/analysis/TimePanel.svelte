<script lang="ts">
  import { onDestroy } from "svelte";
  import type { AnalysisQuery, Backend } from "../../backend";
  import type { TimeAnalysis } from "../../types";
  import { DEFAULT_TIME_ANALYSIS_INPUTS } from "../../analysis/analysisInputs";
  import type { TimeAnalysisInputs } from "../../analysis/analysisInputs";
  import { createPanelRequest } from "../../panelRequest";
  import TimeColumnSelect from "./TimeColumnSelect.svelte";
  import TimeSpanList from "./TimeSpanList.svelte";
  import { useWorkspace } from "../../workspace/context";
  const { analysisQuery, requestAnnotationRefresh, resultAnnotationVersion, backend, columnLabels, projectDetail, createReadScope } = useWorkspace();
  const reads = createReadScope();

  export let resultReady: boolean;
  export let inputs: TimeAnalysisInputs = { ...DEFAULT_TIME_ANALYSIS_INPUTS };
  let loadedAnalysis: TimeAnalysis | null = null;
  $: analysis = resultReady ? loadedAnalysis : null;
  let error = "";
  let loading = false;
  let gapsOpen = true;
  let sessionsOpen = false;
  let burstsOpen = false;
  let lastAnalysisKey = "";
  let refreshRevision = 0;
  const retryAnalysis = () => { refreshRevision += 1; };
  const requests = createPanelRequest((busy, message) => {
    loading = busy; error = message;
  }, requestAnnotationRefresh);

  onDestroy(() => {
    reads.dispose();
    requests.dispose();
  });

  $: timeColumns = $projectDetail?.columns ?? [];
  $: column = inputs.column;
  $: projectId = $projectDetail?.project.meta.id ?? "";
  $: scope = { projectId, annotationRevision: $resultAnnotationVersion, datetimeFormats: $projectDetail?.project.meta.datetime_formats ?? {} };

  const ready = (value: number | null): value is number =>
    typeof value === "number" && Number.isSafeInteger(value) && value >= 0;

  const loadAnalysis = async (
    api: Backend,
    activeProjectId: string,
    activeInputs: TimeAnalysisInputs,
    spec: AnalysisQuery
  ) => {
    const { column, gapSeconds, sessionMinutes, burstWindowSeconds, burstMin } = activeInputs;
    if (column === null) return;
    reads.cancelAll();
    loadedAnalysis = null;
    if (!ready(gapSeconds) || !ready(sessionMinutes) || !ready(burstWindowSeconds) || !ready(burstMin)) {
      requests.invalidate();
      loading = false;
      error = "Time analysis settings must be non-negative whole numbers.";
      return;
    }
    await requests.run(
      () => reads.run("analysis", api, (requestId) => api.timeAnalysis({
        requestId,
        projectId: activeProjectId,
        column,
        asDatetime: true,
        gapSeconds,
        sessionMinutes,
        burstWindowSeconds,
        burstMin,
        ...spec,
      })),
      next => { loadedAnalysis = next; },
    );
  };

  $: analysisKey = JSON.stringify([scope, inputs, $analysisQuery, refreshRevision]);
  $: if (!$backend || !projectId || !column || (!resultReady && loading)) {
    reads.cancelAll();
    // Ignore any response that was already in flight.
    requests.invalidate();
    loadedAnalysis = null;
    error = "";
    loading = false;
    lastAnalysisKey = "";
  } else if (resultReady && analysisKey !== lastAnalysisKey) {
    lastAnalysisKey = analysisKey;
    void loadAnalysis($backend, projectId, inputs, $analysisQuery);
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
    {#if resultReady && error}
      <div class="panel-error" role="alert"><span>{error}</span><button type="button" class="ghost compact-action" on:click={retryAnalysis}>Retry</button></div>
    {:else if loading}
      <p class="condition-count" role="status">Analyzing time…</p>
    {:else if analysis}
      <p class="condition-count">Missing {analysis.missing.toLocaleString()}, Unparseable {analysis.invalid.toLocaleString()}</p>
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
      <p class="condition-count">No time column selected.</p>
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
  .time-section { border-top: 1px solid var(--border); padding-top: 8px; }
  summary { cursor: pointer; font-size: 11px; color: var(--fg); }
  summary span { color: var(--muted); margin-left: 5px; font-variant-numeric: tabular-nums; }
  .panel-error { display: flex; align-items: center; gap: 8px; margin: 0; font-size: 11px; color: var(--danger); }
  .panel-error span { min-width: 0; }
</style>
