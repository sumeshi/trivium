<script lang="ts">
  import { onDestroy } from "svelte";
  import type { TimeAnalysis } from "../../types";
  import { DEFAULT_TIME_ANALYSIS_INPUTS } from "../../analysis/analysisInputs";
  import type { TimeAnalysisInputs } from "../../analysis/analysisInputs";
  import { analysisKey, createAnalysisRead } from "../../analysis/analysisRead";
  import PanelError from "./PanelError.svelte";
  import TimeColumnSelect from "./TimeColumnSelect.svelte";
  import TimeSpanList from "./TimeSpanList.svelte";
  import { useWorkspace } from "../../workspace/context";
  const workspace = useWorkspace();
  const { analysisQuery, appliedFilterKey, resultAnnotationVersion, backend, projectDetail } = workspace;

  export let resultReady: boolean;
  export let inputs: TimeAnalysisInputs = { ...DEFAULT_TIME_ANALYSIS_INPUTS };
  let loadedAnalysis: TimeAnalysis | null = null;
  $: analysis = resultReady ? loadedAnalysis : null;
  let error = "";
  let loading = false;
  let gapsOpen = true;
  let sessionsOpen = false;
  let burstsOpen = false;
  const analysisRead = createAnalysisRead(workspace, (busy, message) => {
    loading = busy; error = message;
  }, () => { loadedAnalysis = null; });

  onDestroy(analysisRead.dispose);

  $: timeColumns = $projectDetail?.columns ?? [];
  $: column = inputs.column ?? "";
  $: projectId = $projectDetail?.project.meta.id ?? "";

  const ready = (value: number | null): value is number =>
    typeof value === "number" && Number.isSafeInteger(value) && value >= 0;

  const validSettings = ({ gapSeconds, sessionMinutes, burstWindowSeconds, burstMin }: TimeAnalysisInputs) =>
    ready(gapSeconds) && ready(sessionMinutes) && ready(burstWindowSeconds) && ready(burstMin)
      ? { gapSeconds, sessionMinutes, burstWindowSeconds, burstMin } : null;

  $: {
    const settings = validSettings(inputs);
    const key = analysisKey($projectDetail, $appliedFilterKey, $analysisQuery, $resultAnnotationVersion, column, settings);
    analysisRead.update(projectId && column ? $backend : null, resultReady, key,
      !settings ? "Time analysis settings must be non-negative whole numbers." : (api, run) => run(
        requestId => api.timeAnalysis({ requestId, projectId, column, asDatetime: true, ...settings, ...$analysisQuery }),
        next => { loadedAnalysis = next; },
      ));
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
        <input type="number" min="0" step="1" bind:value={inputs.burstMin} />
      </label>
    </div>
    {#if resultReady && error}
      <PanelError message={error} retry={validSettings(inputs) ? analysisRead.retry : undefined} />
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
</style>
