<script lang="ts">
  import { onDestroy } from "svelte";
  import type { AnalysisQuery, Backend } from "../../backend";
  import { MAX_HISTOGRAM_BUCKETS, MIN_HISTOGRAM_BUCKETS, MIN_RARE_MAX } from "../../generated/engine";
  import type { ColumnStats, Histogram } from "../../types";
  import { DEFAULT_COLUMN_STATS_INPUTS } from "../../analysis/analysisInputs";
  import type { ColumnStatsInputs } from "../../analysis/analysisInputs";
  import { createPanelRequest } from "../../panelRequest";
  import { shortTimelineLabel } from "../../analysis/timelineRange";
  import ValueCountList from "./ValueCountList.svelte";
  import { useWorkspace } from "../../workspace/context";
  const { analysisQuery, requestAnnotationRefresh, resultAnnotationVersion, backend, columnLabels, projectDetail, createReadScope } = useWorkspace();
  const reads = createReadScope();

  export let resultReady: boolean;

  export let column = DEFAULT_COLUMN_STATS_INPUTS.column;
  export let rareMax = DEFAULT_COLUMN_STATS_INPUTS.rareMax;
  export let bucketCount = DEFAULT_COLUMN_STATS_INPUTS.bucketCount;
  export let histogramMode: ColumnStatsInputs["histogramMode"] = DEFAULT_COLUMN_STATS_INPUTS.histogramMode;
  let modeColumn = "";
  let loadedStats: ColumnStats | null = null;
  let loadedHistogram: Histogram | null = null;
  $: stats = resultReady ? loadedStats : null;
  $: histogram = resultReady ? loadedHistogram : null;
  let error = "";
  let histogramError = "";
  let statsLoading = false;
  let histogramLoading = false;
  let lastStatsKey = "";
  let lastHistogramKey = "";
  let statsRevision = 0;
  let histogramRevision = 0;
  const retryStats = () => { statsRevision += 1; };
  const retryHistogram = () => { histogramRevision += 1; };
  const statsRequests = createPanelRequest((busy, message) => {
    statsLoading = busy; error = message;
  }, requestAnnotationRefresh);
  const histogramRequests = createPanelRequest((busy, message) => {
    histogramLoading = busy; histogramError = message;
  }, requestAnnotationRefresh);

  onDestroy(() => {
    reads.dispose();
    statsRequests.dispose();
    histogramRequests.dispose();
  });

  $: columns = $projectDetail?.columns ?? [];
  $: projectId = $projectDetail?.project.meta.id ?? "";
  $: scope = { projectId, annotationRevision: $resultAnnotationVersion, datetimeFormats: $projectDetail?.project.meta.datetime_formats ?? {} };
  $: kind = statsKey === lastStatsKey && loadedStats?.column === column && loadedStats.kind !== "null"
    ? loadedStats.kind
    : $projectDetail?.column_kinds?.[column] ?? "";
  $: numeric = histogramMode === "datetime" || kind === "int" || kind === "float" || kind === "datetime";
  $: {
    const nextModeColumn = `${projectId}:${column}`;
    if (modeColumn && nextModeColumn !== modeColumn) histogramMode = "auto";
    modeColumn = nextModeColumn;
  }
  $: if (projectId && !columns.includes(column)) {
    column = columns[0] ?? "";
  }
  const loadStats = async (
    api: Backend,
    activeProjectId: string,
    activeColumn: string,
    activeRareMax: number | null,
    spec: AnalysisQuery
  ) => {
    reads.cancel("stats");
    loadedStats = null;
    if (activeRareMax === null || !Number.isSafeInteger(activeRareMax) || activeRareMax < MIN_RARE_MAX) {
      statsRequests.invalidate();
      statsLoading = false;
      error = "Rare frequency must be a non-negative whole number.";
      return;
    }
    await statsRequests.run(
      () => reads.run("stats", api, (requestId) => api.columnStats({
        requestId,
        projectId: activeProjectId,
        column: activeColumn,
        rareMax: activeRareMax,
        ...spec,
      })),
      next => { loadedStats = next; },
    );
  };

  const loadHistogram = async (
    api: Backend,
    activeProjectId: string,
    activeColumn: string,
    activeBuckets: number | null,
    activeMode: "auto" | "datetime",
    spec: AnalysisQuery
  ) => {
    reads.cancel("histogram");
    loadedHistogram = null;
    if (activeBuckets === null || !Number.isInteger(activeBuckets) || activeBuckets < MIN_HISTOGRAM_BUCKETS || activeBuckets > MAX_HISTOGRAM_BUCKETS) {
      histogramRequests.invalidate();
      histogramLoading = false;
      histogramError = `Choose between ${MIN_HISTOGRAM_BUCKETS} and ${MAX_HISTOGRAM_BUCKETS} histogram buckets.`;
      return;
    }
    await histogramRequests.run(
      () => reads.run("histogram", api, (requestId) => api.histogram({
        requestId,
        projectId: activeProjectId,
        column: activeColumn,
        buckets: activeBuckets,
        asDatetime: activeMode === "datetime",
        ...spec,
      })),
      next => { loadedHistogram = next; },
    );
  };

  $: api = projectId && column ? $backend : null;
  $: statsKey = JSON.stringify([scope, column, rareMax, $analysisQuery, statsRevision]);
  $: histogramKey = JSON.stringify([scope, column, bucketCount, histogramMode, $analysisQuery, histogramRevision]);
  $: if (!api || (!resultReady && statsLoading)) {
    reads.cancel("stats");
    statsRequests.invalidate();
    loadedStats = null;
    error = "";
    statsLoading = false;
    lastStatsKey = "";
  } else if (resultReady && statsKey !== lastStatsKey) {
    lastStatsKey = statsKey;
    void loadStats(api, projectId, column, rareMax, $analysisQuery);
  }

  $: if (!api || (!resultReady && histogramLoading) || (resultReady && !numeric)) {
    reads.cancel("histogram");
    histogramRequests.invalidate();
    loadedHistogram = null;
    histogramError = "";
    histogramLoading = false;
    lastHistogramKey = "";
  } else if (resultReady && histogramKey !== lastHistogramKey) {
    lastHistogramKey = histogramKey;
    void loadHistogram(api, projectId, column, bucketCount, histogramMode, $analysisQuery);
  }
  $: histogramMaximum = Math.max(1, ...(histogram?.buckets ?? []).map(bucket => bucket.count));
  $: histogramTotal = (histogram?.buckets ?? []).reduce((sum, bucket) => sum + bucket.count, 0);
  $: missingNote = stats && histogram && histogram.missing > stats.missing
    ? "The histogram also counts empty and whitespace-only strings as missing."
    : "";
</script>

<div class="stats-panel">
  <div class="stats-controls">
    <label for="stats-column">Column</label>
    <select id="stats-column" bind:value={column} aria-label="Stats column">
      {#each columns as name}
        <option value={name}>{$columnLabels.get(name) ?? name}</option>
      {/each}
    </select>
    <label for="stats-histogram-mode">Histogram as</label>
    <select id="stats-histogram-mode" bind:value={histogramMode} aria-label="Histogram interpretation" title="Datetime analyzes original values without changing the column. Unparseable values are counted and skipped.">
      <option value="auto">Auto</option>
      <option value="datetime">Datetime</option>
    </select>
  </div>
  {#if resultReady && error}
    <div class="panel-error" role="alert"><span>{error}</span><button type="button" class="ghost compact-action" on:click={retryStats}>Retry</button></div>
  {:else if statsLoading}
    <p class="condition-count" role="status">Loading column stats…</p>
  {:else if stats}
    <section class="stat-section" aria-label="Most frequent values">
      <h3>Top values</h3>
      <ValueCountList column={stats.column} items={stats.top} on:submit />
    </section>
  {/if}
  <details class="rare-section">
      <summary>Rare values <span>Showing up to 20 values</span></summary>
      <label class="rare-control">
        Maximum frequency
        <input type="number" min={MIN_RARE_MAX} step="1" bind:value={rareMax} aria-label="Rare maximum frequency" />
      </label>
      {#if stats}<ValueCountList column={stats.column} items={stats.rare} on:submit />{/if}
  </details>
  {#if numeric}
    <section class="stat-section histogram-section" aria-label="Column histogram">
      <div class="histogram-heading">
        <h3>Histogram</h3>
        <label>Buckets <input type="number" min={MIN_HISTOGRAM_BUCKETS} max={MAX_HISTOGRAM_BUCKETS} step="1" bind:value={bucketCount} aria-label="Histogram buckets" /></label>
      </div>
      {#if resultReady && histogramError}
        <div class="panel-error" role="alert"><span>{histogramError}</span><button type="button" class="ghost compact-action" on:click={retryHistogram}>Retry</button></div>
      {:else if histogramLoading}
        <p class="condition-count" role="status">Loading histogram…</p>
      {:else if histogram && histogram.buckets.length > 0}
        <svg viewBox="0 0 400 115" class="column-histogram" role="img" aria-label={`Histogram: ${histogramTotal.toLocaleString()} values in ${histogram.buckets.length} buckets`}>
          {#each histogram.buckets as bucket, index (`${bucket.start}:${bucket.end}:${index}`)}
            <rect
              x={index * 400 / histogram.buckets.length}
              y={105 - bucket.count / histogramMaximum * 100}
              width={Math.max(0.5, 400 / histogram.buckets.length - 1)}
              height={bucket.count / histogramMaximum * 100}
            ><title>{bucket.start} – {bucket.end}: {bucket.count.toLocaleString()}</title></rect>
          {/each}
          <line x1="0" y1="105" x2="400" y2="105" />
        </svg>
        <div class="histogram-boundaries"><span title={histogram.buckets[0].start}>{shortTimelineLabel(histogram.buckets[0].start)}</span><span title={histogram.buckets[histogram.buckets.length - 1].end}>{shortTimelineLabel(histogram.buckets[histogram.buckets.length - 1].end)}</span></div>
      {/if}
      {#if histogram}
        <p class="condition-count">{histogramTotal.toLocaleString()} values, Missing {histogram.missing.toLocaleString()}{histogram.invalid ? `, Unparseable ${histogram.invalid.toLocaleString()}` : ""}{histogram.outside ? `, Outside ${histogram.outside.toLocaleString()}` : ""}</p>
        {#if missingNote}<p class="condition-count">{missingNote}</p>{/if}
      {/if}
    </section>
  {/if}
</div>

<style>
  .stats-panel { gap: 12px; min-width: 0; }
  .stats-controls { display: grid; grid-template-columns: max-content minmax(0, 1fr); align-items: center; gap: 8px; font-size: 11px; color: var(--muted); }
  .stats-controls select { width: 100%; min-width: 0; }
  .stat-section { display: grid; gap: 7px; }
  h3 { font-size: 11px; font-weight: 600; color: var(--fg); margin: 0; }
  .rare-section { border-top: 1px solid var(--border); padding-top: 9px; }
  summary { cursor: pointer; color: var(--muted); font-size: 11px; }
  summary span { font-variant-numeric: tabular-nums; margin-left: 5px; }
  .rare-control { display: flex; align-items: center; justify-content: space-between; gap: 8px; color: var(--muted); font-size: 11px; margin: 9px 0 7px; }
  .rare-control input { width: 65px; }
  .histogram-heading { display: flex; align-items: center; justify-content: space-between; gap: 8px; }
  .histogram-heading label { display: flex; align-items: center; gap: 6px; color: var(--muted); font-size: 10px; }
  .histogram-heading input { width: 62px; }
  .column-histogram { width: 100%; height: 115px; overflow: visible; }
  .column-histogram rect { fill: var(--accent); opacity: .8; }
  .column-histogram line { stroke: var(--border-strong); stroke-width: 1; }
  .histogram-boundaries { display: flex; justify-content: space-between; gap: 10px; font-family: var(--font-mono); font-size: 9px; color: var(--muted); }
  .histogram-boundaries span { max-width: 48%; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .panel-error { display: flex; align-items: center; gap: 8px; color: var(--danger); font-size: 11px; margin: 0; }
  .panel-error span { min-width: 0; }
</style>
