<script lang="ts">
  import { onDestroy } from "svelte";
  import { MAX_HISTOGRAM_BUCKETS, MIN_HISTOGRAM_BUCKETS, MIN_RARE_MAX } from "../../generated/engine";
  import type { ColumnStats, Histogram } from "../../types";
  import { DEFAULT_COLUMN_STATS_INPUTS } from "../../analysis/analysisInputs";
  import type { ColumnStatsInputs } from "../../analysis/analysisInputs";
  import { analysisKey, createAnalysisRead } from "../../analysis/analysisRead";
  import PanelError from "./PanelError.svelte";
  import { shortTimelineLabel } from "../../analysis/timelineRange";
  import ValueCountList from "./ValueCountList.svelte";
  import ColumnSelect from "../filters/ColumnSelect.svelte";
  import { useWorkspace } from "../../workspace/context";
  const workspace = useWorkspace();
  const { analysisQuery, appliedFilterKey, resultAnnotationVersion, backend, columnLabels, projectDetail } = workspace;

  export let resultReady: boolean;

  export let column = DEFAULT_COLUMN_STATS_INPUTS.column;
  export let rareMax = DEFAULT_COLUMN_STATS_INPUTS.rareMax;
  export let bucketCount = DEFAULT_COLUMN_STATS_INPUTS.bucketCount;
  export let histogramMode: ColumnStatsInputs["histogramMode"] = DEFAULT_COLUMN_STATS_INPUTS.histogramMode;
  let modeColumn = "";
  let loadedStats: ColumnStats | null = null;
  let loadedHistogram: Histogram | null = null;
  let error = "";
  let histogramError = "";
  let rareOpen = false;
  let statsLoading = false;
  let histogramLoading = false;
  $: stats = resultReady ? loadedStats : null;
  $: histogram = resultReady ? loadedHistogram : null;
  const statsRead = createAnalysisRead(workspace, (busy, message) => {
    statsLoading = busy; error = message;
  }, sameScope => { if (!sameScope) loadedStats = null; });
  const histogramRead = createAnalysisRead(workspace, (busy, message) => {
    histogramLoading = busy; histogramError = message;
  }, () => { loadedHistogram = null; });

  onDestroy(statsRead.dispose);
  onDestroy(histogramRead.dispose);

  $: columns = $projectDetail?.columns ?? [];
  $: projectId = $projectDetail?.project.meta.id ?? "";
  $: kind = statsRead.matchesScope(statsKey) && loadedStats?.column === column && loadedStats.kind !== "null"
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
  $: frequency = rareMax !== null && Number.isSafeInteger(rareMax) && rareMax >= MIN_RARE_MAX ? rareMax : null;
  $: needsMore = stats?.rareMoreAt != null && frequency !== null && frequency >= stats.rareMoreAt;
  $: visibleRare = frequency === null || needsMore ? null : stats?.rare.filter(item => item.count <= frequency!) ?? [];
  const validBuckets = (value: number | null): value is number =>
    value !== null && Number.isInteger(value) && value >= MIN_HISTOGRAM_BUCKETS && value <= MAX_HISTOGRAM_BUCKETS;

  $: api = projectId && column ? $backend : null;
  $: statsKey = analysisKey($projectDetail, $appliedFilterKey, $analysisQuery, $resultAnnotationVersion, column, frequency);
  $: histogramKey = analysisKey($projectDetail, $appliedFilterKey, $analysisQuery, $resultAnnotationVersion,
    [column, histogramMode], bucketCount);

  function receiveStats(next: ColumnStats) { loadedStats = next; }

  // Frequency changes only need a new scan if large values were left out of the prefetch.
  $: {
    const max = frequency ?? MIN_RARE_MAX;
    statsRead.update(api, resultReady, statsKey, (api, run) => run(
      requestId => api.columnStats({ requestId, projectId, column, rareMax: max, ...$analysisQuery }),
      receiveStats,
    ), !!stats && !needsMore);
  }

  $: {
    const buckets = bucketCount;
    histogramRead.update(resultReady && !numeric ? null : api, resultReady, histogramKey, !validBuckets(buckets)
      ? `Choose between ${MIN_HISTOGRAM_BUCKETS} and ${MAX_HISTOGRAM_BUCKETS} histogram buckets.`
      : (api, run) => {
        const observe = workspace.beginPanelRead(projectId, $analysisQuery.expectedResultToken);
        return run(
          requestId => api.histogram({ requestId, projectId, column, buckets, asDatetime: histogramMode === "datetime", ...$analysisQuery }),
          next => {
            observe(next.annotation_snapshot);
            loadedHistogram = next;
          },
        );
      });
  }

  const chartWidth = 400;
  $: slotWidth = chartWidth / Math.max(1, histogram?.buckets.length ?? 0);
  $: barWidth = Math.min(slotWidth, Math.max(0.5, slotWidth - 1));
  $: histogramMaximum = Math.max(1, ...(histogram?.buckets ?? []).map(bucket => bucket.count));
  $: histogramTotal = (histogram?.buckets ?? []).reduce((sum, bucket) => sum + bucket.count, 0);
  $: missingNote = stats && histogram && histogram.missing > stats.missing
    ? "The histogram also counts empty and whitespace-only strings as missing."
    : "";
</script>

<div class="stats-panel">
  <div class="stats-controls">
    <label for="stats-column">Column</label>
    <ColumnSelect id="stats-column" aria-label="Stats column" {columns} labels={$columnLabels}
      value={column} choose={next => column = next} />
    <label for="stats-histogram-mode">Histogram as</label>
    <select id="stats-histogram-mode" bind:value={histogramMode} aria-label="Histogram interpretation" title="Datetime analyzes original values without changing the column. Unparseable values are counted and skipped.">
      <option value="auto">Auto</option>
      <option value="datetime">Datetime</option>
    </select>
  </div>
  {#if resultReady && error}
    <PanelError message={error} retry={statsRead.retry} />
  {/if}
  {#if statsLoading && !stats}
    <p class="condition-count" role="status">Loading column stats…</p>
  {:else if stats}
    <section class="stat-section" aria-label="Most frequent values">
      <h3>Top values</h3>
      <ValueCountList column={stats.column} items={stats.top} on:submit />
    </section>
  {/if}
  <details class="rare-section" bind:open={rareOpen}>
      <summary>Rare values <span>Showing up to 20 values</span></summary>
      <label class="rare-control">
        Maximum frequency
        <input type="number" min={MIN_RARE_MAX} step="1" bind:value={rareMax} aria-label="Rare maximum frequency" />
      </label>
      {#if frequency === null}
        <PanelError message="Rare frequency must be a non-negative whole number." />
      {:else if needsMore && statsLoading}
        <p class="condition-count" role="status">Loading rare values…</p>
      {:else if rareOpen && stats && visibleRare}
        <ValueCountList column={stats.column} items={visibleRare} on:submit />
      {/if}
  </details>
  {#if numeric}
    <section class="stat-section histogram-section" aria-label="Column histogram">
      <div class="histogram-heading">
        <h3>Histogram</h3>
        <label>Buckets <input type="number" min={MIN_HISTOGRAM_BUCKETS} max={MAX_HISTOGRAM_BUCKETS} step="1" bind:value={bucketCount} aria-label="Histogram buckets" /></label>
      </div>
      {#if resultReady && histogramError}
        <PanelError message={histogramError} retry={validBuckets(bucketCount) ? histogramRead.retry : undefined} />
      {:else if histogramLoading}
        <p class="condition-count" role="status">Loading histogram…</p>
      {:else if histogram && histogram.buckets.length > 0}
        <svg viewBox="0 0 {chartWidth} 115" class="column-histogram" role="img" aria-label={`Histogram: ${histogramTotal.toLocaleString()} values in ${histogram.buckets.length} buckets`}>
          {#each histogram.buckets as bucket, index (`${bucket.start}:${bucket.end}:${index}`)}
            <rect
              x={index * slotWidth}
              y={105 - bucket.count / histogramMaximum * 100}
              width={barWidth}
              height={bucket.count / histogramMaximum * 100}
            ><title>{bucket.start} – {bucket.end}: {bucket.count.toLocaleString()}</title></rect>
          {/each}
          <line x1="0" y1="105" x2={chartWidth} y2="105" />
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
  .stats-controls :global(select) { width: 100%; min-width: 0; }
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
</style>
