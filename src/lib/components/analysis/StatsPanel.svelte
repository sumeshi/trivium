<script lang="ts">
  import { errorMessage } from "../../errors";
  import { onDestroy } from "svelte";
  import { createLatestRequest } from "../../utils/latestRequest";
  import type { Backend } from "../../backend";
  import type { ColumnStats, Histogram, QueryFilters } from "../../types";
  import { DEFAULT_COLUMN_STATS_INPUTS } from "../../analysis/analysisInputs";
  import type { ColumnStatsInputs } from "../../analysis/analysisInputs";
  import { shouldRequestPanel } from "../../panelRequest";
  import { shortTimelineLabel } from "../../analysis/timelineRange";
  import ValueCountList from "./ValueCountList.svelte";
  import { annotationVersions } from '../../table/state';
  import { useWorkspace } from "../../workspace/context";
  const { appliedFilters, backend, columnLabels, projectDetail, createReadScope } = useWorkspace();
  const reads = createReadScope();

  export let open = false;

  export let column = DEFAULT_COLUMN_STATS_INPUTS.column;
  export let rareMax = DEFAULT_COLUMN_STATS_INPUTS.rareMax;
  export let bucketCount = DEFAULT_COLUMN_STATS_INPUTS.bucketCount;
  export let histogramMode: ColumnStatsInputs["histogramMode"] = DEFAULT_COLUMN_STATS_INPUTS.histogramMode;
  let modeColumn = "";
  let stats: ColumnStats | null = null;
  let histogram: Histogram | null = null;
  let error = "";
  let histogramError = "";
  let statsLoading = false;
  let histogramLoading = false;
  let lastStatsKey = "";
  let lastHistogramKey = "";
  const statsRequests = createLatestRequest();
  const histogramRequests = createLatestRequest();

  onDestroy(() => {
    reads.dispose();
    statsRequests.dispose();
    histogramRequests.dispose();
  });

  $: columns = $projectDetail?.columns ?? [];
  $: projectId = $projectDetail?.project.meta.id ?? "";
  $: annotationRevision = $annotationVersions[projectId] ?? 0;
  $: scope = { projectId, annotationRevision, datetimeFormats: $projectDetail?.project.meta.datetime_formats ?? {} };
  $: kind = statsKey === lastStatsKey && stats?.column === column && stats.kind !== "null"
    ? stats.kind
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
  $: if (!numeric) {
    reads.cancel("histogram");
    histogramRequests.invalidate();
    lastHistogramKey = "";
    histogram = null;
    histogramError = "";
    histogramLoading = false;
  }

  const loadStats = async (
    api: Backend,
    activeScope: { projectId: string; annotationRevision: number },
    activeColumn: string,
    activeRareMax: number | null,
    spec: QueryFilters
  ) => {
    reads.cancel("stats");
    const ticket = statsRequests.next();
    stats = null;
    error = "";
    if (!Number.isSafeInteger(activeRareMax) || (activeRareMax ?? 0) < 1) {
      statsLoading = false;
      error = "Rare frequency must be a positive whole number.";
      return;
    }
    statsLoading = true;
    try {
      const next = await reads.run("stats", api, (requestId) => api.columnStats({
        requestId,
        projectId: activeScope.projectId,
        column: activeColumn,
        rareMax: activeRareMax ?? 1,
        ...spec,
        search: spec.search.trim(),
        searchColumns: [...spec.searchColumns],
        sortKey: null,
        sortDirection: "asc",
      }));
      if (!statsRequests.isCurrent(ticket)) {
        return;
      }
      stats = next;
    } catch (err) {
      if (!statsRequests.isCurrent(ticket)) {
        return;
      }
      stats = null;
      error = errorMessage(err);
    } finally {
      if (statsRequests.isCurrent(ticket)) statsLoading = false;
    }
  };

  const loadHistogram = async (
    api: Backend,
    activeScope: { projectId: string; annotationRevision: number },
    activeColumn: string,
    activeBuckets: number | null,
    activeMode: "auto" | "datetime",
    spec: QueryFilters
  ) => {
    reads.cancel("histogram");
    const ticket = histogramRequests.next();
    histogram = null;
    histogramError = "";
    if (!Number.isInteger(activeBuckets) || (activeBuckets ?? 0) < 1 || (activeBuckets ?? 0) > 200) {
      histogramLoading = false;
      histogramError = "Choose between 1 and 200 histogram buckets.";
      return;
    }
    histogramLoading = true;
    try {
      const next = await reads.run("histogram", api, (requestId) => api.histogram({
        requestId,
        projectId: activeScope.projectId,
        column: activeColumn,
        buckets: activeBuckets ?? 50,
        asDatetime: activeMode === "datetime",
        ...spec,
        search: spec.search.trim() || undefined,
        searchColumns: [...spec.searchColumns],
      }));
      if (!histogramRequests.isCurrent(ticket)) {
        return;
      }
      histogram = next;
    } catch (err) {
      if (!histogramRequests.isCurrent(ticket)) {
        return;
      }
      histogramError = errorMessage(err);
    } finally {
      if (histogramRequests.isCurrent(ticket)) histogramLoading = false;
    }
  };

  $: if (!open) {
    reads.cancelAll();
    // Ignore any response that was already in flight.
    statsRequests.invalidate();
    histogramRequests.invalidate();
    statsLoading = false;
    histogramLoading = false;
    lastStatsKey = "";
    lastHistogramKey = "";
  }

  // Annotation updates can also publish an equivalent applied QuerySpec.
  // One semantic scope should trigger one aggregation, not both notifications.
  $: statsKey = JSON.stringify([scope, column, rareMax, $appliedFilters]);
  $: histogramKey = JSON.stringify([scope, column, bucketCount, histogramMode, $appliedFilters]);
  $: if ($backend && shouldRequestPanel({ open, projectId, column }) && statsKey !== lastStatsKey) {
    lastStatsKey = statsKey;
    void loadStats($backend, scope, column, rareMax, $appliedFilters);
  }

  $: if ($backend && shouldRequestPanel({ open, projectId, column }) && numeric && histogramKey !== lastHistogramKey) {
    lastHistogramKey = histogramKey;
    void loadHistogram(
      $backend,
      scope,
      column,
      bucketCount,
      histogramMode,
      $appliedFilters
    );
  }
  $: histogramMaximum = Math.max(1, ...(histogram?.buckets ?? []).map(bucket => bucket.count));
  $: histogramTotal = (histogram?.buckets ?? []).reduce((sum, bucket) => sum + bucket.count, 0);
  $: missingNote = stats && histogram && histogram.missing > stats.missing
    ? `Top and rare values skip empty or missing cells (${stats.missing.toLocaleString()}). The histogram also counts whitespace-only text as missing.`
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
  {#if error}
    <p class="panel-error" role="alert">{error}</p>
  {:else if statsLoading}
    <p class="condition-count" role="status">Loading column stats…</p>
  {:else if stats}
    <section class="stat-section" aria-label="Most frequent values">
      <h3>Top values <small>Click a value to filter</small></h3>
      <ValueCountList column={stats.column} items={stats.top} on:submit />
    </section>
  {/if}
  <details class="rare-section">
      <summary>Rare values <span>Showing up to 20 values</span></summary>
      <label class="rare-control">
        Maximum frequency
        <input type="number" min="1" step="1" bind:value={rareMax} aria-label="Rare maximum frequency" />
      </label>
      {#if stats}<ValueCountList column={stats.column} items={stats.rare} on:submit />{/if}
  </details>
  {#if numeric}
    <section class="stat-section histogram-section" aria-label="Column histogram">
      <div class="histogram-heading">
        <h3>Histogram</h3>
        <label>Buckets <input type="number" min="1" max="200" step="1" bind:value={bucketCount} aria-label="Histogram buckets" /></label>
      </div>
      {#if histogramError}
        <p class="panel-error" role="alert">{histogramError}</p>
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
        <p class="condition-count">{histogramTotal.toLocaleString()} values · Missing {histogram.missing.toLocaleString()}{histogram.invalid ? ` · Unparseable ${histogram.invalid.toLocaleString()}` : ""}{histogram.outside ? ` · Outside ${histogram.outside.toLocaleString()}` : ""}</p>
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
  h3 small { font-size: 10px; font-weight: 400; margin-left: 7px; color: var(--muted); }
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
  .panel-error { color: var(--critical); font-size: 11px; margin: 0; }
</style>
