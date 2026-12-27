<script lang="ts">
  import Icon from "../Icon.svelte";
  import { isHistoryShortcut } from '../../utils/keyboard';
  import { onDestroy, onMount, tick } from "svelte";
  import type { AnalysisQuery, Backend } from "../../backend";
  import type { TimelineInputs } from "../../analysis/analysisInputs";
  import type { Histogram, HistogramBucket } from "../../types";
  import {
    formatTimelineNanos, panTimelineRange, parseTimelineNanos, timelineRangeOutside, zoomTimelineRange,
  } from "../../analysis/timelineRange";
  import type { TimelineRange } from "../../analysis/timelineRange";
  import { requestTimelineHistogram } from "../../analysis/timelineRequests";
  import {
    adjacentTimelineBucket, initialTimelineBucket, timelineAxisTicks, timelineBucketAt, timelineBucketSelection, timelineDomain,
    timelineFlagMarkers, timelinePlotBuckets, timelineTagCounts, timelineTagLabel,
  } from "../../analysis/timelinePresentation";

  import TimeColumnSelect from "./TimeColumnSelect.svelte";
  import { createPanelRequest } from "../../panelRequest";
  import PanelError from "./PanelError.svelte";
  import { annotationVersions } from '../../annotations/annotationVersions';
  import { useWorkspace } from "../../workspace/context";
  const {
    analysisQuery, appliedFilterKey, beginPanelRead, requestAnnotationRefresh, resultAnnotationVersion, backend,
    columnLabels, projectDetail, filterByRange, clearTimelineRange, createReadScope,
  } = useWorkspace();

  const reads = createReadScope();

  export let resultReady: boolean;
  export let view: "flags" | "tags" = "flags";

  const BUCKET_COUNT = 60;
  let plotWidth = 1000;
  $: viewWidth = Math.max(1, plotWidth);
  const VIEW_HEIGHT = 202;
  const PLOT_TOP = 10;
  const PLOT_BOTTOM = 130;
  const FLAG_STACK = ["unflagged", "safe", "suspicious", "critical"] as const;
  const DETAIL_FLAGS = ["critical", "suspicious", "safe", "unflagged"] as const;
  const TAG_COLORS = ["#327ac6", "#a465c4", "#248d6e", "#c97427", "#cc5983", "#79872a"];
  const tagColor = (tag: string | null, index: number) => tag === null ? "var(--muted)"
    : `color-mix(in srgb, ${TAG_COLORS[index]} 76%, var(--fg))`;

  export let column: string | null = null;
  export let viewport: TimelineInputs["viewport"] = null;
  let loaded: { data: Histogram; scope: string; flags: number; tags?: number } | null = null;
  $: histogram = resultReady ? loaded?.data ?? null : null;
  let loading = false;
  let lastRequestKey = "";
  let requestTimer: ReturnType<typeof setTimeout> | null = null;
  let queued: Parameters<typeof loadHistogram> | null = null;
  let inFlight = false;
  let destroyed = false;
  let error = "";
  const retryTimeline = () => { error = ""; loaded = null; lastRequestKey = ""; };
  const requests = createPanelRequest((busy, message) => {
    loading = busy; error = message;
  }, requestAnnotationRefresh);
  let dragging = false;
  let dragStart: number | null = null;
  let dragEnd: number | null = null;
  let svgEl: SVGSVGElement | null = null;
  let lastResetKey = "";
  let lastResultToken: string | undefined;
  let inspectedIndex: number | null = null;
  let panLeftButton: HTMLButtonElement;
  let panRightButton: HTMLButtonElement;

  onDestroy(() => {
    destroyed = true;
    reads.dispose();
    if (requestTimer !== null) clearTimeout(requestTimer);
    requestTimer = null;
    queued = null;
    requests.dispose();
  });

  const visibleRange = (source: Histogram | null): TimelineRange | null => {
    const first = source?.buckets[0], last = source?.buckets.at(-1);
    return first?.start && last?.end ? { min: first.start, max: last.end } : null;
  };

  const setRange = (range: TimelineRange | null) => {
    if (range) viewport = { scope: resetKey, range };
  };

  const zoom = (factor: number) => {
    if (currentRange && fullRange) setRange(zoomTimelineRange(currentRange, fullRange, factor));
  };

  const pan = async (direction: -1 | 1) => {
    const trigger = direction < 0 ? panLeftButton : panRightButton;
    const opposite = direction < 0 ? panRightButton : panLeftButton;
    const hadFocus = trigger && trigger === document.activeElement;
    if (currentRange && fullRange) setRange(panTimelineRange(currentRange, fullRange, direction));
    if (!hadFocus) return;
    await tick();
    const active = document.activeElement;
    if (trigger.isConnected && trigger.disabled && opposite?.isConnected && !opposite.disabled
      && (active === trigger || active === document.body)) {
      opposite.focus({ preventScroll: true });
    }
  };

  const showAll = () => {
    viewport = { scope: periodScope, range: null };
    clearTimelineRange();
  };

  $: canSelect = !!histogram && !loading && !error;
  const selectBuckets = (low: number, high: number) => {
    if (!canSelect) return;
    const selected = timelineBucketSelection(buckets, low, high);
    if (!selected?.start || !selected.end || !column) return;
    const min = parseTimelineNanos(selected.start), rawEnd = parseTimelineNanos(selected.end);
    if (min === null || rawEnd === null) return;
    const max = rawEnd - (selected.end_inclusive ? 0n : 1n);
    if (max >= min) {
      viewport = null;
      filterByRange(column, selected.start, formatTimelineNanos(max));
    }
  };

  const bucketIndexAt = (event: MouseEvent): number | null => {
    if (!svgEl || buckets.length === 0) {
      return null;
    }
    const matrix = svgEl.getScreenCTM();
    if (!matrix) {
      return null;
    }
    const point = svgEl.createSVGPoint();
    point.x = event.clientX;
    point.y = event.clientY;
    const local = point.matrixTransform(matrix.inverse());
    return timelineBucketAt(local.x / viewWidth, buckets.length, plottedSpan);
  };

  const startDrag = (event: MouseEvent) => {
    if (!canSelect || event.button !== 0) {
      return;
    }
    const index = bucketIndexAt(event);
    if (index === null) {
      return;
    }
    inspectedIndex = index;
    dragging = true;
    dragStart = index;
    dragEnd = index;
    event.preventDefault();
  };

  const inspectBucket = (event: MouseEvent) => {
    const index = bucketIndexAt(event);
    if (index !== null) inspectedIndex = index;
  };

  const inspectWithKeyboard = (event: KeyboardEvent) => {
    if (!buckets.length || isHistoryShortcut(event)) return;
    const current = inspectedIndex ?? 0;
    if (event.key === "ArrowLeft") inspectedIndex = adjacentTimelineBucket(buckets, current, -1);
    else if (event.key === "ArrowRight") inspectedIndex = adjacentTimelineBucket(buckets, current, 1);
    else if (event.key === "Home") inspectedIndex = 0;
    else if (event.key === "End") inspectedIndex = buckets.length - 1;
    else if (event.key === "Enter" || event.key === " ") selectBuckets(current, current);
    else return;
    event.preventDefault();
  };

  const moveDrag = (event: MouseEvent) => {
    if (!dragging) {
      return;
    }
    const index = bucketIndexAt(event);
    if (index === null) {
      return;
    }
    dragEnd = index;
    event.preventDefault();
  };

  const pauseGesture = () => {
    dragging = false;
    dragStart = dragEnd = null;
  };

  onMount(() => {
    window.addEventListener('trivium-pause-gestures', pauseGesture);
    return () => window.removeEventListener('trivium-pause-gestures', pauseGesture);
  });

  const endDrag = () => {
    if (!dragging) {
      return;
    }
    dragging = false;
    if (dragStart === null || dragEnd === null || !histogram || !column) {
      dragStart = null;
      dragEnd = null;
      return;
    }
    const low = Math.min(dragStart, dragEnd);
    const high = Math.max(dragStart, dragEnd);
    dragStart = null;
    dragEnd = null;
    selectBuckets(low, high);
  };

  const handleWheel = (event: WheelEvent) => {
    if (!canZoom || event.deltaY === 0) return;
    event.preventDefault();
    zoom(event.deltaY < 0 ? 0.8 : 1.2);
  };

  const bucketTitle = (bucket: HistogramBucket, mode: typeof view | null, tags: ReturnType<typeof timelineTagCounts> | null = null) => {
    const total = `[${bucket.start}, ${bucket.end}${bucket.end_inclusive ? "]" : ")"}\nTotal: ${bucket.count}`;
    if (!mode) return total;
    if (mode === "tags") return tags ? `${total}\n${tags.map(({ tag, count }) => `${timelineTagLabel(tag)}: ${count}`).join("\n")}` : total;
    return `${total}\nCritical: ${bucket.flags.critical}\nSuspicious: ${bucket.flags.suspicious}\nSafe: ${bucket.flags.safe}\nUnflagged: ${bucket.flags.unflagged}`;
  };

  const barHeight = (count: number, max: number) => max > 0 ? (count / max) * (PLOT_BOTTOM - PLOT_TOP) : 0;

  const loadHistogram = async (
    api: Backend,
    activeProjectId: string,
    activeColumn: string,
    activeRange: TimelineRange | null,
    spec: AnalysisQuery,
    focus: boolean,
    mode: typeof view
  ) => {
    const scope = requestScope;
    let versions = $annotationVersions[activeProjectId];
    const observe = beginPanelRead(activeProjectId, spec.expectedResultToken);
    await requests.run(
      current => requestTimelineHistogram(
        () => !destroyed && resultReady && current(),
        () => reads.run("histogram", api, (requestId) => api.histogram({
          requestId,
          projectId: activeProjectId,
          column: activeColumn,
          asDatetime: true,
          tagBreakdown: mode === "tags",
          buckets: BUCKET_COUNT,
          range: activeRange,
          focus,
          ...spec,
        }))),
      next => {
        if (!next) return;
        if (observe(next.annotation_snapshot)) versions = $annotationVersions[activeProjectId];
        if (activeRange && next.full_range && timelineRangeOutside(activeRange, next.full_range)) {
          viewport = null;
          return;
        }
        const nextBuckets = timelinePlotBuckets(next.buckets);
        const inspected = inspectedIndex === null ? null : buckets[inspectedIndex];
        const replacement = inspectedIndex === null ? null : nextBuckets[inspectedIndex];
        // Tag histograms also count flags. A flag edit during that read can invalidate just those counts.
        loaded = { data: next, scope, flags: versions?.flags ?? 0, tags: mode === "tags" ? versions?.tags ?? 0 : undefined };
        if (!inspected || !replacement || inspected.start !== replacement.start || inspected.end !== replacement.end) {
          const taggedIndex = next.tags?.series[0]?.counts.findIndex(count => count > 0) ?? -1;
          inspectedIndex = taggedIndex >= 0 && taggedIndex < nextBuckets.length ? taggedIndex : initialTimelineBucket(nextBuckets);
        }
      },
    );
  };

  const runQueued = async () => {
    if (inFlight || !queued || requestTimer !== null || !resultReady || destroyed) return;
    const args = queued;
    queued = null;
    inFlight = true;
    try {
      await loadHistogram(...args);
    } finally {
      inFlight = false;
      if (queued && requestTimer === null && resultReady && !destroyed) void runQueued();
    }
  };

  const scheduleHistogram = (...args: Parameters<typeof loadHistogram>) => {
    pauseGesture();
    requests.invalidate();
    reads.cancelAll();
    if (requestTimer !== null) clearTimeout(requestTimer);
    queued = args;
    loading = true;
    requestTimer = setTimeout(() => {
      requestTimer = null;
      void runQueued();
    }, 120);
  };

  const cancelHistogram = () => {
    requests.invalidate();
    reads.cancelAll();
    if (requestTimer !== null) clearTimeout(requestTimer);
    requestTimer = null;
    queued = null;
    loading = false;
  };

  $: timeColumns = $projectDetail?.columns ?? [];
  $: projectId = $projectDetail?.project.meta.id ?? "";
  $: periodScope = JSON.stringify([projectId, column]);
  $: formatsKey = JSON.stringify($projectDetail?.project.meta.datetime_formats ?? {});
  $: resetKey = periodScope + formatsKey + $appliedFilterKey;
  $: if (resultReady && viewport && viewport.scope !== (viewport.range ? resetKey : periodScope)) viewport = null;
  $: zoomRange = viewport?.range ?? null;
  $: autoFocus = viewport === null;
  $: if (resultReady && (resetKey !== lastResetKey || $analysisQuery.expectedResultToken !== lastResultToken)) {
    lastResetKey = resetKey;
    lastResultToken = $analysisQuery.expectedResultToken;
    lastRequestKey = "";
    loaded = null;
    inspectedIndex = null;
    cancelHistogram();
    error = "";
    pauseGesture();
  }

  $: requestScope = JSON.stringify([
    $analysisQuery.sortKey, $analysisQuery.sortDirection,
    zoomRange, autoFocus, $resultAnnotationVersion,
  ]);
  $: annotationVersion = $annotationVersions[projectId]?.[view] ?? 0;
  $: requestKey = `${requestScope}:${view}:${annotationVersion}`;
  $: if (!resultReady) pauseGesture();
  $: if (!$backend || !projectId || !column || (!resultReady && loading)) {
    // Ignore any response that was already in flight.
    cancelHistogram();
    loaded = null;
    inspectedIndex = null;
    lastRequestKey = "";
    pauseGesture();
    error = "";
  } else if (resultReady && requestKey !== lastRequestKey) {
    lastRequestKey = requestKey;
    if (loaded?.scope === requestScope && loaded[view] === annotationVersion) {
      if (loading) cancelHistogram();
      error = "";
    } else {
      scheduleHistogram($backend, projectId, column, zoomRange && { ...zoomRange }, $analysisQuery, autoFocus, view);
    }
  }

  $: buckets = timelinePlotBuckets(histogram?.buckets ?? []);
  $: maxCount = buckets.reduce((max, bucket) => Math.max(max, bucket.count), 0);
  $: bucketTotal = buckets.reduce((sum, bucket) => sum + bucket.count, 0);
  $: shownRange = visibleRange(histogram);
  $: currentRange = zoomRange ?? shownRange;
  $: fullRange = histogram?.full_range;
  $: fullMin = fullRange ? parseTimelineNanos(fullRange.min) : null;
  $: fullMax = fullRange ? parseTimelineNanos(fullRange.max) : null;
  $: currentMin = currentRange ? parseTimelineNanos(currentRange.min) : null;
  $: currentMax = currentRange ? parseTimelineNanos(currentRange.max) : null;
  $: canZoom = fullMin !== null && fullMax !== null && fullMax > fullMin;
  $: canPanLeft = currentMin !== null && fullMin !== null && currentMin > fullMin;
  $: canPanRight = currentMax !== null && fullMax !== null && currentMax < fullMax;
  $: intervalCount = histogram?.buckets.length ?? 0;
  $: slotWidth = viewWidth / Math.max(intervalCount, 1);
  $: barWidth = Math.max(1, slotWidth - 1);
  $: singleInstant = buckets.length === 1 && buckets[0].start === buckets[0].end;
  $: plotLeft = singleInstant ? (viewWidth - slotWidth) / 2 : 0;
  $: barInset = singleInstant ? (slotWidth - barWidth) / 2 : 0;
  $: selection =
    dragStart !== null && dragEnd !== null
      ? {
          start: Math.min(dragStart, dragEnd),
          end: Math.max(dragStart, dragEnd),
        }
      : null;
  $: axisTicks = timelineAxisTicks(shownRange, viewWidth, buckets.length);
  $: inspectedBucket = selection ? timelineBucketSelection(buckets, selection.start, selection.end) : inspectedIndex === null ? null : buckets[inspectedIndex] ?? null;
  $: breakdown = loading ? null : view;
  $: tagBreakdown = breakdown === "tags" ? histogram?.tags : undefined;
  $: inspectedTags = tagBreakdown && inspectedIndex !== null
    ? timelineTagCounts(tagBreakdown, selection?.start ?? inspectedIndex, selection?.end ?? inspectedIndex)
    : null;
  $: plottedSpan = timelineDomain(shownRange)?.span;

</script>

<svelte:window on:mousemove={moveDrag} on:mouseup={endDrag} />

{#if timeColumns.length > 0}
  <div class="stats-panel timeline-panel" aria-busy={loading}>
    <div class="timeline-toolbar">
      <TimeColumnSelect bind:column source="timeline" label="Timeline column" on:submit />
      <div class="timeline-actions">
        <button type="button" class="ghost compact-action timeline-icon" disabled={!canZoom} on:click={() => zoom(0.8)} title="Zoom in" aria-label="Zoom in"><Icon name="add" size={14} /></button>
        <button type="button" class="ghost compact-action timeline-icon" disabled={!canZoom} on:click={() => zoom(1.2)} title="Zoom out" aria-label="Zoom out"><Icon name="minus" size={14} /></button>
        <button type="button" class="ghost compact-action timeline-icon" bind:this={panLeftButton} disabled={!canPanLeft} on:click={() => pan(-1)} title="Pan left" aria-label="Pan left"><Icon name="left" size={14} /></button>
        <button type="button" class="ghost compact-action timeline-icon" bind:this={panRightButton} disabled={!canPanRight} on:click={() => pan(1)} title="Pan right" aria-label="Pan right"><Icon name="right" size={14} /></button>
        <button type="button" class="ghost compact-action timeline-show-all" disabled={!$backend || !projectId || !column} on:click={showAll}
          title="Clear the timeline time filter and show the full period" aria-label="Show all events">Show all</button>
        <button type="button" class="ghost compact-action timeline-icon timeline-view-toggle"
          title={view === "flags" ? "Show tags" : "Show flags"}
          aria-label={view === "flags" ? "Show tags" : "Show flags"}
          on:click={() => view = view === "flags" ? "tags" : "flags"}>
          <Icon name={view === 'flags' ? 'tag' : 'flag'} size={14} />
        </button>
      </div>
    </div>
    {#if resultReady}
      {#if error}
        <PanelError message={error} retry={retryTimeline} />
      {:else if histogram && buckets.length > 0 && buckets[0].start}
        <div class="timeline-window-range" aria-label="Visible timeline period">
          <span>Window (UTC)</span><code>{shownRange?.min}</code><span>to</span><code>{shownRange?.max}</code>
        </div>
        <span class="visually-hidden" id="timeline-inspection-help">Point or use the arrow keys to inspect intervals; drag to filter.</span>
        <!-- Pointer and keyboard inspection share the same exact bucket details. -->
        <div class="timeline-chart" data-in-window={bucketTotal} data-outside={histogram.outside}
          data-missing={histogram.missing} data-invalid={histogram.invalid} data-auto-focused={histogram.auto_focused}
          bind:clientWidth={plotWidth}>
        <svg bind:this={svgEl} class="timeline-svg" viewBox={`0 0 ${viewWidth} ${VIEW_HEIGHT}`}
          role="slider" tabindex="0" aria-label={`Timeline histogram for ${$columnLabels.get(column ?? "") ?? column ?? ""}`}
          aria-orientation="horizontal" aria-valuemin="1" aria-valuemax={buckets.length}
          aria-valuenow={(inspectedIndex ?? 0) + 1}
          aria-disabled={!canSelect}
          aria-valuetext={inspectedBucket ? `Interval ${(inspectedIndex ?? 0) + 1}. ${bucketTitle(inspectedBucket, breakdown, inspectedTags)}` : ''}
          aria-describedby="timeline-inspection-help"
          on:mousedown={startDrag} on:mousemove={inspectBucket} on:keydown={inspectWithKeyboard} on:wheel|nonpassive={handleWheel}>
          <title>Point or use ← / → to inspect; drag to filter.</title>
          <line class="axis" x1="0" y1={PLOT_BOTTOM} x2={viewWidth} y2={PLOT_BOTTOM} />
          {#each buckets as bucket, index (`${index}:${bucket.start}`)}
            {@const tags = tagBreakdown ? timelineTagCounts(tagBreakdown, index) : null}
            {@const left = plotLeft + index * slotWidth}
            {@const center = left + slotWidth / 2}
            {@const barLeft = left + barInset}
            <g class="timeline-bucket" class:inspected={inspectedIndex === index} data-bucket-index={index} data-count={bucket.count} data-safe={bucket.flags.safe}
              data-suspicious={bucket.flags.suspicious} data-critical={bucket.flags.critical} data-unflagged={bucket.flags.unflagged}>
              <title>{bucketTitle(bucket, breakdown, tags)}</title>
              <rect aria-hidden="true" fill="transparent" pointer-events="all" x={left} y={PLOT_TOP}
                width={slotWidth} height={PLOT_BOTTOM - PLOT_TOP} />
              {#if breakdown === 'flags'}
                {#each FLAG_STACK as flag, flagIndex}
                  {@const count = bucket.flags[flag]}
                  {@const lower = FLAG_STACK.slice(0, flagIndex).reduce((sum, key) => sum + bucket.flags[key], 0)}
                  <rect class={`bar flag-${flag}`} x={barLeft} width={barWidth}
                    y={PLOT_BOTTOM - barHeight(lower + count, maxCount)} height={barHeight(count, maxCount)} />
                {/each}
                {#each timelineFlagMarkers(bucket) as marker (marker.flag)}
                  <circle class={`timeline-flag-marker flag-${marker.flag}`} data-flag={marker.flag}
                    data-bucket-index={index} data-count={marker.count} cx={center}
                    cy={PLOT_BOTTOM + 10 + marker.row * 7} r="2.6">
                    <title>{marker.flag}: {marker.count.toLocaleString()} in this bucket (presence marker)</title>
                  </circle>
                {/each}
              {:else}
                <rect class="timeline-total-bar" x={barLeft} width={barWidth}
                  y={PLOT_BOTTOM - barHeight(bucket.count, maxCount)} height={barHeight(bucket.count, maxCount)} />
                {#if tags}
                  {@const tagSlot = barWidth / tags.length}
                  {#each tags as {tag, count}, tagIndex (tag)}
                    {@const color = tagColor(tag, tagIndex)}
                    {#if count > 0}
                      <rect class="timeline-tag-bar" data-tag={tag ?? undefined} data-count={count}
                        data-untagged={tag === null ? 'true' : undefined} fill={color}
                        x={barLeft + tagIndex * tagSlot} width={tagSlot - Math.min(0.4, tagSlot * .18)}
                        y={PLOT_BOTTOM - barHeight(count, maxCount)} height={barHeight(count, maxCount)} />
                      {#if tag !== null}
                        <circle class="timeline-tag-marker" fill={color} cx={center}
                          cy={PLOT_BOTTOM + 8 + tagIndex * 5.6} r="2.2" />
                      {/if}
                    {/if}
                  {/each}
                {/if}
              {/if}
            </g>
          {/each}
          {#if inspectedIndex !== null}
            {@const x = plotLeft + (inspectedIndex + .5) * slotWidth}
            <line class="inspection-cursor" x1={x} x2={x}
              y1={PLOT_TOP} y2={PLOT_BOTTOM} />
          {/if}
          {#if selection}
            <rect class="selection" x={plotLeft + selection.start * slotWidth} y={PLOT_TOP}
              width={(selection.end - selection.start + 1) * slotWidth} height={PLOT_BOTTOM - PLOT_TOP} />
          {/if}
          {#each axisTicks as tick (tick.value)}
            <g class="timeline-axis-tick" data-timestamp={tick.value}>
              <title>{tick.value} UTC</title>
              <text class="axis-label" x={tick.x} y={VIEW_HEIGHT - 22} text-anchor={tick.anchor}>
                <tspan>{tick.primary}</tspan><tspan x={tick.x} dy="13">{tick.secondary}</tspan>
              </text>
            </g>
          {/each}
        </svg>
        </div>
        {#if loading}
          <div class="timeline-legend" role="status">Updating timeline…</div>
        {:else if breakdown === 'flags'}
          <div class="timeline-legend" aria-label="Timeline flag colors">
            <span class="flag-critical">Critical</span><span class="flag-suspicious">Suspicious</span>
            <span class="flag-safe">Safe</span><span class="flag-unflagged">Unflagged</span>
          </div>
        {:else if tagBreakdown}
          <div class="timeline-legend timeline-tag-legend" aria-label="Timeline tag colors">
            {#each tagBreakdown.series as {tag}, index (tag)}
              <span class="tag-swatch" style:--tag-color={tagColor(tag, index)}>{timelineTagLabel(tag)}</span>
            {/each}
            <span class="tag-swatch" style:--tag-color="var(--muted)">Untagged</span>
          </div>
          {#if tagBreakdown.series.length}
            <p class="condition-count timeline-notice">Rows can have multiple tags.{#if tagBreakdown.omittedTags} Showing {tagBreakdown.series.length} of {(tagBreakdown.series.length + tagBreakdown.omittedTags).toLocaleString()} tags.{/if}</p>
          {/if}
        {/if}
        {#if histogram.outside > 0 || histogram.missing > 0 || histogram.invalid > 0}
          <p class="condition-count timeline-notice" aria-label="Events outside the timeline">
            {#if histogram.outside > 0}<span>Outside window {histogram.outside.toLocaleString()}</span>{/if}
            {#if histogram.missing > 0}<span>Missing {histogram.missing.toLocaleString()}</span>{/if}
            {#if histogram.invalid > 0}<span>Unparseable {histogram.invalid.toLocaleString()}</span>{/if}
          </p>
        {/if}
        {#if inspectedBucket && inspectedIndex !== null}
          <section class="timeline-bucket-detail" aria-label="Timeline bucket details" data-bucket-index={inspectedIndex}>
            <div class="timeline-detail-heading"><strong>{selection ? `Selection: ${selection.end - selection.start + 1} intervals` : `Interval ${inspectedIndex + 1} / ${buckets.length}`}</strong><span>Total {inspectedBucket.count.toLocaleString()}</span></div>
            <dl class="timeline-exact-bounds">
              <dt>Start ≥</dt><dd><code class="timeline-bucket-start">{inspectedBucket.start}</code></dd>
              <dt>End {inspectedBucket.end_inclusive ? '≤' : '<'}</dt><dd><code class="timeline-bucket-end">{inspectedBucket.end}</code></dd>
            </dl>
            <div class="timeline-detail-counts">
              {#if breakdown === 'flags'}
                {#each DETAIL_FLAGS as flag}
                  <span class={`timeline-detail-count flag-${flag}`} data-flag={flag} data-count={inspectedBucket.flags[flag]}>
                    {flag === 'unflagged' ? 'Unflagged' : flag === 'safe' ? 'Safe' : flag === 'suspicious' ? 'Suspicious' : 'Critical'} {inspectedBucket.flags[flag].toLocaleString()}
                  </span>
                {/each}
              {:else if inspectedTags}
                {#each inspectedTags as {tag, count}, index (tag)}
                  <span class="timeline-detail-count tag-swatch" data-tag={tag ?? undefined} data-count={count}
                    data-untagged={tag === null ? 'true' : undefined} style:--tag-color={tagColor(tag, index)}>
                    {timelineTagLabel(tag)} {count.toLocaleString()}
                  </span>
                {/each}
              {/if}
            </div>
          </section>
        {/if}
        <details>
          <summary class="condition-count">Time intervals ({buckets.length})</summary>
          <ol class="bucket-list">
            {#each buckets as bucket, index (`${index}:${bucket.start}`)}
              <li><button type="button" class="analysis-row-action" title={bucketTitle(bucket, breakdown, tagBreakdown ? timelineTagCounts(tagBreakdown, index) : null)} disabled={!canSelect || bucket.count === 0}
                on:focus={() => inspectedIndex = index} on:click={() => selectBuckets(index, index)}>
                <span>{bucket.start}</span><span class="bucket-count">{bucket.count.toLocaleString()}</span>
              </button></li>
            {/each}
          </ol>
        </details>
      {:else}
        <p class="condition-count">{loading ? "Loading timeline…" : column ? "No datetime events." : "No time column selected."}</p>
        {#if histogram}<p class="condition-count">Missing {histogram.missing.toLocaleString()}, Unparseable {histogram.invalid.toLocaleString()}</p>{/if}
      {/if}
    {/if}
  </div>
{/if}

<style>
  .timeline-panel { padding: 0; min-width: 0; }
  .timeline-toolbar { display: grid; grid-template-columns: minmax(0, 1fr); gap: 7px; }
  .timeline-actions { display: flex; flex-wrap: wrap; align-items: center; gap: 4px; }
  .timeline-icon { flex: 0 0 27px; width: 27px; padding: 0; }
  .timeline-show-all { flex: 1 0 auto; white-space: nowrap; }
  .timeline-chart { width: 100%; min-width: 0; }
  .timeline-svg { width: 100%; height: 202px; background: var(--surface-weak); border: 1px solid var(--border); cursor: crosshair; touch-action: none; user-select: none; }
  .timeline-svg[aria-disabled="true"] { cursor: progress; }
  .timeline-legend { display: flex; flex-wrap: wrap; gap: 10px; font-size: 11px; margin: 6px 0; }
  .timeline-legend span::before { content: ""; display: inline-block; width: 8px; height: 8px; margin-right: 4px; background: currentColor; }
  .timeline-tag-legend span, .timeline-detail-count.tag-swatch { overflow-wrap: anywhere; white-space: pre-wrap; }
  .timeline-legend span.tag-swatch::before, .timeline-detail-count.tag-swatch::before { background: var(--tag-color); }
  .timeline-detail-count.tag-swatch::before { content: ""; display: inline-block; width: 7px; height: 7px; margin-right: 4px; }
  .timeline-total-bar { fill: var(--muted); opacity: .2; }
  .timeline-tag-marker { stroke: var(--surface-weak); stroke-width: .55; }
  .flag-safe { fill: var(--flag-safe-text); color: var(--flag-safe-text); }
  .flag-suspicious { fill: var(--flag-suspicious-text); color: var(--flag-suspicious-text); }
  .flag-critical { fill: var(--flag-critical-text); color: var(--flag-critical-text); }
  .flag-unflagged { fill: var(--muted); color: var(--muted); }
  .timeline-window-range { display: flex; flex-wrap: wrap; align-items: baseline; column-gap: 6px; color: var(--muted); font-size: 10.5px; }
  .timeline-window-range code { color: var(--fg); font: 10.5px var(--font-mono); overflow-wrap: anywhere; }
  .timeline-notice { display: flex; flex-wrap: wrap; gap: 4px 10px; margin: 0; }
  .visually-hidden { position: absolute; width: 1px; height: 1px; overflow: hidden; clip: rect(0,0,0,0); white-space: nowrap; }
  .timeline-flag-marker { stroke: var(--surface-weak); stroke-width: .7; }
  .inspection-cursor { stroke: var(--accent); stroke-width: 1; stroke-dasharray: 3 3; opacity: .7; pointer-events: none; }
  .timeline-svg:focus-visible { outline: var(--focus-ring); outline-offset: 2px; }
  .timeline-bucket-detail { margin: 6px 0; padding: 6px 0; border-block: 1px solid var(--border); }
  .timeline-detail-heading { display: flex; align-items: baseline; justify-content: space-between; gap: 8px; margin-bottom: 3px; font-size: 11px; }
  .timeline-detail-heading span { font-variant-numeric: tabular-nums; }
  .timeline-exact-bounds { display: grid; grid-template-columns: auto minmax(0, 1fr); column-gap: 7px; row-gap: 2px; margin: 0; font-size: 10.5px; }
  .timeline-exact-bounds dt { color: var(--muted); }
  .timeline-exact-bounds dd { margin: 0; overflow-wrap: anywhere; }
  .timeline-exact-bounds code { font: 10.5px var(--font-mono); }
  .timeline-detail-counts { display: flex; flex-wrap: wrap; gap: 4px 12px; min-height: 1lh; margin-top: 4px; font-size: 10.5px; font-variant-numeric: tabular-nums; }
  .bar { opacity: .85; }
  .timeline-bucket:hover .bar, .timeline-bucket.inspected .bar { opacity: 1; }
  .selection { fill: var(--accent); fill-opacity: .16; stroke: var(--accent); stroke-width: 1; pointer-events: none; }
  .axis { stroke: var(--border); stroke-width: 1; }
  .axis-label { fill: var(--muted); font-size: 11px; }
  .bucket-list { list-style: none; margin: 6px 0 0; padding: 0; max-height: 180px; overflow: auto; }
  .bucket-list li { border-top: 1px solid var(--border); }
  .bucket-list button { align-items: center; justify-content: space-between; width: 100%; gap: 8px; font-variant-numeric: tabular-nums; overflow-wrap: anywhere; }
  .bucket-count { color: var(--muted); white-space: nowrap; }
</style>
