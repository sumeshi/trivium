<script lang="ts">
  import type { TimeSpan } from "../../types";
  import ResultPager from "../ResultPager.svelte";
  import { durationLabel, durationNanos, INITIAL_SPAN_COUNT, rankedSpans } from "../../panelPresentation";
  import { shortTimelineLabel } from "../../analysis/timelineRange";
  import { useWorkspace } from "../../workspace/context";
  const { columnLabels, filterByRange } = useWorkspace();

  export let column: string;
  export let spans: TimeSpan[] = [];
  export let kind: "gap" | "session" | "burst";

  let order: "count" | "duration" | "time" = kind === "gap" ? "duration" : "count";
  const nextPageSize = 50;
  let pager: ResultPager;
  let list: HTMLOListElement;
  let offset = 0;
  let previous: TimeSpan[] | null = null;
  $: if (spans !== previous) { previous = spans; offset = 0; }
  $: firstPageOnly = offset === 0;
  $: pageSize = firstPageOnly ? INITIAL_SPAN_COUNT : nextPageSize;
  $: sorted = rankedSpans(spans, order, firstPageOnly);
  $: page = sorted.slice(offset, offset + pageSize);

  function movePage(step: -1 | 1) {
    offset = step === 1 ? offset + pageSize : Math.max(0, offset - nextPageSize);
    pager.showPage(list);
  }

  function resetPage() {
    offset = 0;
    if (pager) list?.scrollIntoView({ block: "start", inline: "nearest" });
  }

  const selectSpan = (span: TimeSpan) =>
    filterByRange(column, span.start_utc, span.end_utc, "time-analysis");

  const spanTitle = (span: TimeSpan, duration: string) => {
    const label = $columnLabels.get(column) ?? column;
    const endpoints = span.start === span.end ? span.start : `${span.start} – ${span.end}`;
    if (kind === "session" && span.duration_nanos === "0") {
      return `Filter all events at this instant (${label}, ${endpoints})`;
    }
    const measure = kind === "gap" ? `${duration} elapsed`
      : `${span.count.toLocaleString()} ${span.count === 1 ? "event" : "events"}`;
    return `Filter ${label} (${endpoints}, ${measure})`;
  };
</script>

<div class="span-list-toolbar">
  {#if spans.length > INITIAL_SPAN_COUNT}
    <ResultPager bind:this={pager} label={`${kind} pages`} item={kind} move={movePage}
      {offset} {pageSize} total={spans.length} />
  {:else}
    <span>{spans.length.toLocaleString()} {kind}s</span>
  {/if}
  <select bind:value={order} on:change={resetPage} aria-label={`Sort ${kind}s`}>
    {#if kind !== "gap"}<option value="count">Most events</option>{/if}
    <option value="duration">Longest duration</option>
    <option value="time">Time order</option>
  </select>
</div>
{#if spans.length === 0}
  <p class="empty-spans">None in this result.</p>
{:else}
  <ol class="time-spans" bind:this={list} start={offset + 1}>
    {#each page as span, index (`${span.start}:${span.end}:${index}`)}
      {@const duration = durationLabel(durationNanos(span))}
      <li>
        <button
          type="button"
          class="span-row"
          title={spanTitle(span, duration)}
          on:click={() => selectSpan(span)}
        >
          <span class="span-dates"><span>{shortTimelineLabel(span.start)}</span><span>{shortTimelineLabel(span.end)}</span></span>
          <span class="span-measures">
            {#if kind !== "gap"}<strong>{span.count.toLocaleString()} <small>{span.count === 1 ? "event" : "events"}</small></strong>{/if}
            <span>{duration}</span>
          </span>
        </button>
      </li>
    {/each}
  </ol>
{/if}

<style>
  .span-list-toolbar {
    position: sticky; top: 0; z-index: 1; background: var(--surface);
    display: flex; align-items: center; justify-content: space-between; gap: 8px;
    font-size: 10px; color: var(--muted); margin: 6px 0;
  }
  .span-list-toolbar select { max-width: 145px; min-width: 0; height: 27px; font-size: 10px; }
  .time-spans, .span-row { scroll-margin-top: 34px; }
  .time-spans { list-style: none; padding: 0; margin: 0; display: grid; gap: 2px; }
  .span-row { width: 100%; display: flex; align-items: center; justify-content: space-between; gap: 8px; padding: 6px; border: 1px solid transparent; border-bottom-color: var(--border); border-radius: 2px; color: var(--fg); background: transparent; text-align: left; }
  .span-row:hover, .span-row:focus-visible { outline: none; border-color: var(--accent-border); background: var(--accent-soft); }
  .span-dates { display: grid; gap: 2px; min-width: 0; font-size: 10px; font-family: var(--font-mono); }
  .span-dates span { white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .span-dates span:last-child { color: var(--muted); }
  .span-measures { display: grid; gap: 2px; flex: 0 0 auto; max-width: 50%; text-align: right; font-size: 10px; font-variant-numeric: tabular-nums; color: var(--muted); }
  .span-measures strong { color: var(--fg); font-size: 11px; font-weight: 500; }
  .span-measures small { font-weight: 400; font-size: 9px; color: var(--muted); }
  .empty-spans { color: var(--muted); font-size: 11px; margin: 5px 0; }
</style>
