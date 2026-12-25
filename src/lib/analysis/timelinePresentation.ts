import type { HistogramBucket } from "../types";
import type { HistogramTagBreakdown } from "../generated/engine";
import { formatTimelineNanos, parseTimelineNanos } from "./timelineRange.ts";
import type { TimelineRange } from "./timelineRange";
import { tagLabel } from "../filters/tagSearch.ts";

export const TIMELINE_MARKER_FLAGS = ["safe", "suspicious", "critical"] as const;

/** Presence indicators are separate from the proportional count bars. */
export function timelineFlagMarkers(bucket: HistogramBucket) {
  return TIMELINE_MARKER_FLAGS.flatMap((flag, row) =>
    bucket.flags[flag] > 0 ? [{ flag, count: bucket.flags[flag], row }] : []);
}

export const timelineTagLabel = (tag: string | null) => tag === null ? "Untagged"
  : tag === "Untagged" ? JSON.stringify(tag) : tagLabel(tag);

/** Each series counts distinct rows with that tag; one row can appear in more than one series. */
export function timelineTagCounts(breakdown: HistogramTagBreakdown, low: number, high = low) {
  const tagCount = (counts: readonly number[]) => low === high ? (counts[low] ?? 0)
    : counts.slice(low, high + 1).reduce((sum, count) => sum + count, 0);
  return [
    ...breakdown.series.map(({ tag, counts }) => ({ tag, count: tagCount(counts) })),
    { tag: null, count: tagCount(breakdown.untagged) },
  ];
}

/** A constant range has one inclusive interval, followed by empty intervals at the same instant. */
export function timelinePlotBuckets(buckets: readonly HistogramBucket[]): readonly HistogramBucket[] {
  const first = buckets[0];
  return first?.start && first.start === buckets.at(-1)?.end ? buckets.slice(0, 1) : buckets;
}

export function adjacentTimelineBucket(buckets: readonly HistogramBucket[], current: number, step: -1 | 1): number {
  for (let index = current + step; index >= 0 && index < buckets.length; index += step) {
    const bucket = buckets[index];
    if (bucket.start !== bucket.end || bucket.end_inclusive) return index;
  }
  return current;
}

/** Start with an annotated bucket when possible, otherwise the busiest bucket. */
export function initialTimelineBucket(buckets: readonly HistogramBucket[]): number | null {
  const flagged = buckets.findIndex((bucket) => TIMELINE_MARKER_FLAGS.some((flag) => bucket.flags[flag] > 0));
  if (flagged >= 0) return flagged;
  if (buckets.length === 0) return null;
  return buckets.reduce((best, bucket, index) => bucket.count > buckets[best].count ? index : best, 0);
}

/** Aggregate at most the displayed buckets for an exact drag-selection readout. */
export function timelineBucketSelection(buckets: readonly HistogramBucket[], low: number, high: number): HistogramBucket | null {
  if (!Number.isInteger(low) || !Number.isInteger(high) || low < 0 || high < low || high >= buckets.length) return null;
  const selected = buckets.slice(low, high + 1);
  const last = selected.at(-1)!;
  return {
    start: selected[0].start, end: last.end,
    // Empty repeated intervals cannot remove an endpoint included earlier in
    // the selection, as occurs after the first bucket of a constant range.
    end_inclusive: selected.some(bucket => bucket.end === last.end && bucket.end_inclusive),
    count: selected.reduce((sum, bucket) => sum + bucket.count, 0),
    flags: {
      safe: selected.reduce((sum, bucket) => sum + bucket.flags.safe, 0),
      suspicious: selected.reduce((sum, bucket) => sum + bucket.flags.suspicious, 0),
      critical: selected.reduce((sum, bucket) => sum + bucket.flags.critical, 0),
      unflagged: selected.reduce((sum, bucket) => sum + bucket.flags.unflagged, 0),
    },
  };
}

export function timelineDomain(range: TimelineRange | null) {
  if (!range) return null;
  const first = parseTimelineNanos(range.min), last = parseTimelineNanos(range.max);
  return first === null || last === null || last < first ? null : { first, span: last - first };
}

function isQuantizedSpan(span: bigint | undefined, bucketCount: number): span is bigint {
  return span !== undefined && span > 0n && span < BigInt(bucketCount);
}

/** Snap to the nearest instant only in slots with no representable timestamp. */
export function timelineBucketAt(ratio: number, bucketCount: number, span: bigint | undefined): number | null {
  if (bucketCount === 0 || !Number.isFinite(ratio)) return null;
  const position = Math.min(1, Math.max(0, ratio));
  const index = Math.min(bucketCount - 1, Math.floor(position * bucketCount));
  if (!isQuantizedSpan(span, bucketCount) || index === bucketCount - 1) return index;
  const nanos = Number(span);
  const edge = (i: number) => Math.ceil(i * nanos / bucketCount);
  if (edge(index) < edge(index + 1)) return index;
  const offset = Math.round(position * nanos);
  return Math.min(bucketCount - 1, Math.floor(offset * bucketCount / nanos));
}

/** Axis positions use layout numbers; all timestamp interpolation stays bigint. */
export function timelineAxisTicks(range: TimelineRange | null, width: number, bucketCount = 0) {
  const domain = timelineDomain(range);
  if (!domain) return [];
  const { first, span } = domain;
  const subsecond = span < 1_000_000_000n;
  let count = span < 4n ? Number(span) + 1 : 5;
  while (count > 2) {
    // The edge label and half its neighbour must fit in the shortest interval.
    const step = span / BigInt(count - 1);
    const gap = !subsecond && step < 1_000_000_000n ? 190 : 115;
    if (width * Number(step) / Number(span) >= gap) break;
    count = count === 5 ? 3 : count - 1;
  }
  const fractionalClock = !subsecond && span < BigInt(count - 1) * 1_000_000_000n;
  const quantized = isQuantizedSpan(span, bucketCount);
  return Array.from({ length: count }, (_, index) => {
    const offset = count === 1 ? 0n : span * BigInt(index) / BigInt(count - 1);
    const position = count === 1 ? .5 : Number(offset) / Number(span);
    const x = position * width;
    const value = formatTimelineNanos(first + offset);
    const fraction = value.split(".")[1];
    return {
      value, position,
      x: quantized ? x : Math.min(width - 4, Math.max(4, x)),
      primary: fractionalClock ? value.slice(11) : value.slice(11, 19),
      secondary: subsecond ? `.${fraction ?? "0"}` : value.slice(0, 10),
      anchor: index === 0 && count > 1 ? "start" : index === count - 1 && count > 1 ? "end" : "middle",
    };
  });
}
