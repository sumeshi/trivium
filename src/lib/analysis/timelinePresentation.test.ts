import assert from "node:assert/strict";
import { test } from "node:test";
import type { HistogramBucket } from "../types";
import { adjacentTimelineBucket, initialTimelineBucket, timelineAxisTicks, timelineBucketAt, timelineBucketSelection, timelineFlagMarkers, timelineTagCounts, timelineTagLabel } from "./timelinePresentation.ts";
import { parseTimelineNanos } from "./timelineRange.ts";

function bucket(flags: HistogramBucket["flags"]): HistogramBucket {
  return { start: "2026-11-12T00:00:00.000000001", end: "2026-11-12T00:00:00.000000101", end_inclusive: false,
    count: Object.values(flags).reduce((sum, count) => sum + count, 0), flags };
}

test("one annotated event stays discoverable independently of its count proportion", () => {
  const dense = bucket({ safe: 1, suspicious: 0, critical: 2, unflagged: 100_000 });
  const original = structuredClone(dense);
  assert.deepEqual(timelineFlagMarkers(dense), [{ flag: "safe", count: 1, row: 0 }, { flag: "critical", count: 2, row: 2 }]);
  assert.deepEqual(dense, original, "Presence markers must not inflate count bars or assign unflagged events to Safe");
  assert.deepEqual(timelineFlagMarkers(bucket({ safe: 0, suspicious: 0, critical: 0, unflagged: 8 })), []);
  assert.equal(initialTimelineBucket([bucket({ safe: 0, suspicious: 0, critical: 0, unflagged: 1_000_000 }), dense]), 1);
});

test("default inspection has a stable busiest-bucket fallback, including empty input", () => {
  assert.equal(initialTimelineBucket([]), null);
  assert.equal(initialTimelineBucket([bucket({ safe: 0, suspicious: 0, critical: 0, unflagged: 1 }), bucket({ safe: 0, suspicious: 0, critical: 0, unflagged: 4 })]), 1);
});

test("timeline selection sums each tag series separately from untagged events", () => {
  const breakdown = {
    series: [{ tag: "review", counts: [1, 2, 0] }, { tag: "priority", counts: [1, 0, 2] }],
    untagged: [0, 1, 4], omittedTags: 0,
  };
  assert.deepEqual(timelineTagCounts(breakdown, 0), [
    { tag: "review", count: 1 }, { tag: "priority", count: 1 }, { tag: null, count: 0 },
  ]);
  assert.deepEqual(timelineTagCounts(breakdown, 0, 1), [
    { tag: "review", count: 3 }, { tag: "priority", count: 1 }, { tag: null, count: 1 },
  ]);
});

test("timeline labels distinguish literal whitespace and reserved labels from empty or absent tags", () => {
  const tags = [null, "", " ", "review", " review ", "urgent issue", "urgent  issue", "urgent   issue",
    "Untagged", "(empty tag)", '" review "', "line\nbreak"];
  const labels = tags.map(timelineTagLabel);
  assert.equal(new Set(labels).size, tags.length);
  assert.equal(timelineTagLabel(null), "Untagged");
  assert.equal(timelineTagLabel("Untagged"), '"Untagged"');
  assert.equal(timelineTagLabel(" review "), '" review "');
  assert.equal(timelineTagLabel("urgent issue"), "urgent issue");
  assert.equal(timelineTagLabel("urgent  issue"), '"urgent  issue"');
  assert.equal(timelineTagLabel("urgent   issue"), '"urgent   issue"');
  assert.equal(timelineTagLabel("line\nbreak"), '"line\\nbreak"');
});

test("a normal drawer fits five ticks and a narrow one keeps the midpoint and exact endpoints", () => {
  const range = { min: "2026-11-12T00:00:00.000000001", max: "2026-11-12T00:00:00.000000101" };
  const narrow = timelineAxisTicks(range, 340), wide = timelineAxisTicks(range, 538);
  assert.equal(narrow.length, 3);
  assert.deepEqual(wide.map(tick => tick.position), [0, .25, .5, .75, 1]);
  assert.deepEqual(narrow.map((tick) => tick.position), [0, .5, 1]);
  assert.equal(parseTimelineNanos(narrow[1].value)! - parseTimelineNanos(range.min)!, 50n);
  assert.equal(narrow[0].secondary, ".000000001");
  assert.equal(narrow[2].secondary, ".000000101");
  assert.equal(parseTimelineNanos(wide.at(-1)!.value), parseTimelineNanos(range.max));
});

test("axis dates distinguish midnight crossings and offset values normalize only for display", () => {
  const ticks = timelineAxisTicks({ min: "2026-11-12T23:59:59.000000001Z", max: "2026-11-13T09:00:01.000000001+09:00" }, 500);
  assert.equal(ticks.length, 3);
  assert.equal(ticks[0].secondary, "2026-11-12");
  assert.equal(ticks.at(-1)!.secondary, "2026-11-13");
  assert.equal(ticks.at(-1)!.primary, "00:00:01");
  const single = timelineAxisTicks({ min: "1969-12-31T23:59:59.999999999Z", max: "1969-12-31T23:59:59.999999999Z" }, 400);
  assert.equal(single.length, 1);
  assert.equal(single[0].position, .5);
  assert.equal(single[0].secondary, ".999999999");
  assert.deepEqual(timelineAxisTicks({ min: "bad", max: "2026-11-12" }, 400), []);
});

test("subsecond tick spacing retains distinct clock labels and dates across midnight", () => {
  const range = { min: "2026-11-12T23:59:59Z", max: "2026-11-13T00:00:01Z" };
  const ticks = timelineAxisTicks(range, 800);
  assert.deepEqual(ticks.map(({ primary }) => primary), ["23:59:59", "23:59:59.5", "00:00:00", "00:00:00.5", "00:00:01"]);
  assert.deepEqual(ticks.map(({ secondary }) => secondary), ["2026-11-12", "2026-11-12", "2026-11-13", "2026-11-13", "2026-11-13"]);
});


test("a one-nanosecond window never produces duplicate keyed tick values", () => {
  const ticks = timelineAxisTicks({ min: "2026-11-12T00:00:00.000000001", max: "2026-11-12T00:00:00.000000002" }, 1000);
  assert.equal(ticks.length, 2);
  assert.equal(new Set(ticks.map((tick) => tick.value)).size, ticks.length);
});

test("quantized ticks inspect their exact instants even when pointer coordinates round to pixels", () => {
  const range = { min: "2026-11-12T00:00:00", max: "2026-11-12T00:00:00.000000003" };
  const width = 538;
  const ticks = timelineAxisTicks(range, width, 60);
  assert.deepEqual(ticks.map(tick => tick.position), [0, 1 / 3, 2 / 3, 1]);
  const offsets = ticks.map(tick => parseTimelineNanos(tick.value)! - parseTimelineNanos(range.min)!);
  assert.deepEqual(offsets, [0n, 1n, 2n, 3n]);
  for (const [index, tick] of ticks.entries()) {
    const closestPixel = Math.round(tick.x) / width;
    assert.equal(timelineBucketAt(closestPixel, 60, 3n), [0, 20, 40, 59][index]);
  }
  assert.equal(timelineBucketAt(.5, 60, 6_000_000_000n), 30);
  assert.equal(timelineBucketAt(.5, 1, 0n), 0);
  assert.equal(timelineBucketAt(.5, 0, undefined), null);
});

test("each representable instant can be selected at the center of its timeline bar", () => {
  for (const width of [300, 600, 1000]) {
    const slot = width / 60;
    for (let span = 1; span < 60; span++) {
      for (let offset = 0; offset <= span; offset++) {
        const index = Math.min(59, Math.floor(offset * 60 / span));
        const x = Math.round(index * slot + (slot - 1) / 2);
        assert.equal(timelineBucketAt(x / width, 60, BigInt(span)), index, `${width}px, ${offset}/${span}ns`);
      }
    }
  }
});

test("quantized endpoint labels stay at the instants reached by pointer inspection", () => {
  const range = { min: "2026-11-12T00:00:00", max: "2026-11-12T00:00:00.000000059" };
  const width = 300;
  const ticks = timelineAxisTicks(range, width, 60);
  const first = ticks[0], last = ticks.at(-1)!;
  assert.deepEqual([first.x, last.x], [0, width]);
  assert.equal(timelineBucketAt((first.x + 1) / width, 60, 59n), 0);
  assert.equal(timelineBucketAt((last.x - 1) / width, 60, 59n), 59);
  const ordinary = timelineAxisTicks(range, width, 3);
  assert.deepEqual([ordinary[0].x, ordinary.at(-1)!.x], [4, width - 4]);
});


test("drag readout sums exact existing bucket counts and preserves endpoint inclusion", () => {
  const a = bucket({ safe: 1, suspicious: 0, critical: 0, unflagged: 100_000 });
  const b = { ...bucket({ safe: 0, suspicious: 2, critical: 1, unflagged: 4 }), end: "2026-11-12T00:00:01.000000003", end_inclusive: true };
  const selected = timelineBucketSelection([a, b], 0, 1)!;
  assert.equal(selected.start, a.start);
  assert.equal(selected.end, b.end);
  assert.equal(selected.end_inclusive, true);
  assert.equal(selected.count, a.count + b.count);
  assert.deepEqual(selected.flags, { safe: 1, suspicious: 2, critical: 1, unflagged: 100_004 });
  assert.equal(timelineBucketSelection([a], -1, 0), null);
  assert.equal(timelineBucketSelection([a], 1, 0), null);
});

test("selection bounds retain inclusive endpoints before repeated empty intervals", () => {
  const point = "2026-11-12T00:00:00.000000001";
  const end = "2026-11-12T00:00:00.000000003";
  const flags = { safe: 0, suspicious: 0, critical: 0, unflagged: 0 };
  const empty = { start: point, end: point, end_inclusive: false, count: 0, flags };
  const occupied = { ...empty, end_inclusive: true, count: 1, flags: { ...flags, unflagged: 1 } };
  const constant = [occupied, empty, empty];
  const selected = timelineBucketSelection(constant, 0, 2)!;
  assert.deepEqual([selected.start, selected.end, selected.end_inclusive, selected.count], [point, point, true, 1]);
  const emptySelection = timelineBucketSelection(constant, 1, 2)!;
  assert.deepEqual([emptySelection.start, emptySelection.end, emptySelection.end_inclusive, emptySelection.count], [point, point, false, 0]);

  const positive = [{ ...occupied, end }, { ...empty, start: end, end }];
  const positiveSelection = timelineBucketSelection(positive, 0, 1)!;
  assert.deepEqual([positiveSelection.start, positiveSelection.end, positiveSelection.end_inclusive], [point, end, true]);
});

test("tiny ranges retain exclusive intermediate edges and inclusive final points", () => {
  const start = "2026-11-12T00:00:00.000000001";
  const end = "2026-11-12T00:00:00.000000002";
  const flags = { safe: 0, suspicious: 0, critical: 0, unflagged: 0 };
  const buckets = [
    { start, end, end_inclusive: false, count: 1, flags: { ...flags, unflagged: 1 } },
    { start: end, end, end_inclusive: false, count: 0, flags },
    { start: end, end, end_inclusive: true, count: 1, flags: { ...flags, unflagged: 1 } },
  ];
  assert.equal(adjacentTimelineBucket(buckets, 0, 1), 2);
  assert.equal(adjacentTimelineBucket(buckets, 2, -1), 0);
  assert.equal(adjacentTimelineBucket(buckets, 2, 1), 2);
  const noEvents = { ...buckets[0], count: 0, flags };
  assert.equal(adjacentTimelineBucket([noEvents, buckets[2]], 1, -1), 0);
  const partial = timelineBucketSelection(buckets, 0, 1)!;
  assert.deepEqual([partial.start, partial.end, partial.end_inclusive, partial.count], [start, end, false, 1]);
  const full = timelineBucketSelection(buckets, 0, 2)!;
  assert.deepEqual([full.start, full.end, full.end_inclusive, full.count], [start, end, true, 2]);
});
