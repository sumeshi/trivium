import assert from "node:assert/strict";
import { test } from "node:test";
import { durationLabel, durationNanos, INITIAL_SPAN_COUNT, rankedSpans } from "./panelPresentation.ts";
import { shortTimelineLabel } from "./analysis/timelineRange.ts";
import type { TimeSpan } from "./types";
import { runSvelteTest } from "../../tests/ui/headlessSvelte.ts";

const shortSpan: TimeSpan = {
  start: "2026/11/14 00:00:00.000000001 UTC",
  end: "2026/11/14 00:01:00.000000002 UTC",
  start_utc: "2026-11-14T00:00:00.000000001Z",
  end_utc: "2026-11-14T00:01:00.000000002Z",
  duration_nanos: "60000000001",
  count: 60,
};
const longSpan: TimeSpan = {
  start: "2026/11/14 00:01:00.000000002 UTC",
  end: "14 Nov 2026 09:11:00.000000003 +0900",
  start_utc: "2026-11-14T00:01:00.000000002Z",
  end_utc: "2026-11-14T00:11:00.000000003Z",
  duration_nanos: "600000000001",
  count: 600,
};

test("duration display consumes exact engine nanoseconds", () => {
  assert.equal(durationLabel(durationNanos({ duration_nanos: "1" })), "1ns");
  assert.equal(durationLabel(durationNanos({ duration_nanos: "1000000001" })), "1.000000001s");
  assert.equal(durationLabel(60_000_000_000n), "1m");
  assert.equal(durationLabel(60_999_999_999n), "1m 0.999999999s");
  assert.equal(durationLabel(90_061_120_000_000n), "1d 1h 1m 1.12s");
  assert.equal(durationLabel(durationNanos({ duration_nanos: "86400000000000" })), "1d");
  assert.equal(durationNanos({ duration_nanos: "18446744073709551615" }), 18_446_744_073_709_551_615n);
  assert.equal(durationLabel(0n), "0s");
});

test("span ranking is stable and never rewrites the source analysis", () => {
  const spans = [
    { ...shortSpan, count: 2, id: "a" },
    { ...shortSpan, count: 8, id: "b" },
    { ...shortSpan, count: 2, id: "c" },
  ];
  assert.deepEqual(rankedSpans(spans).map(span => span.id), ["b", "a", "c"]);
  assert.deepEqual(spans.map(span => span.id), ["a", "b", "c"]);
});

test("the initial span page matches exact, stable full rankings", () => {
  const spans = Array.from({ length: 93 }, (_, id) => ({
    id, count: id % 5, duration_nanos: String(18_446_744_073_709_551_600n + BigInt(id % 11)),
  }));
  spans[0].duration_nanos = "999";
  const longest = spans.slice().sort((a, b) => Number(BigInt(b.duration_nanos) - BigInt(a.duration_nanos)));
  const most = spans.slice().sort((a, b) => b.count - a.count);
  for (const [order, expected] of [["duration", longest], ["count", most], ["time", spans]] as const) {
    assert.deepEqual(rankedSpans(spans, order, true), expected.slice(0, INITIAL_SPAN_COUNT));
    assert.deepEqual(rankedSpans(spans, order), expected);
  }
});

test("longest-span sorting retains exact nanosecond differences and original endpoints", () => {
  const spans = [
    {
      start: "2026.11.14t3:4:5.123456788utc", end: "2026/11/14 12:04:05,123456789 +0900",
      start_utc: "2026-11-14T03:04:05.123456788Z", end_utc: "2026-11-14T03:04:05.123456789Z",
      duration_nanos: "1", count: 1,
    },
    {
      start: "2026.11.14t3:4:5.123456788utc", end: "14 NOV 2026 03:04:05.123456790 UTC",
      start_utc: "2026-11-14T03:04:05.123456788Z", end_utc: "2026-11-14T03:04:05.123456790Z",
      duration_nanos: "2", count: 1,
    },
  ] satisfies TimeSpan[];
  const original = structuredClone(spans);
  const ranked = rankedSpans(spans, "duration");
  assert.equal(ranked[0], spans[1]);
  assert.equal(ranked[1], spans[0]);
  assert.deepEqual(spans, original);
  assert.deepEqual(rankedSpans(spans, "time"), spans);
});

test("flexible and long padded timestamp labels do not affect engine duration ranking", () => {
  const padding = "\t \u0085\u2002".repeat(50);
  const spans = [
    { ...shortSpan, start: `${padding}${shortSpan.start}${padding}`, end: `${padding}${shortSpan.end}${padding}` },
    longSpan,
  ];
  const original = structuredClone(spans);
  assert.equal(durationNanos(spans[0]), 60_000_000_001n);
  assert.equal(rankedSpans(spans, "duration")[0], spans[1]);
  assert.deepEqual(spans, original);
  assert.equal(shortTimelineLabel(spans[0].start), spans[0].start);
});

test("mounted time spans page through ranked results and filter by UTC bounds while retaining raw labels", () => runSvelteTest(String.raw`
const rawStart='2026/11/14 12:04:05,123456788 +0900';
const rawEnd='14 NOV 2026 03:04:05.123456789 UTC';
const span={start:rawStart,end:rawEnd,
 start_utc:'2026-11-14T03:04:05.123456788Z',end_utc:'2026-11-14T03:04:05.123456789Z',
 duration_nanos:'1',count:2};
const calls=[];
globalThis.__workspace={filterByRange:(...args)=>calls.push(args),columnLabels:writable(new Map([['c000001','EventTime']]))};
const List=await compileHeadless('analysis/TimeSpanList');
const list=await mountHeadless(List,{column:'c000001',spans:[span],kind:'session'});
try{
 await tick();
 const state=list.$capture_state();
 assert.equal(state.sorted[0].start,rawStart);
 assert.equal(state.sorted[0].end,rawEnd);
 assert.equal(state.shortTimelineLabel(state.sorted[0].start),rawStart);
 assert.equal(state.shortTimelineLabel(state.sorted[0].end),rawEnd);
 assert.equal(state.durationLabel(state.durationNanos(state.sorted[0])),'1ns');
 assert.match(state.spanTitle(span,'1ns'),/^Filter EventTime /);
 assert.match(state.spanTitle({...span,end:rawStart,end_utc:span.start_utc,duration_nanos:'0',count:1},'0s'),/all events at this instant \(EventTime,/);
 state.selectSpan(state.sorted[0]);
 assert.deepEqual(calls,[['c000001',span.start_utc,span.end_utc,'time-analysis']]);
 assert.equal(span.start,rawStart);assert.equal(span.end,rawEnd);

 const spans=Array.from({length:83},(_,i)=>({...span,count:i+1}));
 list.$set({spans});
 list.$inject_state({pager:{showPage(){}}});
 await tick();
 const move=async step=>{list.$capture_state().movePage(step);await tick();};
 const counts=()=>list.$capture_state().page.map(item=>item.count);
 const all=[...counts()];
 await move(1);all.push(...counts());
 await move(1);all.push(...counts());
 assert.deepEqual(all,spans.map(item=>item.count).reverse(),'the initial ranking and later pages cover each span once');
 await move(-1);assert.equal(counts()[0],63);
 await move(-1);assert.equal(counts()[0],83);
 await move(1);
 list.$inject_state({order:'time'});list.$capture_state().resetPage();await tick();
 assert.equal(counts()[0],1,'a new order begins on the first page');
}finally{list.$destroy();}
const gap=${JSON.stringify(shortSpan)};
const gaps=await mountHeadless(List,{column:'c000001',spans:[gap],kind:'gap'});
try{
 const state=gaps.$capture_state();
 const duration=state.durationLabel(state.durationNanos(gap));
 assert.equal(duration,'1m 0.000000001s');
 assert.ok(state.spanTitle(gap,duration).includes(duration+' elapsed'));
}finally{gaps.$destroy();}
`));
