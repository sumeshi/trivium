import assert from "node:assert/strict";
import test from "node:test";
import { makeNearbyWindow, nearbyFilters, nearbyTimeColumns } from "./nearbyEvents.ts";
import { parseTimelineNanos } from "./timelineRange.ts";

const intent = { projectId: "case", rowIndex: 45, columnId: "time", minutes: 5 } as const;

test("nearby query uses the selected timeline and inclusive precise bounds over all rows", () => {
  const window = makeNearbyWindow(intent, "-1")!;
  assert.equal(window.start, "1969-12-31T23:54:59.999999999Z");
  assert.equal(window.end, "1970-01-01T00:04:59.999999999Z");
  assert.deepEqual(nearbyFilters(window), {
    search: "", searchColumns: [], flag: "all", bookmarkedOnly: false,
    condition: { kind: "and", children: [
      { column: "time", op: "ge", values: [window.start], negated: false },
      { column: "time", op: "le", values: [window.end], negated: false },
    ] },
  });
});

test("nearby windows stay within the engine's range and require a canonical timestamp", () => {
  const max = (1n << 63n) - 1n;
  const min = -(1n << 63n);
  const first = makeNearbyWindow({ ...intent, minutes: 30 }, min.toString())!;
  assert.equal(parseTimelineNanos(first.start), min);
  assert.equal(parseTimelineNanos(first.end), min + 1_800_000_000_000n);
  const last = makeNearbyWindow({ ...intent, minutes: 60 }, max.toString())!;
  assert.equal(parseTimelineNanos(last.start), max - 3_600_000_000_000n);
  assert.equal(parseTimelineNanos(last.end), max);
  assert.equal(makeNearbyWindow(intent, (max + 1n).toString()), null);
  assert.equal(makeNearbyWindow(intent, "not a timestamp"), null);
  assert.equal(makeNearbyWindow(intent, null), null);
});

test("context menus prefer the clicked timestamp column and retain the other choices", () => {
  const columns = ["Time", "User", "Received"];
  const kinds = { Time: "datetime", User: "string", Received: "datetime" } as const;
  assert.deepEqual(nearbyTimeColumns(columns, kinds, "Received"), ["Received", "Time"]);
  assert.deepEqual(nearbyTimeColumns(columns, kinds, "User"), ["Time", "Received"]);
  assert.deepEqual(nearbyTimeColumns(columns, {}), []);
  assert.deepEqual(nearbyTimeColumns(columns, kinds, "User", {
    User: { kind: "string", text: "2026-12-02T12:00:00Z", datetime_nanos: "1796212800000000000",
      length: 20, truncated: false },
  }), ["User", "Time", "Received"]);
});
