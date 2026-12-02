import assert from "node:assert/strict";
import test from "node:test";
import { makeNearbyWindow, nearbyFilters, nearbyMatchValue, nearbyScopeColumns, nearbyTimeColumns } from "./nearbyEvents.ts";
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

test("nearby column scope requires a complete nonblank value and adds an exact row filter", () => {
  const value = `  WS:01|"Example"  `;
  const cell = { kind: "string", text: value, truncated: false, length: value.length } as const;
  assert.equal(nearbyMatchValue(cell), value);
  assert.equal(nearbyMatchValue({ ...cell, truncated: true }), null);
  assert.equal(nearbyMatchValue({ ...cell, kind: "missing" }), null);
  assert.equal(nearbyMatchValue({ ...cell, kind: "null" }), null);
  assert.equal(nearbyMatchValue({ ...cell, text: " \r\t", length: 3 }), null);
  assert.equal(nearbyMatchValue({ ...cell, text: "", length: 0 }), null);

  const window = makeNearbyWindow(intent, "-1")!;
  const filters = nearbyFilters({ ...window, match: { columnId: "host", value } });
  assert.deepEqual(filters.condition, { kind: "and", children: [
    { column: "time", op: "ge", values: [window.start], negated: false },
    { column: "time", op: "le", values: [window.end], negated: false },
    { column: "host", op: "eq", values: [value], negated: false },
  ] });
});

test("wide nearby scope lists every source column and distinguishes repeated headers", () => {
  const columns = Array.from({ length: 4096 }, (_, index) => `c${index + 1}`);
  const labels = new Map([["c1", "Host"], ["c2", "Time"], ["c4096", "Host"]]);
  const scopes = nearbyScopeColumns(columns, labels);
  assert.equal(scopes.length, 4096);
  assert.deepEqual(scopes[0], { id: "c1", label: "Host (column 1)" });
  assert.deepEqual(scopes[1], { id: "c2", label: "Time" });
  assert.deepEqual(scopes[2], { id: "c3", label: "c3" });
  assert.deepEqual(scopes[4095], { id: "c4096", label: "Host (column 4096)" });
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
