import assert from "node:assert/strict";
import { test } from "node:test";
import { buildVirtualRows } from "./renderSlots.ts";
import { normalizeRow } from "./state.ts";

test("scrolling reuses departing DOM slots and preserves every retained logical item", () => {
  const cache = new Map(), positions = new Map();
  let window = buildVirtualRows(0, 40, cache, positions);
  const allocated = new Set(window.map((entry) => entry.slot));
  for (let step = 1; step <= 1800; step += 1) {
    const start = step <= 900 ? step : 1800 - step;
    const previous = new Map(window.map((entry) => [entry.position, entry]));
    window = buildVirtualRows(start, start + 40, cache, positions, window);
    assert.equal(new Set(window.map((entry) => entry.slot)).size, 40);
    for (const [index, entry] of window.entries()) {
      assert.equal(entry.position, start + index);
      assert.ok(allocated.has(entry.slot), "Scrolling a fixed-size window must not allocate another DOM key");
      if (previous.has(entry.position)) assert.equal(entry, previous.get(entry.position));
    }
  }
});

test("recycling grows and shrinks with the viewport while retaining a focused item", () => {
  const cache = new Map(), positions = new Map();
  const initial = buildVirtualRows(60, 67, cache, positions);
  const focused = initial[0];
  const moved = buildVirtualRows(57, 70, cache, positions, initial);
  assert.equal(moved[3], focused);
  assert.equal(new Set(moved.map((entry) => entry.slot)).size, 13);
  const smaller = buildVirtualRows(59, 61, cache, positions, moved);
  assert.equal(smaller[1], focused);
  assert.deepEqual(smaller.map((entry) => entry.position), [59, 60]);
  assert.deepEqual(buildVirtualRows(0, 0, cache, positions, smaller), []);
});

test("annotation and sort changes replace row data without moving the position's DOM key", () => {
  const first = normalizeRow({ row_index: 42, cells: {}, flag: "safe", memo: "", tags: [], bookmarked: false });
  const other = { ...first, row_index: 0 };
  const cache = new Map([[42, first], [0, other]]);
  const positions = new Map([[5, 42], [6, 0]]);
  const initial = buildVirtualRows(5, 7, cache, positions);
  assert.equal(buildVirtualRows(5, 7, cache, positions, initial), initial);
  const updated = { ...first, flag: "critical" as const };
  cache.set(42, updated);
  const next = buildVirtualRows(5, 7, cache, positions, initial);
  assert.equal(next[0].slot, initial[0].slot);
  assert.equal(next[0].row, updated);
  assert.notEqual(next[0], initial[0]);
  assert.equal(next[1], initial[1]);
  const sorted = buildVirtualRows(5, 7, cache, new Map([[5, 0], [6, 42]]), next);
  assert.equal(sorted[0].row, other);
  assert.equal(sorted[1].row, updated);
  assert.deepEqual(sorted.map(item => item.slot), next.map(item => item.slot));
});
