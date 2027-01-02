import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { get } from "svelte/store";

import { restoreView } from "./viewStateMapping.ts";
import type { EditorGroup } from "../stores/condition.ts";
import { createConditionState, presetCondition } from "../stores/condition.ts";
import type { ViewState } from "../types.ts";

const condition = {
  type: "group",
  id: "root",
  kind: "and",
  collapsed: false,
  children: [
    {
      type: "condition",
      id: "leaf-1",
      column: "c000001",
      op: "eq",
      value: "WS01",
      negated: false,
    },
  ],
} satisfies EditorGroup;

const columns = ["c000001", "c000002", "c000003"];

function stored(overrides: Partial<ViewState> = {}): ViewState {
  return {
    condition,
    search: "powershell",
    searchColumns: ["c000002"],
    flagFilter: "suspicious",
    bookmarkedOnly: true,
    hiddenColumns: ["c000003"],
    sortKey: "c000001",
    sortDirection: "desc",
    columnWidths: { c000001: 176.5, c000002: 320 },
    logicalRow: 12,
    ...overrides,
  };
}

test("current view DTO restores search, search columns, flag filter, widths and row", () => {
  const state = stored();
  const restored = restoreView(state, columns);

  assert.deepEqual(restored, state);
});

test("a view saved without rules keeps the rest of the investigation settings", () => {
  const wire = stored({ condition: null, flagFilter: "all" });
  const restored = restoreView(wire, columns);

  assert.ok(restored);
  assert.deepEqual({ ...restored, condition: null }, wire);
  assert.deepEqual(restored.condition.children, []);
  const state = createConditionState();
  state.restoreViewConditions(restored.condition);
  assert.equal(get(state.conditionPayload), null);
  assert.equal(restoreView({ ...wire, condition: { type: "group" } }, columns), null);
  assert.equal(restoreView({ ...wire, flagFilter: "future" as never }, columns), null);
});

test("invalid stored group settings cannot claim unrelated rules or widen the saved filter", () => {
  const source = createConditionState();
  source.filterByValue(columns[0], "manual");
  const manualId = get(source.conditionTree).children[0].id;
  source.filterByGroupPath([columns[0]], [{ label: "alpha" }]);
  const owned = source.snapshotGroupFilter()!;
  const wire = stored({ condition: get(source.conditionTree) as unknown as Record<string, unknown>, groupPanel: {
    open: true, columns: [columns[0]], granularities: {}, sortBy: "count", sortDirection: "desc",
    timeColumn: columns[1],
    filter: { ids: [manualId, ...owned.ids], selection: owned.selection },
  } });
  const validShape = restoreView(wire, columns)!;
  assert.equal(validShape.groupPanel?.timeColumn, columns[1]);
  const missingTime = { ...wire, groupPanel: { ...wire.groupPanel!, timeColumn: "missing" } };
  assert.equal(restoreView(missingTime, columns), null);
  const restored = createConditionState();
  restored.restoreViewConditions(validShape.condition);
  restored.restoreGroupFilter(validShape.groupPanel?.filter);
  assert.deepEqual(get(restored.groupRuleIds), []);
  restored.clearGroupFilter();
  assert.deepEqual(get(restored.conditionPayload), get(source.conditionPayload));
});

test('note width restores separately from source column widths', () => {
  const wire = stored({ noteColumnWidth: 154 });
  assert.deepEqual(restoreView(wire, columns), wire);
  assert.deepEqual(wire.columnWidths, { c000001: 176.5, c000002: 320 });
  for (const invalid of [null, -10, 0, '154', Infinity]) {
    assert.equal(restoreView({ ...wire, noteColumnWidth: invalid as never }, columns), null);
  }
  assert.equal(restoreView(stored(), columns)?.noteColumnWidth, undefined);
});

test("preset literal arrays survive engine view JSON and saved-view restoration", () => {
  for (const column of [columns[0], ""]) for (const values of [[], [""], ["alice,bob", " carol ", ""]]) {
    const literal = { column, op: "in" as const, values, negated: true };
    const tree = presetCondition(literal)!;
    const wire = JSON.parse(JSON.stringify(stored({ condition: tree as unknown as Record<string, unknown> })));
    const restored = restoreView(wire, columns);
    assert.ok(restored);
    const state = createConditionState();
    state.conditionTree.set(restored.condition);
    assert.deepEqual(get(state.conditionPayload), literal);
  }
});

test("tab rules only restore while their columns still exist", () => {
  const group = { ...condition, id: "nested" };
  for (const rule of [
    { ...group, children: [{ ...condition.children[0], column: "removed" }] },
    { type: "format", id: "pattern", columns: [columns[0], "removed"], negated: false,
      format: { id: "a", name: "A", pattern: "a" } },
    { ...group, period: { owner: "timeline", column: "removed", start: "a", end: "b" } },
  ]) {
    const view = stored({ condition: { ...condition, children: [rule] } });
    assert.deepEqual(restoreView(view, [...columns, "removed"]), view);
    assert.equal(restoreView(view, columns), null);
  }
});

test("malformed saved literal arrays are rejected without silently changing the rule", () => {
  for (const sourceValues of [null, "a,b", ["a", null], [1], {}]) {
    const malformed = { ...condition, children: [{ ...condition.children[0], sourceValues }] };
    assert.equal(restoreView(stored({ condition: malformed }), columns), null);
  }
});

test('display order and ISO settings restore without changing query scope', () => {
  const state = stored({ columnOrder: ['c000003', 'c000001', 'c000002'], columnFormats: { c000001: 'percent', c000002: 'iso', c000003: '+09:30' } });
  assert.deepEqual(restoreView(state, columns), state);
  assert.deepEqual(state.searchColumns, ['c000002']);
  assert.equal(state.sortKey, 'c000001');
  const stale = { ...state, columnOrder: ['gone', 'c000002', 'c000002'], columnFormats: { gone: 'iso', c000002: 'iso' } };
  assert.equal(restoreView(stale, columns), null);
  assert.equal(restoreView({ ...state, columnFormats: { c000001: 'future' } }, columns), null);
  assert.equal(restoreView({ ...state, columnFormats: { c000002: '+17:30' } }, columns), null);
});

test("only the current complete persisted schema is accepted", () => {
  const state = stored();
  for (const patch of [{ logicalRow: undefined }, { logicalRow: -1 },
    { search: 1 }, { searchColumns: 'c000001' }, { bookmarkedOnly: 'true' },
    { searchJoinOrder: 'c000001' }, { searchJoinOrder: [columns[1], columns[1]] },
    { searchColumns: [...columns], searchJoinOrder: [columns[1], columns[0]] }]) {
    assert.equal(restoreView({ ...state, ...patch } as ViewState, columns), null);
  }
});

test("an unreadable condition tree is reported instead of silently emptied", () => {
  assert.equal(
    restoreView(stored({ condition: { type: "group" }, search: "x" }), columns),
    null
  );
});

test("an unsupported flag filter is rejected without widening the saved result", () => {
  const restored = restoreView(
    {
      ...stored(),
      flagFilter: "removed-value" as never,
    },
    columns
  );
  assert.equal(restored, null);
});

test("canonical composite flags restore from the current DTO", () => {
  for (const flagFilter of ["safe|critical|none", "safe|suspicious|critical|none", "none", "all", "empty"] as const) {
    const state = stored({ flagFilter });
    assert.equal(restoreView(state, columns)?.flagFilter, flagFilter);
  }
  const malformed = { ...stored(), flagFilter: "safe|future" as never };
  assert.equal(restoreView(malformed, columns), null);
});

test("saved conditions match engine validation and preserve every editor field", () => {
  const cases = JSON.parse(readFileSync(new URL("../../../tests/fixtures/view_conditions.json", import.meta.url), "utf8"));
  for (const { valid, ...fields } of cases) {
    const tree = { ...condition, ...fields } as EditorGroup;
    const wire = JSON.parse(JSON.stringify(stored({ condition: tree as unknown as Record<string, unknown> })));
    const restored = restoreView(wire, columns);
    assert.equal(restored !== null, valid, JSON.stringify(fields));
    if (!valid) continue;
    assert.deepEqual(restored!.condition, tree, JSON.stringify(fields));
    const state = createConditionState();
    state.restoreViewConditions(restored!.condition);
    assert.deepEqual(get(state.conditionTree), tree, "restored editor tree keeps " + JSON.stringify(fields));
    assert.deepEqual(JSON.parse(JSON.stringify(get(state.conditionTree))), tree);
  }
});
