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
    version: 1,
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

  assert.deepEqual({ version: 1, ...restored }, state);
});

test("a view saved without rules keeps the rest of the investigation settings", () => {
  const wire = stored({ condition: null, flagFilter: "all" });
  const restored = restoreView(wire, columns);

  assert.ok(restored);
  assert.deepEqual({ version: 1, ...restored, condition: null }, wire);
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
  source.filterByGroupPath([columns[0]], [{ label: "alpha", value: "alpha", count: 1, children: [] }]);
  const owned = source.snapshotGroupFilter()!;
  const wire = stored({ condition: get(source.conditionTree) as unknown as Record<string, unknown>, groupPanel: {
    open: true, columns: [columns[0]], granularities: {}, sortBy: "count", sortDirection: "desc",
    timeColumn: columns[1],
    filter: { ids: [manualId, ...owned.ids], selection: owned.selection },
  } });
  const validShape = restoreView(wire, columns)!;
  assert.equal(validShape.groupPanel?.timeColumn, columns[1]);
  const missingTime = { ...wire, groupPanel: { ...wire.groupPanel!, timeColumn: "missing" } };
  const warnings: string[] = [];
  const stale = restoreView(missingTime, columns, warnings)!;
  assert.equal(stale.groupPanel, undefined);
  assert.deepEqual(stale.condition, validShape.condition);
  assert.deepEqual(warnings, ["grouping"]);
  const restored = createConditionState();
  restored.restoreViewConditions(validShape.condition);
  restored.restoreGroupFilter(validShape.groupPanel?.filter);
  assert.deepEqual(get(restored.groupRuleIds), []);
  restored.clearGroupFilter();
  assert.deepEqual(get(restored.conditionPayload), get(source.conditionPayload));
});

test('note width restores separately from source column widths', () => {
  const wire = stored({ noteColumnWidth: 154 });
  assert.deepEqual({ version: 1, ...restoreView(wire, columns) }, wire);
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

test("malformed saved literal arrays are rejected without silently changing the rule", () => {
  for (const sourceValues of [null, "a,b", ["a", null], [1], {}]) {
    const malformed = { ...condition, children: [{ ...condition.children[0], sourceValues }] };
    assert.equal(restoreView(stored({ condition: malformed }), columns), null);
  }
});

test('display order and ISO settings restore without changing query scope', () => {
  const state = stored({ columnOrder: ['c000003', 'c000001', 'c000002'], columnFormats: { c000002: 'iso', c000003: '+09:30' } });
  assert.deepEqual({ version: 1, ...restoreView(state, columns) }, state);
  assert.deepEqual(state.searchColumns, ['c000002']);
  assert.equal(state.sortKey, 'c000001');
  const stale = { ...state, columnOrder: ['gone', 'c000002', 'c000002'], columnFormats: { gone: 'iso', c000002: 'iso' } };
  const warnings: string[] = [];
  const mapped = restoreView(stale, columns, warnings);
  assert.deepEqual(mapped?.columnOrder, ['c000002']);
  assert.deepEqual(mapped?.columnFormats, { c000002: 'iso' });
  assert.deepEqual(warnings, ['column order gone', 'column formats']);
  assert.equal(restoreView({ ...state, columnFormats: { c000001: 'future' } }, columns), null);
  assert.equal(restoreView({ ...state, columnFormats: { c000002: '+17:30' } }, columns), null);
});

test("only the current complete persisted schema is accepted", () => {
  const state = stored();
  for (const version of [undefined, null, -1, 0, 2, '1']) {
    assert.equal(restoreView({ ...state, version } as ViewState, columns), null);
  }
  for (const patch of [{ offset: 21 }, { logicalRow: undefined }, { logicalRow: -1 },
    { search: 1 }, { searchColumns: 'c000001' }, { bookmarkedOnly: 'true' }]) {
    assert.equal(restoreView({ ...state, ...patch } as ViewState, columns), null);
  }
});

test("unknown column references are excluded and reported without changing valid current fields", () => {
  const warnings: string[] = [];
  const restored = restoreView(
    {
      ...stored(),
      searchColumns: ["c000002", "removed-column"],
      hiddenColumns: ["c000003", "removed-column"],
      sortKey: "removed-column",
      columnWidths: {
        c000001: 200,
        "removed-column": 300,
      },
    },
    columns, warnings
  );

  assert.deepEqual(warnings, ["search columns removed-column", "sort column removed-column",
    "hidden columns removed-column", "column widths"]);
  assert.ok(restored);
  assert.deepEqual(restored.searchColumns, ["c000002"]);
  assert.deepEqual(restored.hiddenColumns, ["c000003"]);
  assert.equal(restored.sortKey, null);
  assert.deepEqual(restored.columnWidths, { c000001: 200 });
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
