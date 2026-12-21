import assert from "node:assert/strict";
import { test } from "node:test";
import { get } from "svelte/store";
import { createConditionState, presetCondition } from "../stores/condition.ts";
import { exactMatch } from "./conditionFilters.ts";

test("cell and statistics filters share one literal even after editing its value", () => {
  const column = "message";
  const value = 'cmd: "C:\\Program Files\\tool.exe", --flag=\'a:b\'';
  for (const first of ["cell", "stats"]) {
    const state = createConditionState();
    const cell = () => state.addFilterCondition(column, "eq", value, "string");
    const stats = () => state.filterByValue(column, value, "string");
    (first === "cell" ? cell : stats)();
    const tree = get(state.conditionTree);
    cell();
    stats();
    assert.equal(get(state.conditionTree), tree);
    assert.deepEqual(get(state.conditionPayload), exactMatch(column, value, "string"));
    state.patchCondition(tree.children[0].id, { value: "1", exact: false });
    assert.deepEqual(get(state.conditionPayload), exactMatch(column, "1", "string"));
  }
});

test("repeating Filter out keeps one exclusion outside the original OR", () => {
  const state = createConditionState();
  const original = { kind: "or" as const, children: [exactMatch("host", "a"), exactMatch("host", "b")] };
  state.conditionTree.set(presetCondition(original)!);
  const exclude = () => state.addFilterCondition("code", "ne", "1", "int");
  exclude();
  const tree = get(state.conditionTree);
  exclude();
  assert.equal(get(state.conditionTree), tree);
  assert.deepEqual(get(state.conditionPayload), { kind: "and", children: [
    original, { kind: "or", children: [
      { column: "code", op: "ne", values: ["1"], negated: false },
      { column: "code", op: "kind", values: ["int"], negated: true },
    ] },
  ] });
});
