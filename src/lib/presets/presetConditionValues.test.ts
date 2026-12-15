import assert from "node:assert/strict";
import { test } from "node:test";
import { get } from "svelte/store";
import { COMPARE_OPS, conditionValues, createConditionState, presetCondition } from "../stores/condition.ts";
import type { EditorCondition } from "../stores/condition.ts";
import type { ConditionNode } from "../types.ts";
import { savedViewFromUnknown } from "../workspace/viewStateMapping.ts";

const leaf = (state: ReturnType<typeof createConditionState>) => get(state.conditionTree).children[0] as EditorCondition;

test("literal empty groups preserve their boolean identities in presets and saved editor trees", () => {
  const state = createConditionState();
  const falseRule = { kind: "or" as const, children: [] };
  const trueRule = { kind: "and" as const, children: [] };
  const rule = { column: "c1", op: "eq" as const, values: ["needle"], negated: false };
  for (const condition of [falseRule, trueRule, { kind: "and" as const, children: [rule, falseRule] },
    { kind: "or" as const, children: [rule, trueRule] }]) {
    state.conditionTree.set(presetCondition(condition)!);
    assert.deepEqual(get(state.conditionPayload), condition);
    const saved = savedViewFromUnknown({ version: 1, condition: get(state.conditionTree), search: "", searchColumns: [],
      flagFilter: "all", bookmarkedOnly: false, hiddenColumns: [], sortKey: null, sortDirection: "asc", columnWidths: {}, logicalRow: 0,
    }, ["c1"]);
    assert.ok(saved);
    state.restoreViewConditions(saved.condition);
    assert.deepEqual(get(state.conditionPayload), condition);
  }
  state.conditionTree.set(presetCondition(falseRule)!);
  state.addCondition("root", "c1");
  assert.deepEqual(get(state.conditionPayload), falseRule, "an unfinished draft does not change an explicit condition");
  state.filterByValue("c1", "needle");
  assert.deepEqual(get(state.conditionPayload), { kind: "and", children: [falseRule,
    { ...rule, op: "in" },
  ] });
});

test("preset conditions preserve every operator's literal value array, including empty arrays and text", () => {
  for (const { value: op } of COMPARE_OPS) {
    for (const values of [[], [""], ["a,b"], ["a,b", " carol ", "", "日本語", "x|y"]]) {
      for (const negated of [false, true]) {
        const condition = { column: "c1", op, values, negated };
        const state = createConditionState();
        state.conditionTree.set(presetCondition(condition)!);
        assert.deepEqual(get(state.conditionPayload), condition, JSON.stringify(condition));
        assert.deepEqual(conditionValues(leaf(state)), values);
      }
    }
  }
});

test("nested AND/OR and exact values survive repeated preset saves without aliasing", () => {
  const condition: ConditionNode = { kind: "and", children: [
    { column: "c1", op: "in", values: ["alice,bob", " carol ", ""], negated: true },
    { kind: "or", children: [
      { column: "c2", op: "eq", values: ["WS01", "WS02"], negated: false },
      { column: "c3", op: "contains", values: [], negated: false },
    ] },
  ] };
  const state = createConditionState();
  state.conditionTree.set(presetCondition(condition)!);
  assert.deepEqual(get(state.conditionPayload), condition);
  state.conditionTree.set(presetCondition(JSON.parse(JSON.stringify(get(state.conditionPayload))))!);
  assert.deepEqual(get(state.conditionPayload), condition);
  const values = conditionValues(leaf(state));
  values.push("consumer mutation");
  assert.deepEqual(get(state.conditionPayload), condition);
});

test("operator, column and NOT edits keep saved values; only an explicit value edit changes interpretation", () => {
  const state = createConditionState();
  state.conditionTree.set(presetCondition({ column: "c1", op: "eq", values: ["alice,bob", " carol ", ""], negated: false })!);
  const id = leaf(state).id;
  state.patchCondition(id, { op: "in", column: "c2", negated: true });
  assert.deepEqual(get(state.conditionPayload), { column: "c2", op: "in", values: ["alice,bob", " carol ", ""], negated: true });
  state.patchCondition(id, { value: "alice,bob, carol ", exact: false });
  assert.equal(leaf(state).sourceValues, undefined);
  assert.deepEqual(get(state.conditionPayload), { column: "c2", op: "in", values: ["alice", "bob", "carol"], negated: true });
  state.patchCondition(id, { op: "eq", value: " alice,bob " });
  assert.deepEqual(get(state.conditionPayload), { column: "c2", op: "eq", values: [" alice,bob "], negated: true });
});

test("an explicitly saved blank condition is distinct from a new unfinished text rule", () => {
  const state = createConditionState();
  state.conditionTree.set(presetCondition({ column: "c1", op: "contains", values: [""], negated: false })!);
  assert.deepEqual(get(state.conditionPayload), { column: "c1", op: "contains", values: [""], negated: false });
  state.patchCondition(leaf(state).id, { value: "" });
  assert.equal(get(state.conditionPayload), null, "actually editing back to blank makes a text rule pending");
  state.addCondition("root", "c2");
  assert.equal(get(state.conditionPayload), null);
});

test("a restored unscoped rule uses Search in and stays active when its value is edited", () => {
  const state = createConditionState();
  const rule = { column: "", op: "contains" as const, values: ["powershell"], negated: false };
  state.conditionTree.set(presetCondition(rule)!);
  assert.deepEqual(get(state.conditionPayload), rule);
  state.patchCondition(leaf(state).id, { value: "notepad" });
  assert.deepEqual(get(state.conditionPayload), { ...rule, values: ["notepad"] });
  state.addCondition("root", "");
  const draft = get(state.conditionTree).children[1] as EditorCondition;
  state.patchCondition(draft.id, { value: "unfinished" });
  assert.deepEqual(get(state.conditionPayload), { ...rule, values: ["notepad"] });
  state.patchCondition(leaf(state).id, { column: "c1" });
  assert.deepEqual(get(state.conditionPayload), { ...rule, column: "c1", values: ["notepad"] });
});
