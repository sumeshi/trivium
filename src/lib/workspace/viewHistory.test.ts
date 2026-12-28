import assert from "node:assert/strict";
import { test } from "node:test";
import { get } from "svelte/store";
import { createViewHistory } from "../stores/viewHistory.ts";
import type { EditorFormatCondition, EditorGroup } from "../stores/condition.ts";
import { createConditionState, presetCondition } from "../stores/condition.ts";

const empty = (): EditorGroup => ({ type: "group", id: "root", kind: "and", collapsed: false, children: [] });
const filtered = (): EditorGroup => ({ ...empty(), children: [
  { type: "condition", id: "rule", column: "c1", op: "eq", value: "evidence", negated: false },
] });

test("history captures the last scroll before snapshots, value edits and Back/Forward", () => {
  const history = createViewHistory();
  history.setHistoryProject("case");
  history.resetHistory(empty(), 0);
  history.recordAppliedCondition(17, filtered(), 0);
  for (const row of [20, 40, 73]) history.rememberOffset(row);
  assert.equal(history.snapshotHistory().entries[1].offset, 73);
  history.rememberOffset(90);
  history.recordAppliedCondition(90, filtered(), 0);
  assert.equal(history.snapshotHistory().entries.length, 2);
  assert.equal(history.snapshotHistory().entries[1].offset, 90);
  history.rememberOffset(123);
  history.goBack();
  assert.equal(get(history.historyRestore)?.offset, 17);
  history.goForward();
  assert.equal(get(history.historyRestore)?.offset, 123);
});

test("history reset and tab restore discard offsets from the previous history", () => {
  const history = createViewHistory();
  history.rememberOffset(1000);
  history.resetHistory(empty(), 7);
  assert.equal(history.snapshotHistory().entries[0].offset, 7);
  const saved = history.snapshotHistory();
  history.rememberOffset(2000);
  history.restoreHistory(saved);
  assert.deepEqual(history.snapshotHistory(), saved);
});

test("replacing a saved format definition keeps the previous matcher in history", () => {
  const conditions = createConditionState();
  const history = createViewHistory();
  const oldFormat = { id: "local-pattern", name: "Local pattern", pattern: "old",
    examples: [{ text: "old", values: ["old"] }] };
  conditions.filterByFormat(["c1"], oldFormat, "old");
  conditions.addPatternSnippet({ ...oldFormat, examples: [] });
  const previous = structuredClone(get(conditions.conditionTree));
  history.resetHistory(previous, 19);
  oldFormat.examples[0].values[0] = "changed";
  assert.deepEqual(get(conditions.conditionTree), previous);
  const id = previous.children[0].id;
  // The catalog can update a definition without changing its stable ID.
  conditions.patchFormatCondition(id, { format: { ...oldFormat, pattern: "new" }, equals: undefined });
  history.recordAppliedCondition(19, get(conditions.conditionTree), 0);
  assert.equal(get(history.canGoBack), true);
  history.goBack();
  const restored = get(history.historyRestore)!.tree;
  assert.deepEqual(restored, previous);
  const rule = restored.children[0];
  assert.equal(rule.type, "format");
  rule.format.examples![0].values.pop();
  restored.snippets![0].format.examples!.push({ text: "other", values: [] });
  assert.deepEqual(history.snapshotHistory().entries[0].condition, previous);
  assert.equal(get(history.historyRestore)?.offset, 19);
});

test("nested rules share unchanged columns only inside history and keep reordered columns as a new step", () => {
  const history = createViewHistory();
  const rule: EditorFormatCondition = {
    type: "format", id: "rule", format: { id: "local", name: "Local", pattern: "x" },
    columns: ["a", "b"], negated: false,
  };
  const tree: EditorGroup = { ...empty(), children: [{ ...empty(), id: "nested", children: [rule] }] };
  const columns = (root: EditorGroup) => {
    const group = root.children[0];
    assert.equal(group.type, "group");
    const match = group.children[0];
    assert.equal(match.type, "format");
    return match.columns;
  };
  history.resetHistory(tree, 0);
  rule.negated = true;
  history.recordAppliedCondition(0, tree, 0);
  const [first, second] = history.snapshotHistory().entries;
  assert.equal(columns(first.condition), columns(second.condition));
  rule.columns.reverse();
  history.recordAppliedCondition(0, tree, 0);
  assert.equal(history.snapshotHistory().index, 2);
  history.goBack();
  const restored = columns(get(history.historyRestore)!.tree);
  assert.deepEqual(restored, ["a", "b"]);
  restored.pop();
  assert.deepEqual(columns(first.condition), ["a", "b"]);
  history.goForward();
  assert.deepEqual(columns(get(history.historyRestore)!.tree), ["b", "a"]);
});

test("history shares unchanged preset values without sharing the editor's mutable list", () => {
  const history = createViewHistory();
  const tree = presetCondition({ column: "c1", op: "in", values: ["a,b", "c"], negated: false });
  assert.ok(tree);
  const values = (root: EditorGroup) => {
    const rule = root.children[0];
    assert.equal(rule.type, "condition");
    return rule.sourceValues!;
  };
  history.resetHistory(tree, 0);
  tree.children.push(...filtered().children);
  history.recordAppliedCondition(0, tree, 0);
  const [first, second] = history.snapshotHistory().entries;
  assert.equal(values(first.condition), values(second.condition));
  assert.notEqual(values(first.condition), values(tree));

  // Different literal boundaries can produce the same comma-separated text.
  values(tree).splice(0, 2, "a", "b,c");
  history.recordAppliedCondition(0, tree, 0);
  history.goBack();
  const restored = values(get(history.historyRestore)!.tree);
  assert.deepEqual(restored, ["a,b", "c"]);
  restored.pop();
  assert.deepEqual(values(first.condition), ["a,b", "c"]);
  history.goForward();
  assert.deepEqual(values(get(history.historyRestore)!.tree), ["a", "b,c"]);
});

test("format validation and exact-value mode changes are structural while value typing is coalesced", () => {
  const conditions = createConditionState();
  const history = createViewHistory();
  conditions.filterByFormat(["c1"], {
    id: "address", name: "Address", pattern: "[0-9.]+",
  });
  const id = get(conditions.conditionTree).children[0].id;
  history.resetHistory(get(conditions.conditionTree), 0);
  conditions.patchFormatCondition(id, { format: {
    id: "address", name: "Address", pattern: "[0-9.]+", validation: "ipv4-like",
  } });
  history.recordAppliedCondition(8, get(conditions.conditionTree), 0);
  conditions.patchFormatCondition(id, { equals: "192" });
  history.recordAppliedCondition(3, get(conditions.conditionTree), 0);
  conditions.patchFormatCondition(id, { equals: "192.0.2.1" });
  history.recordAppliedCondition(4, get(conditions.conditionTree), 0);
  assert.equal(history.snapshotHistory().entries.length, 3);
  history.goBack();
  conditions.restoreViewConditions(get(history.historyRestore)!.tree);
  const restored = get(conditions.conditionPayload);
  assert.ok(restored && "format" in restored);
  assert.equal(restored.format.validation, "ipv4-like");
  assert.equal(restored.equals, undefined, "Back restores the all-matching-values mode");
  history.goBack();
  conditions.restoreViewConditions(get(history.historyRestore)!.tree);
  const original = get(conditions.conditionPayload);
  assert.ok(original && "format" in original);
  assert.equal(original.format.validation, undefined);
});

test("global Back and Forward restore verified group provenance so Ungroup preserves manual Rules", () => {
  const conditions = createConditionState();
  conditions.conditionTree.set(presetCondition({ kind: "or", children: [
    { column: "gate", op: "eq", values: ["keep"], negated: false },
    { column: "gate", op: "eq", values: ["other"], negated: false },
  ] })!);
  conditions.addFilterCondition("event", "eq", "1");
  const manual = structuredClone(get(conditions.conditionPayload));
  const history = createViewHistory();
  history.setHistoryProject("case");
  history.resetHistory(get(conditions.conditionTree), 0);
  const applyRestore = () => {
    const restored = get(history.historyRestore)!;
    conditions.conditionTree.set(structuredClone(restored.tree));
    conditions.restoreGroupFilter(restored.groupFilter);
  };
  const range = { start: "2026-01-01T00:00:00Z", end: "2026-01-02T00:00:00Z" };
  conditions.filterByGroupPath(["event", "host", "time"], [
    { label: "1" },
    { label: "alpha" },
    { label: "2026-01-01", range },
  ]);
  const selected = structuredClone(get(conditions.conditionPayload));
  const provenance = conditions.snapshotGroupFilter()!;
  history.recordAppliedCondition(0, get(conditions.conditionTree), 0, provenance);
  assert.deepEqual(history.snapshotHistory().entries.at(-1)?.groupFilter, {
    ids: provenance.ids,
    selection: { columns: ["event", "host", "time"], path: [{ label: "1" }, { label: "alpha" }, { label: "2026-01-01", range }] },
  });
  provenance.ids.pop();
  provenance.selection.columns.pop();
  provenance.selection.path[2].range!.start = "changed after recording";
  provenance.selection.path[0].label = "changed after recording";
  assert.deepEqual(get(conditions.groupSelection)?.path[2].range, range);
  history.goBack(); applyRestore();
  assert.deepEqual(get(conditions.conditionPayload), manual);
  assert.equal(get(conditions.groupSelection), null);
  history.goForward(); applyRestore();
  assert.deepEqual(get(conditions.conditionPayload), selected);
  assert.equal(get(conditions.groupSelection)?.path[0].label, "1");
  const restored = get(history.historyRestore)!.groupFilter!;
  restored.selection.path[2].range!.end = "changed after restoration";
  assert.deepEqual(get(conditions.groupSelection)?.path[2].range, range);
  assert.deepEqual(history.snapshotHistory().entries.at(-1)?.groupFilter?.selection.path[2].range, range);
  conditions.clearGroupFilter();
  assert.deepEqual(get(conditions.conditionPayload), manual, "Ungroup only removes the managed predicates");

  history.goBack(); applyRestore();
  history.goForward(); applyRestore();
  const owned = conditions.snapshotGroupFilter()!;
  conditions.patchCondition(owned.ids[0], { value: "manually edited" });
  const edited = structuredClone(get(conditions.conditionPayload));
  history.recordAppliedCondition(0, get(conditions.conditionTree), 0, conditions.snapshotGroupFilter());
  assert.equal(history.snapshotHistory().entries.at(-1)?.groupFilter, undefined, "coalesced manual edits retire old provenance");
  history.goBack(); applyRestore();
  history.goForward(); applyRestore();
  assert.equal(get(conditions.groupSelection), null);
  conditions.clearGroupFilter();
  assert.deepEqual(get(conditions.conditionPayload), edited);
});
