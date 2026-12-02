import assert from "node:assert/strict";
import { test } from "node:test";
import { get } from "svelte/store";
import { createViewHistory } from "./stores/viewHistory.ts";
import type { EditorGroup } from "./stores/condition.ts";
import { createConditionState, presetCondition } from "./stores/condition.ts";
import { createWorkspaceController } from "./workspaceController.ts";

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
  const oldFormat = { schemaVersion: 1 as const, id: "local-pattern", name: "Local pattern", pattern: "old" };
  conditions.addFormatCondition("root", ["c1"], oldFormat, "old");
  const previous = structuredClone(get(conditions.conditionTree));
  history.resetHistory(previous, 19);
  const id = previous.children[0].id;
  // The catalog can update a definition without changing its stable ID.
  conditions.patchFormatCondition(id, { format: { ...oldFormat, pattern: "new" }, equals: undefined });
  history.recordAppliedCondition(19, get(conditions.conditionTree), 0);
  assert.equal(get(history.canGoBack), true);
  history.goBack();
  assert.deepEqual(get(history.historyRestore)?.tree, previous);
  assert.equal(get(history.historyRestore)?.offset, 19);
});

test("format validation and exact-value mode changes are structural while value typing is coalesced", () => {
  const conditions = createConditionState();
  const history = createViewHistory();
  conditions.addFormatCondition("root", ["c1"], {
    schemaVersion: 1, id: "address", name: "Address", pattern: "[0-9.]+",
  });
  const id = get(conditions.conditionTree).children[0].id;
  history.resetHistory(get(conditions.conditionTree), 0);
  conditions.patchFormatCondition(id, { format: {
    schemaVersion: 1, id: "address", name: "Address", pattern: "[0-9.]+", validation: "ipv4-like",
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
  conditions.filterByGroupPath(["event", "host"], [
    { label: "1", value: "1", count: 1, children: [] },
    { label: "alpha", value: "alpha", count: 1, children: [] },
  ]);
  const selected = structuredClone(get(conditions.conditionPayload));
  const provenance = conditions.snapshotGroupFilter()!;
  history.recordAppliedCondition(0, get(conditions.conditionTree), 0, provenance);
  provenance.selection.path[0].label = "changed after recording";
  history.goBack(); applyRestore();
  assert.deepEqual(get(conditions.conditionPayload), manual);
  assert.equal(get(conditions.groupSelection), null);
  history.goForward(); applyRestore();
  assert.deepEqual(get(conditions.conditionPayload), selected);
  assert.equal(get(conditions.groupSelection)?.path[0].label, "1");
  conditions.clearGroupFilter();
  assert.deepEqual(get(conditions.conditionPayload), manual, "Ungroup only removes the managed host predicate");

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

test("Make rule retires current history provenance without changing the query or scroll", () => {
  const workspace = createWorkspaceController();
  workspace.setHistoryProject("case");
  workspace.addFilterCondition("gate", "eq", "manual");
  workspace.resetHistory(get(workspace.conditionTree), 4);
  workspace.filterByGroupPath(["host"], [{ label: "alpha", value: "alpha", count: 1, children: [] }]);
  workspace.recordAppliedCondition(4, get(workspace.conditionTree), 0, workspace.snapshotGroupFilter());
  workspace.rememberOffset(88);
  const query = structuredClone(get(workspace.conditionPayload));
  workspace.makeGroupRulesEditable();
  assert.deepEqual(get(workspace.conditionPayload), query);
  const history = workspace.snapshotHistory();
  assert.equal(history.entries.length, 2);
  assert.equal(history.entries[1].offset, 88);
  assert.equal(history.entries[1].groupFilter, undefined);
  for (const navigate of [workspace.goBack, workspace.goForward]) {
    navigate();
    const restored = get(workspace.historyRestore)!;
    workspace.conditionTree.set(structuredClone(restored.tree));
    workspace.restoreGroupFilter(restored.groupFilter);
  }
  assert.equal(get(workspace.groupSelection), null, "Forward must not reclaim converted ordinary rules");
  workspace.clearGroupFilter();
  assert.deepEqual(get(workspace.conditionPayload), query);
  workspace.dispose();
});
