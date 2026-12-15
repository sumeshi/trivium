import assert from "node:assert/strict";
import { test } from "node:test";
import { get } from "svelte/store";
import { createConditionState, presetCondition, type EditorTagCondition } from "../stores/condition.ts";
import { createWorkspaceController } from "../workspace/controller.ts";
import { applyPresetView } from "../presets/presetView.ts";
import { clearFilterInputs, describeCondition } from "./appliedFilterSummary.ts";
import { savedViewFromUnknown } from "../workspace/viewStateMapping.ts";
import { cloneTree } from "../workspace/viewState.ts";
import type { ConditionNode } from "../types.ts";

const tagNode = (tag: string, negated = false): ConditionNode => ({ tag, negated });
const rootTag = (state: ReturnType<typeof createConditionState>, index = 0): EditorTagCondition => {
  const node = get(state.conditionTree).children[index];
  assert.equal(node.type, "tag");
  if (node.type !== "tag") throw new Error("Expected a tag condition");
  return node;
};

test("a tag narrows the complete OR expression without rewriting text search or its column scope", () => {
  const workspace = createWorkspaceController();
  const existing: ConditionNode = { kind: "or", children: [
    { column: "c1", op: "eq", values: ["WS01"], negated: false },
    { column: "c2", op: "contains", values: ["powershell"], negated: true },
  ] };
  workspace.conditionTree.set(presetCondition(existing)!);
  workspace.search.set("error|warn -test");
  workspace.searchColumns.set(["c2"]);
  const raw = ' review:"a|b" \\ path ';
  assert.equal(workspace.addTagFilter(raw), true);
  assert.deepEqual(get(workspace.conditionPayload), { kind: "and", children: [existing, tagNode(raw)] });
  assert.equal(get(workspace.search), "error|warn -test");
  assert.deepEqual(get(workspace.searchColumns), ["c2"]);
  assert.equal(workspace.addTagFilter(raw), false);
  workspace.dispose();
});

test("tag addition is idempotent only for the same positive immediate AND child", () => {
  const state = createConditionState();
  assert.equal(state.addTagFilter(""), true);
  assert.equal(state.addTagFilter(""), false);
  assert.deepEqual(get(state.conditionPayload), tagNode(""));
  state.removeNode(rootTag(state).id);
  assert.equal(state.addTagFilter("review"), true);
  const first = rootTag(state);
  assert.equal(state.addTagFilter("review"), false);
  assert.equal(rootTag(state).id, first.id);
  assert.equal(state.addTagFilter("Review"), true, "structured tag identity is case-sensitive");
  assert.equal(state.addTagFilter(" review "), true, "edge whitespace is part of the tag");
  assert.equal(state.addTagFilter("  "), true, "stored whitespace-only tags are also literal");
  state.patchTagCondition(first.id, { negated: true });
  assert.equal(state.addTagFilter("review"), true, "a negative condition does not imply the positive one");
  assert.deepEqual(get(state.conditionPayload), { kind: "and", children: [
    tagNode("review", true), tagNode("Review"), tagNode(" review "), tagNode("  "), tagNode("review"),
  ] });

  state.conditionTree.set(presetCondition({ kind: "or", children: [tagNode("review"), tagNode("other")] })!);
  const previous = structuredClone(get(state.conditionPayload));
  assert.equal(state.addTagFilter("review"), true, "an OR branch alone does not restrict every result");
  assert.deepEqual(get(state.conditionPayload), { kind: "and", children: [previous, tagNode("review")] });
});

test("tag conditions support the same negate, move, delete and clear operations as data rules", () => {
  const workspace = createWorkspaceController();
  workspace.filterByValue("c1", "keep");
  workspace.addTagFilter("review");
  const tag = rootTag(workspace, 1);
  workspace.patchTagCondition(tag.id, { negated: true });
  workspace.moveNode(tag.id, -1);
  assert.deepEqual(get(workspace.conditionPayload), { kind: "and", children: [
    tagNode("review", true), { column: "c1", op: "in", values: ["keep"], negated: false },
  ] });
  workspace.removeNode(tag.id);
  assert.deepEqual(get(workspace.conditionPayload), { column: "c1", op: "in", values: ["keep"], negated: false });
  workspace.addTagFilter("second");
  clearFilterInputs(workspace);
  assert.equal(get(workspace.conditionPayload), null);
  workspace.dispose();
});

test("nested tag conditions and exact literal values survive portable presets and saved views", () => {
  const wire: ConditionNode = { kind: "or", children: [
    tagNode(' quoted:"a|b"\\日本語 '),
    { kind: "and", children: [tagNode("", true), tagNode("  "),
      { column: "c1", op: "eq", values: ["source"], negated: false }] },
  ] };
  const workspace = createWorkspaceController();
  applyPresetView(workspace, { condition: JSON.parse(JSON.stringify(wire)), hiddenColumns: [],
    sortKey: null, sortDirection: null, unknown_columns: [] });
  assert.deepEqual(get(workspace.conditionPayload), wire);
  const condition = cloneTree(get(workspace.conditionTree));
  const saved = { version: 1, condition, search: "keep", searchColumns: [], flagFilter: "all",
    bookmarkedOnly: false, hiddenColumns: [], sortKey: null, sortDirection: "asc", columnWidths: {}, logicalRow: 7 };
  const restored = savedViewFromUnknown(JSON.parse(JSON.stringify(saved)), ["c1"]);
  assert.ok(restored);
  const target = createConditionState();
  target.restoreViewConditions(restored.condition);
  assert.deepEqual(get(target.conditionPayload), wire);
  for (const malformed of [{ tag: 1, negated: false }, { tag: "review", negated: "false" },
    { tag: "review", negated: false, id: null }]) {
    const broken = { ...saved, condition: { ...condition, children: [
      { type: "tag", id: "tag", ...malformed },
    ] } };
    assert.equal(savedViewFromUnknown(broken, ["c1"]), null);
  }
  workspace.dispose();
});

test("tag identity and negation create independent history steps and survive a tab snapshot", () => {
  const workspace = createWorkspaceController();
  workspace.resetHistory(get(workspace.conditionTree), 13);
  workspace.addTagFilter("review");
  workspace.recordAppliedCondition(13, get(workspace.conditionTree), 0);
  const positive = cloneTree(get(workspace.conditionTree));
  const tag = rootTag(workspace);
  workspace.patchTagCondition(tag.id, { negated: true });
  workspace.recordAppliedCondition(4, get(workspace.conditionTree), 0);
  const snapshot = workspace.snapshotHistory();
  assert.equal(snapshot.entries.length, 3);
  workspace.goBack();
  assert.deepEqual(get(workspace.historyRestore)?.tree, positive);
  workspace.restoreHistory(snapshot);
  workspace.goBack();
  assert.deepEqual(get(workspace.historyRestore)?.tree, positive);
  workspace.goForward();
  workspace.restoreViewConditions(get(workspace.historyRestore)!.tree);
  assert.deepEqual(get(workspace.conditionPayload), tagNode("review", true));
  const otherTag = presetCondition(tagNode("Review", true))!;
  workspace.recordAppliedCondition(0, otherTag, 0);
  assert.equal(workspace.snapshotHistory().entries.length, 4, "another exact tag is a distinct investigation step");
  workspace.dispose();
});

test("the applied rule summary identifies literal tags and their negation", () => {
  const tag = ' review:"a|b"\\日本語 ';
  assert.equal(describeCondition({ kind: "and", children: [tagNode(tag), tagNode("", true)] }, new Map()),
    `(Tag is ${JSON.stringify(tag)} AND NOT (Tag is ""))`);
});
