import assert from "node:assert/strict";
import test from "node:test";
import { get } from "svelte/store";
import { appendEmptyColumnRule } from "../filters/appliedFilterSummary.ts";
import { createConditionState, presetCondition } from "../stores/condition.ts";
import { restoreView } from "../workspace/viewStateMapping.ts";
import type { EditorCondition, EditorGroup } from "../stores/condition.ts";
import type { ConditionNode } from "../types";

const host: ConditionNode = { column: "Host", op: "eq", values: ["WS01"], negated: false };
const event: ConditionNode = { column: "EventID", op: "eq", values: ["4624"], negated: false };
const match = (column: string, value: string): ConditionNode => ({ column, op: "eq", values: [value], negated: false });
const range = (column: string, start: string, end: string): ConditionNode => ({ kind: "and", children: [
  { column, op: "ge", values: [start], negated: false },
  { column, op: "le", values: [end], negated: false },
] });
const rangeGroup = (state: ReturnType<typeof createConditionState>, index = 0) => {
  const node = get(state.conditionTree).children[index];
  assert.equal(node.type, "group");
  return node as EditorGroup;
};

test("cell actions and statistics use the type and the entire literal value", () => {
  const state = createConditionState();
  const type = { column: "code", op: "kind", values: ["string"], negated: false };
  state.filterByValue("code", "1", "string");
  assert.deepEqual(get(state.conditionPayload), { kind: "and", children: [match("code", "1"), type] });
  const original: ConditionNode = { kind: "or", children: [host, event] };
  state.conditionTree.set(presetCondition(original)!);
  state.addFilterCondition("code", "ne", "1", "string");
  assert.deepEqual(get(state.conditionPayload), { kind: "and", children: [
    original, { kind: "or", children: [
      { column: "code", op: "ne", values: ["1"], negated: false }, { ...type, negated: true },
    ] },
  ] });
  state.conditionTree.set(presetCondition({ column: "code", op: "eq", values: ["a,b"], negated: false })!);
  state.patchCondition(get(state.conditionTree).children[0].id, { op: "kind" });
  assert.deepEqual(get(state.conditionPayload), type);
});

test("statistics drilldowns AND the existing rules, preserving NOT and literal arrays", () => {
  const state = createConditionState();
  const existing: ConditionNode = { kind: "and", children: [host,
    { column: "message", op: "contains", values: ['a,b', '"quoted"', ""], negated: true }] };
  const original = presetCondition(existing)!;
  state.conditionTree.set(original);
  const originalSnapshot = structuredClone(original);
  const selected = 'C:\\logs\\user: alice,bob';
  state.filterByValue("path", selected);
  assert.deepEqual(get(state.conditionPayload), { kind: "and", children: [...existing.children, match("path", selected)] });
  assert.deepEqual(original, originalSnapshot, "the existing editor tree is not mutated");
  assert.equal(original.children.length, 2);
});

test("repeated statistics values narrow OR once and keep exact literals distinct", () => {
  const state = createConditionState();
  const existing: ConditionNode = { kind: "or", children: [match("user", "a,b"), event] };
  state.conditionTree.set(presetCondition(existing)!);
  state.filterByValue("user", "a,b");
  state.filterByValue("user", "a,b");
  state.filterByValue("host", "");
  state.filterByValue("host", "");
  assert.deepEqual(get(state.conditionPayload), {
    kind: "and", children: [existing, match("user", "a,b"), match("host", "")],
  });
});

test("timeline ranges preserve prior AND/OR rules and use only ordered comparisons", () => {
  for (const kind of ["and", "or"] as const) {
    const state = createConditionState();
    const existing: ConditionNode = { kind, children: [host, event] };
    state.conditionTree.set(presetCondition(existing)!);
    state.filterByRange("Timestamp", "2026-11-14T00:00:00.000000001Z", "2026-11-14T01:00:00.000000009Z");
    assert.deepEqual(get(state.conditionPayload), { kind: "and", children: [
      ...(kind === "and" ? existing.children : [existing]),
      range("Timestamp", "2026-11-14T00:00:00.000000001Z", "2026-11-14T01:00:00.000000009Z"),
    ] });
  }
});

test("adjusting a timeline range updates only its own group after other drilldowns and edits", () => {
  const state = createConditionState();
  state.conditionTree.set(presetCondition(host)!);
  const hostId = (get(state.conditionTree).children[0] as EditorCondition).id;
  state.filterByRange("Timestamp", "start-1", "end-1");
  state.filterByValue("EventID", "4624");
  state.filterByGroupPath(["user"], [{ label: "alice" }]);
  let ruleId = "";
  state.conditionTree.update(root => {
    const added = appendEmptyColumnRule(root, "command");
    ruleId = added.ruleId;
    return added.tree;
  });
  const untouched = rangeGroup(state, 1);
  state.patchCondition(ruleId, { value: "powershell" });
  state.patchCondition(hostId, { value: "WS02" });
  assert.equal(rangeGroup(state, 1), untouched, "editing a sibling leaves the timeline group intact");
  state.filterByRange("Timestamp", "start-2", "end-2");
  assert.deepEqual(get(state.conditionPayload), { kind: "and", children: [
    { ...host, values: ["WS02"] }, range("Timestamp", "start-2", "end-2"), match("EventID", "4624"),
    { column: "user", op: "eq", values: ["alice"], negated: false },
    { column: "command", op: "contains", values: ["powershell"], negated: false },
  ] });
});

test("timeline and time-analysis controls adjust separate owned ranges", () => {
  const state = createConditionState();
  state.filterByRange("Timestamp", "a", "b");
  state.filterByRange("OtherTime", "c", "d", "time-analysis");
  const other = rangeGroup(state, 1);
  state.filterByRange("NewTimestamp", "e", "f");
  assert.deepEqual(get(state.conditionPayload), { kind: "and", children: [
    range("NewTimestamp", "e", "f"), range("OtherTime", "c", "d"),
  ] });
  state.patchCondition(rangeGroup(state).children[0].id, { value: "manual" });
  assert.equal(rangeGroup(state, 1), other, "retiring a period preserves unrelated branches");
  state.removeNode(rangeGroup(state).id);
  assert.equal(rangeGroup(state), other);
});

test("root OR with an owned timeline range keeps ownership after adding a condition", () => {
  const state = createConditionState();
  state.filterByRange("Timestamp", "a", "b");
  const owned = rangeGroup(state, 0);
  const host: EditorCondition = {
    type: "condition", id: "host", column: "Host", op: "eq", value: "WS01", exact: true, negated: false,
  };
  state.restoreViewConditions({
    type: "group", id: "root", kind: "or", collapsed: false,
    children: [
      { type: "group", id: "branch", kind: "and", collapsed: false,
        children: [host, structuredClone(owned)] },
    ],
  });
  state.addFilterCondition("User", "eq", "alice");
  assert.equal(state.activePeriod("timeline")?.column, "Timestamp");
  state.filterByRange("Timestamp", "c", "d");
  assert.deepEqual(get(state.conditionPayload), { kind: "and", children: [
    { kind: "and", children: [match("Host", "WS01"), range("Timestamp", "c", "d")] },
    match("User", "alice"),
  ] });
  state.clearTimelineRange();
  assert.deepEqual(get(state.conditionPayload), { kind: "and", children: [
    match("Host", "WS01"), match("User", "alice"),
  ] });
});

test("unfinished OR alternatives do not detach a panel's period", () => {
  for (const source of ["timeline", "time-analysis"]) {
    const state = createConditionState();
    state.filterByRange("Timestamp", "a", "b", source);
    state.setGroupKind("root", "or");
    state.addCondition("root", "Host");
    state.removeNode(get(state.conditionTree).children[1].id);
    state.addGroup("root");
    const draft = rangeGroup(state, 1);
    state.addCondition(draft.id, "Host");
    state.restoreViewConditions(structuredClone(get(state.conditionTree)));
    if (source === "timeline") {
      state.clearTimelineRange();
      assert.equal(get(state.conditionPayload), null);
    } else {
      state.filterByRange("Timestamp", "c", "d", source);
      assert.deepEqual(get(state.conditionPayload), range("Timestamp", "c", "d"));
    }
    assert.equal(get(state.conditionTree).children.at(-1)?.id, draft.id);
  }
});

test("a nested range in only one OR branch stays a manual rule", () => {
  const state = createConditionState();
  state.filterByRange("Timestamp", "a", "b");
  const owned = rangeGroup(state, 0);
  const other: EditorCondition = {
    type: "condition", id: "host", column: "Host", op: "eq", value: "WS01", exact: true, negated: false,
  };
  state.restoreViewConditions({
    type: "group", id: "root", kind: "and", collapsed: false,
    children: [{ type: "group", id: "branch", kind: "or", collapsed: false, children: [other, owned] }],
  });
  const before = get(state.conditionPayload);
  assert.equal(state.activePeriod("timeline"), null);
  state.clearTimelineRange();
  assert.deepEqual(get(state.conditionPayload), before);
});

test("showing the full timeline period removes its range without losing earlier Rules or drilldowns", () => {
  for (const kind of ["and", "or"] as const) {
    const state = createConditionState();
    const manual: ConditionNode = { kind, children: [host, event] };
    state.conditionTree.set(presetCondition(manual)!);
    state.filterByRange("Timestamp", "2026-11-14T00:00:00.000000001Z", "2026-11-15T00:00:00.000000009Z");
    state.filterByValue("User", "alice");
    state.clearTimelineRange();
    const expected: { kind: "and"; children: ConditionNode[] } = {
      kind: "and", children: [...(kind === "and" ? manual.children : [manual]), match("User", "alice")],
    };
    assert.deepEqual(get(state.conditionPayload), expected);
    state.clearTimelineRange();
    assert.deepEqual(get(state.conditionPayload), expected, "clearing an already full period is harmless");
    state.filterByRange("Timestamp", "later-start", "later-end");
    assert.deepEqual(get(state.conditionPayload), { kind: "and", children: [...expected.children,
      range("Timestamp", "later-start", "later-end")] });
  }
});

test("full timeline periods recover intact ranges from reopened views and preserve other columns", () => {
  const state = createConditionState();
  const manual: ConditionNode = { kind: "or", children: [host, event] };
  state.conditionTree.set(presetCondition(manual)!);
  state.filterByRange("Timestamp", "a", "b");
  state.filterByRange("OtherTime", "c", "d", "time-analysis");
  state.restoreViewConditions(structuredClone(get(state.conditionTree)));
  state.clearTimelineRange();
  assert.deepEqual(get(state.conditionPayload), { kind: "and", children: [manual, range("OtherTime", "c", "d")] });
});

test("Show all keeps a manual or portable preset range even when it has the same predicates as a timeline range", () => {
  const state = createConditionState();
  const bounds = range("Timestamp", "2026-01-01", "2026-01-31");
  for (const [op, value] of [["ge", "2026-01-01"], ["le", "2026-01-31"]] as const) {
    state.addCondition("root", "Timestamp");
    state.patchCondition(get(state.conditionTree).children.at(-1)!.id, { op, value });
  }
  assert.deepEqual(get(state.conditionPayload), bounds);
  state.clearTimelineRange();
  assert.deepEqual(get(state.conditionPayload), bounds, "manual Rules survive Show all");

  const saved = { kind: "and" as const, children: [host, bounds] };
  state.conditionTree.set(presetCondition(saved)!);
  state.filterByRange("Timestamp", "2026-01-10", "2026-01-11");
  state.clearTimelineRange();
  assert.deepEqual(get(state.conditionPayload), saved, "only the range added after loading the preset is removed");
});

test("Show all clears an intact period after its Rules rows are reordered and saved", () => {
  const manual: ConditionNode = { kind: "or", children: [host, event] };
  for (const restore of [false, true]) {
    const state = createConditionState();
    state.conditionTree.set(presetCondition(manual)!);
    state.filterByRange("Timestamp", "2026-11-14T00:00:00.000000001Z", "2026-11-15T00:00:00.000000009Z");
    const period = rangeGroup(state, 1);
    state.moveNode(period.children[1].id, -1);
    if (restore) state.restoreViewConditions(structuredClone(get(state.conditionTree)));
    state.clearTimelineRange();
    assert.deepEqual(get(state.conditionPayload), manual, "reordering the bounds must not make the period impossible to reset");
  }
});

test("reordering a period's Rules rows does not make later timeline selections accumulate old bounds", () => {
  const state = createConditionState();
  state.conditionTree.set(presetCondition(host)!);
  state.filterByRange("Timestamp", "old-start", "old-end");
  const period = rangeGroup(state, 1);
  state.moveNode(period.children[1].id, -1);
  state.filterByRange("Timestamp", "new-start", "new-end");
  assert.deepEqual(get(state.conditionPayload), { kind: "and", children: [host, range("Timestamp", "new-start", "new-end")] });
});

test("full timeline periods preserve a separately owned time-analysis range even on the same column", () => {
  const state = createConditionState();
  state.filterByRange("Timestamp", "timeline-start", "timeline-end");
  state.filterByRange("Timestamp", "analysis-start", "analysis-end", "time-analysis");
  state.clearTimelineRange();
  assert.deepEqual(get(state.conditionPayload), range("Timestamp", "analysis-start", "analysis-end"));
  state.filterByRange("Timestamp", "analysis-later", "analysis-last", "time-analysis");
  assert.deepEqual(get(state.conditionPayload), range("Timestamp", "analysis-later", "analysis-last"), "the other control retains ownership");
  state.filterByRange("OldTimelineColumn", "old-start", "old-end");
  state.clearTimelineRange();
  assert.deepEqual(get(state.conditionPayload), range("Timestamp", "analysis-later", "analysis-last"), "changing columns still clears this timeline's old range");
});

function savedConditions(condition: unknown) {
  const saved = restoreView(JSON.parse(JSON.stringify({ condition,
    search: "", searchColumns: [], flagFilter: "all", bookmarkedOnly: false, sortKey: null,
    sortDirection: "asc", hiddenColumns: [], columnWidths: {}, logicalRow: 0 })), ["Timestamp"]);
  assert.ok(saved);
  return saved.condition;
}

test("saved predicates without an explicit owner stay ordinary rules for both panels", () => {
  for (const source of ["timeline", "time-analysis"]) {
    const state = createConditionState();
    const original = range("Timestamp", "a", "b");
    const period = { source, column: "Timestamp", start: "a", end: "b" };
    const group = { ...presetCondition(original)!, id: "old-range", period };
    state.restoreViewConditions(savedConditions({ ...get(state.conditionTree), children: [group] }));
    assert.equal(state.activePeriod(source), null);
    state.clearTimelineRange();
    assert.deepEqual(get(state.conditionPayload), original);
    state.filterByRange("Timestamp", "c", "d", source);
    state.filterByRange("Timestamp", "e", "f", source);
    assert.deepEqual(get(state.conditionPayload), { kind: "and", children: [original, range("Timestamp", "e", "f")] });
  }
});

test("duplicate claims on a saved panel leave both periods as ordinary rules", () => {
  const state = createConditionState();
  state.filterByRange("Timestamp", "a", "b");
  const first = rangeGroup(state);
  state.filterByRange("Timestamp", "c", "d");
  const second = rangeGroup(state);
  state.restoreViewConditions({ ...get(state.conditionTree), children: [first, second] });
  state.clearTimelineRange();
  assert.deepEqual(get(state.conditionPayload), { kind: "and", children: [
    range("Timestamp", "a", "b"), range("Timestamp", "c", "d"),
  ] });
  state.removeNode(first.id);
  assert.equal(state.activePeriod("timeline"), null);
});

test("saved periods retain their source when both analysis controls filter the same column", () => {
  const state = createConditionState();
  state.filterByRange("Timestamp", "2026-01-01", "2026-01-03", "time-analysis");
  state.filterByRange("Timestamp", "2026-01-01", "2026-01-02");
  const restored = createConditionState();
  restored.restoreViewConditions(savedConditions(get(state.conditionTree)));
  restored.clearTimelineRange();
  assert.deepEqual(get(restored.conditionPayload), range("Timestamp", "2026-01-01", "2026-01-03"));
  restored.filterByRange("OtherTime", "2026-02-01", "2026-02-03", "time-analysis");
  assert.deepEqual(get(restored.conditionPayload), range("OtherTime", "2026-02-01", "2026-02-03"));
});

test("Show all preserves the user's edited timeline interval before and after restoring the view", () => {
  const state = createConditionState();
  state.filterByRange("Timestamp", "2026-01-01", "2026-01-31");
  state.patchCondition(rangeGroup(state).children[0].id, { value: "2026-01-20" });
  const edited = structuredClone(get(state.conditionTree));
  for (const target of [state, createConditionState()]) {
    if (target !== state) target.conditionTree.set(structuredClone(edited));
    target.clearTimelineRange();
    assert.deepEqual(get(target.conditionPayload), range("Timestamp", "2026-01-20", "2026-01-31"));
  }
});

test("Show all preserves a root or nested rule with search chips", () => {
  const state = createConditionState();
  state.filterByRange("Timestamp", "2026-01-01", "2026-01-31");
  const period = { ...rangeGroup(state), id: "root" };
  const format = { id: "error", name: "Error", pattern: "error" };
  state.conditionTree.set(period);
  state.addPatternSnippet(format);
  const withChips = structuredClone(get(state.conditionTree));
  state.clearTimelineRange();
  assert.deepEqual(get(state.conditionTree), withChips);
  const root = presetCondition(host)!;
  state.conditionTree.set({ ...root, children: [...root.children, { ...withChips, id: "nested" }] });
  const before = get(state.conditionTree);
  state.clearTimelineRange();
  assert.deepEqual(get(state.conditionTree), before);
});

test("full timeline periods do not prune manual OR expressions or partial edited range groups", () => {
  const examples: ConditionNode[] = [
    { kind: "or", children: [host, range("Timestamp", "a", "b")] },
    { kind: "and", children: [host, { kind: "or", children: [range("Timestamp", "a", "b"), event] }] },
    { kind: "and", children: [host, { column: "Timestamp", op: "ge", values: ["a"], negated: false }] },
  ];
  for (const example of examples) {
    const state = createConditionState();
    state.conditionTree.set(presetCondition(example)!);
    state.clearTimelineRange();
    assert.deepEqual(get(state.conditionPayload), example);
  }
});

test("editing a generated range turns it into a user rule that later selections preserve", () => {
  for (const edit of [
    (state: ReturnType<typeof createConditionState>, group: EditorGroup) => state.patchCondition(group.children[0].id, { value: "user-start" }),
    (state: ReturnType<typeof createConditionState>, group: EditorGroup) => state.patchCondition(group.children[0].id, { negated: true }),
    (state: ReturnType<typeof createConditionState>, group: EditorGroup) => state.removeNode(group.children[0].id),
    (state: ReturnType<typeof createConditionState>, group: EditorGroup) => state.setGroupKind(group.id, "or"),
    (state: ReturnType<typeof createConditionState>, group: EditorGroup) => state.addCondition(group.id, "user-rule"),
  ]) {
    const state = createConditionState();
    state.filterByRange("Timestamp", "a", "b");
    const group = rangeGroup(state);
    edit(state, group);
    const edited = structuredClone(get(state.conditionTree).children[0]);
    state.filterByRange("Timestamp", "c", "d");
    assert.equal(get(state.conditionTree).children.length, 2);
    assert.deepEqual(get(state.conditionTree).children[0], edited);
    assert.deepEqual((get(state.conditionPayload) as { children: ConditionNode[] }).children.at(-1), range("Timestamp", "c", "d"));
  }
});

test("removing an owned range or changing the surrounding OR expression retires ownership", () => {
  const state = createConditionState();
  state.filterByRange("Timestamp", "a", "b");
  state.removeNode(rangeGroup(state).id);
  state.filterByRange("Timestamp", "c", "d");
  assert.deepEqual(get(state.conditionPayload), range("Timestamp", "c", "d"));
  state.filterByValue("Host", "WS01");
  state.setGroupKind("root", "or");
  const userExpression = structuredClone(get(state.conditionPayload));
  state.filterByRange("Timestamp", "e", "f");
  assert.deepEqual(get(state.conditionPayload), { kind: "and", children: [userExpression, range("Timestamp", "e", "f")] });
});

test("presets reset range ownership even when restored node IDs match", () => {
  const state = createConditionState();
  state.filterByRange("Timestamp", "a", "b");
  const saved = structuredClone(get(state.conditionTree));
  state.filterByRange("Timestamp", "c", "d");
  state.conditionTree.set(saved);
  state.filterByRange("Timestamp", "e", "f");
  assert.deepEqual(get(state.conditionPayload), { kind: "and", children: [range("Timestamp", "a", "b"), range("Timestamp", "e", "f")] });
  const reopened = createConditionState();
  reopened.restoreViewConditions(structuredClone(get(state.conditionTree)));
  reopened.filterByRange("Timestamp", "feb-start", "feb-end");
  assert.deepEqual(get(reopened.conditionPayload), { kind: "and", children: [range("Timestamp", "a", "b"),
    range("Timestamp", "feb-start", "feb-end")] });
  reopened.clearTimelineRange();
  assert.deepEqual(get(reopened.conditionPayload), range("Timestamp", "a", "b"));
  state.conditionTree.set(presetCondition(event)!);
  state.filterByRange("Timestamp", "g", "h");
  assert.deepEqual(get(state.conditionPayload), { kind: "and", children: [event, range("Timestamp", "g", "h")] });
  state.conditionTree.set({ type: "group", id: "root", kind: "and", collapsed: false, children: [] });
  state.filterByRange("Timestamp", "i", "j");
  assert.deepEqual(get(state.conditionPayload), range("Timestamp", "i", "j"));
});

test("collapse and reorder preserve ownership, and separate investigations do not share it", () => {
  const a = createConditionState(), b = createConditionState();
  a.filterByRange("Timestamp", "a", "b");
  a.filterByValue("Host", "WS01");
  const group = rangeGroup(a);
  let updates = 0;
  const unsubscribe = a.conditionPayload.subscribe(() => updates++);
  const before = get(a.ruleHistoryKey);
  a.toggleCollapsed(group.id);
  assert.equal(rangeGroup(a).collapsed, true);
  assert.equal(get(a.ruleHistoryKey), before);
  assert.equal(updates, 1, "folding only changes the saved view");
  a.moveNode(group.id, 1);
  assert.equal(updates, 2);
  unsubscribe();
  a.filterByRange("Timestamp", "c", "d");
  assert.deepEqual(get(a.conditionPayload), { kind: "and", children: [match("Host", "WS01"), range("Timestamp", "c", "d")] });
  b.filterByRange("Timestamp", "e", "f");
  assert.deepEqual(get(b.conditionPayload), range("Timestamp", "e", "f"));
  assert.equal(get(a.conditionTree).children.length, 2);
});
