import assert from "node:assert/strict";
import { test } from "node:test";
import { get } from "svelte/store";
import { runSvelteTest } from "../../../tests/ui/headlessSvelte.ts";
import { describeCondition, describeAppliedFilters, clearFilterInputs, appendEmptyColumnRule } from "./appliedFilterSummary.ts";
import { createWorkspaceController } from "../workspace/controller.ts";
import { normalizeRow } from "../table/state.ts";
import type { ConditionNode, QueryFilters } from "../types.ts";
import type { EditorCondition, EditorGroup } from "../stores/condition.ts";

const labels = new Map([["c1", "Host"], ["c2", "Timestamp"], ["c3", "Message"]]);
const base = (): QueryFilters => ({ search: "", flagFilter: "all", bookmarkedOnly: false, searchColumns: [], condition: null });

test("summary preserves nested AND/OR, negation, label mappings and exact timestamp/value text", () => {
  const condition: ConditionNode = { kind: "and", children: [
    { kind: "or", children: [
      { column: "c1", op: "eq", values: ["server-a"], negated: false },
      { column: "c3", op: "in", values: ["a,b", "line\nvalue"], negated: true },
    ] },
    { column: "c2", op: "ge", values: ["2026-11-12T09:00:00.123456789+09:00"], negated: false },
  ] };
  assert.equal(describeCondition(condition, labels),
    '((Host = "server-a" OR NOT (Message is one of ["a,b", "line\\nvalue"])) AND Timestamp ≥ "2026-11-12T09:00:00.123456789+09:00")');
  const summary = describeAppliedFilters({ ...base(), search: 'error | "failed login"', searchColumns: ["c3"],
    condition, flagFilter: "critical|none", bookmarkedOnly: true }, labels);
  assert.equal(summary.active, true);
  assert.deepEqual(summary.filters.map((part) => part.label), ["Search", "Search in", "Flags", "Bookmarks", "Rules"]);
  assert.equal(summary.filters[1].value, "Message");
  assert.equal(summary.filters[2].value, "Critical + Unflagged");
  assert.match(summary.text, /123456789\+09:00/);
});

test("search and rule summaries distinguish a hidden control from literal escape text", () => {
  const search = "a\u200bb";
  const condition = { column: "c1", op: "eq" as const, values: [search], negated: false };
  const { filters } = describeAppliedFilters({ ...base(), search, condition }, labels);
  assert.equal(filters[0].value, '"a\\u200bb"');
  assert.equal(filters.at(-1)?.value, 'Host = "a\\u200bb"');
  assert.equal(describeAppliedFilters({ ...base(), search: "a\\u200bb" }, labels).filters[0].value, "a\\u200bb");
  assert.equal(condition.values[0], search);
});

test("pattern summaries abbreviate only a complete source-ordered column list", () => {
  const format = { id: "ipv4", name: "IPv4", pattern: "example" };
  const rule = { format, columns: [...labels.keys()], negated: false };
  assert.equal(describeCondition(rule, labels), "IPv4 (all data columns)");
  assert.equal(describeCondition({ ...rule, negated: true, equals: "192.0.2.1" }, labels),
    'NOT (IPv4 (all data columns) = "192.0.2.1")');
  assert.equal(describeCondition({ ...rule, columns: [] }, new Map()), "No columns matches IPv4");
  assert.equal(describeCondition({ ...rule, columns: ["c1"] }, new Map(labels).set("c1", "No columns")), '"No columns" matches IPv4');
  assert.equal(describeCondition({ ...rule, columns: ["c1"] }, labels), "Host matches IPv4");
  assert.equal(describeCondition({ ...rule, columns: ["c2", "c1", "c3"] }, labels), "Timestamp, Host, Message matches IPv4");
  assert.equal(describeCondition({ ...rule, columns: ["c1", "c2", "old"] }, labels), "Host, Timestamp, old matches IPv4");
});

test("all flag populations and a column scope without text do not falsely report filtered rows", () => {
  const scopeOnly = describeAppliedFilters({ ...base(), searchColumns: ["c1"] }, labels);
  assert.equal(scopeOnly.active, false);
  assert.equal(scopeOnly.text, "No filters applied");
  const allFlags = describeAppliedFilters({ ...base(), flagFilter: "safe|suspicious|critical|none",
    condition: { kind: "and", children: [] } }, labels);
  assert.equal(allFlags.active, false);
  assert.equal(describeAppliedFilters({ ...base(), flagFilter: "empty" }, labels).text, "Flags: No rows");
  assert.equal(describeAppliedFilters({ ...base(), flagFilter: "suspicious|critical" }, labels).filters[0].value, "Suspicious + Critical");
});

test("empty groups retain their truth values inside other rules", () => {
  const term: ConditionNode = { column: "c1", op: "eq", values: ["server-a"], negated: false };
  assert.equal(describeCondition({ kind: "or", children: [{ kind: "and", children: [] }, term] }, labels),
    '(Matches all rows OR Host = "server-a")');
  assert.equal(describeCondition({ kind: "and", children: [{ kind: "or", children: [] }, term] }, labels),
    '(Matches no rows AND Host = "server-a")');
});

test("only rules using the search scope show Search in without search text", () => {
  const term: ConditionNode = { column: "c1", op: "contains", values: ["alpha"], negated: false };
  const scoped = { ...base(), search: "\u0085", searchColumns: ["c3", "c1"] };
  const condition: ConditionNode = { kind: "or", children: [term, { ...term, column: "" }] };
  assert.deepEqual(describeAppliedFilters({ ...scoped, condition: term }, labels).filters.map(part => part.label), ["Rules"]);
  assert.deepEqual(describeAppliedFilters({ ...scoped, condition }, labels).filters[0],
    { label: "Search in", value: "Message, Host" });
  assert.equal(describeAppliedFilters({ ...base(), condition }, labels).filters[0].value, "All data columns");
});

test("unscoped contains reads individual cells while comparisons join columns in the displayed scope order", () => {
  const rule: ConditionNode = { column: "", op: "eq", values: ["alpha beta"], negated: false };
  const condition: ConditionNode = { kind: "or", children: [
    { ...rule, op: "contains", values: ["alpha"] }, rule,
  ] };
  const selected = describeAppliedFilters({ ...base(), searchColumns: ["c3", "c1"], condition }, labels);
  assert.equal(selected.text,
    'Search in: Message, Host  /  Rules: (Any search column contains "alpha" OR Search columns joined with spaces = "alpha beta")');
  assert.match(describeAppliedFilters({ ...base(), condition }, labels).text, /joined with spaces in source order/);
  assert.equal(describeAppliedFilters({ ...base(), searchColumns: ["c1"], condition: rule }, labels).text,
    'Search in: Host  /  Rules: Search column = "alpha beta"');
  const names = new Map([["a", "Any search column"], ["b", "Search column"]]);
  assert.equal(describeCondition({ ...rule, column: "a", op: "contains" }, names), '"Any search column" contains "alpha beta"');
  assert.equal(describeCondition({ ...rule, column: "b" }, names, ["a"]), '"Search column" = "alpha beta"');
});

test("a comma inside one heading cannot look like multiple search columns", () => {
  const names = new Map([["a", "event"], ["b", "user"], ["c", "event, user"]]);
  const summary = (searchColumns: string[]) =>
    describeAppliedFilters({ ...base(), search: "alpha", searchColumns }, names).text;
  assert.equal(summary(["a", "b"]), "Search: alpha  /  Search in: event, user");
  assert.equal(summary(["c"]), 'Search: alpha  /  Search in: "event, user"');
});

test("filter status tracks flag scope, empty OR and duplicate headers", () => runSvelteTest(String.raw`
const { createWorkspaceController } = await import('./src/lib/workspace/controller.ts');
const workspace = globalThis.__workspace = createWorkspaceController();
const columns = ['c1', 'c2'];
const metadata = columns.map((id, order) => ({ id, order, source: 'event', label: 'event (column ' + (order + 1) + ')' }));
workspace.projectDetail.set({ columns, project: { meta: { columns: metadata } } });
workspace.columnOrder.set(['c2', 'c1']);
const panel = await mountHeadless(await compileHeadless('filters/FilterStatus'));
for (const [flagFilter, active] of [['safe|suspicious|critical|none', false], ['empty', true], ['all', false]]) {
  workspace.flagFilter.set(flagFilter);
  workspace.appliedFilters.update(filters => ({ ...filters, flagFilter }));
  await tick();
  const status = panel.$capture_state();
  assert.equal(status.description.active, active);
  assert.equal(status.canClear, active);
}
const apply = async condition => {
  workspace.appliedFilters.update(filters => ({ ...filters, condition }));
  await tick();
  return panel.$capture_state();
};
const empty = await apply({ kind: 'or', children: [] });
assert.equal(empty.description.text, 'Rules: Matches no rows');
assert.equal(empty.canClear, true);
for (const [index, column] of columns.entries()) {
  const status = await apply({ column, op: 'eq', values: ['alpha'], negated: false });
  assert.equal(status.description.text, 'Rules: event (column ' + (index + 1) + ') = "alpha"');
}
const values = [...Array.from({length: 20}, (_, i) => String(i)), 'last,\nvalue'];
const long = 'x'.repeat(4000);
const summary = await apply({ kind: 'or', children: [
  { column: 'c1', op: 'in', values, negated: true },
  { column: 'c2', op: 'eq', values: [long], negated: false },
] });
assert.match(summary.description.text, /NOT \(event \(column 1\) is one of 21 values\) OR event \(column 2\) =/);
assert.ok(!summary.description.text.includes(long));
assert.deepEqual(summary.details, []);
panel.$inject_state({ expanded: true });
await tick();
assert.equal(panel.$capture_state().details[0].value,
  '(NOT (event (column 1) is one of [' + values.map(v => JSON.stringify(v)).join(', ') + ']) OR event (column 2) = "' + long + '")');
panel.$destroy();
workspace.dispose();
`));

test("applied status remains the requested snapshot while live inputs and editor change", () => {
  const workspace = createWorkspaceController();
  workspace.appliedFilters.set({ ...base(), search: "applied", flagFilter: "safe" });
  workspace.search.set("draft edit");
  workspace.flagFilter.set("critical");
  workspace.filterByValue("c1", "unapplied-value");
  const description = describeAppliedFilters(get(workspace.appliedFilters), labels);
  assert.match(description.text, /Search: applied/);
  assert.match(description.text, /Flags: Safe/);
  assert.doesNotMatch(description.text, /draft edit|Critical|unapplied-value/);
  workspace.dispose();
});

test("clear resets every filter input and preserves visible columns, sort, annotations and applied snapshot until query dispatch", () => {
  const workspace = createWorkspaceController();
  workspace.search.set("old search"); workspace.searchColumns.set(["c1"]);
  workspace.flagFilter.set("critical"); workspace.bookmarkedOnly.set(true);
  workspace.filterByValue("c1", "evidence");
  workspace.hiddenColumns.set(new Set(["c2"])); workspace.sortKey.set("c1"); workspace.sortDirection.set("desc");
  const row = normalizeRow({ row_index: 9, cells: { c1: { truncated: false, length: Array.from("evidence").length,  kind: "string", text: "evidence" } },
    flag: "critical", memo: "keep note", tags: ["reviewed"], bookmarked: true });
  workspace.registerLoadedPage(0, 0, [row]);
  workspace.appliedFilters.set({ ...base(), search: "old search", flagFilter: "critical", condition: get(workspace.conditionPayload) });
  const appliedBefore = structuredClone(get(workspace.appliedFilters));
  clearFilterInputs(workspace);
  assert.deepEqual({ search: get(workspace.search), searchColumns: get(workspace.searchColumns), flag: get(workspace.flagFilter),
    bookmark: get(workspace.bookmarkedOnly), condition: get(workspace.conditionPayload) },
  { search: "", searchColumns: [], flag: "all", bookmark: false, condition: null });
  assert.deepEqual(get(workspace.appliedFilters), appliedBefore);
  assert.deepEqual([...get(workspace.hiddenColumns)], ["c2"]);
  assert.equal(get(workspace.sortKey), "c1"); assert.equal(get(workspace.sortDirection), "desc");
  assert.deepEqual(get(workspace.rowsCache).get(9), row);
  workspace.dispose();
});

test("header-created rules preserve the old OR subtree, immutable source and unique editor IDs", () => {
  const tree: EditorGroup = { type: "group", id: "root", kind: "or", collapsed: true, children: [
    { type: "condition", id: "a", column: "c1", op: "eq", value: "a", negated: false },
    { type: "condition", id: "b", column: "c1", op: "eq", value: "b", negated: false },
  ] };
  const original = structuredClone(tree);
  const added = appendEmptyColumnRule(tree, "c3");
  assert.deepEqual(tree, original);
  assert.equal(added.tree.kind, "and"); assert.equal(added.tree.collapsed, false);
  const previous = added.tree.children[0];
  assert.equal(previous.type, "group");
  if (previous.type !== "group") throw new Error("missing previous OR group");
  assert.equal(previous.kind, "or"); assert.deepEqual(previous.children, tree.children);
  const next = added.tree.children[1];
  assert.deepEqual(next, { type: "condition", id: added.ruleId, column: "c3", op: "contains", value: "", negated: false });
  assert.equal(new Set([added.tree.id, previous.id, "a", "b", next.id]).size, 5);
});
test("header-created rules expand a collapsed AND root so the new rule is visible and focusable", () => {
  const existing: EditorCondition = { type: "condition", id: "existing", column: "c1", op: "eq", value: "a", negated: false };
  const tree: EditorGroup = { type: "group", id: "root", kind: "and", collapsed: true, children: [existing] };
  const added = appendEmptyColumnRule(tree, "c2");
  assert.equal(tree.collapsed, true, "the previous editor tree is not mutated");
  assert.equal(added.tree.kind, "and");
  assert.equal(added.tree.collapsed, false);
  assert.deepEqual(added.tree.children[1], {
    type: "condition", id: added.ruleId, column: "c2", op: "contains", value: "", negated: false,
  });
});
