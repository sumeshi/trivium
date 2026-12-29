import assert from "node:assert/strict";
import { test } from "node:test";
import { createGroupOrder, groupDisplayValue, groupRowsPage, selectedGroupGranularities } from "./grouping.ts";
import type { GroupTreeNode } from "../types";
import type { EditorCondition, EditorGroup } from "../stores/condition";
import { runSvelteTest } from "../../../tests/ui/headlessSvelte.ts";
import { get } from "svelte/store";
import { createConditionState, presetCondition } from "../stores/condition.ts";

const node = (label: string, children: GroupTreeNode[] = []): GroupTreeNode => ({ label, children, count: 1 });
const missingNode = (children: GroupTreeNode[] = []): GroupTreeNode => ({ ...node("", children), valueKind: "null" });

const ordered = (nodes: GroupTreeNode[], by: "name" | "count", dir: "asc" | "desc") => {
  const visible = createGroupOrder(nodes, by, dir);
  return groupRowsPage(visible(new Set()), 0).rows.map(row => row.node);
};

test("group ordering sorts siblings by name or count without changing source values", () => {
  const nodes = [
    { ...node("beta", [{ ...node("z"), count: 3 }, node("a")]), count: 4 },
    { ...node("alpha", [node("9007199254740993")]), count: 2 },
    { ...node("gamma"), count: 2 },
  ];
  const original = structuredClone(nodes);
  const labels = (by: "name" | "count", direction: "asc" | "desc") =>
    ordered(nodes, by, direction).map(part => part.label);
  assert.deepEqual(labels("name", "asc"), ["alpha", "beta", "gamma"]);
  assert.deepEqual(labels("name", "desc"), ["gamma", "beta", "alpha"]);
  assert.deepEqual(labels("count", "asc"), ["alpha", "gamma", "beta"]);
  assert.deepEqual(labels("count", "desc"), ["beta", "alpha", "gamma"]);
  const visible = createGroupOrder(nodes, "count", "desc");
  const { rows } = groupRowsPage(visible(new Set(nodes)), 0);
  assert.deepEqual(rows.map(row => row.node.label), ["beta", "z", "a", "alpha", "9007199254740993", "gamma"]);
  const sortedPath = rows[4].path;
  assert.equal(sortedPath[0], nodes[1]);
  assert.equal(sortedPath[1], nodes[1].children[0]);
  const state = createConditionState();
  state.filterByGroupPath(["parent", "large"], sortedPath);
  const filtered = get(state.conditionTree);
  assert.equal(filtered.children[1].type === "condition" && filtered.children[1].value, "9007199254740993");
  assert.deepEqual(nodes, original);
});

test("equal text with different JSON types has distinct paths and restores the selected type", () => {
  const values = (["string", "int"] as const).map(valueKind => ({ ...node("9007199254740993"), valueKind, ...(valueKind === "string" && { quoted: true }) }));
  assert.deepEqual(ordered(values, "name", "asc").map(groupDisplayValue), ["9007199254740993", '"9007199254740993"']);
  const state = createConditionState();
  for (const value of values) {
    state.filterByGroupPath(["id"], [value]);
    assert.deepEqual(get(state.conditionPayload), { kind: "and", children: [
      { column: "id", op: "eq", values: [value.label], negated: false },
      { column: "id", op: "kind", values: [value.valueKind], negated: false },
    ] });
  }
  const saved = state.snapshotGroupFilter();
  state.conditionTree.set(structuredClone(get(state.conditionTree)));
  state.restoreGroupFilter(saved);
  assert.deepEqual(get(state.groupSelection)?.path, [{ label: "9007199254740993", valueKind: "int" }]);
  state.clearGroupFilter();
  assert.equal(get(state.conditionPayload), null);
});

test("sorting retains null, empty and whitespace groups and exact calendar ranges", () => {
  const day = { ...node("2026-11-14"), range: { start: "2026-11-14T00:00:00Z", end: "2026-11-15T00:00:00Z" } };
  const nodes = [missingNode(), day, node(""), node(" ")];
  const sorted = ordered(nodes, "name", "asc");
  assert.deepEqual(sorted.map(groupDisplayValue), ["(empty string)", "(missing / null)", '" "', "2026-11-14"]);
  assert.deepEqual(sorted.at(-1)?.range, day.range);
  assert.deepEqual(ordered(nodes, "name", "desc").map(groupDisplayValue), sorted.map(groupDisplayValue).reverse());
});

test("sorting precedes pagination and preserves expanded paths across sibling reordering", () => {
  const root = node("parent", Array.from({ length: 205 }, (_, index) =>
    ({ ...node(`child-${String(index).padStart(3, "0")}`), count: index + 1 })));
  const visible = createGroupOrder([root], "count", "desc");
  const sorted = visible(new Set([root]));
  const first = groupRowsPage(sorted, 0);
  const second = groupRowsPage(sorted, 1);
  const last = groupRowsPage(sorted, 2);
  assert.equal(first.rows[1].node.label, "child-204");
  assert.equal(second.rows[0].node.label, "child-105");
  assert.equal(last.rows.at(-1)?.node.label, "child-000");
  const rows = [first, second, last].flatMap(part => part.rows);
  assert.equal(rows.length, 206);
  assert.equal(new Set(rows.map(part => part.node)).size, 206);
  assert.deepEqual(second.rows[0].path.map(part => part.label), ["parent", "child-105"]);
});

test("group columns use exact defaults and retain explicit time granularity choices", () => {
  const columns = ["__proto__", "constructor", "toString", "timestamp"];
  assert.deepEqual(selectedGroupGranularities(columns, {}), ["exact", "exact", "exact", "exact"]);
  const settings = JSON.parse('{"__proto__":"day","constructor":"hour","toString":"minute"}');
  assert.deepEqual(selectedGroupGranularities(columns, settings), ["day", "hour", "minute", "exact"]);
  assert.deepEqual(JSON.parse(JSON.stringify(selectedGroupGranularities(columns, settings))), ["day", "hour", "minute", "exact"]);
  assert.deepEqual(selectedGroupGranularities([...columns].reverse(), settings), ["exact", "minute", "hour", "day"]);
});

test("group labels preserve null, empty and whitespace values", () => {
  assert.equal(groupDisplayValue(missingNode()), "(missing / null)");
  assert.equal(groupDisplayValue(node("")), "(empty string)");
  assert.equal(groupDisplayValue(node("  ")), '"  "');
  assert.equal(groupDisplayValue(node("NaN")), "NaN");
});

test("missing and empty group labels differ from identically named source values", () => {
  const groups = [missingNode(), node(""), node("(missing / null)"), node("(empty string)"),
    node('"(missing / null)"'), node(" (empty string) ")];
  assert.deepEqual(groups.map(groupDisplayValue), ["(missing / null)", "(empty string)",
    ...groups.slice(2).map(({ label }) => JSON.stringify(label))]);
});

test("significant whitespace is visible without changing exact group predicates", () => {
  const values = ["alice", "alice ", " alice", "a b", "a  b", "a   b", "a\tb", "a\nb", '"alice "'];
  const groups = values.map(value => node(value));
  const conditions = createConditionState();
  assert.deepEqual(groups.map(groupDisplayValue), ["alice", '"alice "', '" alice"', "a b", '"a  b"',
    '"a   b"', '"a\\tb"', '"a\\nb"', JSON.stringify(values[8])]);
  for (const [index, group] of groups.entries()) {
    conditions.filterByGroupPath(["user"], [group]);
    assert.deepEqual(get(conditions.conditionPayload), {
      column: "user", op: "eq", values: [values[index]], negated: false,
    });
  }
});

test("group pages include expanded ancestors only and clamp after collapse", () => {
  let comparisons = 0;
  const children = Array.from({ length: 205 }, (_, index) => ({
    ...node(`child-${index}`), get count() { comparisons++; return 205 - index; },
  }));
  const root = node("parent", children);
  root.count = children.length;
  const groups = [root, node("other")];
  const visible = createGroupOrder(groups, "count", "desc");
  visible(new Set());
  assert.equal(comparisons, 0, "collapsed branches stay unsorted");
  const open = visible(new Set([root]));
  assert.ok(comparisons > 0);
  const page = groupRowsPage(open, 1);
  assert.equal(page.rows.length, 100);
  assert.equal(page.total, 207);
  const last = groupRowsPage(open, 2);
  assert.equal(last.rows.length, 7);
  assert.equal(last.rows[5].node, children.at(-1));
  assert.deepEqual(last.rows[6].path, [groups[1]]);
  assert.equal(page.rows[0].node.label, "child-99");
  assert.deepEqual(page.rows[0].path.map((part) => part.label), ["parent", "child-99"]);
  const collapsed = groupRowsPage(visible(new Set()), 2);
  assert.equal(collapsed.page, 0);
  assert.equal(collapsed.pages, 1);
  assert.deepEqual(collapsed.rows.map((row) => row.node.label), ["parent", "other"]);
  comparisons = 0;
  assert.deepEqual(visible(new Set([root])), open);
  assert.equal(comparisons, 0, "reopening a branch reuses its order");
});

test("expanding and collapsing a group on a later page keeps its parent in place", () => runSvelteTest(String.raw`
import { createWorkspaceController } from './src/lib/workspace/controller.ts';
const workspace = globalThis.__workspace = createWorkspaceController();
const child = { label: 'nested', count: 1, children: [] };
const nodes = Array.from({length: 110}, (_, i) => ({ label: String(i), count: 110 - i, children: [child] }));
workspace.projectDetail.set({project:{meta:{id:'case'}},columns:['host','actor']});
workspace.backend.set({groupTree: async () => ({nodes, total: 110})});
const panel = await mountHeadless(await compileHeadless('analysis/GroupingPanel'), {groupColumns:['host','actor']});
try {
  await new Promise(resolve => setImmediate(resolve));
  panel.$set({page:1});
  await tick();
  const { toggle, presentation } = panel.$capture_state();
  const parent = presentation.rows[2].node;
  for (const expanded of [true,false]) {
    toggle(parent);
    await tick();
    const {page, rows} = panel.$capture_state().presentation;
    assert.equal(page, 1);
    assert.equal(rows[2].node, parent);
    assert.equal(rows[3].depth, expanded ? 1 : 0);
  }
  toggle(parent);
  panel.$capture_state().toggleSortDirection();
  await tick();
  const {page, rows} = panel.$capture_state().presentation;
  assert.equal(page, 0);
  assert.deepEqual(rows.slice(7, 9).map(row => row.node), [parent, child]);
} finally { panel.$destroy(); workspace.dispose(); }
`));

test("nested drilldown narrows an existing OR without losing exact values", () => {
  const root: EditorGroup = {
    type: "group", id: "root", kind: "or", collapsed: false,
    children: [{ type: "condition", id: "old", column: "x", op: "eq", value: "yes", negated: false }],
  };
  const state = createConditionState();
  state.conditionTree.set(root);
  state.filterByGroupPath(["parent", "child", "absent"],
    [node("a,b"), node("9007199254740993"), missingNode()]);
  const next = get(state.conditionTree);
  assert.equal(next.kind, "and");
  assert.equal(next.children[0].type === "group" && next.children[0].kind, "or");
  assert.deepEqual(next.children.slice(1).map((row) => row.type === "condition" ? [row.column, row.op, row.value, row.negated] : []),
    [["parent", "eq", "a,b", false], ["child", "eq", "9007199254740993", false], ["absent", "kind", "missing,null", false]]);
  assert.deepEqual((get(state.conditionPayload) as { children: unknown[] }).children.at(-1),
    { column: "absent", op: "kind", values: ["missing", "null"], negated: false });
  assert.equal(root.children.length, 1);
});

test("empty group paths leave existing conditions untouched", () => {
  const state = createConditionState();
  const root = get(state.conditionTree);
  state.filterByGroupPath([], []);
  assert.equal(get(state.conditionTree), root);
  state.filterByGroupPath(["x"], [node("")]);
  const next = get(state.conditionTree);
  assert.equal(next.children[0].type === "condition" && next.children[0].value, "");
  assert.equal(next.children[0].type === "condition" && next.children[0].op, "eq");
  state.filterByGroupPath(["x"], [node("NaN")]);
  const special = get(state.conditionTree);
  assert.equal(special.children.length, 1);
  assert.equal(special.children[0].type === "condition" && special.children[0].value, "NaN");
});

test("calendar drilldown uses a half-open range without extra patterns", () => {
  const state = createConditionState();
  const root = get(state.conditionTree);
  const day = { ...node("2026-11-14"), range: { start: "2026-11-14T00:00:00Z", end: "2026-11-15T00:00:00Z" } };
  state.filterByGroupPath(["host", "timestamp"], [node("host-a"), day]);
  const next = get(state.conditionTree);
  assert.deepEqual(next.children.map((row) => row.type === "condition" ? [row.column, row.op, row.value] : []), [
    ["host", "eq", "host-a"],
    ["timestamp", "ge", day.range.start], ["timestamp", "lt", day.range.end],
  ]);
  assert.equal(root.children.length, 0);
  assert.deepEqual(day.range, { start: "2026-11-14T00:00:00Z", end: "2026-11-15T00:00:00Z" });
});

test("time ranges narrow an existing OR group without replacing its filters", () => {
  const root: EditorGroup = { type: "group", id: "root", kind: "or", collapsed: false,
    children: [{ type: "condition", id: "keep", column: "message", op: "contains", value: "logon", negated: false }] };
  const hour = { ...node("2026-11-14T23:00Z"), range: { start: "2026-11-14T23:00:00Z", end: "2026-11-15T00:00:00Z" } };
  const state = createConditionState();
  state.conditionTree.set(root);
  state.filterByGroupPath(["timestamp"], [hour]);
  const next = get(state.conditionTree);
  assert.equal(next.kind, "and");
  assert.equal(next.children[0].type === "group" && next.children[0].kind, "or");
  assert.deepEqual(next.children.slice(1).map((row) => row.type === "condition" ? row.op : "group"), ["ge", "lt"]);
  assert.equal(root.children.length, 1);
});

test("removing the last group level retires errors, pending replies and displayed groups", () => runSvelteTest(String.raw`
const flush=async()=>{for(let i=0;i<5;i++){await Promise.resolve();await tick();}};
const pending=[];
globalThis.__annotations=writable({});
globalThis.__workspace={backend:writable({groupTree:()=>new Promise((resolve,reject)=>pending.push({resolve,reject}))}),columnFormats:writable({}),
 projectDetail:writable({project:{meta:{id:'case'}},columns:['timestamp'],column_kinds:{timestamp:'datetime'}}),
 columnLabels:writable(new Map()),conditionTree:writable({type:'group',id:'root',kind:'and',children:[]}),
 analysisQuery:writable({search:'',searchColumns:[],flagFilter:'all',bookmarkedOnly:false,condition:null}),
 groupSelection:writable(null),filterByGroupPath(){},clearGroupFilter(){},
 createReadScope:()=>({run:(_key,_api,work)=>work('request'),cancel(){},cancelAll(){},dispose(){}})};
const Panel=await compileHeadless('analysis/GroupingPanel');
const panel=await mountHeadless(Panel,{groupColumns:['timestamp'],granularities:{timestamp:'day'}});
const state=()=>panel.$capture_state();
try{
 await flush();assert.equal(pending.length,1);
 pending[0].reject(Error('Invalid timestamp in the selected level.'));await flush();
 assert.equal(state().error,'Invalid timestamp in the selected level.');
 state().removeLevel('timestamp');await flush();
 assert.equal(state().error,'','An ungrouped panel must not retain a failure for removed criteria.');
 assert.equal(state().tree,null);assert.equal(state().loading,false);
 panel.$set({groupColumns:['timestamp']});await flush();assert.equal(pending.length,2);
 panel.$set({groupColumns:[]});await flush();
 pending[1].reject(Error('Old request failed.'));await flush();
 assert.equal(state().error,'','A retired request cannot republish an error.');
 panel.$set({groupColumns:['timestamp']});await flush();assert.equal(pending.length,3);
 pending[2].resolve({columns:['timestamp'],nodes:[{label:'2026-11-19',count:1,children:[]}],total:1});await flush();
 assert.equal(state().tree.total,1);
 panel.$set({groupColumns:[]});await flush();
 assert.equal(state().tree,null);assert.equal(state().error,'');assert.equal(state().loading,false);
}finally{panel.$destroy();}
`));

test("group result tabs reuse the displayed scope, datetime column and sibling sort", () => runSvelteTest(String.raw`
const flush=async()=>{for(let i=0;i<5;i++){await Promise.resolve();await tick();}};
const calls=[];
const condition={column:'',op:'contains',values:['keep'],negated:false};
const {createWorkspaceController}=await import('./src/lib/workspace/controller.ts');
const workspace=globalThis.__workspace=createWorkspaceController();
workspace.appliedFilters.update(filters=>({...filters,searchColumns:['message'],condition}));
workspace.sortKey.set('message');workspace.sortDirection.set('desc');workspace.resultToken.set('displayed');
const occurrence={timestamp:'2026-12-02T00:00:00.000000001Z',rowIndex:42};
let pending=false;
workspace.captureRows=()=>pending?'Wait for annotation changes.':{};
workspace.backend.set({groupTree:async request=>{calls.push(request);return {columns:request.groupColumns,
  result_token:'displayed',datetimeFormats:{timestamp:null},
  nodes:[{label:'alpha',count:2,children:[],first:occurrence,last:occurrence}],total:2};}});
workspace.projectDetail.set({project:{meta:{id:'case'}},columns:['host','timestamp','message'],column_kinds:{timestamp:'datetime'}});
const Panel=await compileHeadless('analysis/GroupingPanel');
const panel=await mountHeadless(Panel,{groupColumns:['host'],timeColumn:'timestamp',sortBy:'name',sortDirection:'asc'});
const exports=[], jumps=[];
panel.$on('openResults',event=>exports.push(event.detail));
panel.$on('jumpOccurrence',event=>jumps.push(event.detail));
try{
 await flush();
 assert.equal(calls.length,1);
 assert.equal(calls[0].timeColumn,'timestamp');
 assert.equal(calls[0].sortKey,'message');assert.equal(calls[0].sortDirection,'desc');
 assert.equal(calls[0].expectedResultToken,'displayed');
 assert.equal(panel.$capture_state().tree.nodes[0].first.rowIndex,42);
 panel.$capture_state().openResults();
 const {requestId,...scope}=calls[0];
 assert.deepEqual(exports,[{...scope,groupSortBy:'name',groupSortDirection:'asc',
  expectedResultToken:'displayed',expectedDatetimeFormats:{timestamp:null}}]);
 pending=true;
 panel.$capture_state().openResults();
 assert.equal(exports.length,1);
 pending=false;
 panel.$capture_state().jumpOccurrence(42);
 assert.equal(jumps[0].rowIndex,42);
 assert.equal(jumps[0].signal.aborted,false);
 panel.$set({resultReady:false});
 await flush();
 assert.equal(jumps[0].signal.aborted,true);
 panel.$capture_state().openResults();
 panel.$capture_state().jumpOccurrence(42);
 assert.equal(exports.length,1,'pending or unavailable rows cannot publish an older grouping');
 assert.equal(jumps.length,1);
 panel.$set({analysisBusy:true,resultReady:true});
 await flush();
 panel.$capture_state().openResults();
 assert.equal(exports.length,1);
 workspace.appliedFilters.update(filter=>({...filter,searchColumns:['host']}));
 await flush();
 assert.equal(calls.length,2,'a condition-only scope change must rescan groups');
 assert.deepEqual(calls[1].searchColumns,['host']);
 panel.$capture_state().jumpOccurrence(42);
 assert.equal(jumps[1].signal.aborted,false);
 panel.$set({timeColumn:''});
 await flush();
 assert.equal(jumps[1].signal.aborted,true);
 assert.equal(calls.length,3);
 assert.equal('timeColumn' in calls[2],false);
} finally { panel.$destroy(); workspace.dispose(); }
`));

test("repeated group selection is a no-op and Ungroup restores pre-existing OR rules", () => {
  const state = createConditionState();
  const original = { kind: "or" as const, children: [
    { column: "gate", op: "eq" as const, values: ["keep"], negated: false },
    { column: "gate", op: "eq" as const, values: ["other"], negated: false },
  ] };
  state.conditionTree.set(presetCondition(original)!);
  state.filterByGroupPath(["host", "user"], [node("alpha"), node("a,b")]);
  const selected = get(state.conditionTree);
  let publications = 0;
  const unsubscribe = state.conditionTree.subscribe(() => publications++);
  for (let index = 0; index < 5; index++) state.filterByGroupPath(["host", "user"], [node("alpha"), node("a,b")]);
  assert.equal(get(state.conditionTree), selected);
  assert.equal(publications, 1, "unchanged selections do not publish another query/history update");
  assert.equal(selected.children.length, 3);
  assert.deepEqual(get(state.conditionPayload), { kind: "and", children: [original,
    { column: "host", op: "eq", values: ["alpha"], negated: false },
    { column: "user", op: "eq", values: ["a,b"], negated: false },
  ] });
  state.clearGroupFilter();
  assert.deepEqual(get(state.conditionPayload), original);
  unsubscribe();
});

test("a new group path replaces its own constraints and retains later manual filters", () => {
  const state = createConditionState();
  state.filterByValue("gate", "keep");
  state.filterByGroupPath(["host", "user"], [node("alpha"), node("alice")]);
  state.filterByValue("message", "manual");
  state.filterByGroupPath(["host", "user"], [node("beta"), node("bob")]);
  const conditions = get(state.conditionTree).children as import("../stores/condition").EditorCondition[];
  assert.deepEqual(conditions.map(row => [row.column, row.value]), [
    ["gate", "keep"], ["host", "beta"], ["user", "bob"], ["message", "manual"],
  ]);
  state.moveNode(conditions[2].id, 1);
  state.clearGroupFilter();
  assert.deepEqual((get(state.conditionTree).children as typeof conditions).map(row => [row.column, row.value]), [
    ["gate", "keep"], ["message", "manual"],
  ]);
});

test("statistics keep the entire typed match when a saved group is shortened or cleared", () => {
  for (const groupFirst of [true, false]) {
    const state = createConditionState();
    const group = () => state.filterByGroupPath(["host", "id"], [node("a"), { ...node("1"), valueKind: "int" }]);
    if (groupFirst) group();
    state.filterByValue("id", "1", "int");
    if (!groupFirst) group();
    state.filterByValue("id", "1", "int");
    assert.equal(get(state.conditionTree).children.length, 3);
    const restored = createConditionState();
    restored.restoreViewConditions(structuredClone(get(state.conditionTree)));
    restored.restoreGroupFilter(state.snapshotGroupFilter());
    assert.ok(restored.snapshotGroupFilter());
    const typed = [
      { column: "id", op: "eq", values: ["1"], negated: false },
      { column: "id", op: "kind", values: ["int"], negated: false },
    ];
    restored.filterByGroupPath(["host"], [node("a")]);
    const rules = (get(restored.conditionPayload) as { children: { column: string }[] }).children;
    assert.deepEqual(rules.filter(rule => rule.column === "id"), typed);
    restored.clearGroupFilter();
    assert.deepEqual(get(restored.conditionPayload), { kind: "and", children: typed });
  }
});

test("group values keep restored constraints when the grouping column or UTC granularity differs", () => {
  const day = { ...node("2026-01-01"), range: { start: "2026-01-01T00:00:00Z", end: "2026-01-02T00:00:00Z" } };
  const month = { ...node("2026-01"), range: { start: day.range.start, end: "2026-02-01T00:00:00Z" } };
  for (const [column, selected] of [["user", node("alice")], ["time", month]] as const) {
    const state = createConditionState();
    state.filterByGroupPath(["time"], [day]);
    const prior = get(state.conditionPayload);
    const snapshot = state.snapshotGroupFilter();
    state.conditionTree.set(structuredClone(get(state.conditionTree)));
    state.restoreGroupFilter(snapshot);
    state.filterByGroupPath([column], [selected], "narrow");
    assert.deepEqual(get(state.groupSelection)?.columns, [column]);
    const current = get(state.conditionTree).children as EditorCondition[];
    assert.deepEqual(current.map(rule => rule.value), [day.range.start, day.range.end,
      column === "user" ? "alice" : month.range.end]);
    state.clearGroupFilter();
    assert.deepEqual(get(state.conditionPayload), prior);
  }
});

test("existing exact rules and restored paths are not duplicated or claimed by grouping", () => {
  const state = createConditionState();
  const original = { column: "host", op: "eq" as const, values: ["alpha"], negated: false };
  state.conditionTree.set(presetCondition(original)!);
  state.filterByGroupPath(["host", "user"], [node("alpha"), node("alice")]);
  assert.equal(get(state.conditionTree).children.length, 2);
  state.clearGroupFilter();
  assert.deepEqual(get(state.conditionPayload), original);
  state.filterByGroupPath(["user"], [node("alice")]);
  const saved = structuredClone(get(state.conditionTree));
  state.conditionTree.set(saved);
  state.filterByGroupPath(["user"], [node("alice")]);
  assert.equal(get(state.conditionTree).children.length, 2);
  state.clearGroupFilter();
  assert.deepEqual(get(state.conditionTree), saved, "restored Rules are preserved without proof of control ownership");
});

test("editing a group constraint converts it into a user rule that Ungroup preserves", () => {
  const state = createConditionState();
  state.filterByGroupPath(["host"], [node("alpha")]);
  state.patchCondition(get(state.conditionTree).children[0].id, { value: "manually edited" });
  const edited = structuredClone(get(state.conditionTree));
  state.clearGroupFilter();
  assert.deepEqual(get(state.conditionTree), edited);
  state.filterByGroupPath(["host"], [node("beta")]);
  assert.equal(get(state.conditionTree).children.length, 2);
  state.clearGroupFilter();
  assert.deepEqual(get(state.conditionTree), edited);
});

test("managed rule IDs identify only predicates added by Groups and conversion preserves their exact query", () => {
  const state = createConditionState();
  state.addFilterCondition("event", "eq", "1");
  const manualId = get(state.conditionTree).children[0].id;
  const date = { ...node("2026-11-19"), range: {
    start: "2026-11-19T00:00:00.000000001Z", end: "2026-11-20T00:00:00.000000001Z",
  } };
  state.filterByGroupPath(["event", "created", "host"], [node("1"), date, missingNode()]);
  const owned = state.snapshotGroupFilter()!;
  assert.deepEqual(get(state.groupRuleIds), owned.ids);
  assert.equal(get(state.groupRuleIds).includes(manualId), false, "deduplicated manual rules must stay editable");
  const tree = structuredClone(get(state.conditionTree));
  const payload = structuredClone(get(state.conditionPayload));
  state.makeGroupRulesEditable();
  assert.deepEqual(get(state.groupRuleIds), []);
  assert.equal(get(state.groupSelection), null);
  assert.equal(state.snapshotGroupFilter(), null);
  assert.deepEqual(get(state.conditionTree), tree, "Make rule keeps IDs, nanosecond ranges and null predicates intact");
  assert.deepEqual(get(state.conditionPayload), payload);
  state.clearGroupFilter();
  assert.deepEqual(get(state.conditionTree), tree, "Ungroup cannot remove converted ordinary rules");

  state.filterByGroupPath(["message"], [node("new group")]);
  state.clearGroupFilter();
  assert.deepEqual(get(state.conditionTree), tree, "later group navigation still preserves the converted path");
});

test("editing, deleting or changing the root operator retires managed-rule presentation without deleting other Rules", () => {
  for (const change of ["edit-owned", "remove-owned", "edit-manual", "remove-manual", "root-or"] as const) {
    const state = createConditionState();
    state.addFilterCondition("event", "eq", "1");
    const manualId = get(state.conditionTree).children[0].id;
    state.filterByGroupPath(["event", "host"], [node("1"), node("alpha")]);
    const ownedId = state.snapshotGroupFilter()!.ids[0];
    if (change === "edit-owned") state.patchCondition(ownedId, { value: "edited host" });
    else if (change === "remove-owned") state.removeNode(ownedId);
    else if (change === "edit-manual") state.patchCondition(manualId, { value: "2" });
    else if (change === "remove-manual") state.removeNode(manualId);
    else state.setGroupKind(get(state.conditionTree).id, "or");
    const edited = structuredClone(get(state.conditionTree));
    assert.deepEqual(get(state.groupRuleIds), [], change);
    assert.equal(get(state.groupSelection), null, change);
    state.clearGroupFilter();
    assert.deepEqual(get(state.conditionTree), edited, `${change}: retiring management cannot remove remaining Rules`);
  }
});

test("editing or removing a deduplicated manual predicate retires the full group path without deleting Rules", () => {
  for (const change of ["edit", "remove"] as const) {
    const state = createConditionState();
    state.addFilterCondition("event", "eq", "1");
    const manualId = get(state.conditionTree).children[0].id;
    state.filterByGroupPath(["event", "host"], [node("1"), node("alpha")]);
    const snapshot = state.snapshotGroupFilter()!;
    assert.equal(snapshot.ids.length, 1, "the matching manual event predicate is not owned by grouping");
    assert.equal(get(state.groupSelection)?.path[0].label, "1");
    if (change === "edit") state.patchCondition(manualId, { value: "2" });
    else state.removeNode(manualId);
    const manual = structuredClone(get(state.conditionTree));
    assert.equal(get(state.groupSelection), null, change);
    assert.equal(state.snapshotGroupFilter(), null, change);
    state.clearGroupFilter();
    assert.deepEqual(get(state.conditionTree), manual, "retiring ownership cannot delete manual or formerly managed Rules");

    const restored = createConditionState();
    restored.conditionTree.set(structuredClone(manual));
    restored.restoreGroupFilter(snapshot);
    assert.equal(get(restored.groupSelection), null, "matching owned IDs cannot restore a stale full path");
    restored.clearGroupFilter();
    assert.deepEqual(get(restored.conditionTree), manual);
  }
});

test("selected group metadata keeps exact context without retaining result branches", () => {
  const state = createConditionState();
  const range = { start: "2026-11-19T00:00:00.000000001Z", end: "2026-11-20T00:00:00.000000001Z" };
  const date = { ...node("2026-11-19", [node("unused result")]), range, first: { timestamp: range.start, rowIndex: 1 } };
  const path = [date, missingNode([node("another unused result")])];
  state.filterByGroupPath(["created", "host"], path);
  const selected = get(state.groupSelection)!;
  assert.deepEqual(selected.columns, ["created", "host"]);
  assert.deepEqual(selected.path, [{ label: date.label, range }, { label: "", valueKind: "null" }]);
  assert.notEqual(selected.path[0].range, range);
  assert.equal(groupDisplayValue(selected.path[1]), "(missing / null)");
  const missing = get(state.conditionTree).children[2];
  assert.equal(missing.type, "condition");
  assert.equal(Reflect.set(missing, "value", "edited"), false);
  assert.equal(Reflect.set(missing.sourceValues!, 0, "string"), false);
  state.addCondition("root", "other");
  state.patchCondition(get(state.conditionTree).children[3].id, { value: "manual" });
  assert.equal(get(state.groupSelection), selected);
  state.patchCondition(get(state.conditionTree).children[0].id, { value: "manual edit" });
  assert.equal(get(state.groupSelection), null, "manual edits retire the managed breadcrumb");
});

test("a tab can restore verified group ownership without changing or reclaiming edited Rules", () => {
  const original = { kind: "or" as const, children: [
    { column: "gate", op: "eq" as const, values: ["keep"], negated: false },
    { column: "gate", op: "eq" as const, values: ["other"], negated: false },
  ] };
  const source = createConditionState();
  source.conditionTree.set(presetCondition(original)!);
  source.filterByGroupPath(["host", "user"], [node("alpha"), node("alice")]);
  const savedTree = structuredClone(get(source.conditionTree));
  const savedFilter = source.snapshotGroupFilter()!;
  savedFilter.selection.path[0].label = "mutated snapshot";
  assert.equal(get(source.groupSelection)?.path[0].label, "alpha");
  const verified = source.snapshotGroupFilter()!;
  const restored = createConditionState();
  restored.conditionTree.set({ ...savedTree, children: [...savedTree.children, savedTree.children[1]] });
  restored.restoreGroupFilter(verified);
  assert.equal(get(restored.groupSelection), null, "a duplicated ID cannot prove ownership");
  restored.conditionTree.set(structuredClone(savedTree));
  const before = get(restored.conditionTree);
  restored.restoreGroupFilter(verified);
  assert.equal(get(restored.conditionTree), before, "restoring ownership never mutates investigation Rules");
  assert.deepEqual(get(restored.groupSelection), get(source.groupSelection));
  assert.deepEqual(get(restored.groupRuleIds), verified.ids);
  restored.filterByGroupPath(["host"], [node("alpha")]);
  assert.deepEqual(get(restored.conditionPayload), { kind: "and", children: [original,
    { column: "host", op: "eq", values: ["alpha"], negated: false },
  ] });
  restored.clearGroupFilter();
  assert.deepEqual(get(restored.conditionPayload), original);

  const changed = createConditionState();
  changed.conditionTree.set(structuredClone(savedTree));
  changed.patchCondition(verified.ids[0], { value: "edited after capture" });
  const edited = structuredClone(get(changed.conditionTree));
  changed.restoreGroupFilter(verified);
  assert.equal(get(changed.groupSelection), null);
  assert.deepEqual(get(changed.groupRuleIds), [], "unverified snapshots cannot make manual Rules read-only");
  changed.clearGroupFilter();
  assert.deepEqual(get(changed.conditionTree), edited, "mismatched snapshots cannot claim manual Rules");
});

const groupFixture = String.raw`
const {get}=await import('svelte/store');
const {presetCondition}=await import('./src/lib/stores/condition.ts');
const {createWorkspaceController}=await import('./src/lib/workspace/controller.ts');
const conditions=globalThis.__workspace=createWorkspaceController();
conditions.currentProjectId.set('case');
conditions.onDispose(conditions.filterInputs.subscribe(conditions.appliedFilters.set));
const flush=async()=>{for(let i=0;i<8;i++){await Promise.resolve();await tick();}};
const setUp=(columns,column_kinds,groupTree=async request=>({columns:request.groupColumns,nodes:[],total:1}))=>{
 conditions.backend.set({groupTree});
 conditions.projectDetail.set({project:{meta:{id:'case'}},columns,column_kinds});
};
const Panel=await compileHeadless('analysis/GroupingPanel');
`;

test("the grouping limit survives aggregation and still permits focusing existing levels", () => runSvelteTest(groupFixture + String.raw`
const { MAX_GROUP_LEVELS } = await import('./src/lib/analysis/grouping.ts');
const columns = Array.from({length: MAX_GROUP_LEVELS + 1}, (_, i) => 'field' + i);
const full = columns.slice(0, MAX_GROUP_LEVELS);
setUp(columns, {});
const tools = await mountHeadless(await compileHeadless('filters/FilterControls'), {
  groupSession: {columns: full.slice(0, -1)},
});
const focused = [];
tools.$inject_state({drawerEl: {querySelector: selector => ({focus: () => focused.push(selector)})}});
await tools.openGroupingForColumn(full.at(-1), true);
await tools.openGroupingForColumn(full[1], true);
await tools.openGroupingForColumn(columns.at(-1), true);
assert.deepEqual(focused, ['#group-level-' + (MAX_GROUP_LEVELS - 1), '#group-level-1', '#group-limit']);
assert.deepEqual(tools.snapshotGrouping().columns, full);
const panel = await mountHeadless(Panel, {groupColumns: full});
const state = () => panel.$capture_state();
await state().addLevel(columns.at(-1));
await flush();
assert.deepEqual(state().tree.columns, full);
assert.equal(state().atLimit, true);
state().removeLevel(full[0]);
await flush();
assert.equal(state().atLimit, false);
await state().addLevel(columns.at(-1));
await flush();
assert.deepEqual(state().tree.columns, columns.slice(1));
panel.$destroy();
tools.$destroy();
conditions.dispose();
`));

test("Remove level and Ungroup all clear their owned filters while local Back keeps the hierarchy", () => runSvelteTest(groupFixture + String.raw`
const original={kind:'or',children:[{column:'gate',op:'eq',values:['keep'],negated:false},{column:'gate',op:'eq',values:['other'],negated:false}]};
conditions.conditionTree.set(presetCondition(original));
const columns=['host','user','event'];
const path=['alpha','alice','9007199254740993'].map(label=>({label,count:1,children:[]}));
setUp(columns,{host:'string',user:'string',event:'int'});
const panel=await mountHeadless(Panel,{groupColumns:[...columns]});
const state=()=>panel.$capture_state();
const expected=length=>length?{kind:'and',children:[original,...columns.slice(0,length).map((column,index)=>({column,op:'eq',values:[path[index].label],negated:false}))]}:original;
try{
 await flush();assert.equal(state().sortBy,'count');assert.equal(state().sortDirection,'desc');
 state().applyPath(path);await flush();
 for(const length of [2,1,0]){
  state().removeLevel(columns[length]);await flush();
  assert.deepEqual(state().groupColumns,columns.slice(0,length));
  assert.deepEqual(get(conditions.conditionPayload),expected(length));
  assert.equal(get(conditions.groupSelection)?.path.length??0,length);
 }
 assert.equal(state().tree,null);
 panel.$set({groupColumns:[...columns]});await flush();state().applyPath(path.slice(0,1));await flush();
 state().applyPath(path);await flush();
 assert.deepEqual(get(conditions.conditionPayload),expected(3));
 state().applyPath(path.slice(0,1));await flush();
 assert.deepEqual(get(conditions.conditionPayload),expected(3),'clicking a parent value must keep the counted child scope');
 assert.equal(get(conditions.groupSelection).path.length,3);
 state().ungroupAll();await flush();
 assert.deepEqual(state().groupColumns,[]);
 assert.deepEqual(get(conditions.conditionPayload),original);
 assert.equal(get(conditions.groupSelection),null);
 panel.$set({groupColumns:[...columns]});await flush();state().applyPath(path);await flush();
 for(const length of [2,1,0]){
  state().selectPath(length);await flush();
  assert.deepEqual(state().groupColumns,columns,'local Back must retain configured group levels');
  assert.deepEqual(get(conditions.conditionPayload),expected(length));
 }
 state().applyPath(path);await flush();
 panel.$destroy();
 const restored=await mountHeadless(Panel,{groupColumns:[...columns]});await flush();
 assert.equal(get(conditions.groupSelection).path.length,3,'closing the drawer must not discard the managed path');
 restored.$capture_state().selectPath(1);await flush();
 assert.deepEqual(get(conditions.conditionPayload),expected(1));
 restored.$destroy();
}finally{conditions.dispose();}
`));

test("history keeps restored group Rules through additions and removes only edited levels", () => runSvelteTest(groupFixture + String.raw`
const original={kind:'or',children:[{column:'gate',op:'eq',values:['keep'],negated:false},{column:'gate',op:'eq',values:['other'],negated:false}]};
conditions.conditionTree.set(presetCondition(original));
conditions.addFilterCondition('tenant','eq','manual');
const manual=structuredClone(get(conditions.conditionPayload));
const columns=['host','user','event'];
const path=['alpha','alice','9007199254740993'].map(label=>({label,count:1,children:[]}));
const history=conditions;history.setHistoryProject('case');history.resetHistory(get(conditions.conditionTree),0);
const record=()=>history.recordAppliedCondition(0,get(conditions.conditionTree),0,conditions.snapshotGroupFilter());
setUp([...columns,'gate','tenant'],{host:'string',user:'string',event:'int'});
let panel=await mountHeadless(Panel,{groupColumns:[...columns]});
try{
 await flush();panel.$capture_state().applyPath(path);await flush();record();
 const selected=structuredClone(get(conditions.conditionPayload));
 panel.$capture_state().removeLevel('event');await flush();record();
 assert.deepEqual(panel.$capture_state().groupColumns,columns.slice(0,2));
 history.goBack();const restored=get(history.historyRestore);
 conditions.conditionTree.set(structuredClone(restored.tree));conditions.restoreGroupFilter(restored.groupFilter);await flush();
 assert.deepEqual(get(conditions.conditionPayload),selected);
 await panel.$capture_state().addLevel('gate');await flush();
 assert.deepEqual(get(conditions.conditionPayload),selected,'adding a different level preserves the restored path');
 panel.$capture_state().removeLevel('gate');await flush();
 assert.deepEqual(get(conditions.conditionPayload),selected,'removing an unrelated level preserves the restored path');
 panel.$destroy();panel=await mountHeadless(Panel,{groupColumns:columns.slice(0,2)});await flush();
 assert.deepEqual(get(conditions.conditionPayload),selected,'mounting with shorter configured levels must preserve exact historical Rules');
 assert.equal(get(conditions.groupSelection).path.length,3);
 panel.$capture_state().removeLevel('user');await flush();
 assert.deepEqual(panel.$capture_state().groupColumns,['host']);
 assert.equal(get(conditions.groupSelection).path.length,1);
 conditions.clearGroupFilter();await flush();
 assert.deepEqual(get(conditions.conditionPayload),manual,'only an explicit hierarchy change removes owned suffixes; manual Rules survive');
}finally{panel.$destroy();conditions.dispose();}
`));

test("group choices, Back and level changes apply before another click can reuse stale counts", () => runSvelteTest(String.raw`
globalThis.window={dispatchEvent(){}};
globalThis.document={dispatchEvent(){},documentElement:{style:{setProperty(){}}}};
globalThis.Element=class {};globalThis.HTMLElement=class {};
globalThis.__annotations=writable({});
const {get}=await import('svelte/store');
const nodes=['alpha','beta'].map(label=>({label,count:1,children:[]}));
const detail={project:{meta:{id:'groups',name:'hosts.csv',total_records:2,flagged_records:0}},
 columns:['host','user'],column_kinds:{host:'string',user:'string'},column_max_chars:{},iocs:[]};
const requests=[];
let finish;
const backend={loadViewState:async()=>({status:'missing'}),saveViewState:async()=>{},cancelRequest:async()=>0,
 queryProjectRows:async()=>({offset:0,rows:[],total_rows:2,total_filtered_rows:0,annotated_total:0,annotated_filtered:0,annotation_revision:0}),
 groupTree:async({condition,groupColumns})=>{
   requests.push({condition,groupColumns});
   return condition?new Promise(resolve=>finish=resolve):{columns:groupColumns,nodes,total:2};
 }};
const settle=()=>new Promise(resolve=>setImmediate(resolve));
const project=await mountHeadless(await compileHeadless('ProjectView'),{projectDetail:detail,backend});
await settle();
const {workspace,submitSearch}=project.$capture_state();
globalThis.__workspace=workspace;
const panel=await mountHeadless(await compileHeadless('analysis/GroupingPanel'),{groupColumns:['host']});
panel.$on('submit',submitSearch);
const state=()=>panel.$capture_state();
await settle();
state().applyPath([nodes[0]]);
await settle();
assert.equal(state().tree,null);
state().applyPath([nodes[1]]);
assert.deepEqual(get(workspace.conditionPayload).values,['alpha']);
finish({columns:['host'],nodes:[nodes[0]],total:1});
await settle();
state().selectPath(0);
await settle();
assert.equal(get(workspace.appliedFilters).condition,null);
assert.equal(state().tree.total,2);
state().applyPath([nodes[0]]);
await settle();
finish({columns:['host'],nodes:[nodes[0]],total:1});
await settle();
requests.length=0;
await state().replaceColumn(0,'user');
await settle();
assert.equal(get(workspace.appliedFilters).condition,null);
assert.deepEqual(requests,[{condition:null,groupColumns:['user']}]);
assert.deepEqual(state().tree.columns,['user']);
assert.equal(state().tree.total,2);
panel.$destroy();project.$destroy();
`));

test("group selection, Ungroup and hierarchy edits synchronize through the actual panel", () => runSvelteTest(groupFixture + String.raw`
const original={column:'gate',op:'eq',values:['keep'],negated:false};
conditions.conditionTree.set(presetCondition(original));
const path=[{label:'alpha',count:1,children:[]}];
const requests=[];
setUp(['host','time'],{host:'string',time:'datetime'},async request=>{
 requests.push(request);return {columns:request.groupColumns,nodes:path,total:1};
});
const panel=await mountHeadless(Panel,{groupColumns:['host']});
const state=()=>panel.$capture_state();
try{
 await flush();state().applyPath(path);await flush();
 assert.equal(requests.length,2);
 for(let i=0;i<5;i++){state().applyPath(path);await flush();}
 assert.equal(requests.length,2,'Repeated clicks must not reload the same group results');
 assert.equal(get(conditions.conditionTree).children.length,2);
 state().ungroupAll();await flush();
 assert.deepEqual(get(conditions.conditionPayload),original);
 assert.deepEqual(state().groupColumns,[]);assert.equal(state().tree,null);
 panel.$set({groupColumns:['host']});await flush();state().applyPath(path);await flush();
 await state().replaceColumn(0,'time');await flush();
 assert.deepEqual(get(conditions.conditionPayload),original,'Changed group levels retire the former path');
 assert.deepEqual(state().groupColumns,['time']);
}finally{panel.$destroy();conditions.dispose();}
`));

test("changing a mixed level's calendar grouping retains its order, scope and keyboard focus", () => runSvelteTest(String.raw`
const requests = [];
const focus = [];
const columns = ['event', 'timestamp'];
globalThis.__annotations = writable({});
globalThis.__workspace = {
  backend: writable({groupTree: async request => {
    requests.push(request);
    return {columns: request.groupColumns, nodes: [], total: 0};
  }}),
  projectDetail: writable({project: {meta: {id: 'case'}}, columns, column_kinds: {event: 'string', timestamp: 'string'}}),
  columnFormats: writable({}), columnLabels: writable(new Map()), groupSelection: writable(null),
  analysisQuery: writable({search: 'keep', searchColumns: ['event'], flagFilter: 'all', bookmarkedOnly: false, condition: null}),
  createReadScope: () => ({run: (_key, _api, request) => request('read'), cancel(){}, cancelAll(){}, dispose(){}}),
};
const panel = await mountHeadless(await compileHeadless('analysis/GroupingPanel'), {groupColumns: columns});
panel.$inject_state({panel: {isConnected: true, querySelector(selector) {
  return {focus: options => focus.push([selector, options])};
}}});
try {
  await tick();
  assert.deepEqual(requests.at(-1).groupGranularities, ['exact', 'exact']);
  for (const value of ['day', 'hour', 'exact']) {
    const control = {isConnected: true};
    document.activeElement = control;
    const next = panel.$capture_state().changeGranularity('timestamp', 1, value, control);
    control.isConnected = value === 'hour';
    await next;
    assert.deepEqual(requests.at(-1).groupColumns, columns);
    assert.deepEqual(requests.at(-1).groupGranularities, ['exact', value]);
    assert.equal(requests.at(-1).search, 'keep');
    assert.deepEqual(requests.at(-1).searchColumns, ['event']);
  }
  assert.deepEqual(focus, Array.from({length: 2}, () => ['#group-calendar-1', {preventScroll: true}]));
  globalThis.__workspace.projectDetail.update(detail => ({...detail, columns: [...columns, 'actor']}));
  await tick();
  const state = () => panel.$capture_state();
  await state().changeGranularity('event', 0, 'month', {});
  await state().changeGranularity('timestamp', 1, 'day', {});
  await state().replaceColumn(1, 'actor');
  assert.deepEqual(state().granularities, {event: 'month'});
  await state().replaceColumn(1, 'timestamp');
  assert.deepEqual(requests.at(-1).groupGranularities, ['month', 'exact']);
} finally { panel.$destroy(); }
`));

test('keyboard grouping keeps focus when the level selectors change', () => runSvelteTest(String.raw`
const columns=['first','middle','last'];
globalThis.document={body:{},activeElement:null};
globalThis.__annotations=writable({});
globalThis.__workspace={backend:writable(null),columnFormats:writable({}),columnLabels:writable(new Map()),
 projectDetail:writable({project:{meta:{id:'case'}},columns}),groupSelection:writable(null),clearGroupFilter(){},
 analysisQuery:writable({search:'',searchColumns:[],flagFilter:'all',bookmarkedOnly:false,condition:null}),
 createReadScope:()=>({cancelAll(){},dispose(){}})};
const Panel=await compileHeadless('analysis/GroupingPanel');
const cases=[
 {levels:columns,removing:'first',expected:['middle','last'],focus:'#group-level-0'},
 {levels:columns,removing:'middle',expected:['first','last'],focus:'#group-level-1'},
 {levels:columns,removing:'last',expected:['first','middle'],focus:'#group-level-1'},
 {levels:['first'],removing:'first',expected:[],focus:'#group-next-column'},
 {levels:columns,removing:null,expected:[],focus:'#group-next-column'},
 {levels:columns,removing:'first',expected:['middle','last'],focus:null,detail:1},
 {levels:columns,removing:'first',expected:['middle','last'],focus:null,changedFocus:true},
];
for(const item of cases){
 const component=await mountHeadless(Panel,{groupColumns:item.levels});
 const changes=[];
 component.$inject_state({panel:{isConnected:true,querySelector:selector=>({focus:()=>changes.push(selector)})}});
 const trigger={};
 document.activeElement=trigger;
 const event={detail:item.detail??0,currentTarget:trigger};
 if(item.removing)component.$capture_state().removeLevel(item.removing,event);
 else component.$capture_state().ungroupAll(event);
 document.activeElement=item.changedFocus?{}:document.body;
 for(let step=0;step<4;step++)await tick();
 assert.deepEqual(component.$capture_state().groupColumns,item.expected);
 assert.deepEqual(changes,item.focus===null?[]:[item.focus]);
 component.$destroy();
}
const component=await mountHeadless(Panel,{groupColumns:[]});
const option=document.activeElement={};
const select={isConnected:true,contains:node=>node===option};
let focused;
component.$inject_state({panel:{isConnected:true,querySelector:selector=>select.isConnected
 ? select : {focus:()=>focused=selector}}});
const adding=component.$capture_state().addLevel('first');
select.isConnected=false;
await adding;
assert.equal(focused,'#group-next-column','a native picker may focus its selected option');
component.$destroy();
`));
