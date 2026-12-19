import test from "node:test";
import assert from "node:assert/strict";
import type { Backend } from "../backend";
import { runSvelteTest } from "../../../tests/ui/headlessSvelte.ts";
import { configureLog, readOrigin, logLabels } from "./logs.ts";
import { difference, groupRows, loadComparison, MAX_COMPARE_ROWS } from "./compare.ts";
import type { Cell, ViewState, LoadViewStateResult } from "../types";

function cell(text: string): Cell {
  return { text, kind: "string", truncated: false, length: text.length };
}

test("same-name logs use UUIDs independent of tab order, including matching prefixes", () => {
  const logs = ["12345678-a", "12345678-b", "abcdef01-c"].map(id => ({ id, name: "access.log" }));
  logs.push({ id: "unique", name: "vpn.log" });
  const labels = logLabels(logs);
  assert.equal(labels.size, 3);
  assert.equal(labels.get("12345678-b"), "access.log [12345678-b]");
  assert.equal(labels.get("abcdef01-c"), "access.log [abcdef01]");
  assert.deepEqual(logLabels(logs.reverse()), labels);
});

const columns = (...ids: string[]) => ids.map((id, order) => ({ id, order, label: id, source: id }));

const savedView: ViewState = {
  version: 1, search: "  alice ", searchColumns: ["user"], flagFilter: "critical", bookmarkedOnly: true,
  condition: null, hiddenColumns: ["ip"], columnOrder: ["user", "ip", "time"],
  sortKey: null, sortDirection: "asc", columnWidths: {}, logicalRow: 0,
};

test("unvisited tabs use saved filters and visibility without silently widening an unreadable view", async () => {
  const kinds = { time: "datetime" } as const;
  const tab = { id: "a", name: "a", columnsMeta: columns("time", "ip", "user") };
  let status: LoadViewStateResult["status"] = "ok";
  const api = { loadViewState: async () => ({ status, revision: "1", state: status === "ok" ? savedView : null }) };
  const log = await configureLog(api, tab, kinds);
  assert.deepEqual(log.columns, savedView.columnOrder);
  assert.deepEqual([...log.hidden], ["ip"]);
  assert.deepEqual(log.filters, { search: "alice", searchColumns: ["user"], flagFilter: "critical", bookmarkedOnly: true, condition: null });
  status = "missing";
  assert.equal((await configureLog(api, tab, kinds)).filterSummary.active, false);
  for (status of ["unreadable", "newer"] as const) await assert.rejects(configureLog(api, tab, kinds), /saved settings/);
});

test("timeline prefers a visible timestamp and leaves logs with only hidden timestamps unchecked", async () => {
  const kinds = { sent: "datetime", received: "datetime" } as const;
  const tab = { id: "a", name: "vpn", columnsMeta: columns("sent", "received", "message"), view: { ...savedView, hiddenColumns: ["sent"] } };
  const api = { loadViewState: async () => assert.fail("use the open tab") };
  const log = await configureLog(api, tab, kinds);
  assert.equal(log.time, "received");
  assert.equal(log.enabled, true);
  assert.deepEqual(log.times, ["sent", "received"]);
  log.hidden.clear();
  assert.deepEqual(tab.view.hiddenColumns, ["sent"]);
  tab.view.hiddenColumns.push("received");
  const hidden = await configureLog(api, tab, kinds);
  assert.equal(hidden.enabled, false);
  assert.equal(hidden.time, "sent");
});

test("bulk event field changes preserve the excluded time column's visibility", () => runSvelteTest(String.raw`
const Picker = await compileHeadless('filters/ColumnPicker');
const picker = await mountHeadless(Picker, {
  columns: ['user', 'message'], labels: new Map(), selection: new Set(['time', 'message']), inverted: true,
});
let hidden;
picker.$on('change', event => hidden = event.detail);
try {
  picker.$capture_state().setAllColumns(true);
  assert.deepEqual(hidden, new Set(['time']));
  picker.$capture_state().setAllColumns(false);
  assert.deepEqual(hidden, new Set(['time', 'user', 'message']));
} finally { picker.$destroy(); }
`));

test("comparison groups full typed values after exclusions and highlights Unicode differences", () => {
  const rows = [cell("1"), cell("1"), { ...cell("1"), kind: "int" as const }].map((ua, index) =>
    ({ index, cells: { ua, time: cell(String(index)) } }));
  assert.equal(groupRows(rows, ["time", "ua"]).length, 3);
  assert.deepEqual(groupRows(rows, ["ua"]).map(p => p.indices), [[0, 1], [2]]);
  const prefix = "x".repeat(5000);
  assert.deepEqual(difference(cell(prefix + "😀abc"), cell(prefix + "😁abc")),
    [{ text: prefix, changed: false }, { text: "😁", changed: true }, { text: "abc", changed: false }]);
});

test("comparison highlights disjoint edits without marking unchanged log fields", () => {
  const before = '{"EventID":4624,"Host":"STABLE","User":"bob"}';
  const after = '{"EventID":4625,"Host":"STABLE","User":"alice"}';
  const parts = difference(cell(before), cell(after));
  assert.equal(parts.map(p => p.text).join(""), after);
  assert.deepEqual(parts.filter(p => p.changed).map(p => p.text), ["5", "alice"]);
  const edits = difference(cell("aXb中d"), cell("ab1中de"));
  assert.deepEqual(edits.filter(p => p.changed).map(p => p.text), ["", "1", "e"]);
  assert.equal(edits.map(p => p.text).join(""), "ab1中de");
  assert.deepEqual(difference(cell("abc"), cell("ac"))[1], { text: "", changed: true });
  assert.deepEqual(difference(cell(""), cell("")), [{ text: "(empty)", changed: false }]);
  const number = { ...cell("1"), kind: "int" as const };
  assert.deepEqual(difference(cell("1"), number, true), [{ text: "1", changed: true }]);
  assert.deepEqual(difference(number, cell("1"), true), [{ text: '"1"', changed: true }]);
  const mixed = { ...cell("1"), kind: "mixed" as const };
  assert.deepEqual(difference(number, mixed, true), [{ text: '"1" (mixed types)', changed: true }]);
  assert.equal(difference(mixed, { ...mixed, text: "2" }).map(p => p.text).join(""), '"2" (mixed types)');
  for (const text of ["(empty)", "(null)", "(missing)"]) {
    assert.deepEqual(difference(cell(""), cell(text)), [{ text: JSON.stringify(text), changed: true }]);
  }
  assert.deepEqual(difference(cell("x"), undefined), [{ text: "(missing)", changed: true }]);
});

test("display escaping does not turn unchanged paths into edits", () => {
  const path = "C:\\logs\\".repeat(45) + "user";
  for (const suffix of [" ", "\t"]) {
    const parts = difference(cell(path), cell(path + suffix));
    assert.equal(parts.map(p => p.text).join(""), JSON.stringify(path + suffix));
    assert.deepEqual(parts.filter(p => p.changed).map(p => p.text), [JSON.stringify(suffix).slice(1, -1)]);
    assert.deepEqual(difference(cell(path + suffix), cell(path)).filter(p => p.changed), [{ text: "", changed: true }]);
  }
});

test("comparison retains the full text when an edit exceeds the detailed diff budget", () => {
  const log = (c: string) => cell(c.repeat(100) + " host=WS-17 " + c.repeat(100));
  const parts = difference(log("x"), log("y"));
  assert.deepEqual(parts.filter(p => !p.changed).map(p => p.text), [" host=WS-17 "]);
  const payload = "a".repeat(300_000);
  assert.deepEqual(difference(cell("A0B"), cell("A" + payload + "B")),
    [{ text: "A", changed: false }, { text: payload, changed: true }, { text: "B", changed: false }]);
});

test("whole-result comparison follows sorted pages, skips excluded IDs and expands truncated cells", async () => {
  const selection = { all: { total: 3, token: "sorted" }, ids: new Set([11]) };
  const row = (row_index: number, truncated = false) => ({
    row_index, cells: { value: { ...cell(String(row_index)), truncated } },
    flag: "", memo: null, tags: [], bookmarked: false,
  });
  const source = {
    current: () => true,
    readRows: async (ids: number[]) => {
      assert.deepEqual(ids, [8]);
      return { 8: { value: cell("8, full text") } };
    },
    readPage: async (offset: number) => ({
      offset, rows: offset ? [row(8, true)] : [row(19), row(11, true)],
      result_token: "sorted", total_filtered_rows: 3, total_rows: 30,
      annotated_total: 0, annotated_filtered: 0, annotation_revision: 0,
    }),
  };
  const rows = await loadComparison(selection, 1, source);
  assert.deepEqual(rows.map(r => [r.index, r.cells.value.text]), [[19, "19"], [8, "8, full text"]]);
  await assert.rejects(loadComparison({ ...selection, all: { total: 3, token: "old" } }, 1, source), /results changed/);
  await assert.rejects(loadComparison(selection, 150_000, source), /too large/);
});

test("comparison checks the selected count before reading rows or pages", async () => {
  const ids = new Set(Array.from({ length: MAX_COMPARE_ROWS }, (_, i) => i));
  let reads = 0;
  const source = {
    current: () => true,
    readRows: async (indices: number[]) => {
      reads++;
      assert.deepEqual(indices, [...ids]);
      return Object.fromEntries(indices.map(i => [i, { value: cell("a") }]));
    },
    readPage: async () => assert.fail("no pages should be requested"),
  };
  assert.equal((await loadComparison({ ids }, 1, source)).length, MAX_COMPARE_ROWS);
  ids.add(MAX_COMPARE_ROWS);
  await assert.rejects(loadComparison({ ids }, 1, source), /limited to/);
  await assert.rejects(loadComparison({ all: { total: MAX_COMPARE_ROWS + 2 }, ids: new Set([1]) }, 1, source), /limited to/);
  assert.equal(reads, 1);
});

test("origin lookup reads only trace columns and rejects missing or invalid references", async () => {
  const reads: string[][] = [];
  const columns = ["time", "name", "num", "event"];
  const target = { projectId: "result", rowIndex: 0 };
  const api = {
    getRowCells: async ({ columnIds }: { columnIds: string[] }) => {
      reads.push(columnIds);
      return { time: cell("7"), name: cell("b"), num: cell("9") };
    },
  } as unknown as Backend;
  const timeline = new Map([["b", "second"]]);
  assert.deepEqual(await readOrigin(api, { timeline }, columns, target, "id"), { projectId: "second", rowIndex: 8 });
  assert.deepEqual(await readOrigin(api, { source: "first" }, columns, target, "id"), { projectId: "first", rowIndex: 6 });
  assert.deepEqual(reads, [["name", "num"], ["time"]]);
  await assert.rejects(readOrigin(api, { timeline: new Map() }, columns, target, "id"), /unavailable/);
  await assert.rejects(readOrigin(api, { source: "first" }, ["name"], target, "id"), /unavailable/);
});

test("cross-log searches keep their initial scope and merge only hits even as tabs open", () => runSvelteTest(String.raw`
globalThis.__workspace={createReadScope:()=>({run:(_key,_api,work)=>work('id'),dispose(){}})};
const logs=['empty','temporary','error','first','last'].map(id=>({id,name:id,columnsMeta:[],temporary:id==='temporary'}));
const reads=[];
const backend={countLog:async ({projectId})=>{
  reads.push(projectId);
  if(projectId==='error') throw Error('cannot read');
  return {expectedCount:projectId==='empty'?0:2};
}};
const Panel=await compileHeadless('investigation/LogSearch');
const panel=await mountHeadless(Panel,{projectId:'first',backend,logs,literal:'alex'});
let merged;
panel.$on('merge',e=>merged=e.detail);
try {
  const search=panel.$capture_state().search();
  panel.$set({logs:[...logs,{id:'added',name:'added',columnsMeta:[]}]});
  await search;await tick();
  const state=panel.$capture_state();
  assert.deepEqual(reads,['empty','error','first','last']);
  assert.equal(state.checked,state.targets.length);
  assert.equal(state.total,4);
  assert.equal(state.unavailable,1);
  assert.deepEqual(state.ordered.map(log=>log.id),['first','last','error','empty']);
  state.merge();
  assert.deepEqual(merged.map(log=>[log.id,log.matchCount]),[['first',2],['last',2]]);
} finally {panel.$destroy();}
`));

test("timeline isolates unavailable logs and only recounts changed sources", () => runSvelteTest(String.raw`
const reads = [];
const detail = id => ({project:{meta:{id}},columns:['t','u','host','client','msg','ip','id','os'],columns_meta:[],column_kinds:{t:'datetime',u:'datetime'}});
const backend = {
  loadColumnKinds: async id => {
    if(id==='broken') throw Error('cannot open');
    return detail(id).column_kinds;
  },
  countLog: async ({projectId, time}) => {
    reads.push(projectId);
    if(projectId==='retry' && time==='t') throw Error('read failed');
    return {expectedCount:2};
  },
};
const logs=['first','broken','retry','last'].map(id=>({id,name:id,columnsMeta:detail(id).columns.map(id=>({id,label:id})),view:{
  version:1,hiddenColumns:[],columnWidths:{},logicalRow:0,sortKey:null,sortDirection:"asc",
  search:'',flagFilter:'all',bookmarkedOnly:false,searchColumns:[],condition:null,
}}));
logs[0].view.hiddenColumns=['u','ip'];
logs[0].view.columnOrder=['msg','t','host'];
logs[0].view.search='vpn';
logs[0].view.searchColumns=['ip'];
logs[3].view.searchColumns=['host'];
globalThis.__workspace={createReadScope:()=>({run:(_key,_api,work)=>work('id'),cancelAll(){},dispose(){}})};
const Panel=await compileHeadless('investigation/LogOptions');
const panel=await mountHeadless(Panel,{projectDetail:detail('first'),backend,logs});
const state=panel.$capture_state;
let timer;
globalThis.setTimeout=fn=>{timer=fn;};
let submitted;
panel.$on('submit',e=>submitted=e.detail);
try {
  await state().loadSources();await tick();await timer();await tick();
  assert.deepEqual(state().unavailable,[{name:'broken',error:'cannot open'}]);
  const {get}=await import('svelte/store');
  assert.equal(get(state().preview.get('retry')).error,'read failed');
  assert.deepEqual(reads,['first','retry','last']);
  assert.deepEqual(state().sources[0].times,['t','u']);
  state().submit();assert.equal(submitted,undefined);
  panel.$set({sources:state().sources.map(s=>s.id==='retry'?{...s,time:'u'}:s)});
  await tick();await timer();await tick();
  assert.deepEqual(reads,['first','retry','last','retry']);
  assert.equal(state().total,6);
  state().submit();
  assert.deepEqual(submitted.logs.map(log=>log.projectId),['first','retry','last']);
  assert.equal(submitted.logs[0].filters.search,'vpn');
  assert.deepEqual(submitted.logs[0].filters.searchColumns,['ip']);
  assert.deepEqual(submitted.logs[2].filters.searchColumns,[]);
  assert.deepEqual(submitted.logs[0].fields,['msg','host','client','id','os']);
  assert.deepEqual(submitted.logs[1].fields,['t','host','client','msg','ip','id','os']);
  panel.$set({sources:state().sources.map(s=>s.id==='retry'?{...s,hidden:new Set(['os','host'])}:s)});
  await tick();state().submit();
  assert.deepEqual(submitted.logs[1].fields,['t','client','msg','ip','id']);
  assert.equal(reads.length,4);
  panel.$set({within:false});await tick();
  submitted=undefined;
  state().submit();assert.equal(submitted,undefined);
  await timer();await tick();state().submit();
  assert.deepEqual(reads,['first','retry','last','retry','first']);
  assert.equal(submitted.logs[0].filters.search,'');
  assert.deepEqual(submitted.logs[0].fields,['msg','host','client','id','os']);
  assert.deepEqual(submitted.logs[1].fields,['t','client','msg','ip','id']);
} finally {panel.$destroy();}
`));
