import test from "node:test";
import assert from "node:assert/strict";
import type { Backend } from "../backend";
import { runSvelteTest } from "../../../tests/ui/headlessSvelte.ts";
import { countLog, readOrigin, logLabels, logFilters, type LogSource } from "./logs.ts";
import { difference, groupRows } from "./compare.ts";
import type { Cell, QueryFilters } from "../types";

function cell(text: string): Cell {
  return { text, kind: "string", truncated: false, length: text.length };
}

function source(id: string, filters?: QueryFilters): LogSource {
  return { id, name: id, time: id, fields: ["message"], enabled: true,
    columns: [id, "message"], labels: new Map(), filters };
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

test("unvisited batch tabs merge only when no saved filters exist", async () => {
  let status = "missing";
  const api = {
    loadViewState: async () => ({ status }),
    queryProjectRows: async () => ({ total_filtered_rows: 2 }),
  } as unknown as Backend;
  assert.equal((await countLog(api, source("a"), "", "id", true, "time")).expectedCount, 2);
  status = "unreadable";
  await assert.rejects(countLog(api, source("a"), "", "id", true, "time"), /filters/);
});

test("timeline counts retain the literal and applied scope and exclude invalid dates", () => {
  const filters: QueryFilters = { search: "one", searchColumns: ["message"], bookmarkedOnly: true,
    flagFilter: "all", condition: { tag: "test", negated: false } };
  const original = structuredClone(filters);
  const literal = ' "x" | y ';
  const log = source("a", filters);
  const input = logFilters(log, literal, true, log.time);
  assert.deepEqual(input.condition, { kind: "and", children: [original.condition,
    { column: "", op: "contains", values: [literal], negated: false },
    { column: "a", op: "ge", values: ["1677-09-21T00:12:43.145224192Z"], negated: false }] });
  assert.equal(input.bookmarkedOnly, true);
  assert.deepEqual(input.searchColumns, ["message"]);
  const idle = source("b", { ...filters, search: "" });
  assert.deepEqual(logFilters(idle, literal, true).searchColumns, [], "inactive search columns cannot hide a match");
  assert.deepEqual(filters, original);
  assert.deepEqual(logFilters(log, literal, false).condition,
    { column: "", op: "contains", values: [literal], negated: false });
  assert.equal(logFilters(log, "", false).search, "");
  assert.throws(() => logFilters(source("a"), literal, true), /filters/);
});

test("comparison groups full typed values after exclusions and highlights Unicode differences", () => {
  const rows = [cell("1"), cell("1"), { ...cell("1"), kind: "int" as const }].map((ua, index) =>
    ({ index, cells: { ua, time: cell(String(index)) } }));
  assert.equal(groupRows(rows, ["time", "ua"]).length, 3);
  assert.deepEqual(groupRows(rows, ["ua"]).map(p => p.indices), [[0, 1], [2]]);
  const prefix = "x".repeat(5000);
  assert.deepEqual(difference(cell(prefix + "😀abc"), cell(prefix + "😁abc")),
    { prefix, change: "😁", suffix: "abc" });
  assert.equal(difference(cell("abc"), cell("ac")).change, "∅");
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

test("timeline isolates unavailable logs and only recounts changed sources", () => runSvelteTest(String.raw`
const reads = [];
const detail = id => ({project:{meta:{id}},columns:['t','u'],columns_meta:[],column_kinds:{t:'datetime'}});
const backend = {
  loadProject: async id => {
    if(id==='broken') throw Error('cannot open');
    return detail(id);
  },
  queryProjectRows: async ({projectId, pageColumns, condition}) => {
    assert.deepEqual(pageColumns, []);
    reads.push(projectId);
    if(projectId==='retry' && condition.column==='t') throw Error('read failed');
    return {total_filtered_rows:2};
  },
};
const logs=['first','broken','retry','last'].map(id=>({id,name:id,filters:{
  search:'',flagFilter:'all',bookmarkedOnly:false,searchColumns:[],condition:null,
}}));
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
  assert.equal(state().failures.get('retry'),'read failed');
  assert.deepEqual(reads,['first','retry','last']);
  state().submit();assert.equal(submitted,undefined);
  panel.$set({sources:state().sources.map(s=>s.id==='retry'?{...s,time:'u'}:s)});
  await tick();await timer();await tick();
  assert.deepEqual(reads,['first','retry','last','retry']);
  state().submit();
  assert.deepEqual(submitted.logs.map(log=>log.projectId),['first','retry','last']);
  panel.$set({within:false});await tick();await timer();await tick();
  assert.equal(reads.length,7);
} finally {panel.$destroy();}
`));
