import test from "node:test";
import assert from "node:assert/strict";
import { runSvelteTest } from "../../../tests/ui/headlessSvelte.ts";
import { configureLog } from "./logs.ts";
import { logLabels } from "../utils/logLabels.ts";
import { incompleteParents } from "../columns/jsonParents.ts";
import { changeMarker, difference, groupRows } from "./compare.ts";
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

test("visible log names stay distinct when spaces collapse, including literal ID suffixes", () => {
  const labels = logLabels([
    { id: "12345678-a", name: "Server Logs.csv" },
    { id: "12345678-b", name: "Server  Logs.csv" },
    { id: "other", name: "Server Logs.csv [12345678-b]" },
  ]);
  assert.equal(labels.get("12345678-a"), "Server Logs.csv [12345678-a]");
  assert.equal(labels.get("12345678-b"), "Server  Logs.csv [12345678-b] [12345678-b]");
  assert.equal(labels.has("other"), false);
});

const columns = (...ids: string[]) => ids.map((id, order) => ({ id, order, label: id, source: id }));

const savedView: ViewState = {
  search: "  alice ", searchColumns: ["user"], flagFilter: "critical", bookmarkedOnly: true,
  condition: null, hiddenColumns: ["ip"], columnOrder: ["user", "ip", "time"],
  sortKey: null, sortDirection: "asc", columnWidths: {}, logicalRow: 0,
};

test("unvisited tabs use saved filters and visibility without silently widening an unreadable view", async () => {
  const schema = { columns: columns("time", "ip", "user"), column_kinds: { time: "datetime" } };
  const tab = { id: "a", name: "a" };
  let status: LoadViewStateResult["status"] = "ok";
  const api = { loadViewState: async () => ({ status, revision: "1", state: status === "ok" ? savedView : null }) };
  const log = await configureLog(api, tab, schema);
  assert.deepEqual(log.eventColumns(), ["user", "ip"]);
  assert.deepEqual([...log.hidden], ["ip"]);
  assert.deepEqual(log.filters, { search: "alice", searchColumns: ["user"], flagFilter: "critical", bookmarkedOnly: true, condition: null });
  status = "missing";
  assert.equal((await configureLog(api, tab, schema)).filterSummary.active, false);
  status = "unreadable";
  await assert.rejects(configureLog(api, tab, schema), /saved settings/);
  const temporary = await configureLog({ loadViewState: async () => assert.fail("temporary tabs have no saved view") },
    { ...tab, temporary: true }, schema);
  assert.equal(temporary.enabled, false);
  assert.equal(temporary.filterSummary.active, false);
});

test("configureLog drops idle search columns but keeps them for an unscoped rule", async () => {
  const schema = { columns: columns("c1", "c2"), column_kinds: {} };
  const tab = { id: "a", name: "a" };
  const idleView: ViewState = { ...savedView, columnOrder: ["c1", "c2"], hiddenColumns: [], search: "",
    searchColumns: ["c2"], flagFilter: "all", bookmarkedOnly: false, condition: null };
  const idle = await configureLog({
    loadViewState: async () => ({ status: "ok", revision: "1", state: idleView }),
  }, tab, schema);
  assert.deepEqual(idle.filters.searchColumns, []);
  assert.equal(idle.filterSummary.active, false);

  const unscopedView: ViewState = {
    ...idleView,
    condition: { type: "group", id: "root", kind: "and", collapsed: false, children: [
      { type: "condition", id: "rule", column: "", searchScope: true, op: "contains", value: "needle", negated: false },
    ] },
  };
  const ruled = await configureLog({
    loadViewState: async () => ({ status: "ok", revision: "1", state: unscopedView }),
  }, tab, schema);
  assert.deepEqual(ruled.filters.searchColumns, ["c2"]);
  assert.equal(ruled.filterSummary.active, true);
});

test("timeline prefers a visible timestamp and leaves logs with only hidden timestamps unchecked", async () => {
  const schema = { columns: columns("sent", "received", "message"), column_kinds: { sent: "datetime", received: "datetime" } };
  const tab = { id: "a", name: "vpn", view: { ...savedView, searchColumns: [], columnOrder: undefined, hiddenColumns: ["sent"] } };
  const api = { loadViewState: async () => assert.fail("use the open tab") };
  const log = await configureLog(api, tab, schema);
  assert.equal(log.time, "received");
  assert.equal(log.enabled, true);
  assert.deepEqual(log.times, { inferred: ["sent", "received"], other: ["message"] });
  const fields = log.eventColumns();
  assert.deepEqual(fields, ["sent", "message"]);
  log.hidden.clear();
  assert.equal(log.eventColumns(), fields);
  log.time = "sent";
  assert.deepEqual(log.eventColumns(), ["received", "message"]);
  assert.deepEqual(tab.view.hiddenColumns, ["sent"]);
  tab.view.hiddenColumns.push("received");
  const hidden = await configureLog(api, tab, schema);
  assert.equal(hidden.enabled, false);
  assert.equal(hidden.time, "sent");
  const mixed = await configureLog(api, tab, { ...schema, column_kinds: { sent: "string" } });
  assert.equal(mixed.enabled, false);
  assert.equal(mixed.time, "");
  assert.deepEqual(mixed.times.other, ["sent", "received", "message"]);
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

test("export flags unprojected JSON fields and affected ancestors", () => {
  const parents = [
    { id: "event", children: ["time"], partial: true },
    { id: "root", children: ["event"], partial: false },
  ];
  const fields = ["root", "event", "time"];
  assert.deepEqual(incompleteParents(parents, fields), parents);
  assert.deepEqual(incompleteParents(parents, ["root", "event"]), parents);
  assert.deepEqual(incompleteParents(parents, ["root"]), [parents[1]]);
});

test("comparison groups full typed values after exclusions and highlights Unicode differences", () => {
  const rows = [cell("1"), { ...cell("1"), kind: "int" as const }, cell("1")].map((ua, i) =>
    ({ index: 8 - i, cells: { ua, time: cell(String(i)), get body(): Cell { throw new Error("Already distinct"); } } }));
  assert.deepEqual(groupRows(rows, ["ua", "time", "body"]).map(p => p.indices), [[8], [7], [6]]);
  assert.deepEqual(groupRows(rows, ["ua"]).map(p => p.indices), [[8, 6], [7]]);
  assert.deepEqual(groupRows(rows, []), [{ indices: [8, 7, 6], cells: rows[0].cells }]);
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
  for (const text of ["(empty)", "(null)", "(missing)"]) {
    assert.deepEqual(difference(cell(""), cell(text)), [{ text: JSON.stringify(text), changed: true }]);
  }
  assert.deepEqual(difference(cell("x"), undefined), [{ text: "(missing)", changed: true }]);
});

test("comparison escapes controls in the changed span and marks other invisible edits", () => {
  const inserted = difference(cell("adminlogin"), cell("admin\u200blogin"));
  assert.equal(inserted.map(part => part.text).join(""), '"admin\\u200blogin"');
  assert.deepEqual(inserted.filter(part => part.changed).map(part => part.text), ["\\u200b"]);
  const object = { ...cell('{"a":"b"}'), kind: "object" as const };
  const nested = difference(object, { ...object, text: '{"a":"\u202eb"}' });
  assert.equal(nested.map(part => part.text).join(""), '{"a":"\\u202eb"}');
  for (const [before, after, title] of [
    ["", "\u200c", "Invisible change (U+200C)"],
    ["X", "\u200d\u{e0100}", "Invisible change (U+200D U+E0100)"],
    ["\u200b", "", "Text removed"],
    ["", "👩‍💻", undefined],
  ] as const) {
    const parts = difference(cell(`admin${before}login`), cell(`admin${after}login`));
    assert.equal(parts.map(part => part.text).join(""), `admin${after}login`);
    assert.deepEqual(parts.filter(part => part.changed).map(part => changeMarker(part.text)), [title]);
  }
  assert.match(changeMarker("\u200b".repeat(10_000))!, /…\)$/);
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

test("cross-log searches keep their initial scope and merge only hits even as tabs open", () => runSvelteTest(String.raw`
globalThis.__workspace={createReadScope:()=>({run:(_key,_api,work)=>work('id'),dispose(){}})};
const logs=['empty','temporary','error','first','last'].map(id=>({id,name:id,temporary:id==='temporary'}));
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
  await new Promise(resolve=>setImmediate(resolve));await tick();
  panel.$set({logs:[...logs,{id:'added',name:'added'}]});
  await tick();
  const state=panel.$capture_state();
  assert.deepEqual(reads,['empty','error','first','last']);
  assert.equal(state.checked,state.targets.length);
  assert.equal(state.total,4);
  assert.equal(state.unavailable,1);
  assert.deepEqual(state.targets.map(log=>log.id),reads);
  state.merge();
  assert.deepEqual(merged.map(log=>[log.id,log.matchCount]),[['first',2],['last',2]]);
} finally {panel.$destroy();}
`));

test("timeline isolates unavailable logs and only recounts changed sources", () => runSvelteTest(String.raw`
const reads = [];
const schema = {columns:['t','u','host','client','msg','ip','id','os'].map(id=>({id,label:id})),column_kinds:{t:'datetime',u:'datetime'}};
const detail = id => ({project:{meta:{id,columns:schema.columns}},column_kinds:schema.column_kinds});
const loaded=[];
const backend = {
  loadLogSchema: async id => {
    loaded.push(id);
    if(id==='broken') throw Error('cannot open');
    return schema;
  },
  countLog: async ({projectId, time}) => {
    reads.push(projectId);
    if(projectId==='retry' && time==='t') throw Error('read failed');
    return {expectedCount:projectId==='last'?0:2};
  },
};
const logs=['first','broken','retry','last'].map(id=>({id,name:id,view:{
  hiddenColumns:[],columnWidths:{},logicalRow:0,sortKey:null,sortDirection:"asc",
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
  await new Promise(resolve=>setImmediate(resolve));await tick();
  assert.equal(typeof timer,'function','mounting the timeline loads sources and schedules counts');
  await timer();await tick();
  assert.deepEqual(loaded,['broken','retry','last']);
  assert.deepEqual(state().unavailable,[{name:'broken',error:'cannot open'}]);
  const renderRow=await renderTemplate('investigation/LogResultRow');
  const failed=renderRow({result:state().preview.get('retry'),name:'retry',kind:'events'});
  assert.equal(failed.match(/<tr\b/g)?.length,1,'a delayed failure must not move the rows below it');
  assert.match(failed,/role="alert"[^>]*title="read failed"/);
  assert.deepEqual(reads,['first','retry','last']);
  assert.deepEqual(state().sources[0].times.inferred,['t','u']);
  state().submit();assert.equal(submitted,undefined);
  panel.$set({sources:state().sources.map(s=>s.id==='retry'?{...s,time:'u'}:s)});
  await tick();await timer();await tick();
  assert.deepEqual(reads,['first','retry','last','retry']);
  assert.equal(state().total,4);
  state().submit();
  assert.deepEqual(submitted.logs.map(log=>log.projectId),['first','retry','last']);
  assert.equal(submitted.logs[2].expectedCount,0,'selected empty logs still require validation');
  assert.deepEqual(submitted.logs[2].fields,[]);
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

test('changing another log keeps the current count, while changing its own scope cancels it', () => runSvelteTest(String.raw`
const {createOwnedRequests}=await import('./src/lib/workspace/requests.ts');
globalThis.__workspace={createReadScope:createOwnedRequests};
const kinds={sent:'datetime',received:'datetime'};
const columns=Object.keys(kinds).map(id=>({id,label:id}));
const logs=['a','b'].map(id=>({id,name:id,view:{
  hiddenColumns:[],columnWidths:{},logicalRow:0,sortKey:null,sortDirection:'asc',
  search:'vpn',flagFilter:'all',bookmarkedOnly:false,searchColumns:[],condition:null,
}}));
const reads=[],cancelled=[];
const backend={
  loadLogSchema:async()=>({columns,column_kinds:kinds}),
  countLog:args=>new Promise(resolve=>reads.push({...args,resolve})),
  cancelRequest:async id=>cancelled.push(id),
};
let timer;
globalThis.setTimeout=fn=>{timer=fn;};
const panel=await mountHeadless(await compileHeadless('investigation/LogOptions'),{
  projectDetail:{project:{meta:{id:'a',columns}},column_kinds:kinds},logs,backend,
});
const state=panel.$capture_state;
const change=async(id,patch)=>{
  panel.$set({sources:state().sources.map(log=>log.id===id?{...log,...patch}:log)});
  await tick();
};
try {
  await new Promise(resolve=>setImmediate(resolve));await tick();
  const first=timer();
  await change('b',{enabled:false});
  reads[0].resolve({expectedCount:5});
  await first;await timer();await tick();
  assert.deepEqual(reads.map(r=>r.projectId),['a']);
  assert.deepEqual(cancelled,[]);
  assert.equal(state().total,5);
  await change('a',{time:'received'});
  const second=timer();
  panel.$set({within:false});await tick();
  assert.deepEqual(cancelled,[reads[1].requestId]);
  const third=timer();
  assert.equal(reads[2].time,'received');
  assert.equal(reads[2].filters.search,'');
  await change('a',{enabled:false});
  assert.deepEqual(cancelled,[reads[1].requestId,reads[2].requestId]);
  reads[2].resolve({expectedCount:9});reads[1].resolve({expectedCount:6});
  await Promise.all([second,third]);await tick();
  assert.equal(state().total,0);
} finally { panel.$destroy(); }
`));

test('only unseen comparison rows reserve height for long values', () => runSvelteTest(String.raw`
const render=await renderTemplate('investigation/RowComparison',source=>source
  .replace(/import \{ useWorkspace \} from [^;]+;/,'const useWorkspace=()=>({createReadScope:()=>({dispose(){}})});')
  .replace(/import (PanelError|ColumnPicker) from [^;]+;/g,'const $1=()=>{};')
  .replace('</script>','rows=backend.rows; fields=columns;</script>'));
const columns=['short','long'];
const cell=text=>({kind:'string',text});
const props={
  projectDetail:{columns,project:{meta:{id:'case',columns:columns.map(id=>({id,label:id}))}}},
  snapshot:{selectedCount:2,query:{},selection:{ids:new Set([0,1])}},
  backend:{rows:[
    {index:0,cells:{short:cell('a'),long:cell('b')}},
    {index:1,cells:{short:cell('x'.repeat(1024)),long:cell('y'.repeat(3800))}},
  ]},
};
globalThis.IntersectionObserver=class {};
const pending=render(props);
assert.match(pending,/<tr [^>]*data-column-id="long"[^>]*class="[^"]*\blong\b/);
assert.doesNotMatch(pending,/<tr [^>]*data-column-id="short"[^>]*class="[^"]*\blong\b/);
delete globalThis.IntersectionObserver;
assert.doesNotMatch(render(props),/<tr [^>]*class="[^"]*\blong\b/);
`));

test('closing the comparison picker with the original fields keeps the current page', () => runSvelteTest(String.raw`
const {createWorkspaceController}=await import('./src/lib/workspace/controller.ts');
const workspace=globalThis.__workspace=createWorkspaceController();
const rows=Array.from({length:10},(_,index)=>({index,cells:{host:{kind:'string',text:'host'+index}}}));
workspace.appliedResultStatus.set('ready');
workspace.rowSelection.set({ids:new Set(rows.map(r=>r.index))});
const view=await mountHeadless(await compileHeadless('investigation/RowComparison'),{
  projectDetail:{project:{meta:{id:'case',columns:[{id:'host',label:'Host'}]}},columns:['host']},
  backend:{getComparisonRows:async()=>rows},snapshot:workspace.captureRows('selection'),
});
try {
  await new Promise(resolve=>setImmediate(resolve));await tick();
  view.$set({offset:8});await tick();
  const page=view.$capture_state().page;
  assert.deepEqual(page.map(p=>p.indices),[[9]]);
  view.$set({choosingFields:true,pendingIgnored:new Set(['host'])});await tick();
  view.$set({pendingIgnored:new Set()});await tick();
  view.$set({choosingFields:false});await tick();
  assert.equal(view.$capture_state().page,page,'retain the keyed table and its scroll position');
} finally {view.$destroy();workspace.dispose();}
`));

test('row comparison keeps rows during reload and retries the same selection only until it expires', () => runSvelteTest(String.raw`
const {ERROR_MESSAGES}=await import('./src/lib/errors.ts');
let read;
const requests=[];
const backend={getComparisonRows(args){requests.push(args);read=Promise.withResolvers();return read.promise;}};
const settle=()=>new Promise(resolve=>setImmediate(resolve));
const {createWorkspaceController}=await import('./src/lib/workspace/controller.ts');
const workspace=globalThis.__workspace=createWorkspaceController();
workspace.resultToken.set('token');
workspace.appliedResultStatus.set('ready');
workspace.rowSelection.set({ids:new Set([0,1])});
const snapshot=workspace.captureRows('selection');
workspace.resultToken.set('later');
workspace.rowSelection.set({ids:new Set([1])});
globalThis.document={dispatchEvent:()=>true};
const Comparison=await compileHeadless('investigation/RowComparison');
const detail={project:{meta:{id:'case',name:'case',columns:[
 {id:'a',label:'A',order:0,source:'a'},{id:'b',label:'B',order:1,source:'b'}]}},
 columns:['a','b'],column_kinds:{},column_max_chars:{},iocs:[]};
const view=await mountHeadless(Comparison,{projectDetail:detail,backend,snapshot});
const cell=text=>({text,kind:'string',truncated:false,length:text.length});
const oldRows=[{index:0,cells:{a:cell('one')}},{index:1,cells:{a:cell('two')}}];
assert.equal(requests.length,1,'mounting the comparison starts its first read');
assert.equal(requests[0].expectedResultToken,'token');
assert.deepEqual(requests[0].rowIndices,[0,1]);
assert.deepEqual(requests[0].ignoredColumns,[]);
read.resolve(oldRows);
await settle();
assert.deepEqual(view.$capture_state().rows,oldRows);
const ignored=new Set(['b']);
view.$inject_state({ignored,pendingIgnored:ignored,baselineRow:0});
await tick();
const next=new Set(['a']);
view.$inject_state({pendingIgnored:next});
view.$capture_state().applyIgnored(next);
assert.equal(view.$capture_state().loading,true,'the ignored-field reload marks the table busy');
assert.equal(requests.length,2);
assert.deepEqual(requests[1].ignoredColumns,['a']);
assert.equal(view.$capture_state().rows,oldRows,'previous comparison rows stay rendered while the reload is pending');
read.reject(new Error('Temporary read error'));
await settle();
assert.match(view.$capture_state().error,/Temporary read error/);
view.$inject_state({controls:{focus(){},contains:()=>false}});
view.$capture_state().retry();
assert.deepEqual(requests[2].ignoredColumns,['a']);
assert.deepEqual(requests[2].rowIndices,[0,1]);
assert.equal(requests[2].expectedResultToken,'token');
read.resolve([{index:0,cells:{b:cell('1')}},{index:1,cells:{b:cell('2')}}]);
await settle();
assert.equal(view.$capture_state().loading,false);
assert.equal(view.$capture_state().error,'');
assert.equal(view.$capture_state().rows.length,2);
assert.ok('b' in view.$capture_state().rows[0].cells);
view.$set({pendingIgnored:new Set()});
await tick();
assert.equal(requests.length,4);
view.$set({choosingFields:true,pendingIgnored:new Set(['b'])});
read.reject(new Error(ERROR_MESSAGES.selectionChanged));
await settle();
view.$set({choosingFields:false});
await tick();
view.$capture_state().retry();
assert.equal(requests.length,4,'neither the field picker nor Retry can reuse an expired selection');
view.$destroy();workspace.dispose();
`));

test('restoring a comparison field during a masked read preserves differences in that field', () => runSvelteTest(String.raw`
const {createWorkspaceController} = await import('./src/lib/workspace/controller.ts');
const workspace = globalThis.__workspace = createWorkspaceController();
workspace.appliedResultStatus.set('ready');
workspace.rowSelection.set({ids:new Set([0, 1])});
const columns = ['event', 'child', 'host'];
const meta = {id:'case', columns:columns.map((id, order) => ({id, order, label:id, source:id})),
  json_parents:[{id:'event', children:['child']}]};
const reads = [];
const backend = {
  getComparisonRows: ({ignoredColumns}) => new Promise(resolve => reads.push({ignoredColumns, resolve})),
  cancelRequest: async () => {},
};
const view = await mountHeadless(await compileHeadless('investigation/RowComparison'), {
  projectDetail:{project:{meta}, columns}, backend, snapshot:workspace.captureRows('selection'),
});
const state = view.$capture_state;
const cell = (text, kind='string') => ({text, kind, truncated:false, length:text.length});
const rows = ['alpha', 'beta'].map((host, index) => ({index, cells:{
  event:cell('{"child":"ok"}', 'object'), child:cell('ok'), host:cell(host),
}}));
const masked = rows.map(({index, cells}) => ({index, cells:{event:cell('{}', 'object'), host:cells.host}}));
const settle = async () => { await new Promise(resolve => setImmediate(resolve)); await tick(); };
try {
  reads[0].resolve(rows);
  await settle();
  assert.deepEqual(state().shown, ['host']);
  view.$set({pendingIgnored:new Set(['child', 'host'])});
  await tick();
  assert.deepEqual(reads[1].ignoredColumns, ['child', 'host']);
  assert.deepEqual(state().shown, ['host'], 'the previous rows keep their own fields until the read completes');
  view.$set({pendingIgnored:new Set(['child'])});
  await tick();
  assert.deepEqual(reads[2]?.ignoredColumns, ['child']);
  reads[2].resolve(masked);
  await settle();
  reads[1].resolve(masked.map(({index, cells}) => ({index, cells:{event:cells.event}})));
  await settle();
  assert.equal(state().loading, false);
  assert.deepEqual(state().rows, masked);
  assert.deepEqual(state().shown, ['host']);
  assert.deepEqual(state().fields, ['event', 'host']);
  view.$set({pendingIgnored:new Set()});
  await tick();
  assert.deepEqual(state().fields, ['event', 'host'], 'restored fields wait for their values');
  reads[3].resolve(rows);
  await settle();
  assert.deepEqual(state().fields, columns);
} finally { view.$destroy(); workspace.dispose(); }
`));
