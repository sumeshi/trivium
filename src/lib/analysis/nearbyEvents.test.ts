import assert from "node:assert/strict";
import test from "node:test";
import { runSvelteTest } from "../../../tests/ui/headlessSvelte.ts";
import { nearbyTimeColumns } from "./nearbyEvents.ts";

test("context menus prefer the clicked timestamp column and retain the other choices", () => {
  const columns = ["Time", "User", "Received"];
  const kinds = { Time: "datetime", User: "string", Received: "datetime" } as const;
  assert.deepEqual(nearbyTimeColumns(columns, kinds, "Received"), ["Received", "Time"]);
  assert.deepEqual(nearbyTimeColumns(columns, kinds, "User"), ["Time", "Received"]);
  assert.deepEqual(nearbyTimeColumns(columns, {}), []);
  const cells = {
    User: { kind: "string", text: "2026-12-02T12:00:00Z", datetime_nanos: "1796212800000000000",
      length: 20, truncated: false },
  } as const;
  assert.deepEqual(nearbyTimeColumns(columns, kinds, "User", cells), ["User", "Time", "Received"]);
  assert.deepEqual(nearbyTimeColumns(columns, kinds, "User", cells, new Set(["User", "Received"])),
    ["Time", "Received"], "cached mixed evidence is excluded while declared datetime remains a choice");
});

test("nearby defaults to a valid row timestamp while retaining other inferred columns", () => {
  const columns = ["Created", "Received", "Hidden"];
  const kinds = { Created: "datetime", Received: "datetime", Hidden: "datetime" } as const;
  const valid = { kind: "string", text: "1970-01-01T00:00:00Z", datetime_nanos: "0", length: 20, truncated: false } as const;
  const blank = { kind: "string", text: "", length: 0, truncated: false } as const;
  const missing = { kind: "missing", text: null, length: null, truncated: false } as const;

  assert.deepEqual(nearbyTimeColumns(columns, kinds, "Received", { Created: valid, Received: valid }),
    ["Received", "Created", "Hidden"]);
  for (const Created of [blank, missing]) {
    assert.deepEqual(nearbyTimeColumns(columns, kinds, "Created", { Created, Received: valid }),
      ["Received", "Created", "Hidden"]);
  }
  assert.deepEqual(nearbyTimeColumns(columns, kinds, "Hidden", { Created: blank }), ["Hidden", "Created", "Received"]);
});

test("opening Nearby from a blank timestamp submits the other timestamp on the row by default", () => runSvelteTest(String.raw`
import { createWorkspaceController } from './src/lib/workspace/controller.ts';
globalThis.document.documentElement = {style: {setProperty(){}}};
globalThis.MouseEvent = class {};
const workspace = createWorkspaceController();
globalThis.__workspace = workspace;
workspace.projectDetail.set({project: {meta: {id: 'case', total_records: 2}},
  columns: ['Created', 'Received'], column_max_chars: {},
  column_kinds: {Created: 'datetime', Received: 'datetime'}, iocs: []});
workspace.currentProjectId.set('case');
const table = await mountHeadless(await compileHeadless('table/DataTable'));
const trigger = {dataset: {columnId: 'Created'}, getBoundingClientRect: () => ({left: 0, bottom: 0})};
const row = {row_index: 0, cells: {
  Created: {kind: 'string', text: '', length: 0, truncated: false},
  Received: {kind: 'string', text: '2026-01-01T00:00:01Z', datetime_nanos: '1767225601000000000', length: 20, truncated: false},
}};
table.$capture_state().openCellMenu({currentTarget: trigger, preventDefault(){}, stopPropagation(){}}, row, 'Created');
table.$capture_state().openNearbyDialog();
const {projectId, rowIndex, timeColumns, validTimeColumns, unloadedTimeColumns} = table.$capture_state().nearbyDialog;
assert.deepEqual(unloadedTimeColumns, [], 'the loaded timestamp skips the lookup');
assert.deepEqual(validTimeColumns, ['Received']);
const dialog = await mountHeadless(await compileHeadless('analysis/NearbyEventsDialog'), {projectId, rowIndex, timeColumns, validTimeColumns});
const element = {open: true, close(){this.open = false;}};
dialog.$inject_state({dialog: element});
const requests = [];
dialog.$on('submit', event => requests.push(event.detail));
assert.deepEqual(dialog.$capture_state().choices, ['Received']);
assert.equal(dialog.$capture_state().columnId, 'Received');
dialog.$inject_state({columnId: 'Created'});
dialog.$capture_state().submit();
assert.deepEqual(requests, []);
assert.equal(element.open, true, 'a blank timestamp cannot close the dialog');
dialog.$inject_state({columnId: 'Received'});
dialog.$capture_state().submit();
assert.deepEqual(requests, [{projectId: 'case', rowIndex: 0, columnId: 'Received', minutes: 5}]);
dialog.$destroy();
table.$destroy();
workspace.dispose();
`));

test("Nearby keeps its selections during a close prompt only for the same project", () => runSvelteTest(String.raw`
import { createWorkspaceController } from './src/lib/workspace/controller.ts';
const workspace = createWorkspaceController();
globalThis.__workspace = workspace;
const columns = ['Created', 'Received'];
const detail = id => ({project: {meta: {id, total_records: 1}}, columns,
  column_max_chars: {}, column_kinds: {Created: 'datetime', Received: 'datetime'}, iocs: []});
workspace.projectDetail.set(detail('case'));
workspace.currentProjectId.set('case');
const table = await mountHeadless(await compileHeadless('table/DataTable'));
const owner = {projectId: 'case', rowIndex: 0, timeColumns: columns, validTimeColumns: columns};
table.$inject_state({cellMenu: owner});
table.$capture_state().openNearbyDialog();
const dialog = await mountHeadless(await compileHeadless('analysis/NearbyEventsDialog'), owner);
dialog.$on('submit', () => assert.fail('The close prompt owns the dialog'));
dialog.$inject_state({columnId: 'Received', minutes: 30, dialog: {open: true, close(){}}});
const setClosing = async closing => {
  table.$set({closing});
  dialog.$set({closing});
  await tick();
};
await setClosing(true);
assert.equal(table.$capture_state().nearbyDialog, owner);
dialog.$capture_state().submit();
await setClosing(false);
assert.equal(dialog.$capture_state().columnId, 'Received');
assert.equal(dialog.$capture_state().minutes, 30);
await setClosing(true);
workspace.projectDetail.set(detail('other'));
await tick();
assert.equal(table.$capture_state().nearbyDialog, null);
dialog.$destroy();
table.$destroy();
workspace.dispose();
`));

test("Nearby resolves only unloaded timestamp columns and retires the read on cancel", () => runSvelteTest(String.raw`
import { createWorkspaceController } from './src/lib/workspace/controller.ts';
globalThis.document.documentElement = {style: {setProperty(){}}};
globalThis.MouseEvent = class {};
const workspace = createWorkspaceController();
globalThis.__workspace = workspace;
const calls = [], cancelled = [];
let resolve;
workspace.backend.set({
  getRowTimeColumns: args => { calls.push(args); return new Promise(done => { resolve = done; }); },
  cancelRequest: async owner => { cancelled.push(owner); return 1; },
});
const formats = { Sent: 'dd/MM/yyyy HH:mm:ss' };
workspace.projectDetail.set({project: {meta: {id: 'case', total_records: 2, datetime_formats: formats}},
  columns: ['Created', 'Sent', 'Received', 'Message'],
  column_max_chars: {}, iocs: [],
  column_kinds: {Created: 'datetime', Sent: 'datetime', Received: 'datetime', Message: 'string'}});
workspace.hiddenColumns.set(new Set(['Sent', 'Received']));
workspace.currentProjectId.set('case');
const table = await mountHeadless(await compileHeadless('table/DataTable'));
const Dialog = await compileHeadless('analysis/NearbyEventsDialog');
const trigger = {dataset: {columnId: 'Created'}, getBoundingClientRect: () => ({left: 0, bottom: 0})};
const blank = {kind: 'string', text: '', length: 0, truncated: false};
const valid = {kind: 'string', text: '2026-01-01T00:00:01Z', datetime_nanos: '1767225601000000000', length: 20, truncated: false};
for (const [cancel, loadedValid] of [[false, false], [true, false], [false, true]]) {
  const row = {row_index: 1, cells: {Created: loadedValid ? valid : blank}};
  table.$capture_state().openCellMenu({currentTarget: trigger, preventDefault(){}, stopPropagation(){}}, row, 'Created');
  table.$capture_state().openNearbyDialog();
  const {projectId, rowIndex, timeColumns, validTimeColumns, unloadedTimeColumns} = table.$capture_state().nearbyDialog;
  assert.deepEqual(timeColumns, ['Created', 'Sent', 'Received']);
  assert.deepEqual(validTimeColumns, loadedValid ? ['Created'] : []);
  assert.deepEqual(unloadedTimeColumns, ['Sent', 'Received']);
  const dialog = await mountHeadless(Dialog, {projectId, rowIndex, timeColumns, validTimeColumns, unloadedTimeColumns});
  dialog.$inject_state({dialog: {open: true, close(){this.open = false;}}});
  const intents = [];
  dialog.$on('submit', event => intents.push(event.detail));
  assert.equal(calls.length, 1);
  const {requestId, ...request} = calls.shift();
  assert.ok(requestId);
  assert.deepEqual(request, {projectId: 'case', rowIndex: 1, columnIds: ['Sent', 'Received'], tableFormats: formats});
  dialog.$capture_state().submit();
  assert.deepEqual(intents, [], 'a lookup in progress cannot dispatch an intent');
  if (cancel) dialog.$capture_state().cancel();
  resolve(loadedValid ? ['Received', 'Sent'] : ['Received']);
  await new Promise(resolve => setImmediate(resolve));
  if (cancel) {
    assert.equal(dialog.$capture_state().columnId, '');
    assert.deepEqual(cancelled, [requestId]);
  } else {
    await tick();
    assert.deepEqual(dialog.$capture_state().choices, loadedValid ? timeColumns : ['Received']);
    if (loadedValid) {
      assert.equal(dialog.$capture_state().columnId, 'Created');
      dialog.$inject_state({columnId: 'Received'});
    }
    dialog.$capture_state().submit();
    assert.deepEqual(intents, [{projectId: 'case', rowIndex: 1, columnId: 'Received', minutes: 5}]);
  }
  dialog.$destroy();
  table.$capture_state().closeNearbyDialog();
}
table.$destroy();
workspace.dispose();
`));

test("Nearby checks unloaded mixed timestamps even while a horizontal scroll is fetching them", () => runSvelteTest(String.raw`
import { get } from 'svelte/store';
import { normalizeRow } from './src/lib/table/state.ts';
import { createWorkspaceController } from './src/lib/workspace/controller.ts';
globalThis.document.documentElement = {style: {setProperty(){}}};
globalThis.MouseEvent = class {};
const workspace = createWorkspaceController();
globalThis.__workspace = workspace;
const columns = Array.from({length: 200}, (_,i) => 'c' + i);
const column_kinds = Object.fromEntries(columns.map(id => [id, 'int']));
Object.assign(column_kinds, {c0:'string', c195:'string', c198:'string', c199:'string'});
workspace.projectDetail.set({project:{meta:{id:'case',total_records:1}}, columns,
  column_max_chars:{}, column_kinds, iocs:[]});
workspace.hiddenColumns.set(new Set(['c199']));
workspace.currentProjectId.set('case');
const blank = {kind:'string',text:'blank',length:5,truncated:false};
workspace.tableWidth.set(900);
workspace.viewportHeight.set(320);
workspace.totalFilteredRows.set(1);
workspace.appliedResultStatus.set('ready');
const retained = normalizeRow({row_index: 0, cells: {c0: blank}, tags: [], memo: '', flag: '', bookmarked: false});
workspace.registerLoadedPage(0, 0, [retained]);
const calls = [];
workspace.backend.set({getRowTimeColumns:async args=>{
  calls.push(args.columnIds);
  return args.columnIds.filter(id => id === 'c198');
}});
const table = await mountHeadless(await compileHeadless('table/DataTable'));
const trigger = {getBoundingClientRect:()=>({left:0,bottom:0})};
const Dialog = await compileHeadless('analysis/NearbyEventsDialog');
const Row = await compileHeadless('table/TableRow');
for (const stage of ['initial', 'scrolling', 'narrowed']) {
  if (stage === 'scrolling') workspace.scrollLeft.set(table.$capture_state().horizontalMaximum);
  if (stage === 'narrowed') {
    const pending = new Set(get(workspace.pageColumns));
    workspace.hiddenColumns.set(new Set(columns.filter(column => !pending.has(column))));
  }
  await tick();
  assert.equal(get(workspace.pageColumns).includes('c198'), stage !== 'initial');
  const {virtualRows, openCellMenu, openNearbyDialog, hasDatetimeColumn, mixedTimeColumns} = table.$capture_state();
  assert.equal(virtualRows[0].row, retained);
  const row = await mountHeadless(Row, {row: retained, projectId: 'case', position: 0, hasDatetimeColumn, mixedTimeColumns});
  assert.ok(row.$capture_state().hasNearbyTime, 'the row number offers Nearby while the timestamp is loading');
  row.$set({row: {...retained, cells: {...retained.cells, c195: blank, c198: blank}}});
  await tick();
  assert.equal(row.$capture_state().hasNearbyTime, false, 'loaded non-timestamps leave no action on the row number');
  row.$destroy();
  openCellMenu({currentTarget: trigger, preventDefault(){}, stopPropagation(){}}, retained, 'c0');
  assert.deepEqual(calls, []);
  openNearbyDialog();
  assert.ok(table.$capture_state().nearbyDialog);
  const dialog = await mountHeadless(Dialog, table.$capture_state().nearbyDialog);
  await new Promise(resolve => setImmediate(resolve));
  await tick();
  assert.deepEqual(calls.shift(), ['c195', 'c198']);
  assert.deepEqual(dialog.$capture_state().choices, ['c198']);
  assert.equal(dialog.$capture_state().columnId, 'c198');
  dialog.$destroy();
  table.$capture_state().closeNearbyDialog();
}
table.$destroy(); workspace.dispose();
`));

test("Nearby with no valid timestamp stays open without submitting", () => runSvelteTest(String.raw`
const projectDetail = writable({project: {meta: {id: 'case'}}, columns: ['Created', 'Received']});
const api = {getRowTimeColumns: async () => []};
globalThis.__workspace = {projectDetail, backend: writable(api), columnLabels: writable(new Map()),
  createReadScope: () => ({run: (_key, _api, work) => work('request'), dispose(){}})};
const dialog = await mountHeadless(await compileHeadless('analysis/NearbyEventsDialog'), {
  projectId: 'case', rowIndex: 0, timeColumns: ['Created', 'Received'],
  validTimeColumns: [], unloadedTimeColumns: ['Received'],
});
const element = {open: true, close(){this.open = false;}};
dialog.$inject_state({dialog: element});
const events = [];
dialog.$on('submit', event => events.push(event.detail));
dialog.$on('cancel', () => events.push('cancel'));
await new Promise(resolve=>setImmediate(resolve));
await tick();
assert.equal(dialog.$capture_state().checking, false);
assert.deepEqual(dialog.$capture_state().choices, []);
assert.equal(dialog.$capture_state().columnId, '');
dialog.$capture_state().submit();
assert.equal(element.open, true);
assert.deepEqual(events, []);
dialog.$capture_state().cancel();
assert.equal(element.open, false);
assert.deepEqual(events, ['cancel']);
dialog.$destroy();
`));

test("row number actions follow available timestamp metadata in mixed and inferred columns", () => runSvelteTest(String.raw`
globalThis.HTMLElement = class {};
globalThis.__workspace = {columnFormats: writable({})};
const Row = await compileHeadless('table/TableRow');
const row = await mountHeadless(Row, {row: null, projectId: 'case', position: 0});
const recognized = {kind: 'string', text: '2015-03-22T14:33:53.237Z', datetime_nanos: '1427034833237000000'};
const malformed = {kind: 'string', text: 'not a timestamp'};
for (const [rowValue, hasDatetimeColumn, expected] of [
  [null, true, false],
  [{row_index: 0, cells: {}}, false, false],
  [{row_index: 0, cells: {c1: recognized}}, false, true],
  [{row_index: 1, cells: {c1: malformed}}, false, false],
  [{row_index: 1, cells: {}}, true, true],
]) {
  row.$set({row: rowValue, hasDatetimeColumn});
  await tick();
  assert.equal(Boolean(row.$capture_state().hasNearbyTime), expected);
}
row.$set({row: {row_index: 0, cells: {c1: recognized}}, hasDatetimeColumn: false});
await tick();
assert.equal(Boolean(row.$capture_state().hasNearbyTime), true, 'a timestamp outside the horizontal column window remains available');
row.$set({hiddenColumns: new Set(['c1'])});
await tick();
assert.equal(Boolean(row.$capture_state().hasNearbyTime), false, 'retaining cached cells does not keep a hidden mixed timestamp available');
row.$set({hasDatetimeColumn: true});
await tick();
assert.equal(Boolean(row.$capture_state().hasNearbyTime), true, 'declared datetime columns remain available when hidden');
row.$set({hiddenColumns: new Set(), hasDatetimeColumn: false});
await tick();
assert.equal(Boolean(row.$capture_state().hasNearbyTime), true, 'showing the column restores the anchor on the same cached row');
row.$destroy();
`));

test("returning focus from the context menu or Nearby preserves the scroll of a partially visible source cell", () => runSvelteTest(String.raw`
import { get } from 'svelte/store';
import { createWorkspaceController } from './src/lib/workspace/controller.ts';
globalThis.document = {dispatchEvent(){}, activeElement: null, documentElement: {style: {setProperty(){}}}};
globalThis.Element = class { closest(){ return null; } };
globalThis.HTMLElement = class extends Element {};
const workspace = createWorkspaceController();
globalThis.__workspace = workspace;
const columns = Array.from({length: 20}, (_, index) => 'c' + index);
workspace.projectDetail.set({project: {meta: {id: 'wide', total_records: 8}}, columns, column_max_chars: {}, column_kinds: {c0: 'datetime'}, iocs: []});
workspace.currentProjectId.set('wide');
workspace.totalRows.set(8);
workspace.totalFilteredRows.set(8);
workspace.appliedResultStatus.set('ready');
workspace.tableWidth.set(640);
workspace.viewportHeight.set(320);
workspace.scrollLeft.set(40);
const body = {isConnected: true, clientWidth: 640, clientHeight: 320, scrollTop: 0, scrollLeft: 40};
workspace.bodyScrollEl.set(body);
workspace.headerScrollEl.set({scrollLeft: 40});

const table = await mountHeadless(await compileHeadless('table/DataTable'));
const intents = [];
table.$on('nearby', event => intents.push(event.detail));
const intent = { projectId: 'wide', rowIndex: 4, columnId: 'c0', minutes: 5 };
let focused = 0;
let trigger = {
  isConnected: true,
  dataset: {columnId: 'c1'},
  focus(options) {
    assert.equal(this.isConnected, true);
    assert.equal(options.preventScroll, true);
    focused += 1;
    table.$capture_state().focusColumn(1);
  },
};
body.querySelector = selector => selector.includes('[data-row-index="4"]')
  ? {dataset: {position: '4'}, querySelectorAll: () => [{dataset: {}}, trigger]} : null;
for (const action of ['escape', 'cancel', 'submit', 'keep-open']) {
  table.$inject_state({focusedColumnId: 'c1',
    cellMenu: {projectId: 'wide', rowIndex: 4, timeColumns: ['c0'], columnId: 'c1'}});
  if (action === 'escape') table.$capture_state().closeCellMenu(true);
  else {
    table.$capture_state().openNearbyDialog();
    await tick();
    table.$capture_state().trackFocus({target: new Element()});
    assert.equal(table.$capture_state().focusedColumnId, 'c1', 'the modal keeps its source column in the virtual window');
    if (action === 'keep-open') {
      table.$set({closing: true});
      await tick();
      table.$set({closing: false});
      await tick();
      trigger.isConnected = false;
      trigger = {...trigger, isConnected: true};
    }
    if (action === 'submit') table.$capture_state().submitNearbyDialog(intent);
    else table.$capture_state().closeNearbyDialog();
  }
  assert.equal(body.scrollLeft, 40);
  assert.equal(get(workspace.scrollLeft), 40);
}
assert.equal(focused, 4);
assert.deepEqual(intents, [{ ...intent, expectedDatetimeFormats: { c0: null } }]);
table.$capture_state().focusColumn(1);
assert.equal(body.scrollLeft, 0, 'ordinary column focus still reveals the full cell');
assert.equal(get(workspace.scrollLeft), 0);
body.focus=()=>{document.activeElement=body;};
workspace.frozenThrough.set('c16');
await tick();
for (const [height,left] of [[64,0],[320,800]]) {
  document.activeElement=null;
  table.$inject_state({cellMenu:{projectId:'wide',rowIndex:4,columnId:'c1'}});
  body.clientHeight=height;
  body.scrollLeft=left;
  table.$capture_state().closeCellMenu(true);
  assert.equal(document.activeElement,body,'use the live viewport before a resize or frozen pan reaches the stores');
}
table.$destroy();
workspace.dispose();
`));
