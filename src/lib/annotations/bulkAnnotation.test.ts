import assert from "node:assert/strict";
import { test } from "node:test";
import { get } from "svelte/store";
import type { BulkAnnotateArgs } from "../backend";
import type { BulkCount } from "../types";
import { applyBulkAnnotation, buildBulkAnnotateArgs, buildBulkPatch, createBulkEditor } from "./bulkAnnotation.ts";
import { runSvelteTest } from "../../../tests/ui/headlessSvelte.ts";

const filters = {
  search: "alpha", flagFilter: "suspicious|critical" as const, bookmarkedOnly: true,
  searchColumns: ["c000002"], condition: null,
};
const blank = { flag: "keep" as const, memo: "", clearMemo: false, tag: "", tagOperation: "add" as const };
const args = (): BulkAnnotateArgs => buildBulkAnnotateArgs({
  projectId: "p1", target: "filtered", selection: { ids: new Set() },
  query: { ...filters, sortKey: "c000001", sortDirection: "desc" },
  patch: buildBulkPatch({ ...blank, tag: "review" }),
});
const deferred = <T>() => {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>(done => { resolve = done; });
  return { promise, resolve };
};

test("a retained bulk edit is clean when its values and target return to the last successful apply", async () => {
  const editor = createBulkEditor();
  editor.edit({ memo: "reviewed" });
  await editor.run("apply", async () => ({ updated: 2 }));
  assert.equal(get(editor).hasPatch, true);
  assert.equal(get(editor).draft, null);
  editor.edit({ target: "all" });
  assert.equal(get(editor).draft?.target, "all");
  editor.edit({ target: "filtered" });
  assert.equal(get(editor).draft, null);
  editor.edit({ memo: "revised" });
  await assert.rejects(editor.run("apply", async () => { throw new Error("write failed"); }), /write failed/);
  await editor.run("undo", async () => ({ updated: 2 }));
  assert.equal(get(editor).draft?.memo, "revised");
  editor.edit({ memo: "reviewed" });
  assert.equal(get(editor).draft, null);
  await assert.rejects(editor.run("apply", async () => null), /Target changed/);
  assert.equal(get(editor).draft?.memo, "reviewed", "a failed repeat apply is still pending");
  editor.discard();
  assert.equal(get(editor).hasPatch, false);
});

test("unselected flags and blank fields do not change any annotation", () => {
  assert.deepEqual(buildBulkPatch(blank), {});
  assert.deepEqual(buildBulkPatch({ ...blank, memo: "  ", tag: "  " }), {});
});

test("one bulk operation combines flag, note and one exact tag without replacing other fields", () => {
  const patch = buildBulkPatch({ ...blank, flag: "critical", memo: "reviewed", tag: " network, IOC " });
  assert.deepEqual(patch, { flag: "critical", memo: "reviewed", add_tags: ["network, IOC"] });
  assert.equal("tags" in patch, false);
  assert.equal("bookmarked" in patch, false);
});

test("tag-only updates keep existing flags and notes, and remove is one-directional", () => {
  assert.deepEqual(buildBulkPatch({ ...blank, tag: "label" }), { add_tags: ["label"] });
  assert.deepEqual(buildBulkPatch({ ...blank, tag: "label", tagOperation: "remove" }), { remove_tags: ["label"] });
  assert.deepEqual(buildBulkPatch({ ...blank, tag: " label ", tagOperation: "remove" }), { remove_tags: [" label "] });
  assert.deepEqual(buildBulkPatch({ ...blank, tag: "  ", tagOperation: "remove" }), { remove_tags: ["  "] });
  assert.deepEqual(buildBulkPatch({ ...blank, tagOperation: "remove" }), {});
});

test("clearing tags uses the explicit replacement patch without changing notes or flags", () => {
  assert.deepEqual(buildBulkPatch({ ...blank, tagOperation: "clear" }), { tags: [] });
  assert.deepEqual(buildBulkPatch({ ...blank, tag: "previous add input", tagOperation: "clear" }), { tags: [] });
  assert.deepEqual(buildBulkPatch({ ...blank, tag: "previous add input", tagOperation: "add" }), { add_tags: ["previous add input"] });
});

test("clearing a flag or note is explicit and can be combined with tag removal", () => {
  assert.deepEqual(buildBulkPatch({ ...blank, flag: "", memo: "ignored", clearMemo: true, tag: "old", tagOperation: "remove" }),
    { flag: "", memo: null, remove_tags: ["old"] });
});

test("the bulk payload shares the applied query and freezes selected row IDs", () => {
  const selected = new Set([4, 2]);
  const input = { projectId: "p1", target: "selection" as const, selection: { ids: selected },
    query: { ...filters, sortKey: null, sortDirection: "asc" as const }, patch: { add_tags: ["tag"] } };
  const result = buildBulkAnnotateArgs(input);
  selected.add(99);
  assert.deepEqual(result.rowIndices, [4, 2]);
  assert.deepEqual(result.searchColumns, ["c000002"]);
  assert.equal(result.bookmarkedOnly, true);
  assert.equal("previewToken" in result, false);
  assert.equal("flag" in result, false);
  assert.equal("memo" in result, false);
});

test("direct Apply internally previews and commits exactly once with its token", async () => {
  const calls: string[] = [];
  const result = await applyBulkAnnotation({
    bulkPreview: async payload => { calls.push("preview"); assert.equal(payload.projectId, "p1"); return { count: 3, previewToken: "checked" }; },
    bulkUpdate: async payload => { calls.push("apply"); assert.equal(payload.previewToken, "checked"); assert.deepEqual(payload.add_tags, ["review"]); return { updated: 3 }; },
  }, args(), { isCurrent: () => true });
  assert.deepEqual(calls, ["preview", "apply"]);
  assert.deepEqual(result, { updated: 3 });
});

test("a changed draft or target during the internal preview prevents the write", async () => {
  const waiting = deferred<BulkCount>();
  let current = true, writes = 0;
  const result = applyBulkAnnotation({
    bulkPreview: () => waiting.promise,
    bulkUpdate: async () => { writes += 1; return { updated: 3 }; },
  }, args(), { isCurrent: () => current });
  current = false;
  waiting.resolve({ count: 3, previewToken: "old-target" });
  assert.equal(await result, null);
  assert.equal(writes, 0);
});

test("an Apply snapshot cannot be retargeted by mutable inputs while preview waits", async () => {
  const waiting = deferred<BulkCount>();
  const input = args();
  input.target = "selection"; input.rowIndices = [2];
  input.condition = { column: "c000002", op: "eq", values: ["original"], negated: false };
  let written: BulkAnnotateArgs | null = null;
  const operation = applyBulkAnnotation({
    bulkPreview: () => waiting.promise,
    bulkUpdate: async payload => { written = payload; return { updated: 1 }; },
  }, input, { isCurrent: () => true });
  input.projectId = "different-case";
  input.rowIndices.push(99);
  input.searchColumns?.push("different-column");
  input.condition.values[0] = "different value";
  input.add_tags?.push("different tag");
  waiting.resolve({ count: 1, previewToken: "captured-target" });
  assert.deepEqual(await operation, { updated: 1 });
  assert.ok(written);
  assert.equal((written as BulkAnnotateArgs).projectId, "p1");
  assert.deepEqual((written as BulkAnnotateArgs).rowIndices, [2]);
  assert.deepEqual((written as BulkAnnotateArgs).searchColumns, ["c000002"]);
  assert.deepEqual((written as BulkAnnotateArgs).add_tags, ["review"]);
  assert.deepEqual((written as BulkAnnotateArgs).condition, { column: "c000002", op: "eq", values: ["original"], negated: false });
});

test("closing the form can retain its captured mutation without consulting the new case", async () => {
  const waiting = deferred<BulkCount>();
  let mounted = true, activeCase = "p1";
  const owner = "p1";
  let writtenCase = "";
  const result = applyBulkAnnotation({
    bulkPreview: () => waiting.promise,
    bulkUpdate: async payload => { writtenCase = payload.projectId; return { updated: 1 }; },
  }, args(), { isCurrent: () => !mounted || activeCase === owner });
  mounted = false; activeCase = "different-case";
  waiting.resolve({ count: 1, previewToken: "owned" });
  assert.deepEqual(await result, { updated: 1 });
  assert.equal(writtenCase, owner);
});

test("a zero-row Apply does not replace the last useful undo operation", async () => {
  let writes = 0;
  const result = await applyBulkAnnotation({
    bulkPreview: async () => ({ count: 0, previewToken: "empty" }),
    bulkUpdate: async () => { writes += 1; return { updated: 0 }; },
  }, args(), { isCurrent: () => true });
  assert.deepEqual(result, { updated: 0 });
  assert.equal(writes, 0);
});

test("bulk results refresh the table and analyses only when annotations changed", () => runSvelteTest(String.raw`
import { get } from 'svelte/store';
import { mockIPC, clearMocks } from '@tauri-apps/api/mocks';
import { createBackend } from './src/lib/backend.ts';
import { createWorkspaceController } from './src/lib/workspace/controller.ts';
import { annotationChanges, annotationVersions, confirmAnnotationPage } from './src/lib/annotations/annotationVersions.ts';
import { createWorkspaceAnnotationObserver } from './src/lib/workspace/annotations.ts';
globalThis.window = {};
let reply;
mockIPC(command => {
  if (command === 'bulk_preview') return { count: 1, previewToken: 'checked', annotation_snapshot: workspace.annotationSnapshot() };
  assert.ok(command === 'bulk_update' || command === 'bulk_undo');
  if (reply.rejection) throw reply;
  // Let a page observe Undo before the write response reaches the UI.
  if (command === 'bulk_undo') workspace.observeAnnotations(reply);
  return reply;
});
const workspace = createWorkspaceController();
globalThis.__workspace = workspace;
workspace.currentProjectId.set('case');
workspace.observeAnnotations({ revision: 0 });
workspace.projectDetail.set({project:{meta:{id:'case',total_records:1}},columns:[]});
workspace.appliedResultStatus.set('ready');
workspace.totalFilteredRows.set(1);
workspace.backend.set(createBackend());
const Panel = await compileHeadless('annotations/BulkControls');
const panel = await mountHeadless(Panel);
let refreshes = 0, expected = 0;
const changes = [];
const unsubscribe = annotationChanges.subscribe(event => { if (event) changes.push(event); });
createWorkspaceAnnotationObserver(workspace, () => refreshes++).initialize();
panel.$capture_state().chooseFlag('critical');
await tick();
async function run(operation, result, changed) {
  reply = result;
  await panel.$capture_state().run(operation);
  await tick();
  if (result.rejection) assert.equal(panel.$capture_state().operationError, result.rejection);
  else {
    workspace.observeAnnotations(result);
    confirmAnnotationPage("case", result);
    assert.equal(panel.$capture_state().count, result.updated);
    assert.equal(get(workspace.bulkEditor).draft, null);
  }
  if (changed) expected++;
  assert.equal(refreshes, expected, operation + ' table refresh');
  assert.equal(get(annotationVersions).case?.all ?? 0, expected, operation + ' analyses');
  assert.deepEqual(changes, Array.from({ length: expected }, () => ({ projectId: 'case', kind: 'bulk' })), operation + ' cached rows');
}
await run('apply', { updated: 0, revision: 0 }, false);
await run('apply', { updated: 1, revision: 1 }, true);
await run('undo', { updated: 0, revision: 1 }, false);
await run('undo', { updated: 1, revision: 2 }, true);
await run('apply', { updated: 0, revision: 3, generation: 'external' }, true);
await run('apply', { updated: 0, revision: 3, generation: 'external' }, false);
await run('apply', { updated: 0, revision: 3, generation: 'restored' }, true);
await run('undo', { rejection: 'Project not found.' }, false);
await run('undo', { rejection: 'No operation.', refreshAnnotations: true }, true);
await run('undo', { rejection: 'Conflict.', refreshAnnotations: true }, true);
unsubscribe(); panel.$destroy(); workspace.dispose(); clearMocks();
`));

test("an expired operation does not start either preview or apply", async () => {
  let calls = 0;
  const result = await applyBulkAnnotation({
    bulkPreview: async () => { calls += 1; return { count: 1, previewToken: "unused" }; },
    bulkUpdate: async () => { calls += 1; return { updated: 1 }; },
  }, args(), { isCurrent: () => false });
  assert.equal(result, null); assert.equal(calls, 0);
});

test("a race during Apply asks the user to apply again, with no visible preview step", async () => {
  for (const rejection of ["Target changed; preview again.", new Error("Annotations changed; preview again.")]) {
    await assert.rejects(() => applyBulkAnnotation({
      bulkPreview: async () => ({ count: 1, previewToken: "checked" }),
      bulkUpdate: async () => { throw rejection; },
    }, args(), { isCurrent: () => true }), { message: "Target changed. Apply again." });
  }
  const failure = new Error("Could not save annotations.");
  await assert.rejects(() => applyBulkAnnotation({
    bulkPreview: async () => ({ count: 1, previewToken: "checked" }),
    bulkUpdate: async () => { throw failure; },
  }, args(), { isCurrent: () => true }), error => error === failure);
});

test("bulk failures stay visible after the drawer or source tab closes", () => runSvelteTest(String.raw`
import { createWorkspaceController } from './src/lib/workspace/controller.ts';
import { get } from 'svelte/store';
import { clearToasts, toast } from './src/lib/utils/toast.ts';
const Panel=await compileHeadless('annotations/BulkControls');
for(const operation of ['undo','apply']){
 for(const mode of ['same','query-changed','query-loading','other-case','drawer-closed','disposed']){
  clearToasts();
  let reject;const pending=new Promise((resolve,no)=>{reject=no;});
  const workspace=createWorkspaceController();globalThis.__workspace=workspace;
  workspace.currentProjectId.set('case');
  workspace.projectDetail.set({project:{meta:{id:'case',source_file_name:'origin.csv',total_records:1}},columns:[]});
  workspace.appliedResultStatus.set('ready');workspace.totalFilteredRows.set(1);
  workspace.backend.set({bulkUndo:()=>pending,bulkApply:()=>pending});
  const panel=await mountHeadless(Panel);
  if(operation==='apply'){panel.$capture_state().chooseFlag('critical');await tick();}
  const running=panel.$capture_state().run(operation);
  assert.equal(get(workspace.bulkEditor).busy,true,'the accepted operation is pending');
  if(operation==='apply') assert.equal(get(workspace.bulkEditor).draft.flag,'critical','keep the edit until success');
  if(mode==='query-changed')workspace.search.set('different query');
  if(mode==='query-loading')workspace.appliedResultStatus.set('pending');
  if(mode==='other-case')workspace.currentProjectId.set('other');
  if(mode==='drawer-closed')panel.$destroy();
  if(mode==='disposed')workspace.dispose();
  const message='Annotation changed since the bulk operation; undo would overwrite it.';
  reject(Error(message));await running;await tick();
  const state=panel.$capture_state();
  const visible=['same','query-changed','query-loading'].includes(mode);
  assert.equal(state.error,visible?message:'',operation+'/'+mode);
  if (operation==='apply') assert.equal(get(workspace.bulkEditor).draft.flag,'critical','a failed edit can be retried');
  const action=operation==='undo'?'undo bulk annotation':'apply bulk annotation';
  assert.deepEqual(get(toast),visible?null:{message:'Could not '+action+' for origin.csv. '+message,tone:'error'});
  assert.equal(get(workspace.bulkEditor).busy,false);
  if(mode!=='drawer-closed')panel.$destroy();
  if(operation==='apply' && mode==='drawer-closed'){
    const retry=await mountHeadless(Panel);
    assert.equal(retry.$capture_state().flag,'critical');
    retry.$capture_state().discard();await tick();
    assert.equal(get(workspace.bulkEditor).draft,null);
    retry.$destroy();
  }
  workspace.dispose();
 }
}
`));

test("All rows ignores view changes while filtered and selected operations still check their scope", () => runSvelteTest(String.raw`
import { mockIPC, clearMocks } from '@tauri-apps/api/mocks';
import { createBackend } from './src/lib/backend.ts';
import { createWorkspaceController } from './src/lib/workspace/controller.ts';
globalThis.window={};
const Panel=await compileHeadless('annotations/BulkControls');
for(const [target,changeProject,selectionOnly] of [
 ['all',false],['all',true],['filtered',false],['selection',false],
 ['filtered',false,true],['selection',false,true],
]){
 const workspace=createWorkspaceController();globalThis.__workspace=workspace;
 const owner='origin-'+target+changeProject+selectionOnly;
 workspace.currentProjectId.set(owner);
 workspace.projectDetail.set({project:{meta:{id:owner,total_records:2}},columns:['c1']});
 workspace.appliedResultStatus.set('ready');workspace.totalFilteredRows.set(2);
 workspace.rowSelection.set({ ids: new Set([0]) });
 workspace.appliedFilters.update(filters=>({...filters,search:'old search',searchColumns:['c1']}));
 workspace.backend.set(createBackend());
 const panel=await mountHeadless(Panel);
 workspace.bulkEditor.edit({target});await tick();
 panel.$capture_state().chooseFlag('critical');await tick();
 let enter,release;
 const started=new Promise(resolve=>{enter=resolve;});
 const waiting=new Promise(resolve=>{release=resolve;});
 const calls=[];const requests=[];
 mockIPC((name,{payload})=>{
  calls.push(name);requests.push(payload);
  if(name==='bulk_preview'){enter();return waiting;}
  if(name==='bulk_update')return {updated:2};
  throw Error('Unexpected IPC '+name);
 });
 const running=panel.$capture_state().run('apply');
 await started;
 if(changeProject) workspace.currentProjectId.set('other');
 else if(selectionOnly) workspace.rowSelection.set({ ids: new Set([1]) });
 else {
  workspace.search.set('new search');workspace.searchColumns.set([]);
  workspace.flagFilter.set('critical');workspace.bookmarkedOnly.set(true);
  workspace.appliedFilters.update(filters=>({...filters,search:'new search',searchColumns:[],flagFilter:'critical',bookmarkedOnly:true}));
  workspace.sortKey.set('c1');workspace.sortDirection.set('desc');
  workspace.rowSelection.set({ ids: new Set([1]) });workspace.totalFilteredRows.set(1);
 }
 release({count:2,annotation_snapshot: {revision:0},previewToken:'token-for-captured-scope'});await running;await tick();
 if(target==='all'){
  for(const field of ['search','searchColumns','rowIndices','flagFilter','bookmarkedOnly','sortKey','sortDirection','condition'])
   assert.equal(requests[0][field],null,field+' does not enter the All rows token');
 }else{
  assert.equal(requests[0].search,'old search');
  assert.deepEqual(requests[0].rowIndices,target==='selection'?[0]:null);
 }
 if((target==='all'&&!changeProject)||(target==='filtered'&&selectionOnly)){
  assert.deepEqual(calls,['bulk_preview','bulk_update']);
  assert.deepEqual(requests[1],{...requests[0],previewToken:'token-for-captured-scope'});
  assert.equal(panel.$capture_state().count,2);
 }else{
  assert.deepEqual(calls,['bulk_preview']);
  if(!changeProject)assert.equal(panel.$capture_state().error,'Target changed. Apply again.');
 }
 panel.$destroy();workspace.dispose();clearMocks();
}
`));

test("only the original bulk target can show or repeat a completed edit", () => runSvelteTest(String.raw`
import { createWorkspaceController } from './src/lib/workspace/controller.ts';
import { get } from 'svelte/store';
const Panel = await compileHeadless('annotations/BulkControls');
for (const mode of ['during', 'after', 'reopened', 'selection', 'undo', 'rows', 'rowsDuring', 'switched', 'switchedSelection']) {
  const workspace = createWorkspaceController();
  globalThis.__workspace = workspace;
  workspace.currentProjectId.set('case');
  workspace.resultToken.set('original');
  workspace.appliedResultStatus.set('ready');
  workspace.totalFilteredRows.set(2);
  workspace.rowSelection.set({ ids: new Set([0]) });
  const write = Promise.withResolvers();
  workspace.backend.set({ bulkApply: () => write.promise, bulkUndo: () => write.promise });
  let panel = await mountHeadless(Panel);
  const state = () => panel.$capture_state();
  const target = mode === 'selection' || mode === 'switchedSelection' ? 'selection' : 'filtered';
  state().edit({ target, memo: 'reviewed' });
  await tick();
  const running = state().run(mode === 'undo' ? 'undo' : 'apply');
  const finish = async () => {
    write.resolve({ updated: 1 });
    await running;
    await tick();
  };
  if (mode.startsWith('switched')) {
    await finish();
    state().edit({target: 'all'});
    await tick();
    if (target === 'selection') workspace.rowSelection.set({ ids: new Set([1]) });
    else workspace.search.set('new results');
    state().edit({target});
    await tick();
    assert.equal(get(workspace.bulkEditor).draft?.memo, 'reviewed', mode);
    panel.$destroy();
    workspace.dispose();
    continue;
  }
  if (mode === 'after') {
    await finish();
    workspace.appliedFilters.update(filters => structuredClone(filters));
    await tick();
    assert.equal(state().count, 1, 'refreshing the same query preserves the result');
    assert.equal(state().memo, 'reviewed');
  }
  if (mode === 'reopened') panel.$destroy();
  if (mode === 'rows' || mode === 'rowsDuring') {
    const refresh = async token => {
      workspace.appliedResultStatus.set('pending');
      workspace.resultToken.set(undefined);
      await tick();
      workspace.resultToken.set(token);
      workspace.appliedResultStatus.set('ready');
      await tick();
    };
    if (mode === 'rows') {
      await finish();
      await refresh('original');
      assert.equal(state().count, 1, 'the same result across a reload keeps the applied edit');
    }
    await refresh('different');
  } else if (mode === 'selection') workspace.rowSelection.set({ ids: new Set([1]) });
  else workspace.search.set('new results');
  if (mode === 'reopened') panel = await mountHeadless(Panel);
  if (mode !== 'after' && mode !== 'rows') await finish();
  await tick();
  assert.equal(state().count, null, mode);
  assert.equal(state().target, target, mode);
  assert.equal(state().memo, mode === 'undo' ? 'reviewed' : '', mode);
  assert.equal(get(workspace.bulkEditor).hasPatch, mode === 'undo', mode);
  panel.$destroy();
  workspace.dispose();
}
`));

test("an accepted bulk write failure remains visible after its target's search changes", () => runSvelteTest(String.raw`
import { createWorkspaceController } from './src/lib/workspace/controller.ts';
import { createBackend } from './src/lib/backend.ts';
import { clearMocks, mockIPC } from '@tauri-apps/api/mocks';
import { get } from 'svelte/store';
globalThis.window={};
let rejectWrite;const pending=new Promise((resolve,reject)=>{rejectWrite=reject;});
const calls=[];
mockIPC(async command=>{
 calls.push(command);
 if(command==='bulk_preview')return {count:1,annotation_snapshot:{revision:0},previewToken:'checked-target'};
 assert.equal(command,'bulk_update');return pending;
});
const workspace=createWorkspaceController();globalThis.__workspace=workspace;
workspace.currentProjectId.set('case');workspace.projectDetail.set({project:{meta:{id:'case',total_records:1}},columns:[]});
workspace.appliedResultStatus.set('ready');workspace.totalFilteredRows.set(1);workspace.backend.set(createBackend());
const Panel=await compileHeadless('annotations/BulkControls');const panel=await mountHeadless(Panel);
panel.$capture_state().chooseFlag('critical');await tick();
const applying=panel.$capture_state().run('apply');
for(let turn=0;turn<24&&!calls.includes('bulk_update');turn++)await Promise.resolve();
assert.deepEqual(calls,['bulk_preview','bulk_update'],'the backend dispatched the accepted update after its preview');
workspace.search.set('a later search');
rejectWrite(Error('synthetic database write failed'));await applying;await tick();
assert.equal(panel.$capture_state().error,'synthetic database write failed');
workspace.appliedResultStatus.set('pending');
workspace.resultToken.set('later results');
workspace.appliedResultStatus.set('ready');
await tick();
assert.equal(panel.$capture_state().error,'synthetic database write failed','the query result must not dismiss the failure');
assert.equal(get(workspace.bulkEditor).draft.flag,'critical');
assert.equal(get(workspace.bulkEditor).busy,false);
assert.deepEqual(calls,['bulk_preview','bulk_update'],'failure cannot retry or retarget the write');
panel.$destroy();workspace.dispose();clearMocks();
`));
