import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';
import { appFixture, runAppTest } from '../../../tests/ui/appFixture.ts';

test('tab close holds the live view and its filters until the final save succeeds', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');
const {toast}=await import('./src/lib/utils/toast.ts');
let rejectSave,marks=0;
app.$inject_state({activeView:{unsavedDraftMessage:()=>null,canAutoNavigate:()=>true,captureViewport(){},
 ownsView:()=>true,saveBeforeTabClose:()=>new Promise((_resolve,reject)=>{rejectSave=reject;}),markTabViewSaved(){marks++;}}});
const initial=state.handleCloseTab('a');
assert.equal(app.$capture_state().tabCloseBusy,true);
assert.equal(get(state.projectState).selectedProjectId,'a');
let prevented=false,stopped=false;
state.handleWindowKeydown({key:'ArrowLeft',altKey:true,preventDefault(){prevented=true;},stopImmediatePropagation(){stopped=true;}});
assert.ok(prevented&&stopped,'the global history shortcut cannot edit the view during its final save');
await state.handleSelectProject('b');
assert.equal(get(state.projectState).selectedProjectId,'a');
const {ERROR_MESSAGES}=await import('./src/lib/errors.ts');
const {flushAllSaves}=await import('./src/lib/workspace/saveDrain.ts');
rejectSave(ERROR_MESSAGES.storageQueueFull);await initial;
assert.equal(get(state.projectState).selectedProjectId,'a');
assert.ok(get(toast)?.message.includes(ERROR_MESSAGES.storageQueueFull));
await flushAllSaves();

const retry=state.handleCloseTab('a');
rejectSave(Error('Temporary storage error'));await retry;
await assert.rejects(flushAllSaves(),/save or export failed/);
assert.deepEqual(get(state.projectState).openProjectIds,['a']);
assert.equal(get(state.projectState).selectedProjectId,'a');
assert.equal(state.sessions.get('a'),undefined,'a failed close leaves ownership with the mounted view');
assert.equal(marks,0);
assert.match(get(toast)?.message,/Temporary storage error.*retry/);
app.$inject_state({activeView:{unsavedDraftMessage:()=>null,canAutoNavigate:()=>true,captureViewport(){},
 ownsView:()=>true,saveBeforeTabClose:async()=>{},markTabViewSaved(){marks++;}}});
await state.handleCloseTab('a');
assert.deepEqual(get(state.projectState).openProjectIds,[]);
assert.equal(marks,1);
app.$destroy();clearMocks();
assert.equal(get(toast),null);
`));

const restoringTab = String.raw`
const Project=await compileHeadless('ProjectView');
const first=Promise.withResolvers(),writes=[];
const backend=state.backend;
backend.loadViewState=async()=>({status:'missing',revision:'missing'});
backend.queryProjectRows=async()=>({rows:[],offset:0,total_rows:1,total_filtered_rows:1,
 annotated_total:0,annotated_filtered:0,annotation_revision:0});
const open=async()=>{
 await state.handleSelectProject('a');
 const view=await mountHeadless(Project,{projectDetail:detail('a'),backend,
  session:state.sessions.get('a'),onSessionSnapshot:state.retainUnmountedSession,notifyViewSave:state.notifyViewSave});
 app.$inject_state({activeView:view});await nextTurn();
 return view;
};
`;

test('closing a tab during restore waits for its teardown save and retains failed edits for retry', () => runAppTest(restoringTab + String.raw`
backend.saveViewState=async({state})=>{
 writes.push(state.search);
 if(writes.length===1)return first.promise;
 if(writes.length===2)throw Error('Storage offline');
 return 'saved';
};
const original=await open();
original.$capture_state().workspace.search.set('latest');await tick();
await state.handleSelectProject('b');
original.$destroy();app.$inject_state({activeView:null});
const restored=await open();
const closing=state.handleCloseTab('a');await nextTurn();
assert.ok(get(state.projectState).openProjectIds.includes('a'));
first.reject(Error('Failed while switching tabs'));
await closing;
assert.deepEqual(writes,['latest','latest']);
assert.equal(state.sessions.get('a').view.search,'latest');
assert.ok(get(state.projectState).openProjectIds.includes('a'));
await state.handleCloseTab('a');
assert.deepEqual(writes,['latest','latest','latest']);
assert.deepEqual(get(state.projectState).openProjectIds,['b']);
restored.$destroy();
`));

test('Recent and Close use the restored view even after a failed teardown and a later conflict', () => runAppTest(restoringTab + String.raw`
await state.handleSelectProject('a');
state.retainUnmountedSession({...tabSession('a','old'),saving:Promise.reject(Error('Storage offline'))});
backend.saveViewState=async({state})=>{writes.push(state.search);return null;};
const restored=await open();
const search=restored.$capture_state().workspace.search;
assert.equal(get(search),'old');
search.set('current');
listedProjects=['b'];
await state.projectController.loadProjects(true);
assert.equal(get(state.projectState).selectedProjectId,'a');
await restored.saveBeforeTabClose();
await state.handleCloseTab('a');
await state.handleCloseTab('a');
assert.deepEqual(get(state.projectState).openProjectIds,[]);
assert.deepEqual(writes,['current'],'never retry the old writer after the mounted view takes over');
restored.$destroy();
`));

test('a restored tab inherits the successful retry even when another tab prevents Close all', () => runAppTest(restoringTab + String.raw`
let revision='missing';
backend.saveViewState=async({projectId,state,expectedRevision})=>{
 writes.push([projectId,state.search,expectedRevision]);
 if(projectId==='b')throw Error('Storage offline');
 if(writes.length===1)return first.promise;
 if(expectedRevision!==revision)return null;
 return revision='new-'+writes.length;
};
const original=await open();
original.$capture_state().workspace.search.set('latest');await tick();
await state.handleSelectProject('b');
original.$destroy();app.$inject_state({activeView:null});
state.retainUnmountedSession({...tabSession('b','failed b'),saving:Promise.reject(Error('Previous failure'))});
const restored=await open();
const closing=state.handleCloseTabs(null);await nextTurn();
first.reject(Error('Failed while switching tabs'));
await closing;await nextTurn();
assert.deepEqual(get(state.projectState).openProjectIds,['a','b']);
restored.$capture_state().workspace.search.set('later');await tick();
await restored.saveBeforeTabClose();
assert.deepEqual(writes.at(-1),['a','later','new-2']);
assert.equal(restored.snapshotSession().writer.revision,revision);
restored.$destroy();
`));

const viewSaveFixture = String.raw`
const {toast}=await import('./src/lib/utils/toast.ts');
const first=Promise.withResolvers(),messages=[],writes=[];
const stop=toast.subscribe(entry=>{if(entry)messages.push(entry);});
const Project=await compileHeadless('ProjectView');
const backend=state.backend;
backend.loadViewState=async()=>({status:'missing',revision:'missing'});
backend.queryProjectRows=async()=>({rows:[],offset:0,total_rows:1,total_filtered_rows:1,
 annotated_total:0,annotated_filtered:0,annotation_revision:0});
backend.saveViewState=async({projectId,state})=>{
 writes.push([projectId,state.search]);
 return writes.length===1?first.promise:'saved';
};
const openView=async search=>{
 await state.handleSelectProject('a');
 const project=await mountHeadless(Project,{projectDetail:detail('a'),backend,
  onSessionSnapshot:state.retainUnmountedSession,notifyViewSave:state.notifyViewSave});
 await nextTurn();
 project.$capture_state().workspace.search.set(search);await tick();
 return project;
};
const switchAway=async(search,autosave=false)=>{
 const project=await openView(search);
 if(autosave){void project.$capture_state().flushPersist('a');await nextTurn();}
 await state.handleSelectProject('b');
 project.$destroy();await nextTurn();
 assert.equal(get(state.projectState).selectedProjectId,'b');
};
`;

test('a rejected view save after switching tabs names the original tab once and permits close', () => runAppTest(viewSaveFixture + String.raw`
await switchAway('login |');
first.reject({rejection:'Invalid search query'});
await state.close.request();
assert.equal(finished,1);
assert.deepEqual(writes,[['a','login |']]);
assert.deepEqual(messages,[{message:'Could not save view settings for a.csv. Invalid search query',tone:'error'}]);
stop();
`));

test('a failed teardown write identifies the source tab before close and keeps the edit for retry', () => runAppTest(viewSaveFixture + String.raw`
const other=summary('b');other.meta.source_file_name='a.csv';
backend.listProjects=async()=>({projects:[summary('a'),other],warnings:[]});
await state.projectController.loadProjects(true);
await switchAway('login');
first.reject(Error('Database is locked'));await nextTurn();
assert.deepEqual(messages,[{message:'Could not save view settings for a.csv [a]. Database is locked',tone:'error'}]);
await state.close.request();
assert.equal(get(state.closeState).phase,'failed');
assert.equal(finished,0);
assert.deepEqual(writes,[['a','login']]);
await state.close.retry();
assert.equal(finished,1);
assert.deepEqual(writes,[['a','login'],['a','login']]);
assert.equal(messages.length,1);
stop();
`));

test('a shared save conflict survives a quick return to its tab and an unrelated completion', () => runAppTest(viewSaveFixture + String.raw`
await switchAway('login',true);
await state.handleSelectProject('a');
const {mock}=await import('node:test');
mock.timers.enable({apis:['setTimeout']});
first.resolve(null);await nextTurn();
assert.equal(messages.length,1);
assert.match(messages[0].message,/a\.csv.*changed elsewhere.*reopen/);
assert.doesNotMatch(messages[0].message,/This tab|b\.csv/);
const {showToast,queueSaveError}=await import('./src/lib/utils/toast.ts');
queueSaveError(messages[0].message);
showToast('Extracted CSV ready');
queueSaveError(messages[0].message);
mock.timers.tick(3200);
assert.deepEqual(get(toast),messages[0]);
mock.timers.tick(3200);
assert.equal(get(toast),null);
mock.timers.reset();
await state.close.request();
assert.equal(finished,1);
assert.deepEqual(writes,[['a','login']]);
stop();
`));

test('a conflict on the final view save keeps the local filters available and never retries a stale revision', () => runAppTest(viewSaveFixture + String.raw`
const project=await openView('login');
app.$inject_state({activeView:project});
const closing=state.close.request();
await nextTurn();
assert.deepEqual(writes,[['a','login']]);
first.resolve(null);await closing;
assert.equal(finished,0);
assert.match(get(state.closeState).message,/a\.csv.*changed elsewhere.*discard/);
assert.equal(messages.length,0);
await state.close.keepOpen();
assert.equal(get(project.$capture_state().workspace.search),'login');
assert.equal(project.snapshotSession().canReload,false);
await state.close.request();
assert.equal(finished,1);
assert.equal(writes.length,1);
project.$destroy();stop();
`));

for (const timing of ['queued', 'during close']) {
  test(`an unseen autosave conflict (${timing}) on an inactive tab needs explicit confirmation`, () => runAppTest(viewSaveFixture + String.raw`
await switchAway('login',true);
const {showToast}=await import('./src/lib/utils/toast.ts');
showToast('Export complete');
if ('${timing}'==='queued') { first.resolve(null); await nextTurn(); }
const closing=state.close.request();
if ('${timing}'!=='queued') first.resolve(null);
await closing;
assert.equal(get(state.closeState).phase,'failed');
assert.match(get(state.closeState).message,/a\.csv.*changed elsewhere/);
await state.close.request();
assert.equal(finished,0);
await state.close.retry();
assert.equal(finished,1);
assert.deepEqual(writes,[['a','login']]);
stop();
`));
}

test('a conflict during tab close protects the active view even when window close joins the save', () => runAppTest(viewSaveFixture + String.raw`
const project=await openView('login');
app.$inject_state({activeView:project});
const tab=state.handleCloseTab('a');
await nextTurn();
const quit=state.close.request();
first.resolve(null);
await Promise.all([tab,quit]);
assert.deepEqual(get(state.projectState).openProjectIds,['a']);
assert.equal(get(state.closeState).phase,'failed');
assert.match(get(state.closeState).message,/a\.csv.*changed elsewhere.*discard/);
assert.equal(messages.length,0);
await state.close.keepOpen();
assert.equal(get(project.$capture_state().workspace.search),'login');
await state.handleCloseTab('a');
assert.deepEqual(get(state.projectState).openProjectIds,[]);
assert.deepEqual(writes,[['a','login']]);
project.$destroy();stop();
`));

test('Close all checks inactive saves before removing any tab and does not count a conflict as a failed write', () => runAppTest(viewSaveFixture + String.raw`
await switchAway('login',true);
const closing=state.handleCloseTabs(null);
await nextTurn();
first.resolve(null);
await closing;
assert.deepEqual(get(state.projectState).openProjectIds,['a','b']);
assert.equal(get(state.projectState).selectedProjectId,'b');
assert.equal(state.sessions.get('a').view.search,'login');
assert.match(get(toast).message,/a\.csv.*changed elsewhere.*discard/);
await state.handleCloseTabs(null);
assert.deepEqual(get(state.projectState).openProjectIds,[]);
await state.close.request();
assert.equal(finished,1);
assert.deepEqual(writes,[['a','login']]);
stop();
`));

test('an unseen conflict only interrupts closing its own tab, once', () => runAppTest(viewSaveFixture + String.raw`
await switchAway('login',true);
const {showToast}=await import('./src/lib/utils/toast.ts');
showToast('Export complete');
first.resolve(null);await nextTurn();
listedProjects=['b'];
await state.projectController.loadProjects(true);
assert.deepEqual(get(state.projectState).openProjectIds,['a','b'],'Recent keeps unsaved local changes after a conflict');
await state.handleCloseTab('b');
assert.deepEqual(get(state.projectState).openProjectIds,['a']);
assert.equal(get(toast).message,'Export complete');
await state.handleCloseTab('a');
assert.deepEqual(get(state.projectState).openProjectIds,['a']);
assert.match(get(toast).message,/a\.csv.*changed elsewhere/);
await state.handleCloseTab('a');
assert.deepEqual(get(state.projectState).openProjectIds,[]);
assert.deepEqual(writes,[['a','login']]);
stop();
`));

test('a write failure in another tab cannot hide a concurrent conflict during Close all', () => runAppTest(viewSaveFixture + String.raw`
await switchAway('login',true);
const other=Promise.withResolvers();
state.retainUnmountedSession({...tabSession('b','logout'),saving:Promise.reject(Error('Previous failure'))});
backend.saveViewState=()=>other.promise;
const closing=state.handleCloseTabs(null);
first.resolve(null);await nextTurn();
other.reject(Error('Storage offline'));await closing;
assert.deepEqual(get(state.projectState).openProjectIds,['a','b']);
assert.match(get(toast).message,/Storage offline/);
assert.match(get(toast).message,/a\.csv.*changed elsewhere/);
stop();
`));

test('inactive tab close reuses a successful teardown and retries a failed one from the retained snapshot', () => runAppTest(String.raw`
await state.handleSelectProject('a');await state.handleSelectProject('b');
const snapshot=tabSession('a','held edits');
const writes=[];
let writeFails=true;
mockIPC((command,args)=>{
 if(command==='list_projects') return {projects:listedProjects.map(summary),warnings:[]};
 if(command==='load_project') return detail(args.request.projectId);
 if(command==='save_view_state') {
  writes.push(args.payload);
  if(writeFails) throw Error('Storage offline');
  return;
 }
 if(command==='cancel_request_jobs') return 0;
 throw Error('Unexpected command '+command);
});
state.retainUnmountedSession({...snapshot,saving:Promise.resolve()});
await state.handleCloseTab('a');
assert.deepEqual(writes,[],'a successful save of this snapshot does not get repeated');
await state.handleSelectProject('a');await state.handleSelectProject('b');
const failed=Promise.reject(Error('Failed while switching tabs'));
void failed.catch(()=>{});
state.retainUnmountedSession({...snapshot,saving:failed});
listedProjects=['b'];
await state.projectController.loadProjects(true);
assert.deepEqual(get(state.projectState).openProjectIds,['b','a'],'Recent preserves a failed teardown for retry');
listedProjects=['a','b'];
await state.handleCloseTab('a');
assert.deepEqual(get(state.projectState).openProjectIds,['b','a']);
assert.equal(state.sessions.get('a').view.search,'held edits');
writeFails=false;
await state.handleCloseTab('a');
assert.deepEqual(get(state.projectState).openProjectIds,['b']);
assert.deepEqual(writes.map(item=>[item.projectId,item.state.search]),[['a','held edits'],['a','held edits']]);
`));

test('app close retry persists a failed inactive view without rewriting a successfully saved tab', () => runAppTest(String.raw`
const {saveWorkspaceView}=await import('./src/lib/workspace/session.ts');
const writes=[];
let writeFails=true;
mockIPC((command,args)=>{
 if(command==='list_projects')return {projects:[summary('a'),summary('b'),summary('c')],warnings:[]};
 if(command==='load_project')return detail(args.request.projectId);
 if(command==='save_view_state'){
  writes.push([args.payload.projectId,args.payload.state.search]);
  if(writeFails)throw Error('Storage offline');
  return;
 }
 if(command==='cancel_app_close')return;
 if(command==='finish_app_close'){finished++;return;}
 throw Error('Unexpected command '+command);
});
await state.projectController.loadProjects(true);
await state.handleSelectProject('a');
await state.handleSelectProject('c');
await state.handleSelectProject('b');
const inactive=tabSession('a','held edits');
const saving=saveWorkspaceView(state.backend,inactive.projectId,inactive.view);
state.retainUnmountedSession({...inactive,saving});
state.retainUnmountedSession({...tabSession('c','already saved'),saving:Promise.resolve()});
await assert.rejects(saving,/Storage offline/);
await state.close.request();
assert.equal(get(state.closeState).phase,'failed');
assert.equal(finished,0);
assert.deepEqual(writes,[['a','held edits']]);

await state.close.retry();
assert.equal(get(state.closeState).phase,'failed');
assert.equal(finished,0);
assert.deepEqual(writes,[['a','held edits'],['a','held edits']]);

writeFails=false;
await state.close.retry();
assert.equal(finished,1);
assert.deepEqual(writes,[['a','held edits'],['a','held edits'],['a','held edits']]);
`));

test('app close retries the retained view when the selected tab failed to reopen', () => runAppTest(String.raw`
const {saveWorkspaceView}=await import('./src/lib/workspace/session.ts');
const writes=[];
mockIPC((command,args)=>{
 if(command==='load_project'){
  if(args.request.projectId==='a')throw Error('Case data temporarily unavailable');
  return detail(args.request.projectId);
 }
 if(command==='save_view_state'){
  writes.push(args.payload.state.search);
  if(writes.length===1)throw Error('Storage offline');
  return;
 }
 if(command==='cancel_app_close')return;
 if(command==='finish_app_close'){finished++;return;}
 throw Error('Unexpected command '+command);
});
await state.handleSelectProject('a');
const snapshot=tabSession('a','held edits');
const saving=saveWorkspaceView(state.backend,snapshot.projectId,snapshot.view);
state.retainUnmountedSession({...snapshot,saving});
await assert.rejects(saving,/Storage offline/);
assert.equal(get(state.projectState).selectedProjectId,'a');
assert.equal(get(state.projectState).projectDetail,null);
assert.match(get(state.projectState).detailError,/Case data temporarily unavailable/);

await state.close.request();
assert.equal(get(state.closeState).phase,'failed');
assert.equal(finished,0);
await state.close.retry();
assert.equal(finished,1);
assert.deepEqual(writes,['held edits','held edits']);
`));

test('app close retries a failed teardown while the selected tab is still initializing', () => runAppTest(String.raw`
await state.handleSelectProject('a');
const writes=[];
state.backend.saveViewState=async({state})=>{writes.push(state.search);return 'saved';};
state.retainUnmountedSession({...tabSession('a','held edits'),saving:Promise.reject(Error('Storage offline'))});
const Project=await compileHeadless('ProjectView');
const pending=Promise.withResolvers();
const restoring=await mountHeadless(Project,{projectDetail:detail('a'),backend:{loadViewState:()=>pending.promise}});
app.$inject_state({activeView:restoring});
await state.close.request();
assert.equal(finished,1);
assert.deepEqual(writes,['held edits']);
restoring.$destroy();pending.resolve({status:'missing'});
`));

test('an inactive bulk draft survives view replacement and protects every destructive exit', () => runAppTest(String.raw`
await state.handleSelectProject('a');
const editor=state.sessions.editorFor('a');
editor.edit({memo:'review'});
await state.handleRefreshRequest();
assert.equal(state.sessions.editorFor('a'),editor);
await state.handleSelectProject('b');
await state.handleCloseTab('a');
await state.handleCloseTabs(null);
state.requestDeleteProjects(['a','b']);
assert.equal(app.$capture_state().deleteCandidates,null);
await state.close.request();
assert.equal(finished,0);
assert.deepEqual(get(state.projectState).openProjectIds,['a','b']);
assert.equal(get(state.projectState).selectedProjectId,'b');
assert.equal(get(editor).draft.memo,'review');
listedProjects=['b'];
failReads.add('a');
await state.projectController.loadProjects(true);
assert.deepEqual(get(state.projectState).openProjectIds,['a','b'],'discovery keeps missing cases with drafts');
await state.handleSelectProject('a');
await tick();
assert.equal(get(app.$capture_state().failedEditor).draft.memo,'review');
app.$capture_state().failedEditor.discard();
await state.handleSelectProject('b');
await state.handleCloseTab('a');
assert.deepEqual(get(state.projectState).openProjectIds,['b']);
assert.ok(!state.sessions.editor('a'));
await state.close.request();
assert.equal(finished,1);
`));

test('app close drains a pending bulk edit and rechecks the draft if its target changed', () => runAppTest(String.raw`
const {acceptSave}=await import('./src/lib/workspace/saveDrain.ts');
await state.handleSelectProject('a');
const editor=state.sessions.editorFor('a');
for(const result of [null,{updated:1}]){
  let finish;
  editor.edit({memo:'review'});
  const applying=editor.run('apply',()=>acceptSave(()=>new Promise(resolve=>{finish=resolve;})));
  const closing=state.close.request();
  assert.equal(get(state.closeState).phase,'waiting');
  finish(result);
  if(!result){
    await assert.rejects(applying,/Target changed/);
    await closing;
    assert.equal(finished,0);
    assert.equal(get(editor).draft.memo,'review');
    await state.close.keepOpen();
  }else{
    await Promise.all([applying,closing]);
    assert.equal(finished,1);
  }
}
`));
