import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';
import { appFixture, runAppTest } from '../../../tests/ui/appFixture.ts';

test('window close focuses an unsaved theme even with no active case', () => runAppTest(String.raw`
let dirty=true,focused=0;
app.$inject_state({header:{
 unsavedDraftMessage:()=>dirty ? 'Save or cancel your theme changes before closing.' : null,
 focusUnsavedDraft:()=>{focused++;}
}});
assert.equal(get(state.projectState).selectedProjectId,null);
await state.close.request();await tick();
assert.equal(finished,0);
assert.equal(get(state.closeState).phase,'idle');
assert.equal(focused,1);
dirty=false;
await state.close.request();
assert.equal(finished,1);
`));

test('close waits for description writes and preserves the draft after a rejection or failure', () => runAppTest(String.raw`
const Description = await compileHeadless('app/DescriptionDialog');
const Header = await compileHeadless('app/Header');
const saveDescription = state.projectController.saveDescription;
const dialog = await mountHeadless(Description, { saveDescription, projectId: 'a', description: 'before' });
const header = await mountHeadless(Header, { projectDetail: detail('a'), backend: state.backend, saveDescription });
app.$inject_state({ header });
header.$inject_state({ descriptionDialog: dialog });
dialog.$inject_state({ draft: 'after', field: { focus() {} } });
await tick();
let write;
mockIPC((command, args) => {
  if (command === 'save_project_description') {
    assert.deepEqual(args, { projectId: 'a', expected: 'before', description: 'after' });
    return write.promise;
  }
  if (command === 'finish_app_close') { finished++; return; }
  if (command === 'cancel_app_close') return;
  throw new Error('Unexpected IPC ' + command);
});
for (const failure of [{ rejection: 'Description changed' }, Error('Disk full'), null]) {
  assert.match(header.unsavedDraftMessage(), /description/);
  write = Promise.withResolvers();
  const saving = dialog.$capture_state().save();
  const closing = state.close.request();
  await nextTurn();
  assert.equal(get(state.closeState).phase, 'waiting');
  assert.equal(finished, 0);
  if (failure) write.reject(failure);
  else write.resolve();
  await Promise.all([saving, closing]);
  if (failure) {
    assert.equal(get(state.closeState).phase, 'failed');
    await state.close.keepOpen();
    assert.equal(dialog.$capture_state().draft, 'after');
    assert.equal(dialog.$capture_state().error, failure.rejection ?? failure.message);
  }
}
assert.equal(finished, 1);
dialog.$destroy();header.$destroy();
`));

test('window close protects date/time drafts and Keep open restores a failed Apply', () => runAppTest(String.raw`
await state.handleSelectProject('a');
window.dispatchEvent=()=>true;
document.documentElement={style:{setProperty(){}}};
const Project=await compileHeadless('ProjectView');
const Table=await compileHeadless('table/DataTable');
const Format=await compileHeadless('table/DateTimeFormatDialog');
let fail;
mockIPC((command)=>{
 if(command==='load_view_state')return {status:'missing'};
 if(command==='query_project_rows')return {rows:[],offset:0,total_rows:1,total_filtered_rows:1,
  annotated_total:0,annotated_filtered:0,annotation_revision:0};
 if(command==='save_datetime_format')return new Promise((_,reject)=>{fail=reject;});
 if(command==='preview_datetime_format')return {samples:[]};
 if(command==='cancel_app_close'||command==='cancel_request_jobs'||command==='save_view_state')return;
 throw new Error('Unexpected IPC '+command);
});
const project=await mountHeadless(Project,{projectDetail:detail('a'),backend:state.backend});
app.$inject_state({activeView:project});
await nextTurn();
globalThis.__workspace=project.$capture_state().workspace;
const table=await mountHeadless(Table);
project.$inject_state({dataTable:table});
const owner={projectId:'a',columnId:'c1'};
table.$inject_state({columnMenu:owner});
table.$capture_state().openColumnDialog('datetime');
const format=await mountHeadless(Format,{...owner,label:'Timestamp',initialPattern:null,
 saveDateTimeFormat:state.projectController.saveDateTimeFormat});
table.$inject_state({dateTimeEditor:format});
await nextTurn();
const nativeSetTimeout=globalThis.setTimeout,nativeClearTimeout=globalThis.clearTimeout;
let pendingPreview;
globalThis.setTimeout=callback=>{pendingPreview=callback;return 1;};
globalThis.clearTimeout=()=>{};
assert.equal(project.unsavedDraftMessage(),null);
assert.equal(project.canAutoNavigate(),true,'an unmodified open date/time dialog allows navigation');
const pattern='yyyy-MM-dd HH:mm:ss.SSS Z';
format.$inject_state({mode:'custom',pattern});await tick();
assert.match(project.unsavedDraftMessage(),/date\/time/);
assert.equal(typeof pendingPreview,'function');
pendingPreview();pendingPreview=undefined;
await nextTurn();await tick();
assert.equal(format.$capture_state().previewing,false);
globalThis.setTimeout=nativeSetTimeout;globalThis.clearTimeout=nativeClearTimeout;
assert.equal(project.canAutoNavigate(),false,'a dirty date/time draft blocks navigation');
const focused=[];
format.$inject_state({patternInput:{focus(){focused.push('pattern');}}});
project.focusUnsavedDraft();
assert.deepEqual(focused,['pattern'],'focusUnsavedDraft focuses a dirty date/time format');
await state.close.request();
assert.equal(get(state.closeState).phase,'idle');
const applying=format.$capture_state().submit();
const closing=state.close.request();
const syncClosing=async()=>{
 await tick();
 const props={closing:app.$capture_state().closing};
 project.$inject_state(props);table.$inject_state(props);format.$inject_state(props);await tick();
};
await syncClosing();
assert.equal(get(state.closeState).phase,'waiting');
assert.equal(table.$capture_state().columnDialog.kind,'datetime');
fail(Error('Disk full'));await applying;await closing;
assert.equal(get(state.closeState).phase,'failed');
await state.close.keepOpen();await syncClosing();
assert.equal(format.$capture_state().pattern,pattern);
assert.equal(format.$capture_state().saveError,'Disk full');
assert.match(project.unsavedDraftMessage(),/date\/time/);
format.$destroy();table.$destroy();project.$destroy();
`));

test('Close others keeps the target workspace and never deletes saved cases or loads closing tabs', () => runAppTest(String.raw`
await state.handleSelectProject('a');await state.handleSelectProject('b');
await state.projectController.adoptTemporaryProject(summary('temporary'));
await state.handleCloseTabs('a');
assert.deepEqual(get(state.projectState).openProjectIds,['a']);
assert.equal(get(state.projectState).selectedProjectId,'a');
assert.deepEqual(loaded,['a','b','a'],'the inactive kept tab loads once; closing tabs never load');
assert.deepEqual(deleted,['temporary']);
assert.deepEqual(get(state.projectState).projects.map(project=>project.meta.id),['a','b']);
`));

test('tab close menu actions restore focus to the active tab or the project menu', () => runAppTest(String.raw`
await state.handleSelectProject('a');await state.handleSelectProject('b');
document.body={};
document.activeElement=document.body;
let tabFocus=0,menuFocus=0;
app.$inject_state({
 projectTabs:{focusCurrentTab(){tabFocus++;return true;}},
 header:{canAutoNavigate:()=>true,focusProjectMenu(){menuFocus++;}},
});
await state.handleCloseTabs('a',false,true);
assert.deepEqual(get(state.projectState).openProjectIds,['a']);
assert.equal(tabFocus,1);
assert.equal(menuFocus,0);
document.activeElement=document.body;
app.$inject_state({projectTabs:{focusCurrentTab(){return false;}}});
await state.handleCloseTabs(null,false,true);
assert.deepEqual(get(state.projectState).openProjectIds,[]);
assert.equal(menuFocus,1);
`));

test('Close others preserves the outgoing tab save if the kept tab fails to load', () => runAppTest(String.raw`
await state.handleSelectProject('a');await state.handleSelectProject('b');
window.dispatchEvent=()=>true;
const Project=await compileHeadless('ProjectView');
const writes=[];
const backend={loadViewState:async()=>({status:'missing',revision:'missing'}),cancelRequest:async()=>0,
 saveViewState:async({state})=>{writes.push(state.search);return 'saved';},
 queryProjectRows:async()=>({rows:[],offset:0,total_rows:1,total_filtered_rows:1,
  annotated_total:0,annotated_filtered:0,annotation_revision:0})};
const project=await mountHeadless(Project,{projectDetail:detail('b'),backend,onSessionSnapshot:state.retainUnmountedSession});
app.$inject_state({activeView:project});
await nextTurn();
project.$capture_state().workspace.search.set('local');await tick();
const read=holdRead('a');
const closing=state.handleCloseTabs('a');
await read.started;
assert.equal(get(state.projectState).selectedProjectId,'a');
project.$destroy();app.$inject_state({activeView:null});
read.reject(Error('Missing data'));await closing;
assert.deepEqual(get(state.projectState).openProjectIds,['a','b']);
assert.deepEqual(writes,['local']);
await state.handleCloseTab('b');
assert.deepEqual(get(state.projectState).openProjectIds,['a'],'inactive close must not need a second write');
`));

test('Close all checks drafts before any tab changes, while Close others can keep a dirty active tab', () => runAppTest(String.raw`
await state.handleSelectProject('a');await state.handleSelectProject('b');
let focused=0;
app.$inject_state({activeView:{unsavedDraftMessage:()=> 'Save your note.',canAutoNavigate:()=>false,
 focusUnsavedDraft(){focused++;},captureViewport(){}}});
await state.handleCloseTabs(null);
await state.handleCloseTabs('a');
assert.deepEqual(get(state.projectState).openProjectIds,['a','b']);
assert.equal(get(state.projectState).selectedProjectId,'b');assert.equal(focused,2);
await state.handleCloseTabs('b');
assert.deepEqual(get(state.projectState).openProjectIds,['b']);
assert.equal(get(state.projectState).selectedProjectId,'b');
assert.deepEqual(deleted,[]);assert.deepEqual(loaded,['a','b']);
`));

test('Recent checks the whole selection for drafts and retains only failed projects on partial deletion', () => runAppTest(String.raw`
const {toast}=await import('./src/lib/utils/toast.ts');
await state.handleSelectProject(['b','a']);
let dirty=true,focused=0;
app.$inject_state({activeView:{
 unsavedDraftMessage:()=>dirty ? 'Unsaved note' : null,canAutoNavigate:()=>!dirty,
 focusUnsavedDraft(){focused++;},captureViewport(){},
}});
state.requestDeleteProjects(['a']);
assert.equal(app.$capture_state().deleteCandidates[0].id,'a','an inactive target does not own the active draft');
app.$inject_state({deleteCandidates:null});
for(const ids of [['b'],['a','b']]){
 state.requestDeleteProjects(ids);
 assert.equal(app.$capture_state().deleteCandidates,null);
}
assert.equal(focused,2);
dirty=false;
state.requestDeleteProjects(['a','b']);
dirty=true;
await state.confirmDeleteProjects();
assert.deepEqual(deleted,[]);
dirty=false;
state.requestDeleteProjects(['b','a','a']);
mockIPC((command,args)=>{
 const id=args.request?.projectId;
 if(command==='load_project')return detail(id);
 if(command==='delete_project'){
   deleted.push(id);
   if(id==='a')throw {deleteError:'Locked'};
   return;
 }
 throw Error('Unexpected command '+command);
});
await state.confirmDeleteProjects();
assert.deepEqual(deleted,['a','b']);
assert.deepEqual(get(state.projectState).openProjectIds,['a']);
assert.equal(get(state.projectState).selectedProjectId,'a');
assert.deepEqual(get(state.projectState).projects.map(item=>item.meta.id),['a']);
assert.equal(app.$capture_state().tabCloseBusy,false);
assert.equal(app.$capture_state().deleteErrors.get('a'),'Locked');
assert.match(get(toast).message,/1 project deleted.*1 failed.*Locked/);
mockIPC(command=>assert.equal(command,'delete_project'));
state.requestDeleteProjects(['a']);
await state.confirmDeleteProjects();
assert.equal(app.$capture_state().deleteErrors.size,0);
assert.deepEqual(get(state.projectState).projects,[]);
`));

test('failed Recent deletion restores its tab without leaving a protected neighboring view', () => runAppTest(String.raw`
await state.handleSelectProject('b');
await state.handleSelectProject('a');
let enteredDelete,rejectDelete;
const started=new Promise(resolve=>{enteredDelete=resolve;});
const pending=new Promise((_resolve,reject)=>{rejectDelete=reject;});
mockIPC((command,args)=>{
 if(command==='load_project')return detail(args.request.projectId);
 if(command==='delete_project'){
  assert.equal(args.request.projectId,'a');
  enteredDelete();
  return pending;
 }
 if(command==='cancel_request_jobs')return 0;
 throw Error('Unexpected command '+command);
});
state.requestDeleteProjects(['a']);
const deleting=state.confirmDeleteProjects();
await started;
assert.equal(get(state.projectState).selectedProjectId,'b');
let snapshots=0;
app.$inject_state({activeView:{
 unsavedDraftMessage:()=>null,
 canAutoNavigate:protectTools=>!protectTools, captureViewport(){snapshots++;},
}});
rejectDelete({deleteError:'could not remove A'});
await deleting;
assert.deepEqual(get(state.projectState).openProjectIds,['b','a']);
assert.equal(get(state.projectState).selectedProjectId,'b');
assert.equal(get(state.projectState).projectDetail.project.meta.id,'b');
assert.equal(snapshots,0,'the failed delete cannot retire the protected view');
`));

test('a confirmed delete with a lost acknowledgement preserves the other selected tab', () => runAppTest(String.raw`
await state.handleSelectProject('b');
await state.handleSelectProject('a');
let checkStarted,finishCheck;
const checking=new Promise(resolve=>{checkStarted=resolve;});
const existence=new Promise(resolve=>{finishCheck=resolve;});
const commands=[];
mockIPC((command,args)=>{
 const projectId=args.request?.projectId;
 commands.push([command,projectId]);
 if(command==='load_project')return detail(projectId);
 if(command==='delete_project')throw 'Delete acknowledgement was lost.';
 if(command==='project_exists'){
  checkStarted();
  return existence;
 }
 if(command==='cancel_request_jobs')return 0;
 if(command==='finish_app_close'){finished++;return;}
 throw Error('Unexpected command '+command);
});
state.requestDeleteProjects(['a']);
const deleting=state.confirmDeleteProjects();
await checking;
assert.equal(get(state.projectState).selectedProjectId,'b');
assert.deepEqual(get(state.projectState).openProjectIds,['b']);
finishCheck(false);
await deleting;
assert.deepEqual(commands,[['load_project','b'],['delete_project','a'],['project_exists','a']]);
assert.deepEqual(get(state.projectState).openProjectIds,['b']);
assert.deepEqual(get(state.projectState).projects.map(project=>project.meta.id),['b']);
assert.equal(get(state.projectState).projectDetail.project.meta.id,'b');
await state.close.request();
assert.equal(finished,1,'confirmed deletion does not leave a failed save');
`));

test('Close all retires the active tab first, drains temporary cleanup and never loads adjacent cases', () => runAppTest(String.raw`
await state.handleSelectProject('a');await state.handleSelectProject('b');
await state.projectController.adoptTemporaryProject(summary('temporary'));
const counts=[];
const stop=state.projectState.subscribe(({openProjectIds})=>{
 if(counts.at(-1)!==openProjectIds.length)counts.push(openProjectIds.length);
});
holdDeletes=true;
const operation=state.handleCloseTabs(null);
for(let i=0;i<4;i++)await nextTurn();
stop();
assert.deepEqual(counts,[3,1,0],'saved tabs leave together before the temporary tab');
assert.equal(get(state.projectState).selectedProjectId,null);
assert.equal(app.$capture_state().tabCloseBusy,true);
await state.handleSelectProject('a');
assert.deepEqual(loaded,['a','b'],'navigation is held while a bulk close is running');
const closing=state.close.request();
await nextTurn();assert.equal(finished,0);
assert.equal(deleteJobs.length,1);deleteJobs[0].resolve();
await operation;await closing;
assert.deepEqual(get(state.projectState).openProjectIds,[]);
assert.equal(get(state.projectState).projectDetail,null);
assert.deepEqual(deleted,['temporary']);assert.deepEqual(loaded,['a','b']);
assert.equal(finished,1,'normal app close waits for the accepted batch');
assert.equal(app.$capture_state().tabCloseBusy,false);
`));

test('Close all stops on failed temporary cleanup and leaves the failed tab active and saved cases reopenable', () => runSvelteTest(String.raw`
for(const active of [true,false]){
 ${appFixture}
 await state.handleSelectProject('a');
 await state.projectController.adoptTemporaryProject(summary('temporary'));
 await state.handleSelectProject('b');
 await state.handleSelectProject(active?'temporary':'a');
 failDelete=true;
 await state.handleCloseTabs(null);
 assert.deepEqual(get(state.projectState).openProjectIds,active?['a','temporary','b']:['temporary','b']);
 assert.equal(get(state.projectState).selectedProjectId,'temporary');
 assert.deepEqual(temporaryIds(get(state.projectState)),['temporary']);
 assert.deepEqual(get(state.projectState).projects.filter(item=>item.meta.id!=='temporary').map(item=>item.meta.id),['a','b']);
 assert.deepEqual(deleted,['temporary']);
 assert.equal(app.$capture_state().tabCloseBusy,false);
 app.$destroy();clearMocks();
}
`));

test('Close all cancels a pending extraction and never reopens its late result', () => runAppTest(String.raw`
await state.handleSelectProject('a');
const operation=extract();await nextTurn();
await state.handleCloseTabs(null);
assert.deepEqual(get(state.projectState).openProjectIds,[]);
extractionJobs[0].resolve(summary('cancelled-result'));await operation;
assert.deepEqual(get(state.projectState).openProjectIds,[]);
assert.deepEqual(deleted,['cancelled-result']);
`));

test('Close others preserves a kept source extraction completing during temporary-tab cleanup', () => runAppTest(String.raw`
await state.handleSelectProject('a');
await state.projectController.adoptTemporaryProject(summary('old-result'));
const scan=extract();await nextTurn();
holdDeletes=true;
const batch=state.handleCloseTabs('a');
for(let i=0;i<4;i++)await nextTurn();
assert.equal(app.$capture_state().tabCloseBusy,true);
extractionJobs[0].resolve(summary('new-result'));await scan;
assert.deepEqual(get(state.projectState).openProjectIds,['a','new-result']);
assert.equal(get(state.projectState).selectedProjectId,'a');
deleteJobs[0].resolve();await batch;
assert.deepEqual(temporaryIds(get(state.projectState)),['new-result']);
assert.deepEqual(deleted,['old-result']);assert.deepEqual(loaded,['a']);
`));

test('Close right selects the context tab only when closing the active tab', () => runSvelteTest(String.raw`
for(const activeRight of [false,true]){
 ${appFixture}
 await state.handleSelectProject('a');await state.handleSelectProject('b');
 await state.projectController.adoptTemporaryProject(summary('right'));
 await state.handleSelectProject(activeRight?'right':'a');
 const loads=[...loaded];
 await state.handleCloseTabs('b',true);
 assert.deepEqual(get(state.projectState).openProjectIds,['a','b']);
 assert.equal(get(state.projectState).selectedProjectId,activeRight?'b':'a');
 assert.deepEqual(loaded,activeRight?['a','b','right','b']:loads);
 assert.deepEqual(deleted,['right']);
 await state.handleCloseTabs('b',true);
 assert.deepEqual(get(state.projectState).openProjectIds,['a','b']);
 app.$destroy();clearMocks();
}
`));
