import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';
import { appFixture, runAppTest } from '../../../tests/ui/appFixture.ts';

test('a single tab close retires a timeline before the view save completes', () => runAppTest(String.raw`
await state.handleSelectProject('a');
let release;
const save=new Promise(resolve=>{release=resolve;});
app.$inject_state({activeView:{unsavedDraftMessage:()=>null,canAutoNavigate:()=>true,captureViewport(){},
 ownsView:()=>true,saveBeforeTabClose:()=>save,markTabViewSaved:()=>{}}});
const opening=state.openLogResults({projectId:'a',logs:[{projectId:'a'}]});
await nextTurn();
const closing=state.handleCloseTab('a');
logJobs.shift()(summary('late'));
await opening;
assert.deepEqual(deleted,['late']);
release();await closing;
assert.deepEqual(get(state.projectState).openProjectIds,[]);
`));

test('closing the launching tab keeps matches from another log in the background', () => runAppTest(String.raw`
await state.handleSelectProject(['a','b']);
const opening=state.openLogResults({projectId:'a',logs:[{projectId:'b'}]});
await nextTurn();
await state.handleCloseTab('a');
logJobs.shift()(summary('matches'));
await opening;
assert.deepEqual(cancelledRequests,[]);
assert.deepEqual(get(state.projectState).openProjectIds,['b','matches']);
assert.equal(get(state.projectState).selectedProjectId,'b');
`));

test('retiring another input discards a late timeline without cancelling unrelated work', () => runAppTest(String.raw`
await state.handleSelectProject('b');
await state.handleSelectProject('a');
const opening=state.openLogResults({projectId:'a',logs:[{projectId:'a'},{projectId:'b'}]});
await nextTurn();
const request=get(state.pendingAnalysisTab).requestId;
state.cancelAnalysisTab(['unrelated']);
assert.equal(get(state.pendingAnalysisTab).requestId,request);
state.requestDeleteProjects(['b']);
const deleting=state.confirmDeleteProjects();
await nextTurn();
logJobs.shift()(summary('late'));
await Promise.all([opening,deleting]);
assert.ok(cancelledRequests.includes(request));
assert.deepEqual(deleted.sort(),['b','late']);
assert.deepEqual(get(state.projectState).openProjectIds,['a']);
assert.equal(get(state.pendingAnalysisTab),null);
`));

test('a source lost during a Recent refresh explains missing results before and after submission', () => runAppTest(String.raw`
const {toast,clearToasts}=await import('./src/lib/utils/toast.ts');
await state.handleSelectProject(['a','b']);
const open=()=>state.openLogResults({projectId:'a',logs:[{projectId:'a'},{projectId:'b'}]});
const pending=open();
await nextTurn();
listedProjects=['a'];
await state.refreshRecent();
logJobs.shift()(summary('late'));
await pending;
assert.deepEqual(deleted,['late']);
assert.deepEqual(get(state.projectState).openProjectIds,['a']);
const warning={tone:'error',message:'A source log is no longer open.'};
assert.deepEqual(get(toast),warning);
clearToasts();
await open();
assert.equal(logJobs.length,0);
assert.deepEqual(get(toast),warning);
`));

test('cancelled log results are discarded and a failed close keeps published results available', () => runAppTest(String.raw`
const {toast}=await import('./src/lib/utils/toast.ts');
await state.handleSelectProject('a');
const request={projectId:'a',logs:[{projectId:'a',name:'a.csv',time:'timestamp'}]};
const open=()=>state.openLogResults(request);
const cancelled=open();
await nextTurn();
state.cancelAnalysisTab();
logJobs.shift()(summary('discarded'));
await cancelled;
assert.deepEqual(deleted,['discarded']);
assert.equal(get(toast),null,'explicit cancellation stays silent');
assert.deepEqual(get(state.projectState).openProjectIds,['a']);
const published=open();
await nextTurn();
logJobs.shift()(summary('temporary'));
await published;
assert.equal(get(state.projectState).selectedProjectId,'temporary');
failDelete=true;
await state.handleCloseTab('temporary');
assert.equal(get(state.projectState).selectedProjectId,'temporary');
assert.ok(temporaryIds(get(state.projectState)).includes('temporary'));
await state.close.request();
assert.equal(finished,0);
assert.equal(get(state.closeState).phase,'failed');
assert.match(get(state.closeState).message,/save or export failed/);
failDelete=false;
await state.close.retry();
assert.equal(finished,1);
`));

test('successive extractions keep the source workspace active and only load result rows when selected', () => runAppTest(String.raw`
await state.handleSelectProject('a');
const sourceDetail=get(state.projectState).projectDetail;
for(let index=0;index<2;index++){
 const operation=extract();
 await nextTurn();
 assert.equal(extractionJobs.length,index+1);
 assert.equal(extractionJobs[index].request.projectId,'a');
 extractionJobs[index].resolve(summary('result-'+index));
 await operation;
 assert.equal(get(state.projectState).selectedProjectId,'a');
 assert.equal(get(state.projectState).projectDetail,sourceDetail,'the mounted source controls remain intact');
 assert.equal(get(state.extractState).pending,null);
}
assert.deepEqual(get(state.projectState).openProjectIds,['a','result-0','result-1']);
assert.deepEqual(temporaryIds(get(state.projectState)),['result-0','result-1']);
assert.deepEqual(loaded,['a'],'background result tabs hold only metadata');
await state.handleSelectProject('result-0');
assert.equal(get(state.projectState).selectedProjectId,'result-0');
assert.deepEqual(loaded,['a','result-0']);
await state.handleSelectProject('a');
assert.equal(get(state.projectState).projectDetail.project.meta.id,'a');
`));

test('group results activate from the source, respect later tab changes and clean up late publication after close', () => runAppTest(String.raw`
await state.handleSelectProject('a');
const active=groups();
await nextTurn();
assert.equal(groupJobs[0].request.timeColumn,'time');
assert.equal(groupJobs[0].request.groupSortBy,'count');
groupJobs[0].resolve(summary('group-results'));
await active;
assert.equal(get(state.projectState).selectedProjectId,'group-results');
assert.deepEqual(temporaryIds(get(state.projectState)),['group-results']);
await state.handleSelectProject('a');
const background=groups();
await nextTurn();
await state.handleSelectProject('b');
groupJobs[1].resolve(summary('background-groups'));
await background;
assert.equal(get(state.projectState).selectedProjectId,'b');
assert.ok(temporaryIds(get(state.projectState)).includes('background-groups'));
assert.ok(!loaded.includes('background-groups'));
await state.handleSelectProject('a');
const pending=groups();
await nextTurn();
await state.handleCloseTab('a');
assert.ok(cancelledRequests.includes(groupJobs[2].requestId));
groupJobs[2].resolve(summary('retired-groups'));
await pending;
assert.ok(deleted.includes('retired-groups'));
assert.ok(!get(state.projectState).openProjectIds.includes('retired-groups'));
`));

test('late results stay in the background after new input or a round trip to another tab', () => runAppTest(String.raw`
await state.handleSelectProject('a');
for (const action of ['switch', 'edit']) {
  const result=groups();
  await nextTurn();
  if(action==='switch') {
    await state.handleSelectProject('b');
    await state.handleSelectProject('a');
  } else {
    state.claimWorkspace();
  }
  groupJobs.at(-1).resolve(summary(action));
  await result;
  assert.equal(get(state.projectState).selectedProjectId,'a');
  assert.ok(temporaryIds(get(state.projectState)).includes(action));
  assert.ok(!loaded.includes(action));
}
`));

test('nearby results open a temporary tab with the selected source timestamp', () => runAppTest(String.raw`
await state.handleSelectProject('a');
const request={projectId:'a',rowIndex:3,columnId:'c2',minutes:30};
const operation=state.startNearbyResults(request);
await nextTurn();
assert.deepEqual(nearbyJobs[0].request,request);
assert.ok(nearbyJobs[0].requestId);
nearbyJobs[0].resolve(summary('nearby-results'));
await operation;
assert.deepEqual(get(state.projectState).openProjectIds,['a','nearby-results']);
assert.deepEqual(temporaryIds(get(state.projectState)),['nearby-results']);
assert.equal(get(state.projectState).selectedProjectId,'nearby-results');
await state.handleSelectProject('a');
assert.equal(get(state.projectState).projectDetail.project.meta.id,'a');
`));

test('published Group and Nearby tabs retire generation cancellation before reading their detail', () => runAppTest(String.raw`
const nearby=()=>state.startNearbyResults({projectId:'a',rowIndex:0,columnId:'c1',minutes:5});
for(const [kind,start,jobs] of [['group',groups,groupJobs],['nearby',nearby,nearbyJobs]]){
 await state.handleSelectProject('a');
 const result=kind+'-results';
 const read=holdRead(result);
 const operation=start();
 await nextTurn();
 const generation=jobs.at(-1);
 assert.equal(get(state.pendingAnalysisTab)?.requestId,generation.requestId);
 assert.equal(get(state.pendingAnalysisTab).label,kind==='group'?'group results':'nearby events');
 generation.resolve(summary(result));
 await read.started;
 const opening=get(state.projectState);
 assert.equal(opening.selectedProjectId,result);
 assert.equal(opening.isLoadingDetail,true);
 assert.ok(temporaryIds(opening).includes(result));
 assert.equal(get(state.pendingAnalysisTab),null);
 state.cancelAnalysisTab();
 assert.deepEqual(cancelledRequests,[],'the old generation ID must not receive a cancellation');

 read.resolve(detail(result));await operation;
 assert.equal(get(state.projectState).projectDetail.project.meta.id,result);
}
`));

test('a temporary result can retry its first read without making close report a save failure', () => runAppTest(String.raw`
await state.handleSelectProject('a');
const operation=groups();
await nextTurn();
failReads.add('group-results');
groupJobs[0].resolve(summary('group-results'));
await operation;
assert.deepEqual(get(state.projectState).openProjectIds,['a','group-results']);
assert.deepEqual(temporaryIds(get(state.projectState)),['group-results']);
assert.equal(get(state.projectState).selectedProjectId,'group-results');
assert.match(get(state.projectState).detailError,/file missing/);
await state.handleSelectProject('group-results');
assert.equal(get(state.projectState).projectDetail.project.meta.id,'group-results');
await state.close.request();
assert.equal(finished,1);
assert.deepEqual(deleted,[]);
`));

test('automatic group and import activation leave a header-owned report chooser on its source', () => runAppTest(String.raw`
await state.handleSelectProject('a');
app.$inject_state({header:{canAutoNavigate:()=>false}});
const grouped=groups();
await nextTurn();
groupJobs[0].resolve(summary('group-results'));await grouped;
assert.equal(get(state.projectState).selectedProjectId,'a');
assert.deepEqual(get(state.projectState).openProjectIds,['a','group-results']);
assert.deepEqual(loaded,['a']);

mockIPC(command=>{
 if(command==='create_project') return summary('imported');
 if(command==='list_projects') return {projects:[summary('a'),summary('b'),summary('imported')],warnings:[]};
 throw new Error('Unexpected IPC '+command);
});
state.projectController.setPendingFiles(['imported.csv']);
await state.createProject();
assert.equal(get(state.projectState).selectedProjectId,'a');
assert.deepEqual(get(state.projectState).openProjectIds,['a','group-results','imported']);
assert.deepEqual(loaded,['a']);
`));

test('Import and open takes priority over earlier group and extraction results, even when Recent refreshes', () => runSvelteTest(String.raw`
for(const kind of ['group','extraction']){
 ${appFixture}
 await state.handleSelectProject('a');
 const grouped=kind==='group';
 const operation=grouped?groups():extract();
 await nextTurn();
 const jobs=grouped?groupJobs:extractionJobs;
 assert.equal(jobs.length,1);
 if(!grouped)await state.handleCloseTab('a');
 const source=grouped?'a':null;
 assert.equal(get(state.projectState).selectedProjectId,source);

 const started=Promise.withResolvers(),imported=Promise.withResolvers();
 mockIPC((command,args)=>{
  if(command==='create_project') { started.resolve();return imported.promise; }
  if(command==='load_project') {
   const id=args.request.projectId;
   loaded.push(id);
   return detail(id);
  }
  if(command==='list_projects') return {projects:listedProjects.map(summary),warnings:[]};
  throw new Error('Unexpected IPC '+command);
 });
 app.$inject_state({sidebarOpen:true});
 await tick();
 state.projectController.setPendingFiles(['imported.csv']);
 const importing=state.createProject();
 await started.promise;
 const result=kind+'-results';
 jobs[0].resolve(summary(result));
 await operation;
 assert.equal(get(state.projectState).selectedProjectId,source);
 assert.deepEqual(temporaryIds(get(state.projectState)),[result]);
 await state.refreshRecent();
 assert.equal(get(state.projectState).selectedProjectId,source);
 assert.deepEqual(loaded,['a']);
 listedProjects.push('imported');
 imported.resolve(summary('imported'));
 await importing;
 assert.equal(get(state.projectState).selectedProjectId,'imported');
 assert.deepEqual(get(state.projectState).openProjectIds,grouped?['a',result,'imported']:[result,'imported']);
 assert.deepEqual(loaded,['a','imported']);
 assert.equal(app.$capture_state().sidebarOpen,false);
 app.$destroy();clearMocks();
}
`));

test('an earlier Nearby result does not cancel a reload of its source', () => runAppTest(String.raw`
await state.handleSelectProject('a');
const nearby=state.startNearbyResults({projectId:'a',rowIndex:0,columnId:'c1',minutes:5});
await nextTurn();
assert.equal(nearbyJobs.length,1);

const read=holdRead('a');
const reloading=state.handleRefreshRequest();
assert.equal(get(state.projectState).isLoadingDetail,true);
await read.started;
nearbyJobs[0].resolve(summary('nearby-results'));
await nearby;

assert.deepEqual(cancelledRequests,[]);
assert.equal(get(state.projectState).selectedProjectId,'a');
assert.deepEqual(temporaryIds(get(state.projectState)),['nearby-results']);
read.resolve({...detail('a'),loadedBy:'explicit reload'});
await reloading;
assert.equal(get(state.projectState).projectDetail.loadedBy,'explicit reload');
assert.deepEqual(loaded,['a','a']);
`));

test('Keep open after a failed native close preserves every temporary tab and the active result', () => runAppTest(String.raw`
await state.handleSelectProject('a');
await state.projectController.adoptTemporaryProject(summary('active'));
await state.handleSelectProject('active');
await state.projectController.adoptTemporaryProject(summary('other'));
const before=get(state.projectState);
mockIPC((command,args)=>{
 if(command==='delete_project'){deleted.push(args.request.projectId);return;}
 if(command==='finish_app_close') throw new Error('Storage drain failed.');
 if(command==='cancel_app_close') return;
 throw new Error(command);
});
await state.close.request();
assert.equal(get(state.closeState).phase,'failed');
await state.close.keepOpen();
assert.equal(get(state.closeState).phase,'idle');
assert.deepEqual(deleted,[]);
assert.deepEqual(get(state.projectState).openProjectIds,before.openProjectIds);
assert.equal(get(state.projectState).projectDetail.project.meta.id,'active');
`));

test('failed deletion of an unpublished result is reported once before native cleanup', () => runAppTest(String.raw`
await state.handleSelectProject('a');
const operation=groups();
await nextTurn();
state.cancelAnalysisTab();
failDelete=true;
groupJobs[0].resolve(summary('cancelled-result'));
await operation;
assert.deepEqual(cancelledRequests,[groupJobs[0].requestId]);
assert.deepEqual(deleted,['cancelled-result']);
assert.deepEqual(get(state.projectState).openProjectIds,['a']);
await state.close.request();
assert.equal(finished,0);
assert.equal(get(state.closeState).phase,'failed');
assert.match(get(state.closeState).message,/save or export failed/);
failDelete=false;
await state.close.retry();
assert.equal(finished,1);
assert.deepEqual(deleted,['cancelled-result']);
assert.deepEqual(get(state.projectState).openProjectIds,['a']);
`));

test('an extraction completing after navigation adds a background tab without replacing the selected project', () => runAppTest(String.raw`
await state.handleSelectProject('a');
const operation=extract();
await nextTurn();
await state.handleSelectProject('b');
const selectedDetail=get(state.projectState).projectDetail;
extractionJobs[0].resolve(summary('late-result'));
await operation;
assert.equal(get(state.projectState).selectedProjectId,'b');
assert.equal(get(state.projectState).projectDetail,selectedDetail);
assert.deepEqual(get(state.projectState).openProjectIds,['a','b','late-result']);
assert.deepEqual(loaded,['a','b']);
`));

test('an extraction finishing after its source closes opens its result and a failed read still permits close', () => runSvelteTest(String.raw`
for(const failRead of [false,true]){
 ${appFixture}
 await state.handleSelectProject('a');
 const operation=extract();
 await nextTurn();
 await state.handleCloseTab('a');
 assert.deepEqual(get(state.projectState).openProjectIds,[]);
 assert.equal(get(state.projectState).selectedProjectId,null);
 if(failRead)failReads.add('late-result');
 extractionJobs[0].resolve(summary('late-result'));
 await operation;
 assert.deepEqual(get(state.projectState).openProjectIds,['late-result']);
 assert.deepEqual(temporaryIds(get(state.projectState)),['late-result']);
 assert.equal(get(state.projectState).selectedProjectId,'late-result');
 assert.deepEqual(loaded,['a','late-result']);
 if(failRead){
  assert.match(get(state.projectState).detailError,/file missing/);
  await state.close.request();
  assert.equal(finished,1);
  assert.deepEqual(deleted,[]);
 }else assert.equal(get(state.projectState).projectDetail.project.meta.id,'late-result');
 app.$destroy();clearMocks();
}
`));

test('opening the unified timeline for an inactive tab activates that tab first', () => runAppTest(String.raw`
await state.handleSelectProject('b');
await state.handleSelectProject('a');
const events=[];
let available=true;
app.$inject_state({activeView:{
 unsavedDraftMessage:()=>null,canAutoNavigate:()=>true,canOpenTimeline:()=>available,captureViewport(){},
 openTimeline(){events.push(get(state.projectState).selectedProjectId);return true;},
}});
assert.equal(state.canOpenTimelineFor('b'),true);
await state.handleOpenTimeline('b');
assert.equal(get(state.projectState).selectedProjectId,'b');
assert.deepEqual(events,['b'],'the timeline opens on the clicked tab after activating it');
assert.deepEqual(loaded,['b','a','b']);

available=false;
assert.equal(state.canOpenTimelineFor('b'),false);
await state.handleOpenTimeline('b');
assert.equal(get(state.projectState).selectedProjectId,'b','a blocked active timeline does not leave the tab');
assert.deepEqual(events,['b']);
available=true;
app.$inject_state({activeView:{unsavedDraftMessage:()=> 'Save your note.',canAutoNavigate:()=>false,
 canOpenTimeline:()=>false,captureViewport(){},openTimeline(){events.push('blocked');return true;}}});
assert.equal(state.canOpenTimelineFor('b'),false);
assert.equal(state.canOpenTimelineFor('a'),false);
await state.handleOpenTimeline('a');
assert.equal(get(state.projectState).selectedProjectId,'b');
assert.deepEqual(events,['b']);
`));

test('delayed timeline and source links yield to newer workspace input and dialogs', () => runAppTest(String.raw`
await state.handleSelectProject(['a','b']);
const events=[];
app.$inject_state({activeView:{
 unsavedDraftMessage:()=>null,canAutoNavigate:()=>true,canOpenTimeline:()=>true,captureViewport(){},
 openTimeline:()=>events.push('timeline'),jumpFromLog:()=>events.push('row'),
}});
for (const id of ['b','a']) {
 const read=holdRead(id);
 const opening=id==='b'?state.handleOpenTimeline(id):state.jumpToSource({projectId:id,rowIndex:1});
 await read.started;
 if(id==='b'){
  app.$inject_state({sidebarOpen:true});await tick();
  state.requestDeleteProjects(['a']);await tick();
  assert.equal(app.$capture_state().workspaceBlocked,true);
 }else state.claimWorkspace();
 read.resolve(detail(id));await opening;
 assert.equal(get(state.projectState).selectedProjectId,id);
 assert.deepEqual(events,[]);
 app.$inject_state({sidebarOpen:false,deleteCandidates:null});await tick();
}
`));
