import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

const appFixture = String.raw`
globalThis.window={};
globalThis.HTMLElement=class {};
globalThis.HTMLOptionElement=class extends HTMLElement {};
document.querySelector=()=>null;
const {get}=await import('svelte/store');
const {mockIPC,clearMocks}=await import('@tauri-apps/api/mocks');
const {reopenSaveAdmission}=await import('./src/lib/workspace/saveDrain.ts');
const temporaryIds=state=>state.projects.filter(p=>p.temporary).map(p=>p.meta.id).sort();
const summary=id=>({meta:{id,name:id,source_file_name:id+'.csv',created_at:'2026-11-19',
  total_records:1,flagged_records:0}});
const detail=id=>({project:summary(id),columns:['c1'],column_max_chars:{},
  column_kinds:{},iocs:[],});
const failReads=new Set(),heldReads=new Map();
const loaded=[],deleted=[],extractionJobs=[],groupJobs=[],nearbyJobs=[],logJobs=[],deleteJobs=[],cancelledRequests=[];
let failDelete=false,holdDeletes=false,finished=0;
let listedProjects=['a','b'];
mockIPC((command,args)=>{
  if(command==='list_projects') return {projects:listedProjects.map(summary),warnings:[]};
  if(command==='load_project') {
    const id=args.request.projectId;
    loaded.push(id);
    if(failReads.delete(id)) throw new Error('Project data file missing.');
    if(heldReads.has(id)) return heldReads.get(id)();
    return detail(id);
  }
  if(command==='delete_project') {
    deleted.push(args.request.projectId);
    if(failDelete) throw {deleteError:'Delete failed.'};
    if(holdDeletes) return new Promise(resolve=>deleteJobs.push({id:args.request.projectId,resolve}));
    return;
  }
  if(command==='finish_app_close') { finished++;return; }
  if(command==='cancel_app_close') return;
  if(command==='cancel_request_jobs') { cancelledRequests.push(args.requestId);return 0; }
  if(command==='extract_values') return new Promise(resolve=>extractionJobs.push({request:args.payload,resolve}));
  if(command==='open_group_csv') return new Promise(resolve=>groupJobs.push({request:args.payload,requestId:args.requestId,resolve}));
  if(command==='open_nearby_csv') return new Promise(resolve=>nearbyJobs.push({request:args.payload,requestId:args.requestId,resolve}));
  if(command==='open_logs_csv') return new Promise(resolve=>logJobs.push(resolve));
  throw new Error('Unexpected IPC '+command);
});
globalThis.__annotations=(await import('./src/lib/annotations/annotationVersions.ts')).annotationVersions;
const App=await compileHeadless('../../App');
const app=await mountHeadless(App, {}, {onMount:false});
app.$inject_state({closeReady:true});
reopenSaveAdmission();
await tick();
const state=app.$capture_state();
await state.projectController.loadProjects();
const extract=()=>state.startExtraction({sourceName:'a.csv',request:{projectId:'a',columns:['c1'],scope:'filtered',
  search:'host:ws01',format:{id:'ipv4',name:'IPv4',pattern:'[0-9.]+'}}});
const groups=()=>state.startGroupResults({projectId:'a',groupColumns:['c1'],timeColumn:'time',groupSortBy:'count',groupSortDirection:'desc'});
const tabSession=(id,view,writable=true)=>({projectId:id,view,rowSelection:{ids:new Set()},selectionSignature:'scope',
 history:{entries:[],index:0},scrollLeft:0,writable});
`;

test('the projects folder is available with no readable projects and reports launch failures', () => runSvelteTest(appFixture + String.raw`
const {toast,clearToasts}=await import('./src/lib/utils/toast.ts');
const calls=[];
mockIPC((command,args)=>{
  if(command==='list_projects') return {projects:[],warnings:[{project_id:'old',message:'Incompatible project.'}]};
  calls.push([command,args]);
  throw new Error('File manager unavailable.');
});
await state.projectController.loadProjects(true);
await state.openProjectsFolder();
assert.deepEqual(calls,[['open_projects_folder',{}]]);
assert.equal(get(toast).message,'File manager unavailable.');
clearToasts();
app.$destroy();clearMocks();
`));

test('the most recent file selection owns the draft regardless of response order', () => runSvelteTest(appFixture + String.raw`
const {toast}=await import('./src/lib/utils/toast.ts');
const choices=[],decisions=[],forgotten=[];
mockIPC((command,args)=>{
 if(command==='resolve_file_drop') { decisions.push(args);return args.accept; }
 if(command==='forget_import_file'){forgotten.push(args);return;}
 assert.equal(command,'choose_import_files');assert.equal(args.kind,'data');
 return new Promise((resolve,reject)=>choices.push({resolve,reject}));
});
const drop=path=>state.fileDrop.handle({type:'drop',batch:path,paths:[path],ignored:0});
const setDelimiter=path=>state.projectController.setPendingDelimiter(path,';');
const assertDraft=(path,delimiters)=>{
 const draft=get(state.projectState);
 assert.deepEqual(draft.pendingFilePaths,[path]);
 assert.deepEqual([...draft.pendingDelimiters],delimiters);
};

const selected=state.pickCsv();
await drop('/input/newer.csv');
setDelimiter('/input/newer.csv');
choices.shift().resolve(['/input/older.csv']);
await selected;
assertDraft('/input/newer.csv',[['/input/newer.csv',';']]);

const failed=state.pickCsv();
await drop('/input/another.csv');
setDelimiter('/input/another.csv');
choices.shift().reject(Error('Obsolete picker failure'));
await failed;
assertDraft('/input/another.csv',[['/input/another.csv',';']]);
assert.equal(get(toast),null);

const cancelled=state.pickCsv();
choices.shift().resolve(null);
await cancelled;
assertDraft('/input/another.csv',[['/input/another.csv',';']]);

const stale=state.pickCsv();
const current=state.pickCsv();
choices.pop().resolve(['/input/chosen.csv']);
await current;
choices.shift().resolve(['/input/chosen.csv']);
await stale;
assertDraft('/input/chosen.csv',[]);
assert.deepEqual(decisions,[
 {batch:'/input/newer.csv',accept:true,retain:undefined},
 {batch:'/input/another.csv',accept:true,retain:'/input/newer.csv'},
 {batch:'/input/newer.csv',accept:false,retain:undefined},
 {batch:'/input/another.csv',accept:false,retain:undefined}
]);
assert.deepEqual(forgotten,[
 {kind:'data',path:'/input/older.csv'},
 {kind:'data',path:'/input/newer.csv'},
 {kind:'data',path:'/input/another.csv'}
]);

const earlierDrop=drop('/input/dropped.csv');
const laterPicker=state.pickCsv();
await earlierDrop;
choices.shift().resolve(['/input/latest.csv']);
await laterPicker;
assertDraft('/input/latest.csv',[]);
app.$destroy();clearMocks();
`));

test('drop approval locks the old import and preserves its draft when a dialog opens', () => runSvelteTest(appFixture + String.raw`
let approve;
const imports=[],decisions=[];
mockIPC((command,args)=>{
 if(command==='resolve_file_drop') {
   decisions.push(args);
   if(args.batch==='next' && args.accept) return new Promise(resolve=>approve=resolve);
   return args.accept;
 }
 if(command==='create_project') { imports.push(args.payload.path); throw Error('Read failed'); }
 if(command==='list_projects') return {projects:[],warnings:[]};
 throw Error(command);
});
const drop=batch=>state.fileDrop.handle({type:'drop',batch,paths:[batch+'.csv'],ignored:0});
await drop('draft');
const pending=drop('next');
await state.createProject();
assert.deepEqual(imports,[]);
document.querySelector=()=>({});
approve(true);
await pending;
assert.deepEqual(get(state.projectState).pendingFilePaths,['draft.csv']);
assert.deepEqual(decisions.at(-1),{batch:'next',accept:false,retain:'draft'});
document.querySelector=()=>null;
await state.createProject();
assert.deepEqual(imports,['draft.csv']);
app.$destroy();clearMocks();
`));

test('late drop approval stages the files without reopening a dismissed drawer', () => runSvelteTest(appFixture + String.raw`
const approval=Promise.withResolvers();
mockIPC(command=>{assert.equal(command,'resolve_file_drop');return approval.promise;});
const dropping=state.fileDrop.handle({type:'drop',batch:'delayed',paths:['log.csv'],ignored:0});
state.closeSidebar();
approval.resolve(true);await dropping;
assert.equal(app.$capture_state().sidebarOpen,false);
assert.deepEqual(get(state.projectState).pendingFilePaths,['log.csv']);
app.$destroy();clearMocks();
`));

test('a delayed Recent selection cannot hide a later drop or file picker', () => runSvelteTest(appFixture + String.raw`
let resolveRead;
mockIPC((command,args)=>{
 if(command==='load_project') return new Promise(resolve=>{resolveRead=resolve;});
 if(command==='choose_import_files') return ['/input/new.csv'];
 if(command==='forget_import_file') return;
 if(command==='resolve_file_drop') return true;
 throw Error(command);
});
for(const id of ['a','b']){
 const selecting=state.handleSelectProject(id);
 await new Promise(resolve=>setImmediate(resolve));
 const before=app.$capture_state().importSelectionRevision;
 if(id==='a') await state.fileDrop.handle({type:'drop',batch:'first',paths:['/input/new.csv'],ignored:0});
 else await state.pickCsv();
 resolveRead(detail(id));await selecting;
 assert.ok(app.$capture_state().importSelectionRevision>before);
 assert.deepEqual(get(state.projectState).pendingFilePaths,['/input/new.csv']);
 assert.equal(app.$capture_state().sidebarOpen,true);
}
app.$destroy();clearMocks();
`));

test('a slow Recent selection keeps the drawer open after a newer import interaction', () => runSvelteTest(appFixture + String.raw`
const read=Promise.withResolvers();
heldReads.set('a',()=>read.promise);
state.selectImportFiles(['one.csv','two.csv']);
const selecting=state.handleSelectProject(['a']);
await tick();
state.handleWindowKeydown({key:'Enter'});
read.resolve(detail('a'));await selecting;
assert.equal(get(state.projectState).projectDetail.project.meta.id,'a');
assert.equal(app.$capture_state().sidebarOpen,true,'the newer action keeps the drawer open');
await state.handleSelectProject(['a']);
assert.equal(app.$capture_state().sidebarOpen,false,'a fresh selection still dismisses the drawer');
app.$destroy();clearMocks();
`));

test('a completed import leaves Recent open while a newer case selection loads', () => runSvelteTest(appFixture + String.raw`
let finishImport,finishRead;
mockIPC((command,args)=>{
 if(command==='create_project') return new Promise(resolve=>{finishImport=resolve;});
 if(command==='load_project') return new Promise(resolve=>{finishRead=resolve;});
 if(command==='list_projects') return {projects:[summary('b'),summary('imported')],warnings:[]};
 throw Error(command);
});
state.selectImportFiles(['/input/new.csv']);
const importing=state.createProject();
const selecting=state.handleSelectProject('b');
await new Promise(resolve=>setImmediate(resolve));
finishImport(summary('imported'));await importing;
assert.equal(app.$capture_state().sidebarOpen,true);
assert.equal(get(state.projectState).isLoadingDetail,true);
const reselecting=state.handleSelectProject('b');
await tick();
assert.equal(app.$capture_state().sidebarOpen,true,'the repeated selection waits for the same read');
finishRead(detail('b'));await Promise.all([selecting,reselecting]);
assert.equal(app.$capture_state().sidebarOpen,false);
assert.equal(get(state.projectState).selectedProjectId,'b');
app.$destroy();clearMocks();
`));

test('a later Recent interaction keeps both the drawer and the active tab through import completion', () => runSvelteTest(appFixture + String.raw`
const last=Promise.withResolvers(),second=Promise.withResolvers(),confirm=Promise.withResolvers(),prompted=Promise.withResolvers();
const project=id=>({meta:{...summary(id).meta,source_sha256:id==='a'||id==='b'?'same':id}});
mockIPC((command,args)=>{
 if(command==='create_project') return args.payload.path==='new.csv'?last.promise:second.promise;
 if(command==='list_projects') return {projects:listedProjects.map(project),warnings:[]};
 if(command==='load_project') return detail(args.request.projectId);
 if(command==='plugin:dialog|message'){prompted.resolve();return confirm.promise;}
 throw Error(command);
});
await state.projectController.loadProjects(true);
await state.handleSelectProject('a');
app.$inject_state({sidebarOpen:true});await tick();
state.selectImportFiles(['new.csv']);
const importing=state.createProject();
state.claimRecent();
listedProjects.push('new');
last.resolve(project('new'));await importing;
assert.equal(app.$capture_state().sidebarOpen,true);
assert.equal(get(state.projectState).selectedProjectId,'a');
assert.deepEqual(get(state.projectState).openProjectIds,['a','new']);

state.selectImportFiles(['other.csv']);
const batch=state.createProject();
const opening=state.handleSelectProject(['b']);
await prompted.promise;
listedProjects.push('other');
second.resolve(project('other'));await batch;
assert.equal(get(state.projectState).selectedProjectId,'a');
confirm.resolve('Open anyway');await opening;
assert.equal(get(state.projectState).selectedProjectId,'b');
assert.equal(app.$capture_state().sidebarOpen,false);
app.$destroy();clearMocks();
`));

test('a superseded case read cannot dismiss Recent while the newer case is loading', () => runSvelteTest(appFixture + String.raw`
let readA,readB,resolveA,rejectB;
const startedA=new Promise(resolve=>{readA=resolve;});
const startedB=new Promise(resolve=>{readB=resolve;});
const replyA=new Promise(resolve=>{resolveA=resolve;});
const replyB=new Promise((_,reject)=>{rejectB=reject;});
heldReads.set('a',()=>{readA();return replyA;});
heldReads.set('b',()=>{readB();return replyB;});

const first=state.handleSelectProject('a');
await startedA;
const second=state.handleSelectProject('b');
await startedB;
await first;
resolveA(detail('a'));
assert.equal(get(state.projectState).selectedProjectId,'b');
assert.equal(get(state.projectState).isLoadingDetail,true);
assert.equal(app.$capture_state().sidebarOpen,true,'only a ready selection may dismiss Recent');

rejectB(Error('B could not be opened.'));
await second;
assert.equal(get(state.projectState).detailError,'B could not be opened.');
assert.equal(app.$capture_state().sidebarOpen,true,'a failed selection leaves Recent available');
heldReads.delete('b');
await state.handleSelectProject('b');
assert.equal(get(state.projectState).projectDetail.project.meta.id,'b');
assert.equal(app.$capture_state().sidebarOpen,false,'the successful retry dismisses its drawer');
app.$destroy();clearMocks();
`));

test('returning to a source tab cannot resume an abandoned row link', () => runSvelteTest(appFixture + String.raw`
const started=Promise.withResolvers(),read=Promise.withResolvers();
heldReads.set('a',()=>{started.resolve();return read.promise;});
const link=state.jumpToSource({projectId:'a',rowIndex:12});
await started.promise;
await state.handleSelectProject('b');
heldReads.delete('a');
await state.handleSelectProject('a');
const jumps=[];
app.$inject_state({activeView:{jumpFromLog:(id,index)=>jumps.push([id,index])}});
read.resolve(detail('a'));
await link;
assert.deepEqual(jumps,[]);
await state.jumpToSource({projectId:'a',rowIndex:24});
assert.deepEqual(jumps,[['a',24]]);
app.$destroy();clearMocks();
`));

test('selecting a still-loading case again keeps its Recent drawer open', () => runSvelteTest(appFixture + String.raw`
let read,resolveRead;
const started=new Promise(resolve=>{read=resolve;});
const reply=new Promise(resolve=>{resolveRead=resolve;});
heldReads.set('a',()=>{read();return reply;});

const selecting=state.handleSelectProject('a');
await started;
const reselecting=state.handleSelectProject('a');
assert.deepEqual(loaded,['a'],'a repeated selection does not start another read');
assert.equal(get(state.projectState).isLoadingDetail,true);
assert.equal(app.$capture_state().sidebarOpen,true);

state.closeSidebar();
await tick();
app.$inject_state({sidebarOpen:true});
resolveRead(detail('a'));
await Promise.all([selecting,reselecting]);
assert.equal(get(state.projectState).projectDetail.project.meta.id,'a');
assert.equal(app.$capture_state().sidebarOpen,true,'the first selection does not own the reopened drawer');
await state.handleSelectProject('a');
assert.deepEqual(loaded,['a'],'the already-ready case needs no reload');
assert.equal(app.$capture_state().sidebarOpen,false);
app.$destroy();clearMocks();
`));

test('a source link owns its row jump after duplicate confirmation', () => runSvelteTest(appFixture + String.raw`
const prompt=Promise.withResolvers(),jumps=[];
mockIPC((command,args)=>{
 if(command==='list_projects')return {projects:['a','b'].map(id=>({meta:{...summary(id).meta,source_sha256:'same'}})),warnings:[]};
 if(command==='load_project')return detail(args.request.projectId);
 if(command==='plugin:dialog|message')return prompt.promise;
 throw Error(command);
});
await state.projectController.loadProjects(true);
await state.handleSelectProject('a');
app.$inject_state({activeView:{
 unsavedDraftMessage:()=>null,canAutoNavigate:()=>true,snapshotSession:()=>null,
 jumpFromLog:(id,index,current)=>jumps.push([id,index,current()]),
}});
const link=state.jumpToSource({projectId:'b',rowIndex:4});
await tick();
assert.equal(get(state.projectState).selectedProjectId,'a');
prompt.resolve('Open anyway');
await link;
assert.deepEqual(jumps,[['b',4,true]]);
app.$destroy();clearMocks();
`));

test('Recent shows committed flag counts after tab changes without requerying a hidden project list', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');
const counts={a:0,b:0};
let flag='';
let revision=0;
let lists=0, release, entered;
const started=new Promise(resolve=>{entered=resolve;});
const held=new Promise(resolve=>{release=resolve;});
mockIPC(async(command,args)=>{
 if(command==='update_flag'){
  if(args.payload.flag==='critical'){entered();await held;}
  const previousFlag=flag;
  flag=args.payload.flag ?? previousFlag;
  counts.a=flag ? 1 : 0;
  return {flaggedRecords:counts.a,revision:++revision,entry:{flag,tags:[],memo:null,bookmarked:false},
    change:{previousFlag,flag,bookmarked:false,bookmarkChanged:false,tagsChanged:!!args.payload.tags}};
 }
 if(command==='delete_project')return;
 if(command==='list_projects'){
  lists++;
  return {projects:Object.entries(counts).map(([id,count])=>({meta:{...summary(id).meta,flagged_records:count}})),warnings:[]};
 }
 if(command==='load_project') return detail(args.request.projectId);
 if(command==='cancel_request_jobs') return 0;
 throw new Error('Unexpected IPC '+command);
});
const recent=()=>get(state.projectState).projects.find(project=>project.meta.id==='a').meta.flagged_records;
const settle=async()=>{await new Promise(resolve=>setImmediate(resolve));await tick();};
const saving=state.backend.updateFlag({projectId:'a',rowIndex:0,flag:'critical'});
await started;
await state.handleSelectProject('b');
release();await saving;await settle();
assert.equal(lists,0,'saving with Recent closed must not discover all cases');
app.$inject_state({sidebarOpen:true});await settle();
assert.equal(recent(),1,'the edited case has its committed count when Recent opens');
assert.equal(get(state.projectState).selectedProjectId,'b');
assert.equal(lists,1);
app.$inject_state({sidebarOpen:false});await tick();
app.$inject_state({sidebarOpen:true});await settle();
assert.equal(lists,1,'opening Recent again with unchanged annotations reuses summaries');
await state.backend.updateFlag({projectId:'a',rowIndex:0,flag:''});await settle();
assert.equal(recent(),0,'an outstanding edit completing with Recent open must update the count');
await state.backend.updateFlag({projectId:'a',rowIndex:0,tags:['review']});await settle();
state.requestDeleteProjects(['a','b']);
await state.confirmDeleteProjects();await settle();
assert.deepEqual(get(state.projectState).projects,[]);
assert.equal(lists,2,'editing tags and forgetting deleted projects must not rescan Recent');
app.$destroy();clearMocks();
`));

test('Recent keeps a missing tab during an edit and selects a neighbor on the next clean refresh', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');
await state.handleSelectProject('b');
const active=get(state.projectState).projectDetail;
let dirty=false,finish;
app.$inject_state({activeView:{canAutoNavigate:()=>!dirty}});
const listing=new Promise(resolve=>{finish=resolve;});
mockIPC((command,args)=>{
 if(command==='list_projects') return listing;
 if(command==='load_project') {
  const id=args.request.projectId;
  loaded.push(id);
  return detail(id);
 }
 throw new Error('Unexpected IPC '+command);
});
const loading=state.refreshRecent();
dirty=true;
finish({projects:[summary('a')],warnings:[]});
await loading;
assert.deepEqual(get(state.projectState).openProjectIds,['a','b']);
assert.equal(get(state.projectState).selectedProjectId,'b');
assert.equal(get(state.projectState).projectDetail,active);
assert.deepEqual(loaded,['a','b']);
dirty=false;
await state.refreshRecent();
assert.deepEqual(get(state.projectState).openProjectIds,['a']);
assert.equal(get(state.projectState).selectedProjectId,'a');
assert.equal(get(state.projectState).projectDetail.project.meta.id,'a');
assert.deepEqual(loaded,['a','b','a']);
app.$destroy();clearMocks();
`));

test('recovered project reads do not report a failed save on normal close', () => runSvelteTest(appFixture + String.raw`
failReads.add('a');
await state.handleSelectProject('a');
assert.match(get(state.projectState).detailError,/file missing/);
await state.handleSelectProject('a');
assert.equal(get(state.projectState).detailError,'');
failReads.add('a');
await state.handleRefreshRequest();
assert.match(get(state.projectState).detailError,/file missing/);
await state.handleSelectProject('a');
await state.handleSelectProject('b');
failReads.add('a');
await state.handleCloseTab('b');
assert.deepEqual(get(state.projectState).openProjectIds,['a']);
assert.match(get(state.projectState).detailError,/file missing/);
await state.handleSelectProject('a');
await state.close.request();
assert.equal(finished,1,'Recovered read failures must not poison the save drain');
assert.notEqual(get(state.closeState).phase,'failed');
app.$destroy();
clearMocks();
`));

test('explicit reload retries a failed view read and keeps the fallback if project metadata reload fails', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');
const fallback=tabSession('a',{search:'session-only'},false);
app.$inject_state({activeView:{unsavedDraftMessage:()=>null,canAutoNavigate:()=>true,snapshotSession:()=>fallback}});
let fail=true;
mockIPC((command,args)=>{
 if(command==='load_project') {
  assert.equal(get(state.projectState).reloadView,true,'the explicit reload uses the saved view');
  state.retainUnmountedSession(fallback);
  assert.deepEqual(state.sessions.get('a'),fallback,'the retiring view keeps its fallback during reload');
  if(fail) throw Error('Project metadata offline');
  return detail(args.request.projectId);
 }
 if(command==='list_projects') return {projects:[summary('a'),summary('b')],warnings:[]};
 if(command==='cancel_request_jobs') return 0;
 throw Error('Unexpected command '+command);
});
await state.handleRefreshRequest();
assert.deepEqual(state.sessions.get('a'),fallback);
assert.match(get(state.projectState).detailError,/metadata offline/);
fail=false;
await state.handleSelectProject('a');
assert.equal(get(state.projectState).reloadView,true);
assert.deepEqual(state.sessions.get('a'),fallback,'the cached view remains available until the replacement initializes');
assert.equal(get(state.projectState).projectDetail.project.meta.id,'a');
app.$destroy();clearMocks();
`));

test('switching back before a superseded reload uses the retained view', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('b');
await state.handleSelectProject('a');
const fallback=tabSession('a',{search:'session-only'},false);
app.$inject_state({activeView:{unsavedDraftMessage:()=>null,canAutoNavigate:()=>true,snapshotSession:()=>fallback}});
let reloadStarted,finishReload;
const started=new Promise(resolve=>{reloadStarted=resolve;});
const pending=new Promise(resolve=>{finishReload=resolve;});
mockIPC((command,args)=>{
 if(command==='load_project'){
  const id=args.request.projectId;
  if(id==='a'&&get(state.projectState).reloadView){
   state.retainUnmountedSession(fallback);
   reloadStarted();
   return pending;
  }
  return {...detail(id),loadedBy:'tab selection'};
 }
 if(command==='list_projects')return {projects:[summary('a'),summary('b')],warnings:[]};
 if(command==='cancel_request_jobs')return 0;
 throw Error('Unexpected command '+command);
});
const reloading=state.handleRefreshRequest();
await started;
app.$inject_state({activeView:null});
try{
 assert.deepEqual(state.sessions.get('a'),fallback);
 await state.handleSelectProject('b');
 await state.handleSelectProject('a');
 assert.equal(get(state.projectState).reloadView,false);
 assert.deepEqual(state.sessions.get('a'),fallback);
}finally{
 finishReload({...detail('a'),loadedBy:'superseded reload'});
 await reloading;
}
assert.equal(get(state.projectState).projectDetail.loadedBy,'tab selection');
assert.equal(get(state.projectState).reloadView,false);
assert.deepEqual(state.sessions.get('a'),fallback);
app.$destroy();clearMocks();
`));

test('an open modal blocks workspace history even when the focused control disappears', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');
for (const open of [false, true, false]) {
 document.querySelector = () => open ? {} : null;
 for (const key of ['ArrowLeft', 'ArrowRight']) {
  for (const target of [document.body, {tagName:'TEXTAREA'}, {tagName:'INPUT'}, {isContentEditable:true}]) {
   let prevented = false, stopped = false;
   state.handleWindowKeydown({key, altKey: true, target,
     preventDefault() { prevented = true; }, stopImmediatePropagation() { stopped = true; }});
   assert.equal(prevented, open && target === document.body);
   assert.equal(stopped, prevented);
  }
 }
}
app.$destroy();clearMocks();
`));

test('tab close holds the live view and its filters until the final save succeeds', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');
const {toast}=await import('./src/lib/utils/toast.ts');
let rejectSave,marks=0;
const live=tabSession('a',{search:'latest filters'});
app.$inject_state({activeView:{unsavedDraftMessage:()=>null,canAutoNavigate:()=>true,snapshotSession:()=>live,
 canFlushView:()=>true,saveBeforeTabClose:()=>new Promise((_resolve,reject)=>{rejectSave=reject;}),markTabViewSaved(){marks++;}}});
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
assert.equal(state.sessions.get('a').view.search,'latest filters');
assert.equal(marks,0);
assert.match(get(toast)?.message,/Temporary storage error.*retry/);
app.$inject_state({activeView:{unsavedDraftMessage:()=>null,canAutoNavigate:()=>true,snapshotSession:()=>live,
 canFlushView:()=>true,saveBeforeTabClose:async()=>{},markTabViewSaved(){marks++;}}});
await state.handleCloseTab('a');
assert.deepEqual(get(state.projectState).openProjectIds,[]);
assert.equal(marks,1);
app.$destroy();clearMocks();
assert.equal(get(toast),null);
`));

test('closing a tab during restore waits for its teardown save and retains failed edits for retry', () => runSvelteTest(appFixture + String.raw`
const Project=await compileHeadless('ProjectView');
const settle=()=>new Promise(resolve=>setImmediate(resolve));
const first=Promise.withResolvers(),writes=[];
const backend=state.backend;
backend.loadViewState=async()=>({status:'missing',revision:'missing'});
backend.queryProjectRows=async()=>({rows:[],offset:0,total_rows:1,total_filtered_rows:1,
 annotated_total:0,annotated_filtered:0,annotation_revision:0});
backend.saveViewState=async({state})=>{
 writes.push(state.search);
 if(writes.length===1)return first.promise;
 if(writes.length===2)throw Error('Storage offline');
 return 'saved';
};
const open=async()=>{
 await state.handleSelectProject('a');
 const view=await mountHeadless(Project,{projectDetail:detail('a'),backend,
  session:state.sessions.get('a'),onSessionSnapshot:state.retainUnmountedSession,notifyViewSave:state.notifyViewSave});
 app.$inject_state({activeView:view});await settle();
 return view;
};
const original=await open();
original.$capture_state().workspace.search.set('latest');await tick();
await state.handleSelectProject('b');
original.$destroy();app.$inject_state({activeView:null});
const restored=await open();
const closing=state.handleCloseTab('a');await settle();
assert.ok(get(state.projectState).openProjectIds.includes('a'));
first.reject(Error('Failed while switching tabs'));
await closing;
assert.deepEqual(writes,['latest','latest']);
assert.equal(state.sessions.get('a').view.search,'latest');
assert.ok(get(state.projectState).openProjectIds.includes('a'));
await state.handleCloseTab('a');
assert.deepEqual(writes,['latest','latest','latest']);
assert.deepEqual(get(state.projectState).openProjectIds,['b']);
restored.$destroy();app.$destroy();clearMocks();
`));

const viewSaveFixture = appFixture + String.raw`
const {toast}=await import('./src/lib/utils/toast.ts');
const first=Promise.withResolvers(),messages=[],writes=[];
const stop=toast.subscribe(entry=>{if(entry)messages.push(entry);});
const settle=()=>new Promise(resolve=>setImmediate(resolve));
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
 await settle();
 project.$capture_state().workspace.search.set(search);await tick();
 return project;
};
const switchAway=async(search,autosave=false)=>{
 const project=await openView(search);
 if(autosave){void project.$capture_state().flushPersist('a');await settle();}
 await state.handleSelectProject('b');
 project.$destroy();await settle();
 assert.equal(get(state.projectState).selectedProjectId,'b');
};
`;

test('a rejected view save after switching tabs names the original tab once and permits close', () => runSvelteTest(viewSaveFixture + String.raw`
await switchAway('login |');
first.reject({rejection:'Invalid search query'});
await state.close.request();
assert.equal(finished,1);
assert.deepEqual(writes,[['a','login |']]);
assert.deepEqual(messages,[{message:'Could not save view settings for a.csv. Invalid search query',tone:'error'}]);
stop();app.$destroy();clearMocks();
`));

test('a failed teardown write identifies the source tab before close and keeps the edit for retry', () => runSvelteTest(viewSaveFixture + String.raw`
const other=summary('b');other.meta.source_file_name='a.csv';
backend.listProjects=async()=>({projects:[summary('a'),other],warnings:[]});
await state.projectController.loadProjects(true);
await switchAway('login');
first.reject(Error('Database is locked'));await settle();
assert.deepEqual(messages,[{message:'Could not save view settings for a.csv [a]. Database is locked',tone:'error'}]);
await state.close.request();
assert.equal(get(state.closeState).phase,'failed');
assert.equal(finished,0);
assert.deepEqual(writes,[['a','login']]);
await state.close.retry();
assert.equal(finished,1);
assert.deepEqual(writes,[['a','login'],['a','login']]);
assert.equal(messages.length,1);
stop();app.$destroy();clearMocks();
`));

test('a shared save conflict survives a quick return to its tab and an unrelated completion', () => runSvelteTest(viewSaveFixture + String.raw`
await switchAway('login',true);
await state.handleSelectProject('a');
const {mock}=await import('node:test');
mock.timers.enable({apis:['setTimeout']});
first.resolve(null);await settle();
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
stop();app.$destroy();clearMocks();
`));

test('a conflict on the final view save keeps the local filters available and never retries a stale revision', () => runSvelteTest(viewSaveFixture + String.raw`
const project=await openView('login');
app.$inject_state({activeView:project});
const closing=state.close.request();
await settle();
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
project.$destroy();stop();app.$destroy();clearMocks();
`));

for (const timing of ['queued', 'during close']) {
  test(`an unseen autosave conflict (${timing}) on an inactive tab needs explicit confirmation`, () => runSvelteTest(viewSaveFixture + String.raw`
await switchAway('login',true);
const {showToast}=await import('./src/lib/utils/toast.ts');
showToast('Export complete');
if ('${timing}'==='queued') { first.resolve(null); await settle(); }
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
stop();app.$destroy();clearMocks();
`));
}

test('a conflict during tab close protects the active view even when window close joins the save', () => runSvelteTest(viewSaveFixture + String.raw`
const project=await openView('login');
app.$inject_state({activeView:project});
const tab=state.handleCloseTab('a');
await settle();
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
project.$destroy();stop();app.$destroy();clearMocks();
`));

test('Close all checks inactive saves before removing any tab and does not count a conflict as a failed write', () => runSvelteTest(viewSaveFixture + String.raw`
await switchAway('login',true);
const closing=state.handleCloseTabs(null);
await settle();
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
stop();app.$destroy();clearMocks();
`));

test('an unseen conflict only interrupts closing its own tab, once', () => runSvelteTest(viewSaveFixture + String.raw`
await switchAway('login',true);
const {showToast}=await import('./src/lib/utils/toast.ts');
showToast('Export complete');
first.resolve(null);await settle();
await state.handleCloseTab('b');
assert.deepEqual(get(state.projectState).openProjectIds,['a']);
assert.equal(get(toast).message,'Export complete');
await state.handleCloseTab('a');
assert.deepEqual(get(state.projectState).openProjectIds,['a']);
assert.match(get(toast).message,/a\.csv.*changed elsewhere/);
await state.handleCloseTab('a');
assert.deepEqual(get(state.projectState).openProjectIds,[]);
assert.deepEqual(writes,[['a','login']]);
stop();app.$destroy();clearMocks();
`));

test('a write failure in another tab cannot hide a concurrent conflict during Close all', () => runSvelteTest(viewSaveFixture + String.raw`
await switchAway('login',true);
const other=Promise.withResolvers();
state.retainUnmountedSession(tabSession('b',{search:'logout'}));
backend.saveViewState=()=>other.promise;
const closing=state.handleCloseTabs(null);
first.resolve(null);await settle();
other.reject(Error('Storage offline'));await closing;
assert.deepEqual(get(state.projectState).openProjectIds,['a','b']);
assert.match(get(toast).message,/Storage offline/);
assert.match(get(toast).message,/a\.csv.*changed elsewhere/);
stop();app.$destroy();clearMocks();
`));

test('inactive tab close reuses a successful teardown and retries a failed one from the retained snapshot', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');await state.handleSelectProject('b');
const snapshot=tabSession('a',{search:'held edits'});
const writes=[];
let writeFails=true;
mockIPC((command,args)=>{
 if(command==='list_projects') return {projects:[summary('a'),summary('b')],warnings:[]};
 if(command==='load_project') return detail(args.request.projectId);
 if(command==='save_view_state') {
  writes.push(args.payload);
  if(writeFails) throw Error('Storage offline');
  return;
 }
 if(command==='cancel_request_jobs') return 0;
 throw Error('Unexpected command '+command);
});
state.retainUnmountedSession(snapshot,Promise.resolve());
await state.handleCloseTab('a');
assert.deepEqual(writes,[],'a successful save of this snapshot does not get repeated');
await state.handleSelectProject('a');await state.handleSelectProject('b');
const failed=Promise.reject(Error('Failed while switching tabs'));
void failed.catch(()=>{});
state.retainUnmountedSession(snapshot,failed);
await state.handleCloseTab('a');
assert.deepEqual(get(state.projectState).openProjectIds,['b','a']);
assert.equal(state.sessions.get('a').view.search,'held edits');
writeFails=false;
await state.handleCloseTab('a');
assert.deepEqual(get(state.projectState).openProjectIds,['b']);
assert.deepEqual(writes.map(item=>[item.projectId,item.state.search]),[['a','held edits'],['a','held edits']]);
app.$destroy();clearMocks();
`));

test('app close retry persists a failed inactive view without rewriting a successfully saved tab', () => runSvelteTest(appFixture + String.raw`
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
const inactive=tabSession('a',{search:'held edits'});
const saving=saveWorkspaceView(state.backend,inactive.projectId,inactive.view);
state.retainUnmountedSession(inactive,saving);
state.retainUnmountedSession(tabSession('c',{search:'already saved'}),Promise.resolve());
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
app.$destroy();clearMocks();
`));

test('app close retries the retained view when the selected tab failed to reopen', () => runSvelteTest(appFixture + String.raw`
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
const snapshot=tabSession('a',{search:'held edits'});
const saving=saveWorkspaceView(state.backend,snapshot.projectId,snapshot.view);
state.retainUnmountedSession(snapshot,saving);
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
app.$destroy();clearMocks();
`));

test('app close retries a failed teardown while the selected tab is still initializing', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');
const writes=[];
state.backend.saveViewState=async({state})=>{writes.push(state.search);return 'saved';};
state.retainUnmountedSession(tabSession('a',{search:'held edits'}),Promise.reject(Error('Storage offline')));
const Project=await compileHeadless('ProjectView');
const pending=Promise.withResolvers();
const restoring=await mountHeadless(Project,{projectDetail:detail('a'),backend:{loadViewState:()=>pending.promise}});
app.$inject_state({activeView:restoring});
await state.close.request();
assert.equal(finished,1);
assert.deepEqual(writes,['held edits']);
restoring.$destroy();pending.resolve({status:'missing'});
app.$destroy();clearMocks();
`));

test('an inactive bulk draft survives view replacement and protects every destructive exit', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');
const editor=state.bulkEditorFor('a');
editor.edit({memo:'review'});
await state.handleRefreshRequest();
assert.equal(state.bulkEditorFor('a'),editor);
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
assert.ok(!state.bulkEditors.has('a'));
await state.close.request();
assert.equal(finished,1);
app.$destroy();clearMocks();
`));

test('app close drains a pending bulk edit and rechecks the draft if its target changed', () => runSvelteTest(appFixture + String.raw`
const {acceptSave}=await import('./src/lib/workspace/saveDrain.ts');
await state.handleSelectProject('a');
const editor=state.bulkEditorFor('a');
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
app.$destroy();clearMocks();
`));

test('a single tab close retires a timeline before the view save completes', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');
let release;
const save=new Promise(resolve=>{release=resolve;});
app.$inject_state({activeView:{unsavedDraftMessage:()=>null,canAutoNavigate:()=>true,snapshotSession:()=>null,
 canFlushView:()=>true,saveBeforeTabClose:()=>save,markTabViewSaved:()=>{}}});
const opening=state.openLogResults({projectId:'a',logs:[{projectId:'a'}]});
await new Promise(resolve=>setImmediate(resolve));
const closing=state.handleCloseTab('a');
logJobs.shift()(summary('late'));
await opening;
assert.deepEqual(deleted,['late']);
release();await closing;
assert.deepEqual(get(state.projectState).openProjectIds,[]);
app.$destroy();clearMocks();
`));

test('retiring another input discards a late timeline without cancelling unrelated work', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('b');
await state.handleSelectProject('a');
const opening=state.openLogResults({projectId:'a',logs:[{projectId:'a'},{projectId:'b'}]});
await new Promise(resolve=>setImmediate(resolve));
const request=get(state.pendingAnalysisTab).requestId;
state.cancelAnalysisTab(['unrelated']);
assert.equal(get(state.pendingAnalysisTab).requestId,request);
state.requestDeleteProjects(['b']);
const deleting=state.confirmDeleteProjects();
await new Promise(resolve=>setImmediate(resolve));
logJobs.shift()(summary('late'));
await Promise.all([opening,deleting]);
assert.ok(cancelledRequests.includes(request));
assert.deepEqual(deleted.sort(),['b','late']);
assert.deepEqual(get(state.projectState).openProjectIds,['a']);
assert.equal(get(state.pendingAnalysisTab),null);
app.$destroy();clearMocks();
`));

test('a source lost during a Recent refresh explains missing results before and after submission', () => runSvelteTest(appFixture + String.raw`
const {toast,clearToasts}=await import('./src/lib/utils/toast.ts');
await state.handleSelectProject(['a','b']);
const open=()=>state.openLogResults({projectId:'a',logs:[{projectId:'a'},{projectId:'b'}]});
const pending=open();
await new Promise(resolve=>setImmediate(resolve));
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
app.$destroy();clearMocks();
`));

test('cancelled log results are discarded and a failed close keeps published results available', () => runSvelteTest(appFixture + String.raw`
const {toast}=await import('./src/lib/utils/toast.ts');
await state.handleSelectProject('a');
const request={projectId:'a',logs:[{projectId:'a',name:'a.csv',time:'timestamp'}]};
const open=()=>state.openLogResults(request);
const cancelled=open();
await new Promise(resolve=>setImmediate(resolve));
state.cancelAnalysisTab();
logJobs.shift()(summary('discarded'));
await cancelled;
assert.deepEqual(deleted,['discarded']);
assert.equal(get(toast),null,'explicit cancellation stays silent');
assert.deepEqual(get(state.projectState).openProjectIds,['a']);
const published=open();
await new Promise(resolve=>setImmediate(resolve));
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
app.$destroy();
clearMocks();
`));

test('successive extractions keep the source workspace active and only load result rows when selected', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');
const sourceDetail=get(state.projectState).projectDetail;
for(let index=0;index<2;index++){
 const operation=extract();
 await new Promise(resolve=>setImmediate(resolve));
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
app.$destroy();
clearMocks();
`));

test('group results activate from the source, respect later tab changes and clean up late publication after close', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');
const active=groups();
await new Promise(resolve=>setImmediate(resolve));
assert.equal(groupJobs[0].request.timeColumn,'time');
assert.equal(groupJobs[0].request.groupSortBy,'count');
groupJobs[0].resolve(summary('group-results'));
await active;
assert.equal(get(state.projectState).selectedProjectId,'group-results');
assert.deepEqual(temporaryIds(get(state.projectState)),['group-results']);
await state.handleSelectProject('a');
const background=groups();
await new Promise(resolve=>setImmediate(resolve));
await state.handleSelectProject('b');
groupJobs[1].resolve(summary('background-groups'));
await background;
assert.equal(get(state.projectState).selectedProjectId,'b');
assert.ok(temporaryIds(get(state.projectState)).includes('background-groups'));
assert.ok(!loaded.includes('background-groups'));
await state.handleSelectProject('a');
const pending=groups();
await new Promise(resolve=>setImmediate(resolve));
await state.handleCloseTab('a');
assert.ok(cancelledRequests.includes(groupJobs[2].requestId));
groupJobs[2].resolve(summary('retired-groups'));
await pending;
assert.ok(deleted.includes('retired-groups'));
assert.ok(!get(state.projectState).openProjectIds.includes('retired-groups'));
app.$destroy();
clearMocks();
`));

test('late results stay in the background after new input or a round trip to another tab', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');
for (const action of ['switch', 'edit']) {
  const result=groups();
  await new Promise(resolve=>setImmediate(resolve));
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
app.$destroy();clearMocks();
`));

test('nearby results open a temporary tab with the selected source timestamp', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');
const request={projectId:'a',rowIndex:3,columnId:'c2',minutes:30};
const operation=state.startNearbyResults(request);
await new Promise(resolve=>setImmediate(resolve));
assert.deepEqual(nearbyJobs[0].request,request);
assert.ok(nearbyJobs[0].requestId);
nearbyJobs[0].resolve(summary('nearby-results'));
await operation;
assert.deepEqual(get(state.projectState).openProjectIds,['a','nearby-results']);
assert.deepEqual(temporaryIds(get(state.projectState)),['nearby-results']);
assert.equal(get(state.projectState).selectedProjectId,'nearby-results');
await state.handleSelectProject('a');
assert.equal(get(state.projectState).projectDetail.project.meta.id,'a');
app.$destroy();
clearMocks();
`));

test('published Group and Nearby tabs retire generation cancellation before reading their detail', () => runSvelteTest(appFixture + String.raw`
const nearby=()=>state.startNearbyResults({projectId:'a',rowIndex:0,columnId:'c1',minutes:5});
for(const [kind,start,jobs] of [['group',groups,groupJobs],['nearby',nearby,nearbyJobs]]){
 await state.handleSelectProject('a');
 const result=kind+'-results';
 let entered,release;
 const requested=new Promise(resolve=>{entered=resolve;});
 const response=new Promise(resolve=>{release=()=>resolve(detail(result));});
 heldReads.set(result,()=>{entered();return response;});

 const operation=start();
 await new Promise(resolve=>setImmediate(resolve));
 const generation=jobs.at(-1);
 assert.equal(get(state.pendingAnalysisTab)?.requestId,generation.requestId);
 assert.equal(get(state.pendingAnalysisTab).label,kind==='group'?'group results':'nearby events');
 generation.resolve(summary(result));
 await requested;
 const opening=get(state.projectState);
 assert.equal(opening.selectedProjectId,result);
 assert.equal(opening.isLoadingDetail,true);
 assert.ok(temporaryIds(opening).includes(result));
 assert.equal(get(state.pendingAnalysisTab),null);
 state.cancelAnalysisTab();
 assert.deepEqual(cancelledRequests,[],'the old generation ID must not receive a cancellation');

 release();await operation;
 assert.equal(get(state.projectState).projectDetail.project.meta.id,result);
}
app.$destroy();
clearMocks();
`));

test('a temporary result can retry its first read without making close report a save failure', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');
const operation=groups();
await new Promise(resolve=>setImmediate(resolve));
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
app.$destroy();
clearMocks();
`));

test('automatic group and import activation leave a header-owned report chooser on its source', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');
app.$inject_state({header:{canAutoNavigate:()=>false}});
const grouped=groups();
await new Promise(resolve=>setImmediate(resolve));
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
app.$destroy();clearMocks();
`));

test('an earlier group result opens in the background while Import and open is running', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');
const grouped=groups();
await new Promise(resolve=>setImmediate(resolve));
assert.equal(groupJobs.length,1);

let startImport,finishImport;
const importStarted=new Promise(resolve=>{startImport=resolve;});
const imported=new Promise(resolve=>{finishImport=resolve;});
mockIPC((command,args)=>{
 if(command==='create_project') { startImport();return imported; }
 if(command==='load_project') {
  const id=args.request.projectId;
  loaded.push(id);
  return detail(id);
 }
 if(command==='list_projects') return {projects:[summary('a'),summary('b'),summary('imported')],warnings:[]};
 throw new Error('Unexpected IPC '+command);
});
app.$inject_state({sidebarOpen:true});
await tick();
state.projectController.setPendingFiles(['imported.csv']);
const importing=state.createProject();
await importStarted;
groupJobs[0].resolve(summary('group-results'));
await grouped;

assert.equal(get(state.projectState).selectedProjectId,'a');
assert.deepEqual(temporaryIds(get(state.projectState)),['group-results']);
assert.deepEqual(loaded,['a']);
finishImport(summary('imported'));
await importing;
assert.equal(get(state.projectState).selectedProjectId,'imported');
assert.deepEqual(get(state.projectState).openProjectIds,['a','group-results','imported']);
assert.deepEqual(loaded,['a','imported']);
assert.equal(app.$capture_state().sidebarOpen,false);
app.$destroy();clearMocks();
`));

test('an earlier Nearby result does not cancel a reload of its source', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');
const nearby=state.startNearbyResults({projectId:'a',rowIndex:0,columnId:'c1',minutes:5});
await new Promise(resolve=>setImmediate(resolve));
assert.equal(nearbyJobs.length,1);

let startReload,finishReload;
const reloadStarted=new Promise(resolve=>{startReload=resolve;});
const reloaded=new Promise(resolve=>{finishReload=resolve;});
heldReads.set('a',()=>{ startReload();return reloaded; });
const reloading=state.handleRefreshRequest();
assert.equal(get(state.projectState).isLoadingDetail,true);
await reloadStarted;
nearbyJobs[0].resolve(summary('nearby-results'));
await nearby;

assert.deepEqual(cancelledRequests,[]);
assert.equal(get(state.projectState).selectedProjectId,'a');
assert.deepEqual(temporaryIds(get(state.projectState)),['nearby-results']);
finishReload({...detail('a'),loadedBy:'explicit reload'});
await reloading;
assert.equal(get(state.projectState).projectDetail.loadedBy,'explicit reload');
assert.deepEqual(loaded,['a','a']);
app.$destroy();clearMocks();
`));

test('window close focuses an unsaved theme even with no active case', () => runSvelteTest(appFixture + String.raw`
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
app.$destroy();clearMocks();
`));

test('close waits for description writes and preserves the draft after a rejection or failure', () => runSvelteTest(appFixture + String.raw`
const Description = await compileHeadless('app/DescriptionDialog');
const Header = await compileHeadless('app/Header');
const dialog = await mountHeadless(Description, { backend: state.backend, projectId: 'a', description: 'before' });
const header = await mountHeadless(Header, { projectDetail: detail('a'), backend: state.backend });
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
  await new Promise(resolve => setImmediate(resolve));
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
dialog.$destroy();header.$destroy();app.$destroy();clearMocks();
`));

test('window close protects date/time drafts and Keep open restores a failed Apply', () => runSvelteTest(appFixture + String.raw`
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
await new Promise(resolve=>setImmediate(resolve));
globalThis.__workspace=project.$capture_state().workspace;
const table=await mountHeadless(Table);
project.$inject_state({dataTable:table});
const owner={projectId:'a',columnId:'c1'};
table.$inject_state({columnMenu:owner});
table.$capture_state().openColumnDialog('datetime');
const format=await mountHeadless(Format,{...owner,label:'Timestamp',initialPattern:null,
 saveDateTimeFormat:state.projectController.saveDateTimeFormat});
table.$inject_state({dateTimeEditor:format});
const dialog={open:false,showModal(){this.open=true;},close(){this.open=false;}};
const nativeSetTimeout=globalThis.setTimeout,nativeClearTimeout=globalThis.clearTimeout;
let pendingPreview;
globalThis.setTimeout=callback=>{pendingPreview=callback;return 1;};
globalThis.clearTimeout=()=>{};
format.$inject_state({dialog,active:true});await tick();
assert.equal(project.unsavedDraftMessage(),null);
assert.equal(project.canAutoNavigate(),true,'an unmodified open date/time dialog allows navigation');
const pattern='yyyy-MM-dd HH:mm:ss.SSS Z';
format.$inject_state({mode:'custom',pattern});await tick();
assert.match(project.unsavedDraftMessage(),/date\/time/);
assert.equal(typeof pendingPreview,'function');
pendingPreview();pendingPreview=undefined;
await new Promise(resolve=>setImmediate(resolve));await tick();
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
assert.equal(dialog.open,false);
assert.equal(table.$capture_state().columnDialog.kind,'datetime');
fail(Error('Disk full'));await applying;await closing;
assert.equal(get(state.closeState).phase,'failed');
await state.close.keepOpen();await syncClosing();
assert.equal(dialog.open,true);
assert.equal(format.$capture_state().pattern,pattern);
assert.equal(format.$capture_state().saveError,'Disk full');
assert.match(project.unsavedDraftMessage(),/date\/time/);
format.$destroy();table.$destroy();project.$destroy();app.$destroy();clearMocks();
`));

test('Keep open after a failed native close preserves every temporary tab and the active result', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');
await state.projectController.adoptTemporaryProject(summary('active'));
await state.projectController.adoptTemporaryProject(summary('other'),false);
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
app.$destroy();clearMocks();
`));

test('failed deletion of an unpublished result is reported once before native cleanup', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');
const operation=groups();
await new Promise(resolve=>setImmediate(resolve));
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
app.$destroy();
clearMocks();
`));

test('an extraction completing after navigation adds a background tab without replacing the selected project', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');
const operation=extract();
await new Promise(resolve=>setImmediate(resolve));
await state.handleSelectProject('b');
const selectedDetail=get(state.projectState).projectDetail;
extractionJobs[0].resolve(summary('late-result'));
await operation;
assert.equal(get(state.projectState).selectedProjectId,'b');
assert.equal(get(state.projectState).projectDetail,selectedDetail);
assert.deepEqual(get(state.projectState).openProjectIds,['a','b','late-result']);
assert.deepEqual(loaded,['a','b']);
app.$destroy();
clearMocks();
`));

test('an extraction finishing after its last source tab closes opens its result', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');
const operation=extract();
await new Promise(resolve=>setImmediate(resolve));
await state.handleCloseTab('a');
assert.deepEqual(get(state.projectState).openProjectIds,[]);
assert.equal(get(state.projectState).selectedProjectId,null);
extractionJobs[0].resolve(summary('late-result'));
await operation;
assert.deepEqual(get(state.projectState).openProjectIds,['late-result']);
assert.deepEqual(temporaryIds(get(state.projectState)),['late-result']);
assert.equal(get(state.projectState).selectedProjectId,'late-result');
assert.equal(get(state.projectState).projectDetail.project.meta.id,'late-result');
assert.deepEqual(loaded,['a','late-result']);
app.$destroy();
clearMocks();
`));

test('refreshing Recent does not activate a background extraction during Import and open', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');
const extracting=extract();
await new Promise(resolve=>setImmediate(resolve));
await state.handleCloseTab('a');
assert.equal(get(state.projectState).selectedProjectId,null);

let startImport,finishImport;
let importedOnDisk=false;
const importStarted=new Promise(resolve=>{startImport=resolve;});
const imported=new Promise(resolve=>{finishImport=resolve;});
mockIPC((command,args)=>{
 if(command==='create_project') { startImport();return imported; }
 if(command==='load_project') {
  const id=args.request.projectId;
  loaded.push(id);
  return detail(id);
 }
 if(command==='list_projects') return {projects:[summary('a'),summary('b'),...(importedOnDisk?[summary('imported')]:[])],warnings:[]};
 throw new Error('Unexpected IPC '+command);
});
app.$inject_state({sidebarOpen:true});
await tick();
state.projectController.setPendingFiles(['imported.csv']);
const importing=state.createProject();
await importStarted;
extractionJobs[0].resolve(summary('extracted'));
await extracting;

assert.equal(get(state.projectState).selectedProjectId,null);
assert.deepEqual(temporaryIds(get(state.projectState)),['extracted']);
await state.refreshRecent();
assert.equal(get(state.projectState).selectedProjectId,null);
assert.deepEqual(loaded,['a']);
importedOnDisk=true;
finishImport(summary('imported'));
await importing;
assert.equal(get(state.projectState).selectedProjectId,'imported');
assert.deepEqual(get(state.projectState).openProjectIds,['extracted','imported']);
assert.deepEqual(loaded,['a','imported']);
assert.equal(app.$capture_state().sidebarOpen,false);
app.$destroy();clearMocks();
`));

test('the first read of a late extraction can fail without blocking close', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');
const operation=extract();
await new Promise(resolve=>setImmediate(resolve));
await state.handleCloseTab('a');
failReads.add('late-result');
extractionJobs[0].resolve(summary('late-result'));
await operation;
assert.equal(get(state.projectState).selectedProjectId,'late-result');
assert.match(get(state.projectState).detailError,/file missing/);
await state.close.request();
assert.equal(finished,1);
assert.deepEqual(deleted,[]);
app.$destroy();
clearMocks();
`));

test('opening the unified timeline for an inactive tab activates that tab first', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('b');
await state.handleSelectProject('a');
const events=[];
let available=true;
app.$inject_state({activeView:{
 unsavedDraftMessage:()=>null,canAutoNavigate:()=>true,canOpenTimeline:()=>available,snapshotSession:()=>null,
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
 canOpenTimeline:()=>false,snapshotSession:()=>null,openTimeline(){events.push('blocked');return true;}}});
assert.equal(state.canOpenTimelineFor('b'),false);
assert.equal(state.canOpenTimelineFor('a'),false);
await state.handleOpenTimeline('a');
assert.equal(get(state.projectState).selectedProjectId,'b');
assert.deepEqual(events,['b']);
app.$destroy();clearMocks();
`));

test('delayed timeline and source links yield to newer workspace input and dialogs', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject(['a','b']);
const events=[];
app.$inject_state({activeView:{
 unsavedDraftMessage:()=>null,canAutoNavigate:()=>true,canOpenTimeline:()=>true,snapshotSession:()=>null,
 openTimeline:()=>events.push('timeline'),jumpFromLog:()=>events.push('row'),
}});
for (const id of ['b','a']) {
 const started=Promise.withResolvers(),read=Promise.withResolvers();
 heldReads.set(id,()=>{started.resolve();return read.promise;});
 const opening=id==='b'?state.handleOpenTimeline(id):state.jumpToSource({projectId:id,rowIndex:1});
 await started.promise;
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
app.$destroy();clearMocks();
`));

test('Close others keeps the target workspace and never deletes saved cases or loads closing tabs', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');await state.handleSelectProject('b');
await state.projectController.adoptTemporaryProject(summary('temporary'),false);
await state.handleCloseTabs('a');
assert.deepEqual(get(state.projectState).openProjectIds,['a']);
assert.equal(get(state.projectState).selectedProjectId,'a');
assert.deepEqual(loaded,['a','b','a'],'the inactive kept tab loads once; closing tabs never load');
assert.deepEqual(deleted,['temporary']);
assert.deepEqual(get(state.projectState).projects.map(project=>project.meta.id),['a','b']);
app.$destroy();clearMocks();
`));

test('tab close menu actions restore focus to the active tab or the project menu', () => runSvelteTest(appFixture + String.raw`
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
app.$destroy();clearMocks();
`));

test('Close others preserves the outgoing tab save if the kept tab fails to load', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');await state.handleSelectProject('b');
window.dispatchEvent=()=>true;
const Project=await compileHeadless('ProjectView');
const writes=[];
const backend={loadViewState:async()=>({status:'missing'}),cancelRequest:async()=>0,
 saveViewState:async({state})=>writes.push(state.search),
 queryProjectRows:async()=>({rows:[],offset:0,total_rows:1,total_filtered_rows:1,
  annotated_total:0,annotated_filtered:0,annotation_revision:0})};
const project=await mountHeadless(Project,{projectDetail:detail('b'),backend,onSessionSnapshot:state.retainUnmountedSession});
app.$inject_state({activeView:project});
await new Promise(resolve=>setImmediate(resolve));
project.$capture_state().workspace.search.set('local');await tick();
let fail;
heldReads.set('a',()=>new Promise((_,reject)=>{fail=reject;}));
const closing=state.handleCloseTabs('a');
await new Promise(resolve=>setImmediate(resolve));
assert.equal(get(state.projectState).selectedProjectId,'a');
project.$destroy();app.$inject_state({activeView:null});
fail(Error('Missing data'));await closing;
assert.deepEqual(get(state.projectState).openProjectIds,['a','b']);
assert.deepEqual(writes,['local']);
await state.handleCloseTab('b');
assert.deepEqual(get(state.projectState).openProjectIds,['a'],'inactive close must not need a second write');
app.$destroy();clearMocks();
`));

test('Close all checks drafts before any tab changes, while Close others can keep a dirty active tab', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');await state.handleSelectProject('b');
let focused=0;
app.$inject_state({activeView:{unsavedDraftMessage:()=> 'Save your note.',canAutoNavigate:()=>false,
 focusUnsavedDraft(){focused++;},snapshotSession:()=>null}});
await state.handleCloseTabs(null);
await state.handleCloseTabs('a');
assert.deepEqual(get(state.projectState).openProjectIds,['a','b']);
assert.equal(get(state.projectState).selectedProjectId,'b');assert.equal(focused,2);
await state.handleCloseTabs('b');
assert.deepEqual(get(state.projectState).openProjectIds,['b']);
assert.equal(get(state.projectState).selectedProjectId,'b');
assert.deepEqual(deleted,[]);assert.deepEqual(loaded,['a','b']);
app.$destroy();clearMocks();
`));

test('Recent checks the whole selection for drafts and retains only failed projects on partial deletion', () => runSvelteTest(appFixture + String.raw`
const {toast}=await import('./src/lib/utils/toast.ts');
await state.handleSelectProject(['b','a']);
let dirty=true,focused=0;
app.$inject_state({activeView:{
 unsavedDraftMessage:()=>dirty ? 'Unsaved note' : null,canAutoNavigate:()=>!dirty,
 focusUnsavedDraft(){focused++;},snapshotSession:()=>null,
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
app.$destroy();clearMocks();
`));

test('failed Recent deletion restores its tab without leaving a protected neighboring view', () => runSvelteTest(appFixture + String.raw`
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
 canAutoNavigate:protectTools=>!protectTools, snapshotSession:()=>{snapshots++;return null;},
}});
rejectDelete({deleteError:'could not remove A'});
await deleting;
assert.deepEqual(get(state.projectState).openProjectIds,['b','a']);
assert.equal(get(state.projectState).selectedProjectId,'b');
assert.equal(get(state.projectState).projectDetail.project.meta.id,'b');
assert.equal(snapshots,0,'the failed delete cannot retire the protected view');
app.$destroy();clearMocks();
`));

test('a confirmed delete with a lost acknowledgement preserves the other selected tab', () => runSvelteTest(appFixture + String.raw`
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
app.$destroy();clearMocks();
`));

test('Close all retires the active tab first, drains temporary cleanup and never loads adjacent cases', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');await state.handleSelectProject('b');
await state.projectController.adoptTemporaryProject(summary('temporary'),false);
holdDeletes=true;
const operation=state.handleCloseTabs(null);
for(let i=0;i<4;i++)await new Promise(resolve=>setImmediate(resolve));
assert.equal(get(state.projectState).selectedProjectId,null);
assert.equal(app.$capture_state().tabCloseBusy,true);
await state.handleSelectProject('a');
assert.deepEqual(loaded,['a','b'],'navigation is held while a bulk close is running');
const closing=state.close.request();
await new Promise(resolve=>setImmediate(resolve));assert.equal(finished,0);
assert.equal(deleteJobs.length,1);deleteJobs[0].resolve();
await operation;await closing;
assert.deepEqual(get(state.projectState).openProjectIds,[]);
assert.equal(get(state.projectState).projectDetail,null);
assert.deepEqual(deleted,['temporary']);assert.deepEqual(loaded,['a','b']);
assert.equal(finished,1,'normal app close waits for the accepted batch');
assert.equal(app.$capture_state().tabCloseBusy,false);
app.$destroy();clearMocks();
`));

test('a failed active temporary-tab cleanup stops Close all and preserves the other tabs', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');await state.handleSelectProject('b');
await state.projectController.adoptTemporaryProject(summary('temporary'));
failDelete=true;
await state.handleCloseTabs(null);
assert.deepEqual(get(state.projectState).openProjectIds,['a','b','temporary']);
assert.equal(get(state.projectState).selectedProjectId,'temporary');
assert.deepEqual(temporaryIds(get(state.projectState)),['temporary']);
assert.equal(app.$capture_state().tabCloseBusy,false);
app.$destroy();clearMocks();
`));

test('Close all cancels a pending extraction and never reopens its late result', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');
const operation=extract();await new Promise(resolve=>setImmediate(resolve));
await state.handleCloseTabs(null);
assert.deepEqual(get(state.projectState).openProjectIds,[]);
extractionJobs[0].resolve(summary('cancelled-result'));await operation;
assert.deepEqual(get(state.projectState).openProjectIds,[]);
assert.deepEqual(deleted,['cancelled-result']);
app.$destroy();clearMocks();
`));

test('Close others preserves a kept source extraction completing during temporary-tab cleanup', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');
await state.projectController.adoptTemporaryProject(summary('old-result'),false);
const scan=extract();await new Promise(resolve=>setImmediate(resolve));
holdDeletes=true;
const batch=state.handleCloseTabs('a');
for(let i=0;i<4;i++)await new Promise(resolve=>setImmediate(resolve));
assert.equal(app.$capture_state().tabCloseBusy,true);
extractionJobs[0].resolve(summary('new-result'));await scan;
assert.deepEqual(get(state.projectState).openProjectIds,['a','new-result']);
assert.equal(get(state.projectState).selectedProjectId,'a');
deleteJobs[0].resolve();await batch;
assert.deepEqual(temporaryIds(get(state.projectState)),['new-result']);
assert.deepEqual(deleted,['old-result']);assert.deepEqual(loaded,['a']);
app.$destroy();clearMocks();
`));

test('a failed inactive temporary cleanup leaves the failed tab active and saved cases reopenable', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');await state.handleSelectProject('b');
await state.projectController.adoptTemporaryProject(summary('temporary'),false);
failDelete=true;
await state.handleCloseTabs(null);
assert.deepEqual(get(state.projectState).openProjectIds,['temporary']);
assert.equal(get(state.projectState).selectedProjectId,'temporary');
assert.deepEqual(get(state.projectState).projects.filter(item=>item.meta.id!=='temporary').map(item=>item.meta.id),['a','b']);
assert.deepEqual(deleted,['temporary']);
app.$destroy();clearMocks();
`));

test('Close right preserves the active left tab and an inactive context tab without extra loads', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');await state.handleSelectProject('b');
await state.projectController.adoptTemporaryProject(summary('right'),false);
await state.handleSelectProject('a');
const loads=[...loaded];
await state.handleCloseTabs('b',true);
assert.deepEqual(get(state.projectState).openProjectIds,['a','b']);
assert.equal(get(state.projectState).selectedProjectId,'a');
assert.deepEqual(loaded,loads);assert.deepEqual(deleted,['right']);
await state.handleCloseTabs('b',true);
assert.deepEqual(get(state.projectState).openProjectIds,['a','b']);
app.$destroy();clearMocks();
`));

test('Close right selects the context tab once when the active tab is on its right', () => runSvelteTest(appFixture + String.raw`
await state.handleSelectProject('a');await state.handleSelectProject('b');
await state.projectController.adoptTemporaryProject(summary('right'));
await state.handleCloseTabs('b',true);
assert.deepEqual(get(state.projectState).openProjectIds,['a','b']);
assert.equal(get(state.projectState).selectedProjectId,'b');
assert.deepEqual(loaded,['a','b','right','b']);
assert.deepEqual(deleted,['right']);
app.$destroy();clearMocks();
`));
