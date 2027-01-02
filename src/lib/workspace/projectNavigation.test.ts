import { test } from 'node:test';
import { runAppTest } from '../../../tests/ui/appFixture.ts';

test('the projects folder is available with no readable projects and reports launch failures', () => runAppTest(String.raw`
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
`));

test('the most recent file selection owns the draft regardless of response order', () => runAppTest(String.raw`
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
`));

test('drop approval locks the old import and preserves its draft when a dialog opens', () => runAppTest(String.raw`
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
`));

test('late drop approval stages the files without reopening a dismissed drawer', () => runAppTest(String.raw`
const approval=Promise.withResolvers();
mockIPC(command=>{assert.equal(command,'resolve_file_drop');return approval.promise;});
const dropping=state.fileDrop.handle({type:'drop',batch:'delayed',paths:['log.csv'],ignored:0});
state.closeSidebar();
approval.resolve(true);await dropping;
assert.equal(app.$capture_state().sidebarOpen,false);
assert.deepEqual(get(state.projectState).pendingFilePaths,['log.csv']);
`));

test('a delayed Recent selection cannot hide a later drop or file picker', () => runAppTest(String.raw`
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
 await nextTurn();
 const before=app.$capture_state().importSelectionRevision;
 if(id==='a') await state.fileDrop.handle({type:'drop',batch:'first',paths:['/input/new.csv'],ignored:0});
 else await state.pickCsv();
 resolveRead(detail(id));await selecting;
 assert.ok(app.$capture_state().importSelectionRevision>before);
 assert.deepEqual(get(state.projectState).pendingFilePaths,['/input/new.csv']);
 assert.equal(app.$capture_state().sidebarOpen,true);
}
`));

test('a slow Recent selection keeps the drawer open after a newer import interaction', () => runAppTest(String.raw`
const read=holdRead('a');
state.selectImportFiles(['one.csv','two.csv']);
const selecting=state.handleSelectProject(['a']);
await tick();
state.handleWindowKeydown({key:'Enter'});
read.resolve(detail('a'));await selecting;
assert.equal(get(state.projectState).projectDetail.project.meta.id,'a');
assert.equal(app.$capture_state().sidebarOpen,true,'the newer action keeps the drawer open');
await state.handleSelectProject(['a']);
assert.equal(app.$capture_state().sidebarOpen,false,'a fresh selection still dismisses the drawer');
`));

test('a completed import leaves Recent open while a newer case selection loads', () => runAppTest(String.raw`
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
await nextTurn();
finishImport(summary('imported'));await importing;
assert.equal(app.$capture_state().sidebarOpen,true);
assert.equal(get(state.projectState).isLoadingDetail,true);
const reselecting=state.handleSelectProject('b');
await tick();
assert.equal(app.$capture_state().sidebarOpen,true,'the repeated selection waits for the same read');
finishRead(detail('b'));await Promise.all([selecting,reselecting]);
assert.equal(app.$capture_state().sidebarOpen,false);
assert.equal(get(state.projectState).selectedProjectId,'b');
`));

test('a later Recent interaction keeps both the drawer and the active tab through import completion', () => runAppTest(String.raw`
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
`));

test('a superseded case read cannot dismiss Recent while the newer case is loading', () => runAppTest(String.raw`
const readA=holdRead('a'),readB=holdRead('b');
const first=state.handleSelectProject('a');
await readA.started;
const second=state.handleSelectProject('b');
await readB.started;
await first;
readA.resolve(detail('a'));
assert.equal(get(state.projectState).selectedProjectId,'b');
assert.equal(get(state.projectState).isLoadingDetail,true);
assert.equal(app.$capture_state().sidebarOpen,true,'only a ready selection may dismiss Recent');

readB.reject(Error('B could not be opened.'));
await second;
assert.equal(get(state.projectState).detailError,'B could not be opened.');
assert.equal(app.$capture_state().sidebarOpen,true,'a failed selection leaves Recent available');
heldReads.delete('b');
await state.handleSelectProject('b');
assert.equal(get(state.projectState).projectDetail.project.meta.id,'b');
assert.equal(app.$capture_state().sidebarOpen,false,'the successful retry dismisses its drawer');
`));

test('returning to a source tab cannot resume an abandoned row link', () => runAppTest(String.raw`
const read=holdRead('a');
const link=state.jumpToSource({projectId:'a',rowIndex:12});
await read.started;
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
`));

test('selecting a still-loading case again keeps its Recent drawer open', () => runAppTest(String.raw`
const read=holdRead('a');
const selecting=state.handleSelectProject('a');
await read.started;
const reselecting=state.handleSelectProject('a');
assert.deepEqual(loaded,['a'],'a repeated selection does not start another read');
assert.equal(get(state.projectState).isLoadingDetail,true);
assert.equal(app.$capture_state().sidebarOpen,true);

state.closeSidebar();
await tick();
app.$inject_state({sidebarOpen:true});
read.resolve(detail('a'));
await Promise.all([selecting,reselecting]);
assert.equal(get(state.projectState).projectDetail.project.meta.id,'a');
assert.equal(app.$capture_state().sidebarOpen,true,'the first selection does not own the reopened drawer');
await state.handleSelectProject('a');
assert.deepEqual(loaded,['a'],'the already-ready case needs no reload');
assert.equal(app.$capture_state().sidebarOpen,false);
`));

test('a source link owns its row jump after duplicate confirmation', () => runAppTest(String.raw`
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
 unsavedDraftMessage:()=>null,canAutoNavigate:()=>true,captureViewport(){},
 jumpFromLog:(id,index,current)=>jumps.push([id,index,current()]),
}});
const link=state.jumpToSource({projectId:'b',rowIndex:4});
await tick();
assert.equal(get(state.projectState).selectedProjectId,'a');
prompt.resolve('Open anyway');
await link;
assert.deepEqual(jumps,[['b',4,true]]);
`));

test('Recent can open another tab during a held write and rechecks an overlapping count', () => runAppTest(String.raw`
const entered=Promise.withResolvers(), reply=Promise.withResolvers();
let count=0;
mockIPC(async (command,args)=>{
  if(command==='update_flag'){
    entered.resolve();
    await reply.promise;
    return {flaggedRecords:1,revision:1,entry:{flag:'safe',tags:[],memo:null,bookmarked:false},
      change:{previousFlag:'',flag:'safe',bookmarked:false,bookmarkChanged:false,tagsChanged:false}};
  }
  if(command==='list_projects')return {projects:[{meta:{...summary('a').meta,flagged_records:count}},summary('b')],warnings:[]};
  if(command==='load_project')return detail(args.request.projectId);
  if(command==='cancel_request_jobs')return;
  throw Error(command);
});
await state.handleSelectProject('a');
const saving=state.backend.updateFlag({projectId:'a',rowIndex:0,flag:'safe'});
await entered.promise;
const refresh=state.refreshRecent();
await nextTurn();
assert.equal(get(state.projectState).isLoadingProjects,false);
await refresh;
await state.handleSelectProject('b');
app.$inject_state({sidebarOpen:true});await tick();
count=2;
reply.resolve();await saving;await nextTurn();await tick();
assert.equal(get(state.projectState).selectedProjectId,'b');
assert.equal(app.$capture_state().recentProjects.find(p=>p.meta.id==='a').meta.flagged_records,2);
`));

test('Recent shows committed flag counts after tab changes without scanning the project list', () => runAppTest(String.raw`
await state.handleSelectProject('a');
const {annotationVersions,invalidateAnnotationAnalyses,confirmAnnotationPage,markBulkAnnotationsChanged}=await import('./src/lib/annotations/annotationVersions.ts');
const generation=crypto.randomUUID();
const counts={a:0,b:0};
let flag='';
let revision=0;
let lists=0, release, entered, reading;
const started=new Promise(resolve=>{entered=resolve;});
const held=new Promise(resolve=>{release=resolve;});
mockIPC(async(command,args)=>{
 if(command==='update_flag'){
  if(args.payload.flag==='critical'){entered();await held;}
  if(args.payload.flag===flag)return {flaggedRecords:counts.a,revision,generation,change:null,entry:{flag,tags:[],memo:null,bookmarked:false}};
  const previousFlag=flag;
  flag=args.payload.flag ?? previousFlag;
  counts.a=flag ? 1 : 0;
  return {flaggedRecords:counts.a,revision:++revision,generation,previousGeneration:generation,entry:{flag,tags:[],memo:null,bookmarked:false},
    change:{previousFlag,flag,bookmarked:false,bookmarkChanged:false,tagsChanged:!!args.payload.tags}};
 }
 if(command==='bulk_preview')return {count:1,annotation_snapshot:{revision,generation},previewToken:'checked'};
 if(command==='bulk_update')return {updated:1,revision:++revision,generation};
 if(command==='delete_project')return;
 if(command==='list_projects'){
  lists++;
  const projects=Object.entries(counts).map(([id,count])=>({meta:{...summary(id).meta,flagged_records:count}}));
  await reading?.promise;
  return {projects,warnings:[]};
 }
 if(command==='load_project') return detail(args.request.projectId);
 if(command==='cancel_request_jobs') return 0;
 throw new Error('Unexpected IPC '+command);
});
const recent=(id='a')=>app.$capture_state().recentProjects.find(project=>project.meta.id===id).meta.flagged_records;
const settle=async()=>{await nextTurn();await tick();};
invalidateAnnotationAnalyses('a',{revision,generation});
confirmAnnotationPage('a',{revision,generation});
app.$inject_state({sidebarOpen:true});await settle();
assert.equal(lists,0,'the first page establishes a baseline even when it has a generation UUID');
const {recentProjects,recentLabels}=app.$capture_state();
state.projectController.setPendingFiles(['log.csv']);
state.projectController.setPendingColumns(['log.csv'],{columnSchema:'test',sources:['a','b'],excluded:[[1,'b']]});
await tick();
assert.equal(app.$capture_state().recentProjects,recentProjects);
assert.equal(app.$capture_state().recentLabels,recentLabels);
state.projectController.resetPending();
app.$inject_state({sidebarOpen:false});await tick();
const saving=state.backend.updateFlag({projectId:'a',rowIndex:0,flag:'critical'});
await started;
await state.handleSelectProject('b');
release();await saving;await settle();
assert.equal(lists,0,'saving with Recent closed must not discover all cases');
app.$inject_state({sidebarOpen:true});await settle();
assert.equal(recent(),1,'the edited case has its committed count when Recent opens');
assert.equal(get(state.projectState).selectedProjectId,'b');
assert.equal(lists,0);
app.$inject_state({sidebarOpen:false});await tick();
app.$inject_state({sidebarOpen:true});await settle();
assert.equal(lists,0,'opening Recent again with unchanged annotations reuses summaries');
await state.backend.updateFlag({projectId:'a',rowIndex:0,flag:'safe'});await settle();
assert.equal(lists,0,'changing the flag type keeps the same total');
const {tabs,tabLabels}=app.$capture_state();
assert.deepEqual(tabs.map(tab=>tab.id),['a','b']);
await Promise.all(['','critical',''].map(flag=>state.backend.updateFlag({projectId:'a',rowIndex:0,flag})));
await settle();
assert.equal(lists,0,'queued edits on an inactive tab publish counts without full scans');
assert.equal(recent(),0,'an outstanding edit completing with Recent open must update the count');
assert.equal(app.$capture_state().tabs,tabs);
assert.equal(app.$capture_state().tabLabels,tabLabels);
await state.backend.updateFlag({projectId:'a',rowIndex:0,tags:['review']});await settle();
assert.equal(lists,0,'editing tags leaves flag counts unchanged');
for(const patch of [{memo:'checked'},{add_tags:['review']},{tags:[]}]){
 const before=get(annotationVersions).a;
 await state.backend.bulkApply({projectId:'a',target:'all',...patch},()=>true);await settle();
 const after=get(annotationVersions).a;
 assert.equal(after.all,before.all+1);
 assert.equal(after.flags,before.flags);
 assert.equal(after.tags,patch.memo ? before.tags : after.all);
 assert.equal(lists,0,'bulk notes and tags leave Recent unchanged');
}
app.$inject_state({sidebarOpen:false});await tick();
await state.projectController.adoptTemporaryProject(summary('temp'),false);
markBulkAnnotationsChanged('temp');
await state.handleCloseTab('temp');
app.$inject_state({sidebarOpen:true});await settle();
assert.equal(lists,0,'temporary results never affect Recent');
counts.a=1;flag='critical';revision++;
for(let attempt=0;attempt<2;attempt++){
 const result=await state.backend.updateFlag({projectId:'a',rowIndex:0,flag});await settle();
 assert.equal(result.changed,false);
 assert.equal(recent(),1,'another writer already applied the flag in an inactive tab');
 assert.equal(lists,0,'an unchanged write also returns the stored count');
}
counts.a=0;
reading=Promise.withResolvers();
invalidateAnnotationAnalyses('a',{revision:++revision,generation});await settle();
counts.b=1;
markBulkAnnotationsChanged('b');await settle();
markBulkAnnotationsChanged('b');await settle();
assert.equal(lists,1,'unknown counts wait for the current scan');
reading.resolve();await settle();
assert.equal(recent(),0,'a later external change invalidates Recent');
assert.equal(recent('b'),1,'a conflict before the first page also invalidates Recent');
state.requestDeleteProjects(['a','b']);
await state.confirmDeleteProjects();await settle();
assert.deepEqual(get(state.projectState).projects,[]);
assert.equal(lists,2,'forgetting deleted projects must not rescan Recent');
`));

test('Recent keeps a missing tab during an edit and selects a neighbor on the next clean refresh', () => runAppTest(String.raw`
await state.handleSelectProject('a');
await state.handleSelectProject('b');
const active=get(state.projectState).projectDetail;
let dirty=false,finish;
const leaving=[];
app.$inject_state({activeView:{ownsView:()=>true,hasViewChanges:()=>false,canAutoNavigate:()=>!dirty,captureViewport(){leaving.push(get(state.projectState).selectedProjectId);}}});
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
assert.deepEqual(leaving,[]);
assert.deepEqual(loaded,['a','b']);
dirty=false;
await state.refreshRecent();
assert.deepEqual(leaving,['b']);
assert.deepEqual(get(state.projectState).openProjectIds,['a']);
assert.equal(get(state.projectState).selectedProjectId,'a');
assert.equal(get(state.projectState).projectDetail.project.meta.id,'a');
assert.deepEqual(loaded,['a','b','a']);
`));

test('recovered project reads do not report a failed save on normal close', () => runAppTest(String.raw`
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
`));

test('explicit reload retries a failed view read and keeps the fallback if project metadata reload fails', () => runAppTest(String.raw`
await state.handleSelectProject('a');
const fallback=tabSession('a','session-only',false);
app.$inject_state({activeView:{unsavedDraftMessage:()=>null,canAutoNavigate:()=>true,captureViewport(){}}});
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
`));

test('switching back before a superseded reload uses the retained view', () => runAppTest(String.raw`
await state.handleSelectProject('b');
await state.handleSelectProject('a');
const fallback=tabSession('a','session-only',false);
app.$inject_state({activeView:{unsavedDraftMessage:()=>null,canAutoNavigate:()=>true,captureViewport(){}}});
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
`));

test('an open modal blocks workspace history even when the focused control disappears', () => runAppTest(String.raw`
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
`));
