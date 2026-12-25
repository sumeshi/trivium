import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('the note editor saves distinct case tags and removes only exact baseline tags', () => runSvelteTest(String.raw`
const {get}=await import('svelte/store');
const Dialog=await compileHeadless('annotations/MemoEditorDialog');
const row={row_index:0,flag:'',memo:'original',tags:['review','REVIEW','retained'],bookmarked:false};
const memoEditor=writable({projectId:'case',rowIndex:0,row});
const saved=[];
globalThis.__workspace={memoEditor,backend:writable({}),currentProjectId:writable('case'),
 saveAnnotation:async (projectId,baseline,patch)=>{saved.push({projectId,baseline,patch});return true;}};
const dialog=await mountHeadless(Dialog);
try {
 dialog.$inject_state({tagDraft:'Review, review, Review',memoDraft:'updated'});
 dialog.$capture_state().addTags();
 assert.deepEqual(dialog.$capture_state().tagList,['review','REVIEW','retained','Review']);
 dialog.$capture_state().removeTag('REVIEW');
 dialog.$inject_state({tagDraft:'Review'});
 await dialog.$capture_state().saveMemo();
 assert.deepEqual(saved,[{projectId:'case',baseline:row,patch:{memo:'updated',add_tags:['Review'],remove_tags:['REVIEW']}}]);
 assert.equal(get(memoEditor),null);
 assert.deepEqual(row.tags,['review','REVIEW','retained'],'saving does not mutate the baseline');
} finally {dialog.$destroy();}
`));

test('clicking the backdrop closes a clean note but preserves edits until explicitly cancelled', () => runSvelteTest(String.raw`
const {get}=await import('svelte/store');
const Dialog=await compileHeadless('annotations/MemoEditorDialog');
const target={projectId:'case',rowIndex:0,row:{row_index:0,flag:'',memo:'Original',tags:[],bookmarked:false}};
const memoEditor=writable(target);
globalThis.__workspace={memoEditor,backend:writable({}),currentProjectId:writable('case')};
const dialog=await mountHeadless(Dialog);
const state=dialog.$capture_state();
const backdrop={};
const click=()=>state.handleMemoBackdropClick({target:backdrop,currentTarget:backdrop});
for(const draft of [{memoDraft:'Edited note'},{tagDraft:'new tag'},{bookmarkDraft:true}]){
 dialog.$inject_state({memoDraft:'Original',tagDraft:'',bookmarkDraft:false,...draft});
 assert.equal(dialog.hasUnsavedChanges(),true);
 click();
 assert.equal(get(memoEditor),target);
 for(const [name,value] of Object.entries(draft)) assert.equal(dialog.$capture_state()[name],value);
}
state.closeMemoEditor();
assert.equal(get(memoEditor),null,'explicit Cancel can close a changed note');
memoEditor.set(target);await tick();
assert.equal(dialog.hasUnsavedChanges(),false);
click();
assert.equal(get(memoEditor),null,'a clean editor can still be dismissed by the backdrop');
dialog.$destroy();
`));

test('closing a note restores only the original row control in its current case', () => runSvelteTest(String.raw`
const Dialog=await compileHeadless('annotations/MemoEditorDialog');
const body={};
globalThis.document={body,activeElement:body};
const row={row_index:4,flag:'',memo:'',tags:[],bookmarked:false};
const memoEditor=writable(null),currentProjectId=writable('case');
globalThis.__workspace={memoEditor,backend:writable({}),currentProjectId};
const dialog=await mountHeadless(Dialog);
let focused=0;
const trigger={isConnected:true,disabled:false,focus:()=>{focused++;}};
const target={projectId:'case',rowIndex:row.row_index,row,trigger};
for(const [index,owner,expected] of [['4','case',1],['5','case',1],['4','other-case',1]]){
 trigger.closest=()=>({dataset:{rowIndex:index}});
 currentProjectId.set(owner);
 memoEditor.set(target);
 await tick();
 dialog.$capture_state().closeMemoEditor();
 await tick();
 assert.equal(focused,expected);
}
dialog.$destroy();
`));

test('pending note saves block automatic navigation while normal close can drain them', () => runSvelteTest(String.raw`
console.error=()=>{};
const Dialog=await compileHeadless('annotations/MemoEditorDialog');
for(const success of [false,true]){
 let settle;
 const held=new Promise((resolve,reject)=>{settle=()=>success?resolve(true):reject(Error('Storage unavailable'));});
 const row={row_index:0,flag:'',memo:'',tags:[],bookmarked:false};
 globalThis.__workspace={memoEditor:writable({projectId:'case',rowIndex:0,row}),backend:writable({}),
  currentProjectId:writable('case'),saveAnnotation:()=>held};
 const dialog=await mountHeadless(Dialog);
 assert.equal(dialog.hasUncommittedChanges(),false,'An untouched editor does not block activation');
 dialog.$inject_state({memoDraft:'Evidence retained for retry'});
 assert.equal(dialog.hasUncommittedChanges(),true);
 assert.equal(dialog.hasUnsavedChanges(),true);
 const saving=dialog.$capture_state().saveMemo();
 assert.equal(dialog.hasUncommittedChanges(),true,'Keep the draft owner while its save is pending');
 assert.equal(dialog.hasUnsavedChanges(),false,'A normal close must drain this accepted save');
 settle();await saving;
 assert.equal(dialog.hasUncommittedChanges(),!success);
 assert.equal(dialog.hasUnsavedChanges(),!success);
 if(!success){
  assert.equal(dialog.$capture_state().memoDraft,'Evidence retained for retry');
  assert.equal(dialog.$capture_state().memoError,'Failed to update note.');
 }
 dialog.$destroy();
}
`));

test('note conflicts keep the draft and compare each retry to the last reviewed note', () => runSvelteTest(String.raw`
const {get}=await import('svelte/store');
const {mockIPC,clearMocks}=await import('@tauri-apps/api/mocks');
const {createWorkspaceState}=await import('./src/lib/workspace/state.ts');
const {createBackend}=await import('./src/lib/backend.ts');
const {flushAllSaves}=await import('./src/lib/workspace/saveDrain.ts');
const {annotationVersions}=await import('./src/lib/annotations/annotationVersions.ts');
globalThis.window={};
const workspace=globalThis.__workspace=createWorkspaceState();
const Dialog=await compileHeadless('annotations/MemoEditorDialog');
const dialog=await mountHeadless(Dialog);
const projectId='note-conflict';
const opened={row_index:4,memo:'original',tags:[],bookmarked:false,flag:'',cells:{}};
workspace.currentProjectId.set(projectId);
workspace.projectDetail.set({project:{meta:{id:projectId}}});
workspace.backend.set(createBackend());
workspace.editMemo(opened,projectId,null);
const writes=[];
let current='updated by bulk';
mockIPC((command,args)=>{
 const p=args.payload;
 assert.equal(p.projectId,projectId);
 if(command==='query_project_rows'){
  assert.equal(p.offset,4);
  assert.equal(p.limit,1);
  assert.deepEqual(args.pageColumns,[]);
  assert.equal(p.flagFilter,'all');
  return {rows:[{...opened,memo:current}]};
 }
 assert.equal(command,'update_flag');
 writes.push(p);
 if('memo' in p&&(p.expectedMemo??'')!==(current??''))throw new Error('The saved note changed. Review it before saving again.');
 return {entry:{...opened,memo:p.memo??current,tags:p.add_tags},revision:3,flaggedRecords:0};
});
try{
 dialog.$inject_state({memoDraft:'my draft',tagDraft:'review'});
 for(const saved of ['updated by bulk',null]){
  current=saved;
  await dialog.$capture_state().saveMemo();
  const state=dialog.$capture_state();
  assert.equal(state.memoDraft,'my draft');
  assert.deepEqual(state.tagList,['review']);
  assert.equal(state.conflictMemo,current??'');
  assert.equal(dialog.hasUnsavedChanges(),true);
  assert.match(state.memoError,/saved note changed/);
 }
 assert.equal(get(annotationVersions)[projectId]?.all,2);
 await dialog.$capture_state().saveMemo();
 assert.deepEqual(writes.map(p=>p.expectedMemo),['original','updated by bulk','']);
 assert.equal(writes.at(-1).memo,'my draft');
 assert.deepEqual(writes.at(-1).add_tags,['review']);
 assert.equal(get(workspace.memoEditor),null);
 current='saved\r\nverbatim';
 workspace.editMemo(opened,projectId,null);
 await tick();
 dialog.$inject_state({memoDraft:'',tagDraft:'keep'});
 await dialog.$capture_state().saveMemo();
 dialog.$capture_state().useSavedNote();
 assert.equal(dialog.$capture_state().memoDraft,current);
 await dialog.$capture_state().saveMemo();
 assert.deepEqual(writes.at(-1),{projectId,row_index:4,add_tags:['keep']});
 await flushAllSaves();
}finally{dialog.$destroy();workspace.dispose();clearMocks();}
`));

test('memo save failures after closing the editor or switching tabs notify and preserve a retryable baseline', () => runSvelteTest(String.raw`
const {get}=await import('svelte/store');
const {createWorkspaceState}=await import('./src/lib/workspace/state.ts');
const {normalizeRow}=await import('./src/lib/table/state.ts');
const Dialog=await compileHeadless('annotations/MemoEditorDialog');
const projectId='memo-detached';
const opened={row_index:0,flag:'',memo:'',tags:[],bookmarked:false,cells:{c1:{text:'0',kind:'string',truncated:false,length:1}}};
function setupMemo(){
 const errors=[];
 const calls=[];
 const workspace=createWorkspaceState(message=>errors.push(message));
 workspace.projectDetail.set({project:{meta:{id:projectId,source_file_name:'notes.csv'}},columns:['c1']});
 workspace.currentProjectId.set(projectId);
 workspace.backend.set({updateFlag:()=>new Promise((resolve,reject)=>calls.push({resolve,reject}))});
 workspace.observeAnnotations({ revision: 0 });
 workspace.registerLoadedPage(0,0,[normalizeRow({...opened})]);
 globalThis.__workspace=workspace;
 workspace.editMemo(opened,projectId,null);
 return {workspace,errors,calls};
}
for(const outcome of ['close','tab']){
 const {workspace,errors,calls}=setupMemo();
 const dialog=await mountHeadless(Dialog);
 await tick();
 dialog.$inject_state({memoDraft:'draft note'});
 const saving=dialog.$capture_state().saveMemo();
 if(outcome==='close'){
  dialog.$capture_state().closeMemoEditor();
  await tick();
 }else{
  dialog.$destroy();
  workspace.dispose();
 }
 calls[0].reject(new Error('disk full'));
 await saving;
 assert.deepEqual(errors,['Failed to update note for notes.csv.'],outcome);
 if(outcome==='close'){
  assert.equal(get(workspace.memoEditor),null);
  assert.equal(get(workspace.rowsCache).get(0)?.memo,'','a failed save rolls back the optimistic draft');
  workspace.editMemo(opened,projectId,null);
  await tick();
  dialog.$inject_state({memoDraft:'draft note'});
  const retry=dialog.$capture_state().saveMemo();
  calls[1].resolve({entry:{...opened,memo:'draft note'},revision:1,changed:true,flaggedRecords:0});
  await retry;
  assert.equal(get(workspace.memoEditor),null);
  assert.equal(get(workspace.rowsCache).get(0)?.memo,'draft note');
  assert.deepEqual(errors,['Failed to update note for notes.csv.']);
  dialog.$destroy();
  workspace.dispose();
 }else{
  assert.equal(get(workspace.rowsCache).size,0);
  const reopenedErrors=[], reopenedCalls=[];
  const fresh=createWorkspaceState(message=>reopenedErrors.push(message));
  fresh.projectDetail.set({project:{meta:{id:projectId}},columns:['c1']});
  fresh.currentProjectId.set(projectId);
  fresh.backend.set({updateFlag:()=>new Promise((resolve,reject)=>reopenedCalls.push({resolve,reject}))});
  fresh.observeAnnotations({ revision: 0 });
  fresh.registerLoadedPage(0,0,[normalizeRow({...opened})]);
  globalThis.__workspace=fresh;
  fresh.editMemo(opened,projectId,null);
  const retryDialog=await mountHeadless(Dialog);
  await tick();
  retryDialog.$inject_state({memoDraft:'draft note'});
  const retry=retryDialog.$capture_state().saveMemo();
  reopenedCalls[0].resolve({entry:{...opened,memo:'draft note'},revision:1,changed:true,flaggedRecords:0});
  await retry;
  assert.equal(get(fresh.memoEditor),null);
  assert.equal(get(fresh.rowsCache).get(0)?.memo,'draft note');
  assert.deepEqual(reopenedErrors,[]);
  retryDialog.$destroy();
  fresh.dispose();
 }
}
`));
