import { test } from 'node:test';
import { runSvelteTest } from '../../tests/ui/headlessSvelte.ts';

test('the note editor saves distinct case tags and removes only exact baseline tags', () => runSvelteTest(String.raw`
const {get}=await import('svelte/store');
const Dialog=await compileHeadless('MemoEditorDialog');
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
const Dialog=await compileHeadless('MemoEditorDialog');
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
const Dialog=await compileHeadless('MemoEditorDialog');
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
const Dialog=await compileHeadless('MemoEditorDialog');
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
